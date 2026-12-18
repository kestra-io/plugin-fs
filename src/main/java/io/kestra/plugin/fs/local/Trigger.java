package io.kestra.plugin.fs.local;

import com.fasterxml.jackson.annotation.JsonUnwrapped;
import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.conditions.ConditionContext;
import io.kestra.core.models.executions.Execution;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.triggers.*;
import io.kestra.core.runners.RunContext;
import io.kestra.plugin.fs.local.models.File;
import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.NotNull;
import lombok.*;
import lombok.experimental.SuperBuilder;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.attribute.BasicFileAttributes;
import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.stream.IntStream;

import static io.kestra.core.models.triggers.StatefulTriggerService.*;
import io.kestra.core.models.annotations.PluginProperty;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
@Schema(
    title = "Trigger on new local files",
    description = """
        Polls a directory under configured `allowed-paths` (default every 60s) and fires when files are created or updated.
        Limits to `maxFiles` (default 25) and can MOVE or DELETE matched files; `moveDirectory` is required when MOVE is chosen.

        Each `allowed-paths` entry must be an absolute directory path (no blank, relative or `/` entry, no wildcards): everything below it is allowed, and an invalid entry makes the task fail.
        Never allow a directory that contains Kestra's configuration, internal storage or working directory (`/app` in the Docker image), nor a parent of one of them.

        Example (Kestra config):
        ```yaml
        plugins:
          configurations:
            - type: io.kestra.plugin.fs.local.Trigger
              values:
                allowed-paths:
                  - /data/files
        ```
        """
)
@Plugin(
    examples = {
        @Example(
            title = "Wait for one or more files in a given local file system's directory and process each of these files sequentially.",
            full = true,
            code = """
                id: local_trigger_flow
                namespace: company.team

                tasks:
                  - id: for_each_file
                    type: io.kestra.plugin.core.flow.ForEach
                    values: "{{ trigger.files }}"
                    tasks:
                      - id: log_file
                        type: io.kestra.plugin.core.log.Log
                        message: "{{ taskrun.value | jq('.path') }}"

                triggers:
                  - id: watch
                    type: io.kestra.plugin.fs.local.Trigger
                    from: "/home/dev/kestra"
                    interval: PT10S
                    action: MOVE
                    recursive: true
                    moveDirectory: "/home/dev/archive/"
                """
        )
    }
)
public class Trigger extends AbstractTrigger implements PollingTriggerInterface, TriggerOutput<Trigger.Output>, StatefulTriggerInterface {

    @Schema(title = "Interval between checks")
    @Builder.Default
    @PluginProperty(group = "execution")
    private final Duration interval = Duration.ofSeconds(60);

    @Schema(
        title = "Directory to watch"
    )
    @NotNull
    @PluginProperty(group = "main")
    private Property<String> from;

    @Schema(
        title = "Destination directory when action is MOVE",
        description = """
            When `recursive` is `true`, the relative path from the `from` directory is preserved under `moveDirectory`.
            """
    )
    @PluginProperty(group = "advanced")
    private Property<String> moveDirectory;

    @Schema(title = "Regex pattern to match file names")
    @PluginProperty(group = "advanced")
    private Property<String> regExp;

    @Schema(title = "Include files in subdirectories")
    @Builder.Default
    @PluginProperty(group = "advanced")
    private Property<Boolean> recursive = Property.ofValue(false);

    @Schema(
        title = "Action to take on matched files"
    )
    @Builder.Default
    private Property<Downloads.Action> action = Property.ofValue(Downloads.Action.NONE);

    @Builder.Default private final Property<On> on = Property.ofValue(On.CREATE_OR_UPDATE);

    private Property<String> stateKey;

    private Property<Duration> stateTtl;

    @Builder.Default
    @Schema(
        title = "Maximum files to process per poll"
    )
    @PluginProperty(group = "execution")
    private Property<Integer> maxFiles = Property.ofValue(25);

    @Override
    public Optional<Execution> evaluate(ConditionContext conditionContext, TriggerContext triggerContext) throws Exception {
        RunContext runContext = conditionContext.getRunContext();
        var logger = runContext.logger();
        var rOn = runContext.render(on).as(On.class).orElse(On.CREATE_OR_UPDATE);
        var rStateKey = runContext.render(stateKey).as(String.class).orElse(StatefulTriggerService.defaultKey(triggerContext.getNamespace(), triggerContext.getFlowId(), id));
        var rStateTtl = runContext.render(stateTtl).as(Duration.class);
        var rFrom = runContext.render(this.from).as(String.class).orElseThrow();

        io.kestra.plugin.fs.local.List listTask = io.kestra.plugin.fs.local.List.builder()
            .id(io.kestra.plugin.fs.local.List.class.getSimpleName())
            .type(io.kestra.plugin.fs.local.List.class.getName())
            .from(Property.ofValue(rFrom))
            .regExp(this.regExp)
            .recursive(this.recursive)
            .build();

        var files = listTask.findFiles(runContext);

        if (files.isEmpty()) {
            return Optional.empty();
        }

        var rAction = runContext.render(this.action).as(Downloads.Action.class).orElse(Downloads.Action.NONE);
        var shouldRemoveFiles = rAction == Downloads.Action.DELETE || rAction == Downloads.Action.MOVE;

        // MOVE and DELETE take the file out of the directory, so state is neither read nor written for them.
        var state = shouldRemoveFiles ? new HashMap<String, StatefulTriggerService.Entry>() : readState(runContext, rStateKey, rStateTtl);

        var pendingFiles = new ArrayList<PendingFile>();

        for (var fileItem : files) {
            BasicFileAttributes attrs;
            try {
                attrs = Files.readAttributes(fileItem.getLocalPath(), BasicFileAttributes.class);
            } catch (IOException e) {
                logger.warn("Could not read attributes for file {}: {}", fileItem.getLocalPath(), e.getMessage());
                continue;
            }

            var uri = Optional.ofNullable(fileItem.getUri()).map(Object::toString).orElseGet(() -> fileItem.getLocalPath().toUri().toString());
            var modifiedAt = attrs.lastModifiedTime().toInstant();
            var key = Optional.ofNullable(attrs.fileKey()).map(Object::toString).orElseGet(() -> fileItem.getLocalPath().toUri().toString());
            var version = "%d_%s".formatted(modifiedAt.toEpochMilli(), uri);

            var candidate = StatefulTriggerService.Entry.candidate(key, version, modifiedAt);

            if (shouldRemoveFiles) {
                pendingFiles.add(new PendingFile(fileItem, candidate, ChangeType.CREATE));
                continue;
            }

            var prev = state.get(key);
            if (!shouldFire(prev, version, rOn)) {
                computeAndUpdateState(state, candidate, rOn);
                continue;
            }

            var changeType = prev == null ? ChangeType.CREATE : ChangeType.UPDATE;
            pendingFiles.add(new PendingFile(fileItem, candidate, changeType));
        }

        var rMaxFiles = runContext.render(this.maxFiles).as(Integer.class).orElse(25);
        if (pendingFiles.size() > rMaxFiles) {
            logger.warn("Too many files to process ({}), limiting to {}", pendingFiles.size(), rMaxFiles);
        }
        var limitedPending = pendingFiles.subList(0, Math.min(pendingFiles.size(), rMaxFiles));

        if (limitedPending.isEmpty()) {
            if (!shouldRemoveFiles) {
                writeState(runContext, rStateKey, state, rStateTtl);
            }
            return Optional.empty();
        }

        java.util.List<TriggeredFile> toFire = new ArrayList<>();
        for (var pending : limitedPending) {
            var fileItem = pending.file();
            var downloadTask = Download.builder()
                .id(Download.class.getSimpleName())
                .type(Download.class.getName())
                .from(Property.ofValue(fileItem.getLocalPath().toString()))
                .build();

            var downloadOutput = downloadTask.run(runContext);
            var downloaded = fileItem.withUri(downloadOutput.getUri());

            computeAndUpdateState(state, pending.candidate(), rOn);

            toFire.add(TriggeredFile.builder()
                .file(downloaded)
                .changeType(pending.changeType())
                .build());
        }

        if (!shouldRemoveFiles) {
            writeState(runContext, rStateKey, state, rStateTtl);
        }

        if (rAction != Downloads.Action.NONE) {
            java.util.List<TriggeredFile> triggeredFiles = toFire;

            var sourceBaseDir = AbstractLocalTask.resolveLocalPath(rFrom, runContext);

            // performAction returns the files relocated to their new location, so the output does not report
            // a `localPath` that the action just made obsolete
            java.util.List<File> processed = Downloads.performAction(
                triggeredFiles.stream().map(TriggeredFile::getFile).toList(),
                rAction,
                this.moveDirectory,
                sourceBaseDir,
                runContext
            );

            toFire = IntStream.range(0, triggeredFiles.size())
                .mapToObj(i -> TriggeredFile.builder()
                    .file(processed.get(i))
                    .changeType(triggeredFiles.get(i).getChangeType())
                    .build())
                .toList();
        }

        return Optional.of(TriggerService.generateExecution(this, conditionContext, triggerContext, Output.builder().files(toFire).count(toFire.size()).build()));
    }

    private record PendingFile(File file, StatefulTriggerService.Entry candidate, ChangeType changeType) {}

    public enum ChangeType {
        CREATE,
        UPDATE
    }

    @Getter
    @AllArgsConstructor
    @Builder
    public static class TriggeredFile {
        @JsonUnwrapped
        private final File file;
        private final ChangeType changeType;
    }

    @Builder
    @Getter
    public static class Output implements io.kestra.core.models.tasks.Output {
        @Schema(title = "List of files that triggered the flow, each with its change type")
        private final java.util.List<TriggeredFile> files;

        @Schema(title = "Number of files that triggered the flow")
        private final Integer count;
    }

}
