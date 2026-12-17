package io.kestra.plugin.fs.nfs;
import com.fasterxml.jackson.annotation.JsonIgnore;

import com.fasterxml.jackson.annotation.JsonUnwrapped;
import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.conditions.ConditionContext;
import io.kestra.core.models.executions.Execution;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.triggers.*;
import io.kestra.core.runners.RunContext;
import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.inject.Inject;
import jakarta.validation.constraints.NotNull;
import lombok.*;
import lombok.experimental.SuperBuilder;
import org.slf4j.Logger;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.BasicFileAttributes;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Stream;

import static io.kestra.core.models.triggers.StatefulTriggerService.*;
import io.kestra.core.models.annotations.PluginProperty;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
@Schema(
    title = "Trigger on NFS file changes",
    description = """
        Polls an NFS directory (default every 60s) and fires when files match `on` (CREATE/UPDATE). Supports regex filtering, optional recursion, and limits to `maxFiles` (default 25). \
        The directory must be within `allowed-paths`; each evaluation fails when it is not. \
        A symbolic link is followed (state based on its target) only when its target is inside `allowed-paths`; otherwise the state is based on the link itself.
        """ + NfsService.ALLOWED_PATHS_DOC
)
@Plugin(
    examples = {
        @Example(
            full = true,
            title = "Trigger a flow when a new CSV file arrives in an NFS directory.",
            code = """
                id: nfs_listen
                namespace: company.team
                # Requires the `allowed-paths` plugin configuration for this task type, see the task description.

                tasks:
                  - id: log_files
                    type: io.kestra.plugin.core.log.Log
                    message: "Received {{ trigger.files | length }} files"

                triggers:
                  - id: watch_nfs
                    type: io.kestra.plugin.fs.nfs.Trigger
                    from: /mnt/nfs/input/data
                    interval: PT10S
                    regExp: '.*\\.csv$'
                    on: CREATE
                """
        )
    }
)
public class Trigger extends AbstractTrigger implements PollingTriggerInterface, TriggerOutput<Trigger.Output>, StatefulTriggerInterface {

    @Inject
    @Builder.Default
    @JsonIgnore
    private NfsService nfsService = NfsService.getInstance();
    
    @Schema(title = "Directory path to watch")
    @NotNull
    @PluginProperty(group = "main")
    private Property<String> from;

    @Schema(title = "Regular expression to filter files")
    @PluginProperty(group = "advanced")
    private Property<String> regExp;

    @Schema(title = "List files recursively")
    @Builder.Default
    @PluginProperty(group = "advanced")
    private Boolean recursive = false;

    @Schema(title = "Interval between checks")
    @Builder.Default
    @PluginProperty(group = "execution")
    private Duration interval = Duration.ofSeconds(60);

    @Schema(title = "Trigger condition (CREATE, UPDATE, CREATE_OR_UPDATE)")
    @Builder.Default
    @PluginProperty(group = "advanced")
    private Property<On> on = Property.ofValue(On.CREATE_OR_UPDATE);

    @Schema(title = "Unique key for storing the trigger state")
    @PluginProperty(group = "connection")
    private Property<String> stateKey;

    @Schema(title = "Time-to-live for the trigger state")
    @PluginProperty(group = "advanced")
    private Property<Duration> stateTtl;

    @Builder.Default
    @Schema(
        title = "The maximum number of files to retrieve at once"
    )
    @PluginProperty(group = "execution")
    private Property<Integer> maxFiles = Property.ofValue(25);

    private static class PendingFile {
        private final Path path;
        private final Entry candidate;
        private final ChangeType changeType;

        private PendingFile(Path path, Entry candidate, ChangeType changeType) {
            this.path = path;
            this.candidate = candidate;
            this.changeType = changeType;
        }
    }

    @Override
    public Duration getInterval() {
        return this.interval;
    }

    @Override
    public Optional<Execution> evaluate(ConditionContext conditionContext, TriggerContext triggerContext) throws Exception {
        RunContext runContext = conditionContext.getRunContext();
        Logger logger = runContext.logger();

        String rFrom = runContext.render(this.from).as(String.class).orElseThrow(() -> new IllegalArgumentException("`from` cannot be null or empty"));
        var fromPath = nfsService.toNfsPath(rFrom, runContext);
        String rRegExp = runContext.render(this.regExp).as(String.class).orElse(null);
        On rOn = runContext.render(on).as(On.class).orElse(On.CREATE_OR_UPDATE);
        String rStateKey = runContext.render(stateKey).as(String.class)
            .orElse(StatefulTriggerService.defaultKey(triggerContext.getNamespace(), triggerContext.getFlowId(), id));
        Optional<Duration> rStateTtl = runContext.render(stateTtl).as(Duration.class);

        var allowedRoots = nfsService.allowedRoots(runContext);
        Map<String, StatefulTriggerService.Entry> state = readState(runContext, rStateKey, rStateTtl);
        List<PendingFile> pendingFiles = new ArrayList<>();

        logger.debug("Evaluating trigger for path: {}", fromPath);

        try (Stream<Path> stream = this.recursive ? Files.walk(fromPath) : Files.list(fromPath)) {
            List<Path> paths = stream
                .filter(path -> rRegExp == null || path.toString().matches(rRegExp))
                .toList();

            for (Path path : paths) {
                try {
                    var attrs = nfsService.readAttributes(path, allowedRoots);
                    // decided from the attributes so the type of a link target outside the allowed roots is not revealed
                    if (attrs.isDirectory()) {
                        continue;
                    }
                    var modifiedAt = attrs.lastModifiedTime().toInstant();
                    var key = nfsService.toUri(path).toString();
                    var version = String.format("%d_%d", modifiedAt.toEpochMilli(), attrs.size());
                    var candidate = StatefulTriggerService.Entry.candidate(key, version, modifiedAt);
                    var prev = state.get(key);

                    if (!shouldFire(prev, version, rOn)) {
                        computeAndUpdateState(state, candidate, rOn);
                        continue;
                    }

                    var changeType = prev == null ? ChangeType.CREATE : ChangeType.UPDATE;
                    pendingFiles.add(new PendingFile(path, candidate, changeType));
                } catch (IOException e) {
                    logger.warn("Error processing path {}: {}", path, e.getMessage(), e);
                }
            }
        } catch (IOException e) {
            logger.error("Error walking/listing path {}: {}", fromPath, e.getMessage(), e);
            return Optional.empty();
        }

        int rMaxFiles = runContext.render(this.maxFiles).as(Integer.class).orElse(25);
        if (pendingFiles.size() > rMaxFiles) {
            logger.warn("Too many files to process ({}), limiting to {}", pendingFiles.size(), rMaxFiles);
            pendingFiles = pendingFiles.subList(0, Math.min(rMaxFiles, pendingFiles.size()));
        }

        List<TriggeredFile> toFire = new ArrayList<>();

        for (PendingFile pending : pendingFiles) {
            try {
                io.kestra.plugin.fs.nfs.List.File fileModel = mapToFile(pending.path, allowedRoots);
                computeAndUpdateState(state, pending.candidate, rOn);
                toFire.add(TriggeredFile.builder()
                    .file(fileModel)
                    .changeType(pending.changeType)
                    .build());
                logger.info("File {} detected with change type: {}", pending.path, pending.changeType);
            } catch (IOException e) {
                logger.warn("Error processing path {}: {}", pending.path, e.getMessage(), e);
            }
        }

        writeState(runContext, rStateKey, state, rStateTtl);

        if (toFire.isEmpty()) {
            logger.debug("No new or updated files found.");
            return Optional.empty();
        }

        logger.info("Triggering execution for {} files.", toFire.size());
        Execution execution = TriggerService.generateExecution(this, conditionContext, triggerContext, Output.builder().files(toFire).build());
        return Optional.of(execution);
    }

     private io.kestra.plugin.fs.nfs.List.File mapToFile(Path path, List<Path> allowedRoots) throws IOException {
        var attrs = nfsService.readAttributes(path, allowedRoots);

        return io.kestra.plugin.fs.nfs.List.File.builder()
            .name(path.getFileName().toString())
            .uri(nfsService.toUri(path))
            .isDirectory(attrs.isDirectory())
            .isSymbolicLink(Files.isSymbolicLink(path))
            .isHidden(Files.isHidden(path))
            .creationTime(attrs.creationTime().toInstant())
            .lastAccessTime(attrs.lastAccessTime().toInstant())
            .lastModifiedTime(attrs.lastModifiedTime().toInstant())
            .size(attrs.size())
            .build();
    }

    public enum ChangeType {
        CREATE,
        UPDATE
    }

    @Getter
    @AllArgsConstructor
    @Builder
    public static class TriggeredFile {
    @JsonUnwrapped
        private final io.kestra.plugin.fs.nfs.List.File file;
        private final ChangeType changeType;
    }

    @Builder
    @Getter
    public static class Output implements io.kestra.core.models.tasks.Output {
        @Schema(title = "List of files that triggered the flow, each with its change type")
        private final List<TriggeredFile> files;
    }
}
