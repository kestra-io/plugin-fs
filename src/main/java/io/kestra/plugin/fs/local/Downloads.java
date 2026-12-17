package io.kestra.plugin.fs.local;

import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.*;
import io.kestra.core.runners.RunContext;
import io.kestra.core.utils.FileUtils;
import io.kestra.plugin.fs.local.models.File;
import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.NotNull;
import lombok.*;
import lombok.experimental.SuperBuilder;

import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.AbstractMap;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static io.kestra.core.utils.Rethrow.throwFunction;
import io.kestra.core.models.annotations.PluginProperty;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
@Schema(
    title = "Download multiple local files",
    description = """
        Lists files within `allowed-paths`, downloads up to `maxFiles` (default 25) to Kestra storage, then optionally MOVE or DELETE them.
        Local access requires configured `allowed-paths`; `moveDirectory` is required when action is MOVE.

        Each `allowed-paths` entry must be an absolute directory path (no blank, relative or `/` entry, no wildcards): everything below it is allowed, and an invalid entry makes the task fail.
        Never allow a directory that contains Kestra's configuration, internal storage or working directory (`/app` in the Docker image), nor a parent of one of them.

        Example (Kestra config):
        ```yaml
        plugins:
          configurations:
            - type: io.kestra.plugin.fs.local.Downloads
              values:
                allowed-paths:
                  - /data/files
        ```
        """
)
@Plugin(
    examples = {
        @Example(
            full = true,
            code = """
                id: fs_local_downloads
                namespace: company.team

                tasks:
                  - id: downloads
                    type: io.kestra.plugin.fs.local.Downloads
                    from: "/data/files/"
                    regExp: ".*.csv"
                    recursive: true
                    action: NONE
                """
        ),
        @Example(
            full = true,
            code = """
                id: fs_local_downloads_move
                namespace: company.team

                tasks:
                  - id: downloads_move
                    type: io.kestra.plugin.fs.local.Downloads
                    from: /data/files/
                    regExp: ".*.csv"
                    recursive: true
                    action: MOVE
                    moveDirectory: "/data/archive"
                """
        )
    }
)
public class Downloads extends AbstractLocalTask implements RunnableTask<Downloads.Output> {

    @Schema(
        title = "Directory to list"
    )
    @NotNull
    @PluginProperty(group = "main")
    private Property<String> from;

    @Schema(
        title = "Action on downloaded files"
    )
    @Builder.Default
    private Property<Downloads.Action> action = Property.ofValue(Downloads.Action.NONE);

    @Schema(
        title = "Destination directory when action is MOVE",
        description = """
            When `recursive` is `true`, the relative path from the `from` directory is preserved under `moveDirectory`.
            """
    )
    @PluginProperty(group = "destination")
    private Property<String> moveDirectory;

    @Schema(
        title = "Regexp filter on full path"
    )
    @PluginProperty(group = "processing")
    private Property<String> regExp;

    @Schema(
        title = "List files recursively"
    )
    @Builder.Default
    @PluginProperty(group = "advanced")
    private Property<Boolean> recursive = Property.ofValue(false);

    @Builder.Default
    @Schema(
        title = "Maximum files to retrieve"
    )
    @PluginProperty(group = "processing")
    private Property<Integer> maxFiles = Property.ofValue(25);

    /**
     * Applies the action on the given files and returns them, in the same order, updated to reflect their new
     * location: on MOVE, {@code localPath}, {@code name} and {@code parent} point to the destination so that
     * downstream tasks are not handed a path that no longer exists.
     */
    static List<File> performAction(
        List<File> files,
        Action action,
        Property<String> moveDirectory,
        Path sourceBaseDir,
        RunContext runContext) throws Exception {
        if (action == Action.DELETE) {
            for (File file : files) {
                if (!file.isDirectory()) {
                    Delete delete = Delete.builder()
                        .id(Delete.class.getSimpleName())
                        .type(Delete.class.getName())
                        .from(Property.ofValue(file.getLocalPath().toString()))
                        .build();
                    delete.run(runContext);
                }
            }
        } else if (action == Action.MOVE) {
            if (moveDirectory == null) {
                throw new IllegalArgumentException("moveDirectory must be specified when action is MOVE");
            }

            String rMoveDirectory = runContext.render(moveDirectory).as(String.class).orElseThrow();

            if (!rMoveDirectory.endsWith("/")) {
                rMoveDirectory = rMoveDirectory + "/";
            }

            List<File> movedFiles = new ArrayList<>(files.size());

            for (File file : files) {
                if (file.isDirectory()) {
                    movedFiles.add(file);
                    continue;
                }

                var fileLocalPath = file.getLocalPath();
                var relativeSubPath = sourceBaseDir != null && Files.isDirectory(sourceBaseDir)
                    ? sourceBaseDir.relativize(fileLocalPath)
                    : fileLocalPath.getFileName();
                var destPath = Path.of(rMoveDirectory).resolve(relativeSubPath).normalize();
                var destinationPath = destPath.toString();

                Move move = Move.builder()
                    .id(Move.class.getSimpleName())
                    .type(Move.class.getName())
                    .from(Property.ofValue(file.getLocalPath().toString()))
                    .to(Property.ofValue(destinationPath))
                    .overwrite(Property.ofValue(true))
                    .build();
                move.run(runContext);

                movedFiles.add(file.withLocalPath(Path.of(destinationPath)));
            }

            return movedFiles;
        }

        return files;
    }

    @Override
    public Output run(RunContext runContext) throws Exception {
        String renderedFrom = runContext.render(this.from).as(String.class).orElseThrow();

        io.kestra.plugin.fs.local.List listTask = io.kestra.plugin.fs.local.List.builder()
            .id(io.kestra.plugin.fs.local.List.class.getSimpleName())
            .type(io.kestra.plugin.fs.local.List.class.getName())
            .from(Property.ofValue(renderedFrom))
            .regExp(this.regExp)
            .recursive(this.recursive)
            .maxFiles(this.maxFiles)
            .build();

        io.kestra.plugin.fs.local.List.Output listOutput = listTask.run(runContext);

        List<File> listedFiles = listOutput.getFiles();
        int rMaxFiles = runContext.render(this.maxFiles).as(Integer.class).orElse(25);
        if (listedFiles.size() > rMaxFiles) {
            runContext.logger().warn("Too many files to process ({}), limiting to {}", listedFiles.size(), rMaxFiles);
            listedFiles = listedFiles.subList(0, rMaxFiles);
        }

        List<File> downloadedFiles = listedFiles
            .stream()
            .map(throwFunction(fileItem -> {
                if (fileItem.isDirectory()) {
                    return fileItem;
                }

                Download downloadTask = Download.builder()
                    .id(Download.class.getSimpleName())
                    .type(Download.class.getName())
                    .from(Property.ofValue(fileItem.getLocalPath().toString()))
                    .build();

                Download.Output downloadOutput = downloadTask.run(runContext);

                return fileItem.withUri(downloadOutput.getUri());
            }))
            .toList();

        Action selectedAction = this.action != null ?
            runContext.render(this.action).as(Action.class).orElse(Action.NONE) :
            Action.NONE;

        var sourceBaseDir = resolveLocalPath(renderedFrom, runContext);

        List<File> resultFiles = selectedAction != Action.NONE ?
            performAction(downloadedFiles, selectedAction, this.moveDirectory, sourceBaseDir, runContext) :
            downloadedFiles;

        Map<String, URI> outputFiles = resultFiles.stream()
            .filter(file -> !file.isDirectory() && file.getUri() != null)
            .map(file -> new AbstractMap.SimpleEntry<>(file.getLocalPath().toString(), file.getUri()))
            .collect(Collectors.toMap(AbstractMap.SimpleEntry::getKey, AbstractMap.SimpleEntry::getValue, (existing, replacement) -> replacement));

        return Output.builder()
            .files(resultFiles)
            .outputFiles(outputFiles)
            .build();
    }

    public enum Action {
        MOVE,
        DELETE,
        NONE
    }

    @Builder
    @Getter
    public static class Output implements io.kestra.core.models.tasks.Output {
        @Schema(
            title = "Metadata of downloaded files"
        )
        private final List<File> files;

        @Schema(
            title = "The downloaded files formatted as a map of from/to URIs"
        )
        private final Map<String, URI> outputFiles;
    }
}
