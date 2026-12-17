package io.kestra.plugin.fs.nfs;
import com.fasterxml.jackson.annotation.JsonIgnore;

import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.RunnableTask;
import io.kestra.core.models.tasks.Task;
import io.kestra.core.runners.RunContext;
import io.kestra.plugin.fs.vfs.List.Sort;
import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.inject.Inject;
import jakarta.validation.constraints.NotNull;
import lombok.*;
import lombok.experimental.SuperBuilder;
import org.slf4j.Logger;

import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.BasicFileAttributes;
import java.time.Instant;
import java.util.Comparator;
import java.util.Optional;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static io.kestra.core.utils.Rethrow.throwFunction;
import io.kestra.core.models.annotations.PluginProperty;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
@Schema(
    title = "List files on an NFS mount",
    description = """
        Lists files under an NFS path with optional regex filtering and recursion. Sorted with `sort` (default `NONE`) before capping results at `maxFiles` (default 25). \
        The directory must be within `allowed-paths`. A symbolic link is followed (size and times of its target) only when its target is inside `allowed-paths`; \
        otherwise only the metadata of the link itself is reported.""" + NfsService.ALLOWED_PATHS_DOC
)
@Plugin(
    examples = {
        @Example(
            full = true,
            title = "List files in an NFS directory.",
            code = """
                id: nfs_list
                namespace: company.team
                # Requires the `allowed-paths` plugin configuration for this task type, see the task description.

                tasks:
                  - id: list_files
                    type: io.kestra.plugin.fs.nfs.List
                    from: /mnt/nfs/shared/documents
                    regExp: '.*\\.pdf$'
                    recursive: true
                    sort: NAME_ASC
            """
        )
    }

)
public class List extends Task implements RunnableTask<List.Output> {

    @Inject
    @Builder.Default
    @PluginProperty(group = "advanced")
    @JsonIgnore
    private NfsService nfsService = NfsService.getInstance();

    @Schema(title = "Directory path to list")
    @NotNull
    @PluginProperty(group = "main")
    private Property<String> from;

    @Schema(title = "Regular expression to filter files")
    @PluginProperty(group = "processing")
    private Property<String> regExp;

    @Schema(title = "List files recursively")
    @Builder.Default
    @PluginProperty(group = "advanced")
    private Property<Boolean> recursive = Property.ofValue(false);

    @Builder.Default
    @Schema(
        title = "The maximum number of files to retrieve at once"
    )
    @PluginProperty(group = "processing")
    private Property<Integer> maxFiles = Property.ofValue(25);

    // Reuses vfs.List.Sort (imported as a nested type, not the enclosing List class, which would conflict
    // with this file's own List type) rather than duplicating the enum.
    @Builder.Default
    @Schema(
        title = "Sort order applied to the list before `maxFiles` truncation",
        description = """
            `NONE` (default) preserves the order returned by the filesystem walk. `LAST_MODIFIED_ASC`/`LAST_MODIFIED_DESC` sort by last modified time, oldest/newest first. `NAME_ASC`/`NAME_DESC` sort alphabetically by file name."""
    )
    @PluginProperty(group = "processing")
    private Property<Sort> sort = Property.ofValue(Sort.NONE);

    @Override
    public Output run(RunContext runContext) throws Exception {
        Logger logger = runContext.logger();

        String rFrom = runContext.render(this.from).as(String.class).orElseThrow(() -> new IllegalArgumentException("'from' property is required"));
        Optional<String> rRegExp = runContext.render(this.regExp).as(String.class);
        boolean rRecursive = runContext.render(this.recursive).as(Boolean.class).orElse(false);

        Path fromPath = nfsService.toNfsPath(rFrom, runContext);

        logger.info("Listing files from '{}' (Recursive: {}, RegExp: '{}')", fromPath, rRecursive, rRegExp.orElse("None"));

        java.util.List<Path> allowedRoots = nfsService.allowedRoots(runContext);
        java.util.List<File> files;
        try (Stream<Path> stream = rRecursive ? Files.walk(fromPath) : Files.list(fromPath)) {
            Stream<Path> filteredStream = stream;

            if (rRecursive) {
                filteredStream = filteredStream.filter(path -> !path.equals(fromPath));
            }

            if (rRegExp.isPresent()) {
                String finalRegExp = rRegExp.get();
                filteredStream = filteredStream.filter(path -> path.toString().matches(finalRegExp));
            }

            files = filteredStream
                .map(throwFunction(path -> mapToFile(path, allowedRoots)))
                .toList();
        }

        logger.info("Found {} files matching the criteria.", files.size());

        Sort rSort = runContext.render(this.sort).as(Sort.class).orElse(Sort.NONE);
        Comparator<File> comparator = io.kestra.plugin.fs.vfs.List.comparator(rSort, File::getLastModifiedTime, File::getName);
        if (comparator != null) {
            files = files.stream().sorted(comparator).toList();
        }

        int rMaxFiles = runContext.render(this.maxFiles).as(Integer.class).orElse(25);
        if (files.size() > rMaxFiles) {
            logger.warn("Too many files to process ({}), limiting to {}", files.size(), rMaxFiles);
            files = files.subList(0, rMaxFiles);
        }

        return Output.builder().files(files).build();
    }

    File mapToFile(Path path, java.util.List<Path> allowedRoots) throws IOException {
        BasicFileAttributes attrs = nfsService.readAttributes(path, allowedRoots);
        return File.builder()
            .name(path.getFileName().toString())
            .localPath(path)
            .uri(path.toUri())
            .isDirectory(attrs.isDirectory())
            .isSymbolicLink(Files.isSymbolicLink(path))
            .isHidden(Files.isHidden(path))
            .creationTime(attrs.creationTime().toInstant())
            .lastAccessTime(attrs.lastAccessTime().toInstant())
            .lastModifiedTime(attrs.lastModifiedTime().toInstant())
            .size(attrs.size())
            .build();
    }

    @Builder
    @Getter
    public static class Output implements io.kestra.core.models.tasks.Output {
        @Schema(title = "The list of files found")
        private final java.util.List<File> files;
    }

    @SuperBuilder
    @Getter
    @EqualsAndHashCode
    @ToString
    @AllArgsConstructor
    public static class File {
        @Schema(title = "The name of the file")
        private final String name;

        @Schema(title = "The absolute URI of the file")
        private final URI uri;

        @Schema(title = "The java.nio.file.Path of the file")
        @ToString.Exclude
        private final Path localPath;

        @Schema(title = "Whether the file is a directory")
        private final boolean isDirectory;

        @Schema(title = "Whether the file is a symbolic link")
        private final boolean isSymbolicLink;

        @Schema(title = "Whether the file is hidden")
        private final boolean isHidden;

        @Schema(title = "The size of the file in bytes")
        private final long size;

        @Schema(title = "The creation time of the file")
        private final Instant creationTime;

        @Schema(title = "The last access time of the file")
        private final Instant lastAccessTime;

        @Schema(title = "The last modified time of the file")
        private final Instant lastModifiedTime;
    }
}
