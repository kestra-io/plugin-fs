package io.kestra.plugin.fs.local;

import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.RunnableTask;
import io.kestra.core.runners.RunContext;
import io.kestra.plugin.fs.local.models.File;
import io.kestra.plugin.fs.vfs.List.Sort;
import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.NotNull;
import lombok.*;
import lombok.experimental.SuperBuilder;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.Comparator;
import java.util.Objects;

import static io.kestra.core.utils.Rethrow.throwFunction;
import io.kestra.core.models.annotations.PluginProperty;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
@Schema(
    title = "List local files",
    description = """
        Lists files under a directory allowed by `allowed-paths`; optional regexp filter and recursion. Sorted with `sort` (default `NONE`) before limiting results to `maxFiles` (default 25).
        Local access requires `allowed-paths` in the plugin configuration.

        Each `allowed-paths` entry must be an absolute directory path (no blank, relative or `/` entry, no wildcards): everything below it is allowed, and an invalid entry makes the task fail.
        Never allow a directory that contains Kestra's configuration, internal storage or working directory (`/app` in the Docker image), nor a parent of one of them.

        Example (Kestra config):
        ```yaml
        plugins:
          configurations:
            - type: io.kestra.plugin.fs.local.List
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
                id: fs_local_list
                namespace: company.team

                tasks:
                  - id: list_files
                    type: io.kestra.plugin.fs.local.List
                    from: "/data/input"
                    regExp: ".*.csv"
                    recursive: true
                    sort: LAST_MODIFIED_DESC
                """
        )
    }
)
public class List extends AbstractLocalTask implements RunnableTask<List.Output> {

    @Schema(
        title = "Directory to scan"
    )
    @NotNull
    @PluginProperty(group = "main")
    private Property<String> from;

    @Schema(
        title = "Regular expression filter",
        description = "Only files matching this regex are listed."
    )
    @PluginProperty(group = "processing")
    private Property<String> regExp;

    @Schema(
        title = "Include subdirectories",
        description = "If true, list files recursively."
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

    // Reuses vfs.List.Sort (imported as a nested type, not the enclosing List class, which would conflict
    // with this file's own List type) rather than duplicating the enum.
    @Builder.Default
    @Schema(
        title = "Sort order applied to the list before `maxFiles` truncation",
        description = """
            `NONE` (default) preserves the order returned by the filesystem walk. `LAST_MODIFIED_ASC`/`LAST_MODIFIED_DESC` sort by last modified date, oldest/newest first. `NAME_ASC`/`NAME_DESC` sort alphabetically by file name."""
    )
    @PluginProperty(group = "processing")
    private Property<Sort> sort = Property.ofValue(Sort.NONE);

    java.util.List<File> findFiles(RunContext runContext) throws Exception {
        String resolvedDirectory = runContext.render(this.from).as(String.class).orElseThrow();

        Path directoryPath = resolveLocalPath(resolvedDirectory, runContext);

        if (!Files.exists(directoryPath)) {
            throw new IllegalArgumentException("Source path does not exist: " + directoryPath);
        }

        String fileRegex = this.regExp != null ? runContext.render(this.regExp).as(String.class).orElseThrow() : ".*";
        int maxDepth = runContext.render(recursive).as(Boolean.class).orElse(false) ? Integer.MAX_VALUE : 1;

        java.util.List<File> files;
        try (var stream = Files.find(directoryPath, maxDepth, (path, basicFileAttributes) -> basicFileAttributes.isRegularFile() && path.toString().matches(fileRegex))) {
            files = stream
                .map(throwFunction(path -> {
                    var attrs = Files.readAttributes(path, BasicFileAttributes.class);
                    return File.from(path, attrs);
                }))
                .filter(Objects::nonNull)
                .toList();
        }

        Sort rSort = runContext.render(this.sort).as(Sort.class).orElse(Sort.NONE);
        Comparator<File> comparator = io.kestra.plugin.fs.vfs.List.comparator(rSort, File::getModifiedDate, File::getName);
        if (comparator != null) {
            files = files.stream().sorted(comparator).toList();
        }

        return files;
    }

    @Override
    public Output run(RunContext runContext) throws Exception {
        java.util.List<File> files = findFiles(runContext);

        int rMaxFiles = runContext.render(this.maxFiles).as(Integer.class).orElse(25);
        if (files.size() > rMaxFiles) {
            runContext.logger().warn("Too many files to process ({}), limiting to {}", files.size(), rMaxFiles);
            files = files.subList(0, rMaxFiles);
        }

        return Output.builder()
            .files(files)
            .count(files.size())
            .build();
    }

    @Builder
    @Getter
    public static class Output implements io.kestra.core.models.tasks.Output {
        @Schema(
            title = "List of files found"
        )
        private java.util.List<File> files;

        @Schema(
            title = "Count of files found"
        )
        private Integer count;
    }
}
