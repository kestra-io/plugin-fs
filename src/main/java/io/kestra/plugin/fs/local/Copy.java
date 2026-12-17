package io.kestra.plugin.fs.local;

import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.RunnableTask;
import io.kestra.core.models.tasks.VoidOutput;
import io.kestra.core.runners.RunContext;
import io.swagger.v3.oas.annotations.media.Schema;
import lombok.*;
import lombok.experimental.SuperBuilder;

import jakarta.validation.constraints.NotNull;

import java.io.IOException;
import java.nio.file.*;
import java.util.stream.Stream;

import static io.kestra.core.utils.Rethrow.throwFunction;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
@Schema(
    title = "Copy files on the local filesystem",
    description = """
        Copies files or directories within allowed local paths. Local access requires configuring `allowed-paths` in the plugin configuration; operations outside are blocked.
        Set `overwrite: true` to replace existing targets.

        Each `allowed-paths` entry must be an absolute directory path (no blank, relative or `/` entry, no wildcards): everything below it is allowed, and an invalid entry makes the task fail.
        Never allow a directory that contains Kestra's configuration, internal storage or working directory (`/app` in the Docker image), nor a parent of one of them.
        A directory that contains a symbolic link pointing outside the allowed paths is rejected before anything is copied.

        Example (Kestra config):
        ```yaml
        plugins:
          configurations:
            - type: io.kestra.plugin.fs.local.Copy
              values:
                allowed-paths:
                  - /data/files
        ```
        """
)
@Plugin(
    examples = {
        @Example(
            title = "Copy a file within the local filesystem",
            full = true,
            code = """
                id: copy_file
                namespace: company.team

                tasks:
                  - id: copy
                    type: io.kestra.plugin.fs.local.Copy
                    from: "input/data.csv"
                    to: "backup/data.csv"
                    overwrite: true
                """
        )
    }
)
public class Copy extends AbstractLocalTask implements RunnableTask<VoidOutput> {

    @Schema(
        title = "Source file or directory path"
    )
    @NotNull
    @PluginProperty(group = "main")
    private Property<String> from;

    @Schema(
        title = "Destination path on the local file system"
    )
    @NotNull
    @PluginProperty(group = "main")
    private Property<String> to;

    @Schema(
        title = "Overwrite existing files",
        description = "If false, the task fails when the destination already exists."
    )
    @Builder.Default
    @PluginProperty(group = "destination")
    protected Property<Boolean> overwrite = Property.ofValue(false);

    @Override
    public VoidOutput run(RunContext runContext) throws Exception {
        String renderedFrom = runContext.render(this.from).as(String.class).orElseThrow();
        String renderedTo = runContext.render(this.to).as(String.class).orElseThrow();
        boolean shouldOverwrite = runContext.render(overwrite).as(Boolean.class).orElse(false);

        Path sourcePath = resolveLocalPath(renderedFrom, runContext);
        Path targetPath = resolveLocalPath(renderedTo, runContext);

        if (!Files.exists(sourcePath)) {
            throw new IllegalArgumentException("Source path does not exist: " + sourcePath);
        }

        if (Files.isDirectory(sourcePath)) {
            copyDirectory(sourcePath, targetPath, shouldOverwrite, runContext);
        } else {
            copyFile(sourcePath, targetPath, shouldOverwrite, runContext);
        }

        return null;
    }

    private void copyFile(Path source, Path target, boolean overwrite, RunContext runContext) throws IOException {
        if (!Files.isRegularFile(source) || !Files.isReadable(source)) {
            throw new IllegalArgumentException("Source file is not a regular or readable file: " + source);
        }

        if (Files.isDirectory(target)) {
            target = target.resolve(source.getFileName());
            validatePath(target, runContext);
        }

        if (Files.exists(target) && !overwrite) {
            throw new IllegalArgumentException("Target file already exists: " + target + " . Set 'overwrite: true' to replace the existing file." );
        }

        Files.createDirectories(target.getParent());

        Files.copy(source, target, StandardCopyOption.REPLACE_EXISTING);
        runContext.logger().info("Copied file from '{}' to '{}'", source, target);
    }

    private void copyDirectory(Path sourceDir, Path targetDir, boolean overwrite, RunContext runContext) throws IOException {
        if (sourceDir.equals(targetDir) || targetDir.startsWith(sourceDir)) {
            throw new IllegalArgumentException("Cannot copy a directory into itself or its subdirectory");
        }

        var allowedRoots = allowedRoots(runContext);
        validateTree(sourceDir, allowedRoots);
        validateTargets(sourceDir, targetDir, allowedRoots);

        if (!Files.exists(targetDir)) {
            Files.createDirectories(targetDir);
        } else if (!Files.isDirectory(targetDir)) {
            throw new IllegalArgumentException("Cannot copy a directory to a file: " + targetDir);
        }

        try (Stream<Path> paths = Files.walk(sourceDir)) {
            paths.forEach(source -> {
                try {
                    Path relativePath = sourceDir.relativize(source);
                    Path target = targetDir.resolve(relativePath);

                    if (Files.isDirectory(source)) {
                        if (!Files.exists(target)) {
                            Files.createDirectories(target);
                        }
                    } else {
                        if (Files.exists(target) && !overwrite) {
                            runContext.logger().warn("Target file already exists. Skipping existing file: {}", target);
                        } else {
                            if (!Files.isRegularFile(source) || !Files.isReadable(source)) {
                                runContext.logger().info("Skipping non-regular or unreadable file: {}", source);
                                return;
                            }

                            if (!Files.exists(target.getParent())) {
                                Files.createDirectories(target.getParent());
                            }
                            Files.copy(source, target, StandardCopyOption.REPLACE_EXISTING);
                            runContext.logger().info("Copied '{}' to '{}'", source, target);
                        }
                    }
                } catch (IOException e) {
                    throw new RuntimeException("Error copying " + source + ": " + e.getMessage(), e);
                }
            });
        }
        runContext.logger().info("Copied directory from '{}' to '{}'", sourceDir, targetDir);
    }
}
