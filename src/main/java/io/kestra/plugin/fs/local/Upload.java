package io.kestra.plugin.fs.local;

import io.kestra.core.exceptions.KestraRuntimeException;
import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.RunnableTask;
import io.kestra.core.runners.RunContext;
import io.kestra.core.utils.FileUtils;
import io.swagger.v3.oas.annotations.media.Schema;
import lombok.*;
import lombok.experimental.SuperBuilder;

import jakarta.validation.constraints.NotNull;
import org.apache.commons.io.FilenameUtils;

import java.net.URI;
import java.nio.file.*;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
@Schema(
    title = "Upload file to the local filesystem",
    description = """
        Writes a file from Kestra internal storage to a local path under configured `allowed-paths`; access outside is denied.
        Source must be a `kestra://` URI. Overwrite defaults to true; the destination path defaults to the source filename inside the first configured `allowed-paths` entry.

        Each `allowed-paths` entry must be an absolute directory path (no blank, relative or `/` entry, no wildcards): everything below it is allowed, and an invalid entry makes the task fail.
        Never allow a directory that contains Kestra's configuration, internal storage or working directory (`/app` in the Docker image), nor a parent of one of them.

        Example (Kestra config):
        ```yaml
        plugins:
          configurations:
            - type: io.kestra.plugin.fs.local.Upload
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
                id: fs_local_upload
                namespace: company.team

                inputs:
                  - id: file
                    type: FILE

                tasks:
                  - id: upload
                    type: io.kestra.plugin.fs.local.Upload
                    from: "{{ inputs.file }}"
                    to: "/data/uploads/file.txt"
                    overwrite: true
                    workerGroup: "etl-worker"
                """
        )
    }
)
public class Upload extends AbstractLocalTask implements RunnableTask<Upload.Output> {

    @Schema(
        title = "Source file URI",
        description = "Kestra internal storage URI of the file to upload"
    )
    @NotNull
    @PluginProperty(internalStorageURI = true, group = "main")
    private Property<String> from;

    @Schema(
        title = "Destination path",
        description = "Optional local path; when omitted, defaults to the source filename inside the first configured `allowed-paths` entry"
    )
    @PluginProperty(group = "destination")
    private Property<String> to;

    @Schema(
        title = "Overwrite existing files",
        description = "If false, the task fails when the target file already exists"
    )
    @Builder.Default
    @PluginProperty(group = "destination")
    private Property<Boolean> overwrite = Property.ofValue(true);

    @Override
    public Output run(RunContext runContext) throws Exception {

        var renderedFrom = runContext.render(this.from).as(String.class).orElseThrow();
        if (!renderedFrom.startsWith("kestra://")) {
            throw new IllegalArgumentException("'from' must be a Kestra's internal storage URI");
        }

        var sourceFileName = FileUtils.getFileName(URI.create(renderedFrom));

        var renderedTo = runContext.render(this.to).as(String.class)
            .orElseGet(() -> Paths.get(allowedPaths(runContext).getFirst()).resolve(sourceFileName).toString());

        Path destinationPath = resolveLocalPath(renderedTo, runContext);

        if (Files.exists(destinationPath) && Files.isDirectory(destinationPath)) {
            destinationPath = destinationPath.resolve(sourceFileName);
        }

        if (Files.exists(destinationPath) && !runContext.render(overwrite).as(Boolean.class).orElse(false)) {
            throw new KestraRuntimeException(String.format(
                """
                Target file already exists: %s.
                Set 'overwrite: true' to replace the existing file.
                """,
                destinationPath
            ));
        }

        Files.createDirectories(destinationPath.getParent()!=null ? destinationPath.getParent() : destinationPath);

        CopyOption[] options = runContext.render(overwrite).as(Boolean.class).orElse(true)
            ? new CopyOption[] { StandardCopyOption.REPLACE_EXISTING }
            : new CopyOption[] {};

        try (var sourceFile = runContext.storage().getFile(URI.create(renderedFrom))) {
            runContext.logger().info("Copying {} to {}", URI.create(renderedFrom), destinationPath);
            Files.copy(sourceFile, destinationPath, options);
        }

        return Output.builder()
            .uri(destinationPath.toUri())
            .size(Files.size(destinationPath))
            .build();
    }

    @Builder
    @Getter
    public static class Output implements io.kestra.core.models.tasks.Output {
        @Schema(
            title = "URI of the uploaded file"
        )
        private URI uri;

        @Schema(
            title = "Size of the uploaded file in bytes"
        )
        private Long size;
    }
}
