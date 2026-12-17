package io.kestra.plugin.fs.nfs;
import com.fasterxml.jackson.annotation.JsonIgnore;

import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Plugin;
 
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.RunnableTask;
import io.kestra.core.models.tasks.Task;
import io.kestra.core.runners.RunContext;
import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.inject.Inject;
import jakarta.validation.constraints.NotNull;
import lombok.*;
import lombok.experimental.SuperBuilder;
import org.slf4j.Logger;

import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import io.kestra.core.models.annotations.PluginProperty;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
@Schema(
    title = "Move or rename a file on NFS",
    description = """
        Moves or renames a file on an NFS mount. Parent directories are created as needed and existing targets are overwritten. \
        Both `from` and `to` must be within `allowed-paths`; nothing is created when `to` is rejected.
        """ + NfsService.ALLOWED_PATHS_DOC
)
@Plugin(
    examples = {
        @Example(
            full = true,
            title = "Move a file from one location to another on an NFS mount.",
            code = """
                id: nfs_move
                namespace: company.team
                # Requires the `allowed-paths` plugin configuration for this task type, see the task description.

                tasks:
                  - id: move_file
                    type: io.kestra.plugin.fs.nfs.Move
                    from: /mnt/nfs/shared/in/file.txt
                    to: /mnt/nfs/shared/archive/file.txt
            """
        )
    }
    
)
public class Move extends Task implements RunnableTask<Move.Output> {
 
    @Inject
    @Builder.Default
    @PluginProperty(group = "advanced")
    @JsonIgnore
    private NfsService nfsService = NfsService.getInstance();
    
    @Schema(title = "Source file path")
    @NotNull
    @PluginProperty(group = "main")
    private Property<String> from;

    @Schema(title = "Destination path")
    @NotNull
    @PluginProperty(group = "main")
    private Property<String> to;

    @Override
    public Output run(RunContext runContext) throws Exception {

        Logger logger = runContext.logger();

        String rFrom = runContext.render(this.from).as(String.class).orElseThrow(() -> new IllegalArgumentException("`from` cannot be null or empty"));
        String rTo = runContext.render(this.to).as(String.class).orElseThrow(() -> new IllegalArgumentException("`to` cannot be null or empty"));

        var fromPath = nfsService.toNfsPath(rFrom, runContext);
        var toPath = nfsService.toNfsPath(rTo, runContext);

        logger.info("Moving from {} to {}", fromPath, toPath);

        Path toParent = toPath.getParent();
        if (toParent != null && !Files.exists(toParent)) {
            Files.createDirectories(toParent);
            logger.debug("Created parent directory: {}", toParent);
        }

        Path newPath = Files.move(fromPath, toPath, StandardCopyOption.REPLACE_EXISTING);

        return Output.builder()
            .from(fromPath.toUri())
            .to(newPath.toUri())
            .build();
    }

    @Builder
    @Getter
    public static class Output implements io.kestra.core.models.tasks.Output {
        @Schema(title = "The URI of the original file")
        private final URI from;

        @Schema(title = "The URI of the new moved file")
        private final URI to;
    }
}
