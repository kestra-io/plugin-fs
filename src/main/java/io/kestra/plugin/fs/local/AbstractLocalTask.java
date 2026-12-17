package io.kestra.plugin.fs.local;

import io.kestra.core.exceptions.IllegalVariableEvaluationException;
import io.kestra.core.models.tasks.Task;
import io.kestra.core.runners.RunContext;
import io.kestra.plugin.fs.utils.AllowedPathsValidator;
import lombok.*;
import lombok.experimental.SuperBuilder;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
public abstract class AbstractLocalTask extends Task {
    static final String ALLOWED_PATHS = AllowedPathsValidator.ALLOWED_PATHS;

    static final AllowedPathsValidator VALIDATOR = new AllowedPathsValidator(
        "the local filesystem",
        "Refer to the example in the plugin documentation."
    );

    protected static List<String> allowedPaths(RunContext runContext) {
        return VALIDATOR.allowedPaths(runContext);
    }

    protected static Path resolveLocalPath(String renderedPath, RunContext runContext) throws IllegalVariableEvaluationException {
        return VALIDATOR.resolve(renderedPath, runContext);
    }

    /**
     * Validates a path against the list of allowed paths.
     *
     * @param path The path to validate
     * @param runContext The run context
     */
    protected static void validatePath(Path path, RunContext runContext) {
        VALIDATOR.validatePath(path, runContext);
    }

    /**
     * Rejects a directory tree holding a symbolic link that resolves outside the allowed paths.
     */
    protected static void validateTree(Path root, RunContext runContext) throws IOException {
        VALIDATOR.validateTree(root, runContext);
    }
}
