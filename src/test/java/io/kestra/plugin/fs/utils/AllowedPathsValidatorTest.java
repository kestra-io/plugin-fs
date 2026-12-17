package io.kestra.plugin.fs.utils;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContext;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.utils.IdUtils;
import io.kestra.core.utils.TestsUtils;
import io.kestra.plugin.fs.nfs.CheckMount;
import jakarta.inject.Inject;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.is;
import static org.junit.jupiter.api.Assertions.assertThrows;

@KestraTest
class AllowedPathsValidatorTest {
    private static final AllowedPathsValidator VALIDATOR = new AllowedPathsValidator("test paths", "Configure it.");
    private static final String TYPE_PREFIX = "io.kestra.plugin.fs.test.";

    @Inject
    private RunContextFactory runContextFactory;

    private RunContext runContextFor(String configurationType) throws Exception {
        var task = CheckMount.builder()
            .id(IdUtils.create())
            .type(TYPE_PREFIX + configurationType)
            .path(Property.ofValue("/tmp"))
            .build();

        return TestsUtils.mockRunContext(runContextFactory, task, Map.of());
    }

    @ParameterizedTest
    @CsvSource({
        "Blank, ''",
        "Dot, .",
        "Relative, relative/dir",
        "Root, /",
        "Glob, /mnt/nfs/*"
    })
    void invalidEntryIsRejected(String configurationType, String expectedEntry) throws Exception {
        var runContext = runContextFor(configurationType);

        var exception = assertThrows(SecurityException.class, () -> VALIDATOR.allowedRoots(runContext));

        assertThat(exception.getMessage(), containsString("Invalid 'allowed-paths' entry '" + expectedEntry + "'"));
    }

    @Test
    void trailingSlashEqualsEntryWithoutIt() throws Exception {
        var runContext = runContextFor("TrailingSlash");

        assertThat(VALIDATOR.allowedRoots(runContext), is(List.of(Path.of("/mnt/nfs"))));
    }

    @Test
    void unsetConfigurationFailsClosed() throws Exception {
        var runContext = runContextFor("Unset");

        var exception = assertThrows(SecurityException.class, () -> VALIDATOR.allowedRoots(runContext));

        assertThat(exception.getMessage(), containsString("'allowed-paths' configuration is required"));
        assertThat(exception.getMessage(), containsString("Configure it."));
    }

    @Test
    void emptyListFailsClosed() throws Exception {
        var runContext = runContextFor("EmptyList");

        assertThrows(SecurityException.class, () -> VALIDATOR.allowedRoots(runContext));
    }
}
