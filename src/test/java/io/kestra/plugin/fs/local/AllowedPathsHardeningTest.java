package io.kestra.plugin.fs.local;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.Task;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.utils.IdUtils;
import io.kestra.core.utils.TestsUtils;
import jakarta.inject.Inject;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import reactor.core.publisher.Flux;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.is;
import static org.junit.jupiter.api.Assertions.assertThrows;

@KestraTest
class AllowedPathsHardeningTest {
    private static final String RELATIVE_ENTRY_TYPE = "io.kestra.plugin.fs.test.Relative";
    private static final Path OUTSIDE_FILE = Path.of(System.getProperty("user.dir")).toAbsolutePath().resolve("build.gradle");

    @Inject
    private RunContextFactory runContextFactory;

    @TempDir
    private Path tempDir;

    private Path sourceDir;
    private Path targetDir;

    @BeforeEach
    void setUp() throws IOException {
        sourceDir = Files.createDirectories(tempDir.resolve("source"));
        targetDir = tempDir.resolve("target");
        Files.writeString(sourceDir.resolve("regular.txt"), "regular");
    }

    private Copy copy(Path from, Path to) {
        return Copy.builder()
            .id(IdUtils.create())
            .type(Copy.class.getName())
            .from(Property.ofValue(from.toString()))
            .to(Property.ofValue(to.toString()))
            .build();
    }

    private Move move(Path from, Path to) {
        return Move.builder()
            .id(IdUtils.create())
            .type(Move.class.getName())
            .from(Property.ofValue(from.toString()))
            .to(Property.ofValue(to.toString()))
            .build();
    }

    @Test
    void invalidEntryIsRejectedByLocalTask() throws Exception {
        var task = Copy.builder()
            .id(IdUtils.create())
            .type(RELATIVE_ENTRY_TYPE)
            .from(Property.ofValue(sourceDir.resolve("regular.txt").toString()))
            .to(Property.ofValue(targetDir.resolve("regular.txt").toString()))
            .build();

        var exception = assertThrows(SecurityException.class,
            () -> task.run(TestsUtils.mockRunContext(runContextFactory, task, Map.of())));

        assertThat(exception.getMessage(), containsString("'relative/dir'"));
    }

    @Test
    void invalidEntryIsRejectedByRealtimeTrigger() throws Exception {
        var trigger = RealtimeTrigger.builder()
            .id(IdUtils.create())
            .type(RELATIVE_ENTRY_TYPE)
            .from(Property.ofValue(sourceDir.toString()))
            .build();
        var context = TestsUtils.mockTrigger(runContextFactory, trigger);

        var error = assertThrows(Throwable.class,
            () -> Flux.from(trigger.evaluate(context.getKey(), context.getValue())).blockFirst(Duration.ofSeconds(10)));

        var cause = error;
        while (cause != null && !(cause instanceof SecurityException)) {
            cause = cause.getCause();
        }
        assertThat(cause != null, is(true));
        assertThat(cause.getMessage(), containsString("'relative/dir'"));
    }

    @Test
    void copyDirectoryWithOutsideSymlinkFailsBeforeCopyingAnything() throws Exception {
        Files.createSymbolicLink(sourceDir.resolve("link.txt"), OUTSIDE_FILE);
        var task = copy(sourceDir, targetDir);

        var exception = assertThrows(SecurityException.class,
            () -> task.run(TestsUtils.mockRunContext(runContextFactory, task, Map.of())));

        assertThat(exception.getMessage(), containsString("link.txt"));
        assertThat(Files.exists(targetDir), is(false));
        assertThat(Files.exists(sourceDir.resolve("regular.txt")), is(true));
    }

    @Test
    void moveDirectoryWithOutsideSymlinkFailsBeforeMovingAnything() throws Exception {
        Files.createSymbolicLink(sourceDir.resolve("link.txt"), OUTSIDE_FILE);
        var task = move(sourceDir, targetDir);

        var exception = assertThrows(SecurityException.class,
            () -> task.run(TestsUtils.mockRunContext(runContextFactory, task, Map.of())));

        assertThat(exception.getMessage(), containsString("link.txt"));
        assertThat(Files.exists(targetDir), is(false));
        assertThat(Files.isSymbolicLink(sourceDir.resolve("link.txt")), is(true));
        assertThat(Files.readString(sourceDir.resolve("regular.txt")), is("regular"));
    }

    @Test
    void copyDirectoryWithInsideSymlinkBehavesAsBefore() throws Exception {
        Files.createSymbolicLink(sourceDir.resolve("link.txt"), sourceDir.resolve("regular.txt"));
        var task = copy(sourceDir, targetDir);

        task.run(TestsUtils.mockRunContext(runContextFactory, task, Map.of()));

        assertThat(Files.readString(targetDir.resolve("regular.txt")), is("regular"));
        assertThat(Files.readString(targetDir.resolve("link.txt")), is("regular"));
    }

    @Test
    void moveDirectoryWithInsideSymlinkBehavesAsBefore() throws Exception {
        Files.createSymbolicLink(sourceDir.resolve("link.txt"), sourceDir.resolve("regular.txt"));
        var task = move(sourceDir, targetDir);

        task.run(TestsUtils.mockRunContext(runContextFactory, task, Map.of()));

        assertThat(Files.readString(targetDir.resolve("regular.txt")), is("regular"));
        assertThat(Files.exists(sourceDir), is(false));
    }

    private Path outsideDir() throws IOException {
        var buildDir = Files.createDirectories(Path.of(System.getProperty("user.dir")).toAbsolutePath().resolve("build"));
        return Files.createTempDirectory(buildDir, "outside-");
    }

    private Path sourceWithNestedFile() throws IOException {
        Files.createDirectories(sourceDir.resolve("sub"));
        Files.writeString(sourceDir.resolve("sub").resolve("file.txt"), "new");
        return sourceDir;
    }

    @Test
    void copyDirectoryIntoDestinationHoldingOutsideLinkWritesNothing() throws Exception {
        var outside = outsideDir();
        Files.writeString(outside.resolve("file.txt"), "original");
        Files.createDirectories(targetDir);
        Files.createSymbolicLink(targetDir.resolve("sub"), outside);
        var task = Copy.builder()
            .id(IdUtils.create())
            .type(Copy.class.getName())
            .from(Property.ofValue(sourceWithNestedFile().toString()))
            .to(Property.ofValue(targetDir.toString()))
            .overwrite(Property.ofValue(true))
            .build();

        assertThrows(SecurityException.class,
            () -> task.run(TestsUtils.mockRunContext(runContextFactory, task, Map.of())));

        assertThat(Files.readString(outside.resolve("file.txt")), is("original"));
        assertThat(Files.exists(targetDir.resolve("regular.txt")), is(false));
    }

    @Test
    void moveDirectoryIntoDestinationHoldingOutsideLinkWritesNothing() throws Exception {
        var outside = outsideDir();
        Files.writeString(outside.resolve("file.txt"), "original");
        Files.createDirectories(targetDir);
        Files.createSymbolicLink(targetDir.resolve("sub"), outside);
        var task = Move.builder()
            .id(IdUtils.create())
            .type(Move.class.getName())
            .from(Property.ofValue(sourceWithNestedFile().toString()))
            .to(Property.ofValue(targetDir.toString()))
            .overwrite(Property.ofValue(true))
            .build();

        assertThrows(SecurityException.class,
            () -> task.run(TestsUtils.mockRunContext(runContextFactory, task, Map.of())));

        assertThat(Files.readString(outside.resolve("file.txt")), is("original"));
        assertThat(Files.readString(sourceDir.resolve("sub").resolve("file.txt")), is("new"));
        assertThat(Files.readString(sourceDir.resolve("regular.txt")), is("regular"));
        assertThat(Files.exists(targetDir.resolve("regular.txt")), is(false));
    }

    @Test
    void copyFileIntoDirectoryHoldingOutsideLinkLeavesOutsideFileUntouched() throws Exception {
        var outside = outsideDir();
        var outsideFile = Files.writeString(outside.resolve("regular.txt"), "original");
        Files.createDirectories(targetDir);
        Files.createSymbolicLink(targetDir.resolve("regular.txt"), outsideFile);
        var task = Copy.builder()
            .id(IdUtils.create())
            .type(Copy.class.getName())
            .from(Property.ofValue(sourceDir.resolve("regular.txt").toString()))
            .to(Property.ofValue(targetDir.toString()))
            .overwrite(Property.ofValue(true))
            .build();

        assertThrows(SecurityException.class,
            () -> task.run(TestsUtils.mockRunContext(runContextFactory, task, Map.of())));

        assertThat(Files.readString(outsideFile), is("original"));
    }

    @Test
    void moveFileIntoDirectoryHoldingOutsideLinkLeavesOutsideFileUntouched() throws Exception {
        var outside = outsideDir();
        var outsideFile = Files.writeString(outside.resolve("regular.txt"), "original");
        Files.createDirectories(targetDir);
        Files.createSymbolicLink(targetDir.resolve("regular.txt"), outsideFile);
        var task = Move.builder()
            .id(IdUtils.create())
            .type(Move.class.getName())
            .from(Property.ofValue(sourceDir.resolve("regular.txt").toString()))
            .to(Property.ofValue(targetDir.toString()))
            .overwrite(Property.ofValue(true))
            .build();

        assertThrows(SecurityException.class,
            () -> task.run(TestsUtils.mockRunContext(runContextFactory, task, Map.of())));

        assertThat(Files.readString(outsideFile), is("original"));
        assertThat(Files.readString(sourceDir.resolve("regular.txt")), is("regular"));
    }
}
