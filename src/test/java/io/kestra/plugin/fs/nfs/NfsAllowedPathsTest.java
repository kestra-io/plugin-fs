package io.kestra.plugin.fs.nfs;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.Task;
import io.kestra.core.models.triggers.StatefulTriggerInterface;
import io.kestra.core.runners.RunContext;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.utils.IdUtils;
import io.kestra.core.utils.TestsUtils;
import jakarta.inject.Inject;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.util.Comparator;
import java.util.Map;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.*;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * The default test configuration allows the system temporary directory, so every path outside of it
 * (the project directory) is denied. The {@code Narrow} type only allows {@code <tmpdir>/fs-allowed-paths-test/nfs}.
 */
@KestraTest
class NfsAllowedPathsTest {
    private static final String NARROW_TYPE = "io.kestra.plugin.fs.test.Narrow";
    private static final String UNSET_TYPE = "io.kestra.plugin.fs.test.Unset";

    private static final Path PROJECT_DIR = Path.of(System.getProperty("user.dir")).toAbsolutePath();
    private static final Path OUTSIDE_FILE = PROJECT_DIR.resolve("build.gradle");
    private static final Path OUTSIDE_DIR = PROJECT_DIR.resolve("build").resolve("fs-nfs-denied");
    private static final Path NARROW_BASE = Path.of(System.getProperty("java.io.tmpdir")).resolve("fs-allowed-paths-test");

    @Inject
    private RunContextFactory runContextFactory;

    @TempDir
    private Path tempDir;

    private Path source;

    @BeforeEach
    void setUp() throws IOException {
        source = tempDir.resolve("source.txt");
        Files.writeString(source, "content");
    }

    @AfterEach
    void tearDown() throws IOException {
        if (Files.exists(NARROW_BASE)) {
            try (var paths = Files.walk(NARROW_BASE)) {
                paths.sorted(Comparator.reverseOrder()).forEach(path -> path.toFile().delete());
            }
        }
    }

    private RunContext runContext(Task task) throws Exception {
        return TestsUtils.mockRunContext(runContextFactory, task, Map.of());
    }

    private static Copy copy(String type, Path from, Path to) {
        return Copy.builder()
            .id(IdUtils.create())
            .type(type)
            .from(Property.ofValue(from.toString()))
            .to(Property.ofValue(to.toString()))
            .build();
    }

    private void assertDenied(Task task) throws Exception {
        var runContext = runContext(task);
        assertThrows(SecurityException.class, () -> {
            if (task instanceof CheckMount t) {
                t.run(runContext);
            } else if (task instanceof List t) {
                t.run(runContext);
            } else if (task instanceof Copy t) {
                t.run(runContext);
            } else if (task instanceof Move t) {
                t.run(runContext);
            } else if (task instanceof Delete t) {
                t.run(runContext);
            }
        });
    }

    @Test
    void everyTaskRejectsPathOutsideAllowedPaths() throws Exception {
        assertDenied(CheckMount.builder().id(IdUtils.create()).type(CheckMount.class.getName())
            .path(Property.ofValue(OUTSIDE_FILE.toString())).build());
        assertDenied(List.builder().id(IdUtils.create()).type(List.class.getName())
            .from(Property.ofValue(PROJECT_DIR.toString())).build());
        assertDenied(copy(Copy.class.getName(), OUTSIDE_FILE, tempDir.resolve("stolen.txt")));
        assertDenied(Move.builder().id(IdUtils.create()).type(Move.class.getName())
            .from(Property.ofValue(OUTSIDE_FILE.toString())).to(Property.ofValue(tempDir.resolve("moved.txt").toString())).build());
        assertDenied(Delete.builder().id(IdUtils.create()).type(Delete.class.getName())
            .uri(Property.ofValue(OUTSIDE_DIR.resolve("never.txt").toString())).errorOnMissing(Property.ofValue(false)).build());
        assertDenied(Delete.builder().id(IdUtils.create()).type(Delete.class.getName())
            .uri(Property.ofValue(PROJECT_DIR.toString())).regExp(Property.ofValue(".*")).errorOnMissing(Property.ofValue(false)).build());

        assertThat(Files.exists(tempDir.resolve("stolen.txt")), is(false));
        assertThat(Files.exists(OUTSIDE_FILE), is(true));
    }

    @Test
    void triggerRejectsPathOutsideAllowedPaths() throws Exception {
        var trigger = Trigger.builder()
            .id(IdUtils.create())
            .type(Trigger.class.getName())
            .from(Property.ofValue(PROJECT_DIR.toString()))
            .build();
        var context = TestsUtils.mockTrigger(runContextFactory, trigger);

        assertThrows(SecurityException.class, () -> trigger.evaluate(context.getKey(), context.getValue()));
    }

    @Test
    void dotDotTraversalIsRejected() throws Exception {
        var traversal = tempDir.resolve("..").resolve("..").resolve("etc").resolve("hosts");
        var task = copy(Copy.class.getName(), traversal, tempDir.resolve("hosts"));

        assertThrows(SecurityException.class, () -> task.run(runContext(task)));
        assertThat(Files.exists(tempDir.resolve("hosts")), is(false));
    }

    @Test
    void symlinkToOutsideFileIsRejectedAsSource() throws Exception {
        var link = tempDir.resolve("link.txt");
        Files.createSymbolicLink(link, OUTSIDE_FILE);
        var destination = tempDir.resolve("stolen.txt");
        var task = copy(Copy.class.getName(), link, destination);

        assertThrows(SecurityException.class, () -> task.run(runContext(task)));
        assertThat(Files.exists(destination), is(false));
    }

    @Test
    void lexicalNormalizationDoesNotLeakThroughSymlink() throws Exception {
        // `link` points to <project>/src: the OS resolves link/../build.gradle to the project file,
        // while the normalized path is <tmp>/build.gradle, which is what must be used for I/O
        Files.createSymbolicLink(tempDir.resolve("link"), PROJECT_DIR.resolve("src"));
        var destination = tempDir.resolve("copied.txt");
        var task = copy(Copy.class.getName(), Path.of(tempDir + "/link/../build.gradle"), destination);

        assertThrows(NoSuchFileException.class, () -> task.run(runContext(task)));
        assertThat(Files.exists(destination), is(false));
    }

    @Test
    void copyAndMoveRejectDisallowedDestinationBeforeCreatingDirectories() throws Exception {
        var parent = OUTSIDE_DIR.resolve("created");
        var target = parent.resolve("sub").resolve("file.txt");

        var copyTask = copy(Copy.class.getName(), source, target);
        assertThrows(SecurityException.class, () -> copyTask.run(runContext(copyTask)));

        var moveTask = Move.builder().id(IdUtils.create()).type(Move.class.getName())
            .from(Property.ofValue(source.toString())).to(Property.ofValue(target.toString())).build();
        assertThrows(SecurityException.class, () -> moveTask.run(runContext(moveTask)));

        assertThat(Files.exists(parent), is(false));
        assertThat(Files.exists(source), is(true));
    }

    @Test
    void siblingSharingAPrefixIsRejected() throws Exception {
        var allowed = NARROW_BASE.resolve("nfs");
        var sibling = NARROW_BASE.resolve("nfs-other");
        Files.createDirectories(allowed);
        Files.createDirectories(sibling);
        Files.writeString(allowed.resolve("in.txt"), "allowed");
        Files.writeString(sibling.resolve("secret.txt"), "sibling");

        var denied = copy(NARROW_TYPE, sibling.resolve("secret.txt"), allowed.resolve("stolen.txt"));
        assertThrows(SecurityException.class, () -> denied.run(runContext(denied)));
        assertThat(Files.exists(allowed.resolve("stolen.txt")), is(false));

        var granted = copy(NARROW_TYPE, allowed.resolve("in.txt"), allowed.resolve("out.txt"));
        granted.run(runContext(granted));
        assertThat(Files.readString(allowed.resolve("out.txt")), is("allowed"));
    }

    @Test
    void unsetConfigurationFailsClosedNamingTheKey() throws Exception {
        var task = copy(UNSET_TYPE, source, tempDir.resolve("out.txt"));

        var exception = assertThrows(SecurityException.class, () -> task.run(runContext(task)));

        assertThat(exception.getMessage(), containsString("allowed-paths"));
        assertThat(Files.exists(tempDir.resolve("out.txt")), is(false));
    }

    @Test
    void danglingSymlinkDestinationIsReplacedNotWrittenThrough() throws Exception {
        var outsideTarget = OUTSIDE_DIR.resolve("dangling-target.txt");
        var link = tempDir.resolve("dangling");
        Files.createSymbolicLink(link, outsideTarget);
        var task = copy(Copy.class.getName(), source, link);

        task.run(runContext(task));

        assertThat(Files.isSymbolicLink(link), is(false));
        assertThat(Files.readString(link), is("content"));
        assertThat(Files.exists(outsideTarget, LinkOption.NOFOLLOW_LINKS), is(false));
    }

    @Test
    void listReportsSymlinkAttributesWithoutFollowingIt() throws Exception {
        var directory = Files.createDirectory(tempDir.resolve("listed"));
        Files.createSymbolicLink(directory.resolve("link.txt"), OUTSIDE_FILE);
        var task = List.builder().id(IdUtils.create()).type(List.class.getName())
            .from(Property.ofValue(directory.toString())).build();

        var output = task.run(runContext(task));

        assertThat(output.getFiles(), hasSize(1));
        var file = output.getFiles().getFirst();
        assertThat(file.isSymbolicLink(), is(true));
        assertThat(file.getSize(), is(not(Files.size(OUTSIDE_FILE))));
    }

    @Test
    void triggerReportsSymlinkAttributesWithoutFollowingIt() throws Exception {
        var directory = Files.createDirectory(tempDir.resolve("watched"));
        var trigger = Trigger.builder()
            .id(IdUtils.create())
            .type(Trigger.class.getName())
            .from(Property.ofValue(directory.toString()))
            .on(Property.ofValue(StatefulTriggerInterface.On.CREATE))
            .build();
        var context = TestsUtils.mockTrigger(runContextFactory, trigger);
        assertThat(trigger.evaluate(context.getKey(), context.getValue()).isEmpty(), is(true));

        Files.createSymbolicLink(directory.resolve("link.txt"), OUTSIDE_FILE);

        var execution = trigger.evaluate(context.getKey(), context.getValue());
        assertThat(execution.isPresent(), is(true));
        @SuppressWarnings("unchecked")
        var rawFiles = (java.util.List<Map<String, Object>>) execution.get().getTrigger().getVariables().get("files");
        var file = rawFiles.getFirst();
        assertThat(file.toString(), file.get("symbolicLink"), is(true));
        assertThat(((Number) file.get("size")).longValue(), is(not(Files.size(OUTSIDE_FILE))));
    }

    @Test
    void listFollowsSymlinkToFileInsideAllowedPaths() throws Exception {
        var directory = Files.createDirectory(tempDir.resolve("listed-inside"));
        var target = Files.writeString(tempDir.resolve("target.txt"), "twelve bytes");
        Files.createSymbolicLink(directory.resolve("link.txt"), target);
        var task = List.builder().id(IdUtils.create()).type(List.class.getName())
            .from(Property.ofValue(directory.toString())).build();

        var output = task.run(runContext(task));

        assertThat(output.getFiles(), hasSize(1));
        var file = output.getFiles().getFirst();
        assertThat(file.isSymbolicLink(), is(true));
        assertThat(file.getSize(), is(Files.size(target)));
        assertThat(file.getLastModifiedTime(), is(Files.getLastModifiedTime(target).toInstant()));
    }

    @Test
    void listDoesNotFollowSymlinkOutsideNarrowRoot() throws Exception {
        var directory = Files.createDirectories(NARROW_BASE.resolve("nfs").resolve("listed-outside"));
        Files.createSymbolicLink(directory.resolve("link.txt"), source);
        // the target is made distinguishable from the link, whose own times are "now"
        Files.setLastModifiedTime(source, FileTime.fromMillis(1_000_000_000_000L));
        var task = List.builder().id(IdUtils.create()).type(NARROW_TYPE)
            .from(Property.ofValue(directory.toString())).build();

        var output = task.run(runContext(task));

        assertThat(output.getFiles(), hasSize(1));
        var file = output.getFiles().getFirst();
        assertThat(file.isSymbolicLink(), is(true));
        assertThat(file.getSize(), is(not(Files.size(source))));
        assertThat(file.getLastModifiedTime(), is(not(Files.getLastModifiedTime(source).toInstant())));
    }

    @Test
    void triggerFiresUpdateWhenSymlinkTargetInsideAllowedPathsChanges() throws Exception {
        var directory = Files.createDirectory(tempDir.resolve("watched-inside"));
        var target = Files.writeString(tempDir.resolve("watched-target.txt"), "v1");
        Files.createSymbolicLink(directory.resolve("link.txt"), target);
        var trigger = Trigger.builder()
            .id(IdUtils.create())
            .type(Trigger.class.getName())
            .from(Property.ofValue(directory.toString()))
            .build();
        var context = TestsUtils.mockTrigger(runContextFactory, trigger);

        assertThat(trigger.evaluate(context.getKey(), context.getValue()).isPresent(), is(true));
        assertThat(trigger.evaluate(context.getKey(), context.getValue()).isEmpty(), is(true));

        Files.writeString(target, "version two");
        var execution = trigger.evaluate(context.getKey(), context.getValue());

        assertThat(execution.isPresent(), is(true));
        @SuppressWarnings("unchecked")
        var rawFiles = (java.util.List<Map<String, Object>>) execution.get().getTrigger().getVariables().get("files");
        assertThat(rawFiles.getFirst().get("changeType"), is("UPDATE"));
        assertThat(((Number) rawFiles.getFirst().get("size")).longValue(), is(Files.size(target)));
    }
}
