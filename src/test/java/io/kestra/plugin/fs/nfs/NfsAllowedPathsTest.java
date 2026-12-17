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

    private java.util.List<List.File> listNarrow(Path directory) throws Exception {
        var task = List.builder().id(IdUtils.create()).type(NARROW_TYPE)
            .from(Property.ofValue(directory.toString())).build();
        return task.run(runContext(task)).getFiles();
    }

    private static List.File named(java.util.List<List.File> files, String name) {
        return files.stream().filter(f -> f.getName().equals(name)).findFirst().orElseThrow();
    }

    @Test
    void listReportsDanglingSymlinkWithoutFailing() throws Exception {
        var directory = Files.createDirectories(NARROW_BASE.resolve("nfs").resolve("dangling"));
        Files.createSymbolicLink(directory.resolve("outside-missing"), tempDir.resolve("missing"));
        Files.createSymbolicLink(directory.resolve("inside-missing"), directory.resolve("missing"));
        Files.createSymbolicLink(directory.resolve("loop-a"), directory.resolve("loop-b"));
        Files.createSymbolicLink(directory.resolve("loop-b"), directory.resolve("loop-a"));

        var files = listNarrow(directory);

        assertThat(files, hasSize(4));
        assertThat(files.stream().allMatch(List.File::isSymbolicLink), is(true));
        assertThat(files.stream().noneMatch(List.File::isDirectory), is(true));
    }

    @Test
    void listFollowsLinkChainOnlyWhenItEndsInsideAllowedPaths() throws Exception {
        var directory = Files.createDirectories(NARROW_BASE.resolve("nfs").resolve("chains"));
        var insideTarget = Files.writeString(directory.resolve("inside-target.txt"), "twelve bytes");
        Files.setLastModifiedTime(source, FileTime.fromMillis(1_000_000_000_000L));
        Files.createSymbolicLink(directory.resolve("out-1"), source);
        Files.createSymbolicLink(directory.resolve("out-2"), directory.resolve("out-1"));
        Files.createSymbolicLink(directory.resolve("in-1"), insideTarget);
        Files.createSymbolicLink(directory.resolve("in-2"), directory.resolve("in-1"));

        var files = listNarrow(directory);

        var outside = named(files, "out-2");
        assertThat(outside.getSize(), is(not(Files.size(source))));
        assertThat(outside.getLastModifiedTime(), is(not(Files.getLastModifiedTime(source).toInstant())));
        var inside = named(files, "in-2");
        assertThat(inside.isSymbolicLink(), is(true));
        assertThat(inside.getSize(), is(Files.size(insideTarget)));
    }

    @Test
    void listDoesNotRevealTypeOfSymlinkTargetOutsideAllowedPaths() throws Exception {
        var directory = Files.createDirectories(NARROW_BASE.resolve("nfs").resolve("dir-links"));
        var outsideDirectory = Files.createDirectory(tempDir.resolve("outside-dir"));
        Files.createSymbolicLink(directory.resolve("link"), outsideDirectory);
        Files.createSymbolicLink(directory.resolve("file-link"), source);
        Files.createDirectory(directory.resolve("real-dir"));

        var files = listNarrow(directory);

        var link = named(files, "link");
        assertThat(link.isDirectory(), is(false));
        assertThat(link.getUri().toString(), not(endsWith("/")));
        assertThat(link.getUri().toString(), is(named(files, "file-link").getUri().toString().replace("file-link", "link")));
        // real directories keep the trailing slash
        assertThat(named(files, "real-dir").getUri().toString(), endsWith("/"));
    }

    @Test
    void triggerTreatsSymlinkToOutsideDirectoryAsAFile() throws Exception {
        var directory = Files.createDirectories(NARROW_BASE.resolve("nfs").resolve("watched-dir-link"));
        var outsideDirectory = Files.createDirectory(tempDir.resolve("outside-watched-dir"));
        var insideDirectory = Files.createDirectory(directory.resolve("real-dir"));
        Files.createSymbolicLink(directory.resolve("outside-link"), outsideDirectory);
        Files.createSymbolicLink(directory.resolve("inside-link"), insideDirectory);
        var trigger = Trigger.builder()
            .id(IdUtils.create())
            .type(NARROW_TYPE)
            .from(Property.ofValue(directory.toString()))
            .build();
        var context = TestsUtils.mockTrigger(runContextFactory, trigger);

        var execution = trigger.evaluate(context.getKey(), context.getValue());

        assertThat(execution.isPresent(), is(true));
        @SuppressWarnings("unchecked")
        var rawFiles = (java.util.List<Map<String, Object>>) execution.get().getTrigger().getVariables().get("files");
        // the link to an allowed directory is skipped like a directory, the one to an outside directory is not followed
        assertThat(rawFiles, hasSize(1));
        assertThat(rawFiles.getFirst().get("name"), is("outside-link"));
        assertThat(rawFiles.getFirst().get("uri").toString(), not(endsWith("/")));
        assertThat(rawFiles.getFirst().get("directory"), is(false));
    }
}
