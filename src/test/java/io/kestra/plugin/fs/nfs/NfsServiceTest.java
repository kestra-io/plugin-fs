package io.kestra.plugin.fs.nfs;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.endsWith;
import static org.hamcrest.Matchers.is;

class NfsServiceTest {
    private final NfsService service = NfsService.getInstance();

    @TempDir
    private Path tempDir;

    @ParameterizedTest
    @ValueSource(strings = {"café.csv", "with space.csv", "plain.csv", "cafe\u0301.csv", "\u212Bngstrom.csv"})
    void toUriMatchesPathToUriForRegularFile(String name) throws IOException {
        var file = Files.writeString(tempDir.resolve(name), "content");

        var uri = service.toUri(file);

        assertThat(uri, is(file.toUri()));
        assertThat(Paths.get(uri), is(file.toAbsolutePath()));
    }

    @Test
    void toUriKeepsTrailingSlashForRealDirectoryOnly() throws IOException {
        var directory = Files.createDirectory(tempDir.resolve("dossier é"));
        var link = Files.createSymbolicLink(tempDir.resolve("link"), directory);

        assertThat(service.toUri(directory), is(directory.toUri()));
        assertThat(service.toUri(directory).toString(), endsWith("/"));
        assertThat(service.toUri(link).toString().endsWith("/"), is(false));
    }
}
