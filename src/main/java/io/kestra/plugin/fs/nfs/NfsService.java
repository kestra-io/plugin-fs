package io.kestra.plugin.fs.nfs;

import io.kestra.core.runners.RunContext;
import io.kestra.plugin.fs.utils.AllowedPathsValidator;
import jakarta.inject.Singleton;

import java.io.IOException;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.file.FileStore;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.List;

@Singleton
public class NfsService {

    private static final AllowedPathsValidator VALIDATOR = new AllowedPathsValidator(
        "NFS paths",
        "Configure it for each NFS task you use (CheckMount, List, Copy, Move, Delete and Trigger), for example: " +
            "`kestra.plugins.configurations: [{type: io.kestra.plugin.fs.nfs.Copy, values: {allowed-paths: [/mnt/nfs]}}]`. " +
            "Refer to the example in the plugin documentation."
    );

    static final String ALLOWED_PATHS_DOC = """

        **Required plugin configuration:** NFS tasks only access paths below the directories listed in `allowed-paths`, \
        and fail when it is not set. Configure it for each NFS task type you use (the configuration `type` is matched exactly). \
        Each entry must be an absolute directory (no `/`, no wildcards): everything below it is allowed.

        ```yaml
        kestra:
          plugins:
            configurations:
              - type: io.kestra.plugin.fs.nfs.CheckMount
                values:
                  allowed-paths:
                    - /mnt/nfs
              - type: io.kestra.plugin.fs.nfs.List
                values:
                  allowed-paths:
                    - /mnt/nfs
              - type: io.kestra.plugin.fs.nfs.Copy
                values:
                  allowed-paths:
                    - /mnt/nfs
              - type: io.kestra.plugin.fs.nfs.Move
                values:
                  allowed-paths:
                    - /mnt/nfs
              - type: io.kestra.plugin.fs.nfs.Delete
                values:
                  allowed-paths:
                    - /mnt/nfs
              - type: io.kestra.plugin.fs.nfs.Trigger
                values:
                  allowed-paths:
                    - /mnt/nfs
        ```

        Never allow a directory that contains Kestra's configuration, its internal storage or its working directory \
        (`/app` in the Docker image), nor a parent of one of them.
        """;

    private static NfsService instance;

    private NfsService() {
    }

    public static NfsService getInstance() {
        if (instance == null) {
            instance = new NfsService();
        }
        return instance;
    }

    /** Callers must use the returned path, and only it, for I/O. */
    public Path toNfsPath(String path, RunContext runContext) throws IOException {
        if (path == null || path.isEmpty()) {
            throw new IOException("Path cannot be null or empty");
        }
        return VALIDATOR.resolve(path, runContext);
    }

    public List<Path> allowedRoots(RunContext runContext) {
        return VALIDATOR.allowedRoots(runContext);
    }

    /**
     * Follows a symbolic link only when its real path is inside the allowed roots, so nothing outside them is revealed.
     * The link is resolved once and the attributes are read from that resolved path, so a link retargeted
     * after the check cannot expose a file outside the roots.
     */
    public BasicFileAttributes readAttributes(Path path, List<Path> allowedRoots) throws IOException {
        var linkAttributes = Files.readAttributes(path, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
        if (!linkAttributes.isSymbolicLink()) {
            return linkAttributes;
        }

        try {
            var realPath = path.toRealPath();
            if (VALIDATOR.isAllowed(realPath, allowedRoots)) {
                return Files.readAttributes(realPath, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
            }
        } catch (IOException e) {
            // dangling link or link loop: only the link itself is reported
        }

        return linkAttributes;
    }

    /** Unlike {@link Path#toUri()}, never follows a symbolic link, so the type of its target is not revealed. */
    public URI toUri(Path path) throws IOException {
        var absolute = path.toAbsolutePath();
        var isDirectory = Files.readAttributes(absolute, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS).isDirectory();
        var uriPath = absolute.toString();
        try {
            // toASCIIString percent-encodes non-ASCII characters, matching Path#toUri()
            return URI.create(new URI("file", "", isDirectory && !uriPath.endsWith("/") ? uriPath + "/" : uriPath, null).toASCIIString());
        } catch (URISyntaxException e) {
            throw new IOException("Invalid path: " + path, e);
        }
    }

    public String getFileStoreType(Path path) throws IOException {
        FileStore store = Files.getFileStore(path);
        return store.type();
    }
}
