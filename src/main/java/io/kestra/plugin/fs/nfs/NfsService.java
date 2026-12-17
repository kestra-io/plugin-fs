package io.kestra.plugin.fs.nfs;

import io.kestra.core.runners.RunContext;
import io.kestra.plugin.fs.utils.AllowedPathsValidator;
import jakarta.inject.Singleton;

import java.io.IOException;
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

    /**
     * Normalizes the path and checks it against the {@code allowed-paths} plugin configuration.
     *
     * @return the validated path; it is the only one to use for I/O, as the raw string may resolve elsewhere
     * @throws SecurityException when the path is outside the allowed paths or the configuration is missing
     */
    public Path toNfsPath(String path, RunContext runContext) throws IOException {
        if (path == null || path.isEmpty()) {
            throw new IOException("Path cannot be null or empty");
        }
        return VALIDATOR.resolve(path, runContext);
    }

    /**
     * Returns the allowed roots as real paths, to be computed once and reused for every entry of a listing.
     */
    public List<Path> allowedRoots(RunContext runContext) {
        return VALIDATOR.allowedRoots(runContext);
    }

    /**
     * Reads the attributes of an entry. A symbolic link is followed (the target's attributes are returned)
     * only when its target exists and is inside the allowed roots; otherwise the attributes of the link
     * itself are returned, so nothing about a file outside the allowed paths is revealed.
     */
    public BasicFileAttributes readAttributes(Path path, List<Path> allowedRoots) throws IOException {
        var linkAttributes = Files.readAttributes(path, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);

        if (linkAttributes.isSymbolicLink() && Files.exists(path) && VALIDATOR.isAllowed(path, allowedRoots)) {
            return Files.readAttributes(path, BasicFileAttributes.class);
        }

        return linkAttributes;
    }

    public String getFileStoreType(Path path) throws IOException {
        FileStore store = Files.getFileStore(path);
        return store.type();
    }
}
