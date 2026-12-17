package io.kestra.plugin.fs.utils;

import io.kestra.core.runners.RunContext;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.InvalidPathException;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.List;
import java.util.stream.Collectors;

/** Fails closed: no configuration means no access; containment compares whole name elements, so {@code /mnt/nfs-other} is not under {@code /mnt/nfs}. */
public final class AllowedPathsValidator {
    public static final String ALLOWED_PATHS = "allowed-paths";

    private static final String GLOB_CHARACTERS = "*?[";
    private static final String DOCUMENTATION = "https://kestra.io/docs/configuration/runtime-and-storage#local-file-access";

    private final String filesystem;
    private final String setupHint;

    public AllowedPathsValidator(String filesystem, String setupHint) {
        this.filesystem = filesystem;
        this.setupHint = setupHint;
    }

    public List<String> allowedPaths(RunContext runContext) {
        var allowedPathConfig = runContext.<List<String>>pluginConfiguration(ALLOWED_PATHS);

        if (allowedPathConfig.isEmpty() || allowedPathConfig.get().isEmpty()) {
            throw new SecurityException(
                "The 'allowed-paths' configuration is required to enable access to " + filesystem + ". " +
                    "You must define at least one allowed path in the plugin configuration, `kestra.plugins.configurations`. " +
                    setupHint
            );
        }

        allowedPathConfig.get().forEach(AllowedPathsValidator::checkEntry);

        return allowedPathConfig.get();
    }

    public List<Path> allowedRoots(RunContext runContext) {
        return allowedPaths(runContext).stream()
            .map(allowed -> {
                var path = Paths.get(allowed);
                try {
                    return path.toRealPath();
                } catch (IOException e) {
                    return path.toAbsolutePath().normalize();
                }
            })
            .toList();
    }

    /** Callers must use the returned path, and only it, for I/O. */
    public Path resolve(String rPath, RunContext runContext) {
        var path = Paths.get(rPath).normalize();

        validatePath(path, runContext);

        return path;
    }

    public void validatePath(Path path, RunContext runContext) {
        validatePath(path, allowedRoots(runContext));
    }

    public void validatePath(Path path, List<Path> allowedRoots) {
        var realPath = realPath(path);

        if (!isUnderRoots(realPath, allowedRoots)) {
            throw new SecurityException(
                "Access to path '" + realPath + "' is denied. " +
                    "The specified path must be within one of the configured 'allowed-paths': " + format(allowedRoots) + ". " +
                    "Refer to: " + DOCUMENTATION
            );
        }
    }

    public boolean isAllowed(Path path, List<Path> allowedRoots) {
        return isUnderRoots(realPath(path), allowedRoots);
    }

    /** Rejects links resolving outside the roots, so a copy or move cannot materialize a file the task cannot access. */
    public void validateTree(Path root, RunContext runContext) throws IOException {
        validateTree(root, allowedRoots(runContext));
    }

    public void validateTree(Path root, List<Path> allowedRoots) throws IOException {
        try (var paths = Files.walk(root)) {
            for (var entry : (Iterable<Path>) paths::iterator) {
                if (!Files.isSymbolicLink(entry)) {
                    continue;
                }

                var realPath = realPath(entry);
                if (!isUnderRoots(realPath, allowedRoots)) {
                    throw new SecurityException(
                        "Symbolic link '" + entry + "' points to '" + realPath + "', which is outside the configured 'allowed-paths': " +
                            format(allowedRoots) + ". Remove the link or move its target inside an allowed path. " +
                            "Refer to: " + DOCUMENTATION
                    );
                }
            }
        }
    }

    private static boolean isUnderRoots(Path realPath, List<Path> allowedRoots) {
        return allowedRoots.stream().anyMatch(realPath::startsWith);
    }

    private static String format(List<Path> allowedRoots) {
        return allowedRoots.stream()
            .map(Path::toString)
            .collect(Collectors.joining("', '", "'", "'"));
    }

    private static void checkEntry(String entry) {
        if (entry == null || entry.isBlank()) {
            throw invalidEntry(entry, "it is blank");
        }

        for (var glob : GLOB_CHARACTERS.toCharArray()) {
            if (entry.indexOf(glob) >= 0) {
                throw invalidEntry(entry, "wildcards are not supported, list a directory: everything below it is allowed");
            }
        }

        Path path;
        try {
            path = Paths.get(entry);
        } catch (InvalidPathException e) {
            throw invalidEntry(entry, "it is not a valid path");
        }

        if (!path.isAbsolute()) {
            throw invalidEntry(entry, "it is not an absolute path, it would be resolved against the worker working directory");
        }

        if (path.normalize().getNameCount() == 0) {
            throw invalidEntry(entry, "the filesystem root would allow access to every file");
        }
    }

    private static SecurityException invalidEntry(String entry, String reason) {
        return new SecurityException(
            "Invalid 'allowed-paths' entry '" + entry + "': " + reason + ". " +
                "Each entry must be an absolute directory path other than the filesystem root."
        );
    }

    private static Path realPath(Path path) {
        try {
            if (path.toFile().exists()) {
                return path.toRealPath();
            }

            // a path that does not exist yet is judged by its nearest existing ancestor
            var absolute = path.toAbsolutePath().normalize();
            var ancestor = absolute;
            var suffix = Path.of("");
            while (ancestor != null && !ancestor.toFile().exists()) {
                suffix = ancestor.getFileName() == null ? suffix : ancestor.getFileName().resolve(suffix);
                ancestor = ancestor.getParent();
            }

            return ancestor != null ? ancestor.toRealPath().resolve(suffix) : absolute;
        } catch (IOException e) {
            throw new IllegalArgumentException("Invalid path: " + path + ". Error: " + e.getMessage(), e);
        }
    }
}
