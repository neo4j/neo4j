/*
 * Copyright (c) "Neo4j"
 * Neo4j Sweden AB [https://neo4j.com]
 *
 * This file is part of Neo4j.
 *
 * Neo4j is free software: you can redistribute it and/or modify
 * it under the terms of the GNU General Public License as published by
 * the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU General Public License for more details.
 *
 * You should have received a copy of the GNU General Public License
 * along with this program.  If not, see <https://www.gnu.org/licenses/>.
 */
package org.neo4j.kernel.impl.util;

import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.ProviderMismatchException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import org.neo4j.cloud.storage.PathRepresentation;
import org.neo4j.cloud.storage.SchemeFileSystemAbstraction;
import org.neo4j.cloud.storage.StoragePath;
import org.neo4j.cloud.storage.StorageSchemeResolver;
import org.neo4j.common.Validator;
import org.neo4j.io.fs.DefaultFileSystemAbstraction;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.fs.FileSystemAbstraction.PatternStyle;
import org.neo4j.io.layout.DatabaseLayout;
import org.neo4j.storageengine.api.StorageEngineFactory;

public final class Validators {

    private static final String GLOB_PATTERN = "**";

    private static final String WINDOWS_SEPARATOR = "\\";

    private Validators() {}

    static List<Path> matchingFiles(FileSystemAbstraction fs, PatternStyle patternStyle, String pathPattern) {
        return matchingFiles(fs, patternStyle, pathPattern, DirectoryListing.NO_CACHE);
    }

    static List<Path> matchingFiles(
            FileSystemAbstraction fs, PatternStyle patternStyle, String pathPattern, DirectoryListing listing) {
        try {
            List<Path> paths =
                    switch (patternStyle) {
                        case GLOB -> recursivePaths(fs, pathPattern, listing);
                        case REGEX -> regexPaths(fs, PatternStyle.REGEX, pathPattern, listing);
                        case NONE -> directPath(fs, pathPattern);
                    };

            if (paths.isEmpty()) {
                throw new NoSuchFileException(pathPattern, null, "File '" + pathPattern + "' doesn't exist");
            }

            return paths;
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    public static final Validator<Path> CONTAINS_EXISTING_DATABASE = dbDir -> {
        try (var fileSystem = new DefaultFileSystemAbstraction()) {
            if (!isExistingDatabase(fileSystem, DatabaseLayout.ofFlat(dbDir))) {
                throw new IllegalArgumentException("Directory '" + dbDir + "' does not contain a database");
            }
        }
    };

    public static boolean isExistingDatabase(FileSystemAbstraction fileSystem, DatabaseLayout layout) {
        return StorageEngineFactory.selectStorageEngine(fileSystem, layout).isPresent();
    }

    public static boolean isExistingDatabase(
            StorageEngineFactory.Selector storageEngineSelector,
            FileSystemAbstraction fileSystem,
            DatabaseLayout layout) {
        return storageEngineSelector.selectStorageEngine(fileSystem, layout).isPresent();
    }

    public static <T> Validator<T> emptyValidator() {
        return value -> {};
    }

    private static List<Path> recursivePaths(FileSystemAbstraction fs, String pathPattern, DirectoryListing listing)
            throws IOException {
        int ix = pathPattern.indexOf(GLOB_PATTERN);
        if (ix == -1) {
            // no globs provided so fallback to parent path pattern matching
            return regexPaths(fs, PatternStyle.GLOB, pathPattern, listing);
        }
        Path parent = resolvePath(fs, pathPattern.substring(0, ix));
        if (!fs.fileExists(parent)) {
            throw new NoSuchFileException(
                    parent.toString(), pathPattern, "Directory %s of %s doesn't exist".formatted(parent, pathPattern));
        }
        return fs.matchFiles(parent, PatternStyle.GLOB, pathPattern.substring(ix));
    }

    private static List<Path> regexPaths(
            FileSystemAbstraction fs, PatternStyle patternStyle, String pathPattern, DirectoryListing listing)
            throws IOException {
        RegexPath regexPath;
        if (pathSeparator(pathPattern).equals(WINDOWS_SEPARATOR)) {
            regexPath = regexPathOnWindows(pathPattern);
        } else {
            regexPath = regexPath(pathPattern, pathPattern.lastIndexOf(PathRepresentation.SEPARATOR));
        }

        Path parent = resolvePath(fs, regexPath.parentPart);
        if (!fs.fileExists(parent)) {
            throw new NoSuchFileException(
                    parent.toString(), pathPattern, "Directory %s of %s doesn't exist".formatted(parent, pathPattern));
        }
        return matchFiles(fs, parent, patternStyle, regexPath.regexPart.replace("\\\\", "\\"), listing);
    }

    /**
     * Mirrors {@link FileSystemAbstraction#matchFiles}. For a storage directory the listing is cached and
     * filtered instead of being listed again for every pattern; local directories are listed directly.
     */
    private static List<Path> matchFiles(
            FileSystemAbstraction fs, Path parent, PatternStyle patternStyle, String pattern, DirectoryListing listing)
            throws IOException {
        if (!(parent instanceof StoragePath) || (patternStyle == PatternStyle.GLOB && pattern.contains(GLOB_PATTERN))) {
            // local directories are cheap to list, and a recursive glob needs a walk, not a single listing
            return fs.matchFiles(parent, patternStyle, pattern);
        }

        var matcher = parent.getFileSystem().getPathMatcher(patternStyle.name() + ":" + pattern);
        var matches = new ArrayList<Path>();
        for (var candidate : listing.listDirectory(fs, parent)) {
            if (matcher.matches(candidate.getFileName())) {
                matches.add(candidate);
            }
        }
        return matches;
    }

    private static RegexPath regexPathOnWindows(String pathPattern) throws IOException {
        var pos = 0;
        var ix = -1;
        while (true) {
            var nextIx = pathPattern.indexOf(File.separatorChar, pos);
            if (nextIx == -1) {
                // no more to scan so parent is up to last seen separator
                return regexPath(pathPattern, ix);
            } else {
                if (nextIx + 1 == pathPattern.length()) {
                    // scanned to the end so parent is up to last seen separator
                    return regexPath(pathPattern, ix);
                } else {
                    if (pathPattern.charAt(nextIx + 1) == File.separatorChar) {
                        // found the start of a regex pattern so the parent must have already been scanned
                        return regexPath(pathPattern, ix);
                    } else {
                        ix = nextIx;
                        pos = ix + 1;
                    }
                }
            }
        }
    }

    private static RegexPath regexPath(String pathPattern, int splitIndex) throws IOException {
        if (splitIndex != -1) {
            var regexPart = pathPattern.substring(splitIndex + 1);
            if (!regexPart.isEmpty()) {
                return new RegexPath(pathPattern.substring(0, splitIndex + 1), regexPart);
            }
        }

        throw new NoSuchFileException(pathPattern, null, "Unable to find the parent of the path: " + pathPattern);
    }

    private static List<Path> directPath(FileSystemAbstraction fs, String pathPattern) throws IOException {
        return List.of(resolvePath(fs, pathPattern));
    }

    private static String pathSeparator(String pathPattern) {
        if (StorageSchemeResolver.isSchemeBased(pathPattern) || pathPattern.startsWith(PathRepresentation.SEPARATOR)) {
            return PathRepresentation.SEPARATOR;
        }
        return File.separator;
    }

    private static Path resolvePath(FileSystemAbstraction fs, String path) throws IOException {
        if (fs instanceof SchemeFileSystemAbstraction system) {
            try {
                return system.resolve(path).toRealPath();
            } catch (ProviderMismatchException ex) {
                throw new IOException("Unable to resolve the path: " + path, ex);
            }
        }

        return Path.of(path).toRealPath();
    }

    private record RegexPath(String parentPart, String regexPart) {}

    /**
     * Caches directory listings across a set of file-list values. Only remote ({@link StoragePath}) directories
     * are cached, local directories are listed directly. A caching instance should be {@link #close() closed} once
     * it is no longer needed to release the cached listings.
     * Use {@link #NO_CACHE} when caching isn't wanted.
     */
    public abstract static class DirectoryListing implements AutoCloseable {

        /** A cache that stores nothing; every directory listing goes straight to the file system. */
        public static final DirectoryListing NO_CACHE = new NoCacheImpl();

        public static DirectoryListing caching() {
            return new DirectoryListingImpl();
        }

        DirectoryListing() {}

        abstract Path[] listDirectory(FileSystemAbstraction fs, Path directory) throws IOException;

        /**
         * @return the size of the given path as reported by a cached directory listing, if the listing included it.
         * This saves a request per file compared to asking the file system for the size of each file.
         */
        public abstract OptionalLong listedSize(Path path);

        @Override
        public abstract void close();

        private static final class NoCacheImpl extends DirectoryListing {

            @Override
            Path[] listDirectory(FileSystemAbstraction fs, Path directory) throws IOException {
                return listPaths(fs, directory);
            }

            @Override
            public OptionalLong listedSize(Path path) {
                return OptionalLong.empty();
            }

            @Override
            public void close() {
                // no resources to release
            }
        }

        private static final class DirectoryListingImpl extends DirectoryListing {

            private final Map<Path, Path[]> directoryListings = new HashMap<>();
            private final Map<Path, Long> listedSizes = new HashMap<>();
            private boolean closed;

            @Override
            Path[] listDirectory(FileSystemAbstraction fs, Path directory) throws IOException {
                if (closed) {
                    throw new IllegalStateException("Directory listing cache is closed");
                }
                if (!(directory instanceof StoragePath)) {
                    return listPaths(fs, directory);
                }
                var cached = directoryListings.get(directory);
                if (cached != null) {
                    return cached;
                }
                var listing = fs.listFilesWithMetadata(directory, ignored -> true);
                var paths = new Path[listing.size()];
                for (int i = 0; i < paths.length; i++) {
                    var entry = listing.get(i);
                    paths[i] = entry.path();
                    entry.size().ifPresent(size -> listedSizes.put(entry.path(), size));
                }
                directoryListings.putIfAbsent(directory, paths);
                return paths;
            }

            @Override
            public OptionalLong listedSize(Path path) {
                if (closed) {
                    throw new IllegalStateException("Directory listing cache is closed");
                }
                var size = listedSizes.get(path);
                return size == null ? OptionalLong.empty() : OptionalLong.of(size);
            }

            @Override
            public void close() {
                closed = true;
                directoryListings.clear();
                listedSizes.clear();
            }
        }

        private static Path[] listPaths(FileSystemAbstraction fs, Path directory) throws IOException {
            var files = fs.listFiles(directory);
            return files == null ? new Path[0] : files;
        }
    }
}
