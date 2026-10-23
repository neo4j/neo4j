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
package org.neo4j.wal.enveloped;

import java.io.IOException;
import java.nio.file.OpenOption;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.Arrays;
import java.util.Comparator;
import java.util.Set;
import org.neo4j.internal.helpers.collection.LongRange;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.fs.StoreChannel;
import org.neo4j.io.fs.filename.SequentialFileNameHelper;

public class LogsRepository {
    static final long BASE_VERSION = 0;
    private static final String TEMP_FILE_SUFFIX = ".tmp";
    private final FileSystemAbstraction fs;
    private final SequentialFileNameHelper sequentialFilesHelper;

    public LogsRepository(FileSystemAbstraction fs, SequentialFileNameHelper sequentialFilesHelper) {
        Path directory = sequentialFilesHelper.directory();
        if (fs.fileExists(directory) && !fs.isDirectory(directory)) {
            throw new IllegalArgumentException("Not a directory: " + directory);
        }
        this.fs = fs;
        this.sequentialFilesHelper = sequentialFilesHelper;
    }

    public LogChannelContext<StoreChannel> openReadChannel(long version) throws IOException {
        return openLogChannel(version, Set.of(StandardOpenOption.READ));
    }

    public LogChannelContext<StoreChannel> createWriteChannel(long version) throws IOException {
        return openLogChannel(version, Set.of(StandardOpenOption.WRITE, StandardOpenOption.CREATE));
    }

    public LogChannelContext<StoreChannel> openWriteChannel(long version) throws IOException {
        return openLogChannel(version, Set.of(StandardOpenOption.WRITE));
    }

    private LogChannelContext<StoreChannel> openLogChannel(long version, Set<OpenOption> options) throws IOException {
        var path = pathFor(version);
        return new LogChannelContext<>(fs.open(path, options), path, version);
    }

    LogChannelContext<StoreChannel> createWriteChannelAt(Path openPath, long version) throws IOException {
        // Opened at the temp path but identified by the final name it will be published under.
        return new LogChannelContext<>(
                fs.open(openPath, Set.of(StandardOpenOption.WRITE, StandardOpenOption.CREATE)),
                pathFor(version),
                version);
    }

    void deleteLogFilesFrom(long fromVersion) throws IOException {
        deleteLogFilesWithinRange(LongRange.range(fromVersion, Long.MAX_VALUE));
    }

    void deleteLogFilesTo(long toVersion) throws IOException {
        deleteLogFilesWithinRange(LongRange.range(0, toVersion));
    }

    private void deleteLogFilesWithinRange(LongRange range) throws IOException {
        var reverse = range.to() == Long.MAX_VALUE;
        var listLogFiles = listLogFiles(reverse);
        // delete files in order; from the desired end or to the desired beginning.
        for (Path path : listLogFiles) {
            long version = SequentialFileNameHelper.getVersion(path);
            if (range.isWithinRange(version)) {
                fs.deleteFile(path);
            } else {
                // sorted list so no reason to continue
                return;
            }
        }
    }

    long[] logVersions(boolean reversed) throws IOException {
        return Arrays.stream(listLogFiles(reversed))
                .mapToLong(SequentialFileNameHelper::getVersion)
                .toArray();
    }

    LongRange logVersionsRange() throws IOException {
        var versions = logVersions(false);
        if (versions.length == 0) {
            return LongRange.EMPTY_RANGE;
        }
        return LongRange.range(versions[0], versions[versions.length - 1]);
    }

    public long latestVersion() throws IOException {
        return logVersionsRange().to();
    }

    public boolean isEmpty() throws IOException {
        return listLogFiles(false).length == 0;
    }

    Path directory() {
        return sequentialFilesHelper.directory();
    }

    Path[] logFiles() throws IOException {
        return listLogFiles(false);
    }

    boolean isLogFile(Path path) {
        return sequentialFilesHelper.isSequentialFile(path);
    }

    boolean versionExists(long version) {
        return fs.fileExists(pathFor(version));
    }

    private Path[] listLogFiles(boolean reverse) throws IOException {
        Comparator<Path> comparator = Comparator.comparingLong(SequentialFileNameHelper::getVersion);
        if (reverse) {
            comparator = comparator.reversed();
        }
        Path[] paths = sequentialFilesHelper.getFiles(fs);
        Arrays.sort(paths, comparator);
        return paths;
    }

    Path pathFor(long version) {
        return sequentialFilesHelper.getFileForVersion(version);
    }

    Path tempPath() {
        return Path.of(sequentialFilesHelper.baseName().toString() + TEMP_FILE_SUFFIX);
    }

    void deleteTempFileIfPresent() throws IOException {
        var tempPath = tempPath();
        if (fs.fileExists(tempPath)) {
            fs.deleteFile(tempPath);
        }
    }

    void publishTempFile(long version) throws IOException {
        fs.renameFile(
                tempPath(), pathFor(version), StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        // the atomic move is only durable once the directory entry is forced
        fs.tryForceDirectory(sequentialFilesHelper.directory());
    }

    long lastModifiedTime(long version) throws IOException {
        return fs.lastModifiedTime(pathFor(version));
    }

    void initialise() throws IOException {
        if (!fs.fileExists(sequentialFilesHelper.directory())) {
            fs.mkdir(sequentialFilesHelper.directory());
        }
    }
}
