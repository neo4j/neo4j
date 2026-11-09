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

import static org.apache.commons.lang3.SystemUtils.IS_OS_WINDOWS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assumptions.assumeFalse;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.neo4j.io.fs.FileSystemAbstraction.PatternStyle.GLOB;
import static org.neo4j.io.fs.FileSystemAbstraction.PatternStyle.NONE;
import static org.neo4j.io.fs.FileSystemAbstraction.PatternStyle.REGEX;
import static org.neo4j.kernel.impl.util.Converters.patternMatchFiles;
import static org.neo4j.kernel.impl.util.Converters.toFiles;
import static org.neo4j.kernel.impl.util.Validators.DirectoryListing.NO_CACHE;

import java.io.File;
import java.io.IOException;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.function.Function;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.neo4j.cloud.storage.SchemeFileSystemAbstraction;
import org.neo4j.cloud.storage.StoragePath;
import org.neo4j.cloud.storage.StorageSystem;
import org.neo4j.io.fs.PathWithMetadata;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.testdirectory.TestDirectoryExtension;
import org.neo4j.test.utils.TestDirectory;

@TestDirectoryExtension
class ConvertersTest {
    @Inject
    private TestDirectory directory;

    @Test
    void shouldSortFilesByNumberCleverly() throws Exception {
        // GIVEN
        Path file1 = existenceOfFile("file1");
        Path file123 = existenceOfFile("file123");
        Path file12 = existenceOfFile("file12");
        Path file2 = existenceOfFile("file2");
        Path file32 = existenceOfFile("file32");

        // WHEN
        Path[] files = patternMatchFiles(directory.getFileSystem(), true, REGEX, NO_CACHE)
                .apply(directory.file("file").toAbsolutePath() + ".*");

        // THEN
        assertThat(files).containsExactly(file1, file2, file12, file32, file123);
    }

    @Test
    void shouldParseFile() throws IOException {
        // given
        Path file = existenceOfFile("file");

        // when
        Path[] files = patternMatchFiles(directory.getFileSystem(), true, REGEX, NO_CACHE)
                .apply(file.toString());

        // then
        assertThat(files).containsExactly(file);
    }

    @Test
    void shouldParseRegexFileWithDashes() throws IOException {
        assumeFalse(IS_OS_WINDOWS);
        // given
        Path file1 = existenceOfFile("file_1");
        Path file3 = existenceOfFile("file_3");
        Path file12 = existenceOfFile("file_12");

        // when
        Path[] files = patternMatchFiles(directory.getFileSystem(), true, REGEX, NO_CACHE)
                .apply(file1.getParent() + File.separator + "file_\\d+");
        Path[] files2 = patternMatchFiles(directory.getFileSystem(), true, REGEX, NO_CACHE)
                .apply(file1.getParent() + File.separator + "file_\\d{1,5}");

        // then
        assertThat(files).containsExactly(file1, file3, file12);
        assertThat(files2).containsExactly(file1, file3, file12);
    }

    @Test
    void shouldParseRegexFileWithDoubleDashes() throws IOException {
        // given
        Path file1 = existenceOfFile("file_1");
        Path file3 = existenceOfFile("file_3");
        Path file12 = existenceOfFile("file_12");

        // when
        Path[] files = patternMatchFiles(directory.getFileSystem(), true, REGEX, NO_CACHE)
                .apply(file1.getParent() + File.separator + "file_\\\\d+");
        Path[] files2 = patternMatchFiles(directory.getFileSystem(), true, REGEX, NO_CACHE)
                .apply(file1.getParent() + File.separator + "file_\\\\d{1,5}");

        // then
        assertThat(files).containsExactly(file1, file3, file12);
        assertThat(files2).containsExactly(file1, file3, file12);
    }

    @Test
    void shouldConsiderInnerQuotationWhenSplittingMultipleFiles() throws IOException {
        // given
        Path header = existenceOfFile("header.csv");
        Path file1 = existenceOfFile("file_1.csv");
        Path file3 = existenceOfFile("file_3.csv");
        Path file12 = existenceOfFile("file_12.csv");

        // when
        Function<String, Path[]> matcher = patternMatchFiles(directory.getFileSystem(), true, REGEX, NO_CACHE);
        Function<String, Path[]> converter = toFiles(",", matcher);
        Path[] files = converter.apply(header + ",'" + header.getParent() + File.separator + "file_\\\\d{1,5}.csv'");

        // then
        assertThat(files).containsExactly(header, file1, file3, file12);
    }

    @Test
    void shouldFailWithProperErrorMessageOnMissingEndQuote() {
        // given
        Function<String, Path[]> regexMatcher = s -> {
            throw new UnsupportedOperationException("Should not required");
        };
        Function<String, Path[]> converter = toFiles(",", regexMatcher);

        // when/then
        assertThatThrownBy(() -> converter.apply("thing1,'thing2,test,thing3"))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("no matching end quote");
    }

    @Test
    void shouldResolveCommaSeparatedExactFilesWithRegexStyle() throws IOException {
        // given
        var header = existenceOfFile("header.csv");
        var file1 = existenceOfFile("file_1.csv");
        var file2 = existenceOfFile("file_2.csv");

        // when
        var converter = toFiles(",", patternMatchFiles(directory.getFileSystem(), true, REGEX, NO_CACHE));

        // then
        assertThat(converter.apply(header + "," + file1 + "," + file2)).containsExactly(header, file1, file2);
    }

    @Test
    void noCacheChecksPathEveryTime() throws IOException {
        // given a value with several local files in one directory
        var file1 = existenceOfFile("file_1.csv");
        var file2 = existenceOfFile("file_2.csv");
        var fs = spy(directory.getFileSystem());

        // when
        toFiles(",", patternMatchFiles(fs, true, REGEX, NO_CACHE)).apply(file1 + "," + file2);

        // then
        verify(fs, times(2)).listFiles(any(Path.class), any());
        verify(fs, never()).listFiles(any(Path.class));
    }

    @Test
    void shouldNotCacheLocalDirectories() throws IOException {
        // given a value with several local files in one directory
        var file1 = existenceOfFile("file_1.csv");
        var file2 = existenceOfFile("file_2.csv");
        var fs = spy(directory.getFileSystem());

        // when
        toFiles(",", patternMatchFiles(fs, true, REGEX, Validators.DirectoryListing.caching()))
                .apply(file1 + "," + file2);

        // then local directories are listed per pattern via matchFiles, not cached
        verify(fs, times(2)).listFiles(any(Path.class), any());
        verify(fs, never()).listFiles(any(Path.class));
    }

    @Test
    void shouldCacheRemoteDirectories() throws IOException {
        // given a value with several files in one storage directory
        var fileA = existenceOfFile("a.csv");
        var fileAX = existenceOfFile("aXcsv");
        var fileB = existenceOfFile("b.csv");
        var fileBX = existenceOfFile("bXcsv");
        var storageDir = mock(StoragePath.class);
        var storageSystem = mock(StorageSystem.class);
        var fs = mock(SchemeFileSystemAbstraction.class);
        when(fs.resolve("s3://bucket/dir/")).thenReturn(storageDir);
        when(storageDir.toRealPath()).thenReturn(storageDir);
        when(storageDir.getFileSystem()).thenReturn(storageSystem);
        when(storageSystem.getPathMatcher(anyString()))
                .thenAnswer(call -> FileSystems.getDefault().getPathMatcher(call.getArgument(0)));
        when(fs.fileExists(storageDir)).thenReturn(true);
        when(fs.listFilesWithMetadata(eq(storageDir), any()))
                .thenReturn(List.of(
                        PathWithMetadata.withoutMetadata(fileA).withSize(10),
                        PathWithMetadata.withoutMetadata(fileAX).withSize(20),
                        PathWithMetadata.withoutMetadata(fileB).withSize(30),
                        PathWithMetadata.withoutMetadata(fileBX)));
        var cache = Validators.DirectoryListing.caching();

        // when
        var result = toFiles(",", patternMatchFiles(fs, true, REGEX, cache))
                .apply("s3://bucket/dir/a.csv,s3://bucket/dir/b.csv");

        // then both patterns matched against a single cached listing of the storage directory
        assertThat(result).containsExactlyInAnyOrder(fileA, fileAX, fileB, fileBX);
        verify(fs, times(1)).listFilesWithMetadata(eq(storageDir), any());

        // and the sizes of the listed files are available from the cache, where the listing reported them
        assertThat(cache.listedSize(fileA)).hasValue(10);
        assertThat(cache.listedSize(fileAX)).hasValue(20);
        assertThat(cache.listedSize(fileB)).hasValue(30);
        assertThat(cache.listedSize(fileBX)).isEmpty();
    }

    @Test
    void shouldResolveFilesAcrossDifferentDirectories() throws IOException {
        // given
        var inHome = existenceOfFile("a.csv");
        var inSub = existenceOfFile(new String[] {"sub"}, "b.csv");

        // when/then each file still resolves
        var converter = toFiles(",", patternMatchFiles(directory.getFileSystem(), true, REGEX, NO_CACHE));
        assertThat(converter.apply(inHome + "," + inSub)).containsExactly(inHome, inSub);
    }

    @Test
    void shouldFindPathsWithGlobbingPattern() throws IOException {
        // given
        var abc = existenceOfFile("abc");
        var bcd = existenceOfFile("bcd");
        var qwer0 = existenceOfFile(new String[] {"sub1"}, "qwer.0");
        var qwer1 = existenceOfFile(new String[] {"sub1", "sub2"}, "qwer.1");
        var qwer2 = existenceOfFile(new String[] {"sub2"}, "qwer.2");
        var qwer10 = existenceOfFile(new String[] {"sub1"}, "qwer.10");

        // when
        Function<String, Path[]> matcher = patternMatchFiles(directory.getFileSystem(), true, GLOB, NO_CACHE);
        Function<String, Path[]> converter = toFiles(",", matcher);
        Path[] cFiles = converter.apply(directory.homePath() + File.separator + "*c*");
        Path[] qwerFiles = converter.apply(directory.homePath() + File.separator + "**/qwer.*");

        // then
        assertThat(cFiles).containsExactly(abc, bcd);
        assertThat(qwerFiles).containsExactly(qwer0, qwer10, qwer1, qwer2);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void shouldDoExactPathMatching(boolean quoteHeader) throws IOException {
        var header = existenceOfFile("header.csv");
        var file1 = existenceOfFile("file_1.csv");
        var file3 = existenceOfFile("file_3.csv");
        var file12 = existenceOfFile("file_12.csv");

        var pathsToSplit = new StringBuilder();
        if (quoteHeader) {
            pathsToSplit
                    .append("'")
                    .append(header)
                    .append("',")
                    .append(file1)
                    .append(",")
                    .append(file3)
                    .append(",")
                    .append(file12);
        } else {
            pathsToSplit
                    .append(header)
                    .append(",")
                    .append(file1)
                    .append(",")
                    .append(file3)
                    .append(",")
                    .append(file12);
        }

        Function<String, Path[]> matcherSorted = patternMatchFiles(directory.getFileSystem(), true, NONE, NO_CACHE);
        Function<String, Path[]> matcherUnsorted = patternMatchFiles(directory.getFileSystem(), false, NONE, NO_CACHE);

        assertThat(toFiles(",", matcherSorted).apply(pathsToSplit.toString()))
                .as("sorting is ignored for exact path matching")
                .containsExactly(header, file1, file3, file12);
        assertThat(toFiles(",", matcherUnsorted).apply(pathsToSplit.toString()))
                .as("sorting is ignored for exact path matching")
                .containsExactly(header, file1, file3, file12);
    }

    private Path existenceOfFile(String name) throws IOException {
        return existenceOfFile(new String[0], name);
    }

    private Path existenceOfFile(String[] subDirs, String name) throws IOException {
        Path base = directory.homePath();
        for (String subDir : subDirs) {
            base = base.resolve(subDir);
            try {
                Files.createDirectory(base);
            } catch (FileAlreadyExistsException e) {
                // it's OK
            }
        }
        return Files.createFile(base.resolve(name));
    }
}
