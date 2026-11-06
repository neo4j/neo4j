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
package org.neo4j.internal.blockformat.importer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.zip.GZIPOutputStream;
import java.util.zip.ZipEntry;
import java.util.zip.ZipOutputStream;
import org.junit.jupiter.api.Test;
import org.neo4j.csv.reader.Magic;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.testdirectory.TestDirectoryExtension;
import org.neo4j.test.utils.TestDirectory;

@TestDirectoryExtension
class InflatingByteSourceTest {
    @Inject
    private TestDirectory directory;

    @Inject
    private FileSystemAbstraction fs;

    @Test
    void shouldReadGzippedBytesInOddlySizedChunks() throws IOException {
        byte[] content = new byte[10_000];
        for (int i = 0; i < content.length; i++) {
            content[i] = (byte) ('a' + i % 26);
        }
        Path path = gzip("data.csv.gz", content);

        try (PositionedByteSource source = PositionedByteSource.open(fs, path)) {
            assertThat(source.size()).isEqualTo(-1);
            assertThat(readAll(source, 777)).isEqualTo(content);
            assertThat(source.size()).isEqualTo(content.length);
        }
    }

    @Test
    void shouldReadConcatenatedGzipMembers() throws IOException {
        // GZIPInputStream continues with a following member without asking the underlying stream only
        // while more than 26 compressed bytes are left in its 512-byte input buffer. Below that
        // it calls available(), which RawStream must answer with the remaining file bytes.
        // The cyclic content compresses each 54_000-byte member to ~190 bytes, so several member
        // boundaries fall inside one input buffer and one is reached with fewer than 26 bytes left.
        // Incompressible content would always leave more of the following member buffered and never
        // reach the available() check. 20 members leave members after that boundary to read.
        int memberCount = 20;
        int memberSize = 54_000;
        byte[] content = new byte[memberCount * memberSize];
        for (int i = 0; i < content.length; i++) {
            // Cyclic content compresses well.
            content[i] = (byte) ('a' + i % 26);
        }
        Path path = gzipMembers("data.csv.gz", content, memberCount);

        try (PositionedByteSource source = PositionedByteSource.open(fs, path)) {
            assertThat(readAll(source, 777)).isEqualTo(content);
            assertThat(source.size()).isEqualTo(content.length);
        }
    }

    @Test
    void shouldReadUncompressedFileThroughChannelSource() throws IOException {
        Path path = directory.file("data.csv");
        Files.writeString(path, "a,b\nc,d\n", StandardCharsets.UTF_8);

        try (PositionedByteSource source = PositionedByteSource.open(fs, path)) {
            assertThat(source).isInstanceOf(ChannelPositionedByteSource.class);
            assertThat(source.size()).isEqualTo(8);
            assertThat(readAll(source, 3)).isEqualTo("a,b\nc,d\n".getBytes(StandardCharsets.UTF_8));
        }
    }

    @Test
    void shouldSkipForward() throws IOException {
        byte[] content = "0123456789abcdefghijklmnopqrstuvwxyz".getBytes(StandardCharsets.UTF_8);
        Path path = gzip("data.csv.gz", content);

        try (PositionedByteSource source = PositionedByteSource.open(fs, path)) {
            ByteBuffer buffer = ByteBuffer.allocate(5);
            assertThat(source.read(buffer, 10)).isEqualTo(5);
            buffer.flip();
            assertThat(StandardCharsets.UTF_8.decode(buffer).toString()).isEqualTo("abcde");
        }
    }

    @Test
    void shouldThrowOnBackwardRead() throws IOException {
        Path path = gzip("data.csv.gz", "0123456789".getBytes(StandardCharsets.UTF_8));

        try (PositionedByteSource source = PositionedByteSource.open(fs, path)) {
            assertThat(source.read(ByteBuffer.allocate(4), 0)).isEqualTo(4);
            assertThatThrownBy(() -> source.read(ByteBuffer.allocate(4), 2))
                    .isInstanceOf(IOException.class)
                    .hasMessageContaining("Cannot read backwards");
        }
    }

    @Test
    void shouldReadSingleEntryZip() throws IOException {
        byte[] content = "a,b,c\n".repeat(100).getBytes(StandardCharsets.UTF_8);
        Path path = zip("data.csv.zip", new String[][] {{"__MACOSX/data.csv", "junk"}, {"data.csv", null}}, content);

        try (PositionedByteSource source = PositionedByteSource.open(fs, path)) {
            assertThat(readAll(source, 64)).isEqualTo(content);
        }
    }

    @Test
    void shouldRejectZipWithMultipleSuitableEntries() throws IOException {
        byte[] content = "a,b,c\n".getBytes(StandardCharsets.UTF_8);
        Path path = zip("data.csv.zip", new String[][] {{"one.csv", null}, {"two.csv", null}}, content);

        assertThatThrownBy(() -> PositionedByteSource.open(fs, path))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("Only a single file per zip file is supported");
    }

    @Test
    void shouldDetectContentMagicThroughCompression() throws IOException {
        byte[] content = "a,b\n".getBytes(StandardCharsets.UTF_8);
        byte[] withBom = new byte[3 + content.length];
        withBom[0] = (byte) 0xEF;
        withBom[1] = (byte) 0xBB;
        withBom[2] = (byte) 0xBF;
        System.arraycopy(content, 0, withBom, 3, content.length);
        Path path = gzip("data.csv.gz", withBom);

        try (PositionedByteSource source = PositionedByteSource.open(fs, path)) {
            assertThat(source.magic()).isEqualTo(Magic.BOM_UTF_8);
        }
    }

    @Test
    void shouldHandleEmptyGzip() throws IOException {
        Path path = gzip("data.csv.gz", new byte[0]);

        try (PositionedByteSource source = PositionedByteSource.open(fs, path)) {
            assertThat(source.magic()).isEqualTo(Magic.NONE);
            assertThat(source.read(ByteBuffer.allocate(16), 0)).isEqualTo(0);
            assertThat(source.size()).isEqualTo(0);
        }
    }

    @Test
    void compressionRatioBeforeReadingIsUnknown() throws IOException {
        byte[] content = "a,b,c\n".repeat(100).getBytes(StandardCharsets.UTF_8);
        Path path = gzip("data.csv.gz", content);

        try (PositionedByteSource source = PositionedByteSource.open(fs, path)) {
            // Unknown, but must not be 0
            assertThat(source.compressionRatio()).isEqualTo(1.0);
        }
    }

    @Test
    void compressionRatioAfterReadingIsEstimated() throws IOException {
        byte[] content = "a,b,c\n".repeat(100).getBytes(StandardCharsets.UTF_8);
        Path path = gzip("data.csv.gz", content);

        try (PositionedByteSource source = PositionedByteSource.open(fs, path)) {
            readAll(source, 64);
            assertThat(source.compressionRatio()).isLessThan(1.0).isGreaterThan(0.0);
        }
    }

    private Path gzip(String name, byte[] content) throws IOException {
        Path path = directory.file(name);
        try (OutputStream out = new GZIPOutputStream(Files.newOutputStream(path))) {
            out.write(content);
        }
        return path;
    }

    /**
     * Writes {@code content} as {@code memberCount} equal-sized, consecutively concatenated gzip members.
     */
    private Path gzipMembers(String name, byte[] content, int memberCount) throws IOException {
        Path path = directory.file(name);
        int memberSize = content.length / memberCount;
        try (OutputStream out = Files.newOutputStream(path)) {
            for (int member = 0; member < memberCount; member++) {
                ByteArrayOutputStream memberBytes = new ByteArrayOutputStream();
                try (GZIPOutputStream gzip = new GZIPOutputStream(memberBytes)) {
                    gzip.write(content, member * memberSize, memberSize);
                }
                out.write(memberBytes.toByteArray());
            }
        }
        return path;
    }

    /**
     * @param entryNamesAndContent entries to write; a {@code null} content writes the shared
     * {@code content} argument, anything else is written as UTF-8.
     */
    private Path zip(String name, String[][] entryNamesAndContent, byte[] content) throws IOException {
        Path path = directory.file(name);
        try (ZipOutputStream out = new ZipOutputStream(Files.newOutputStream(path))) {
            for (String[] entry : entryNamesAndContent) {
                out.putNextEntry(new ZipEntry(entry[0]));
                byte[] bytes = entry[1] != null ? entry[1].getBytes(StandardCharsets.UTF_8) : content;
                out.write(bytes);
                out.closeEntry();
            }
        }
        return path;
    }

    private static byte[] readAll(PositionedByteSource source, int chunkSize) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        ByteBuffer buffer = ByteBuffer.allocate(chunkSize);
        long position = 0;
        while (true) {
            buffer.clear();
            int read = source.read(buffer, position);
            if (read <= 0) {
                break;
            }
            out.write(buffer.array(), 0, read);
            position += read;
        }
        return out.toByteArray();
    }
}
