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

import java.io.IOException;
import java.io.InputStream;
import java.io.PushbackInputStream;
import java.nio.ByteBuffer;
import java.nio.file.FileSystems;
import java.nio.file.Path;
import java.util.zip.ZipFile;
import org.neo4j.csv.reader.Magic;
import org.neo4j.csv.reader.Readables;
import org.neo4j.util.Preconditions;

/**
 * A {@link PositionedByteSource} that serves the decompressed bytes of a GZIP- or ZIP-compressed file,
 * inflating on the fly as reads advance. Positions and sizes are in decompressed bytes.
 * <p>
 * Compressed streams are not seekable, so reads must be sequential: a read may start at or ahead of the
 * position where previous reads ended (skipping forward), but never behind it. An instance is not
 * thread-safe and serves a single consumer.
 */
final class InflatingByteSource implements PositionedByteSource {
    private final PushbackInputStream decompressor;
    private final Magic magic;
    private final RawStream rawStream;
    private final byte[] trash = new byte[8192];
    private long served;
    private long size = -1;

    InflatingByteSource(Path path, ChannelPositionedByteSource raw, Magic compression) throws IOException {
        if (compression == Magic.ZIP && path.getFileSystem().equals(FileSystems.getDefault())) {
            // Enforce the single-file-zip rule up front, which streaming through the archive cannot do.
            try (var zipFile = new ZipFile(path.toFile())) {
                Readables.getSingleSuitableEntry(zipFile);
            }
        }
        this.rawStream = new RawStream(raw);
        PushbackInputStream decompressor = new PushbackInputStream(
                Readables.decompressingStream(rawStream, compression, path.toString()), Magic.longest());
        try {
            byte[] head = decompressor.readNBytes(Magic.longest());
            this.magic = Magic.of(head);
            decompressor.unread(head);
        } catch (Throwable t) {
            try {
                decompressor.close();
            } catch (Throwable closeFailure) {
                t.addSuppressed(closeFailure);
            }
            throw t;
        }
        this.decompressor = decompressor;
    }

    @Override
    public int read(ByteBuffer dst, long position) throws IOException {
        Preconditions.checkArgument(dst.hasArray(), "Buffer must be array-backed");
        if (position < served) {
            throw new IOException(
                    "Cannot read backwards in a compressed source (from %d back to %d)".formatted(served, position));
        }
        skip(position - served);

        int total = 0;
        while (dst.hasRemaining() && size < 0) {
            int read = readInto(dst);
            if (read == -1) {
                size = served;
            } else {
                total += read;
                served += read;
            }
        }
        if (size < 0) {
            // Look one byte ahead to learn whether the chunk just read was the last one
            int next = decompressor.read();
            if (next == -1) {
                size = served;
            } else {
                decompressor.unread(next);
            }
        }
        return total;
    }

    private void skip(long length) throws IOException {
        // Decompressors cannot seek, so skipping is inflating and discarding
        long remaining = length;
        while (remaining > 0 && size < 0) {
            int read = decompressor.read(trash, 0, (int) Math.min(remaining, trash.length));
            if (read == -1) {
                size = served;
                return;
            }
            served += read;
            remaining -= read;
        }
    }

    private int readInto(ByteBuffer dst) throws IOException {
        int read = decompressor.read(dst.array(), dst.arrayOffset() + dst.position(), dst.remaining());
        if (read > 0) {
            dst.position(dst.position() + read);
        }
        return read;
    }

    @Override
    public long size() {
        return size;
    }

    @Override
    public double compressionRatio() {
        return served == 0 ? 1.0 : (double) rawStream.position / served;
    }

    @Override
    public Magic magic() {
        return magic;
    }

    @Override
    public void close() throws IOException {
        decompressor.close();
    }

    /**
     * Serves the raw (compressed) bytes through positioned reads on the underlying source, so that
     * file-system-level instrumentation counting positioned reads observes them.
     */
    private static final class RawStream extends InputStream {
        private final ChannelPositionedByteSource source;
        private final byte[] singleByte = new byte[1];
        private long position;

        RawStream(ChannelPositionedByteSource source) {
            this.source = source;
        }

        @Override
        public int read() throws IOException {
            return read(singleByte, 0, 1) == -1 ? -1 : singleByte[0] & 0xff;
        }

        @Override
        public int read(byte[] b, int off, int len) throws IOException {
            int read = source.read(ByteBuffer.wrap(b, off, len), position);
            if (read <= 0) {
                return -1;
            }
            position += read;
            return read;
        }

        @Override
        public int available() throws IOException {
            // GZIPInputStream.readTrailer() probes available() to detect a following concatenated member;
            // reporting 0 here would make a member boundary look like the end of the source.
            long remaining = source.size() - position;
            return Math.clamp(remaining, 0, Integer.MAX_VALUE);
        }

        @Override
        public void close() throws IOException {
            source.close();
        }
    }
}
