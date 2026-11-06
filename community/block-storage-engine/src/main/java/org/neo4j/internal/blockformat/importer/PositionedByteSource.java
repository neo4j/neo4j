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

import java.io.Closeable;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Set;
import org.neo4j.csv.reader.Magic;
import org.neo4j.io.fs.FileSystemAbstraction;

/**
 * A sequence of bytes with positional reads, abstracting over how the bytes are produced: read directly
 * from a file, or produced on the fly by decompressing one.
 */
interface PositionedByteSource extends Closeable {
    /**
     * Opens a source over the given path, transparently decompressing it if its head matches a supported
     * compression {@link Magic}.
     */
    static PositionedByteSource open(FileSystemAbstraction fs, Path path) throws IOException {
        ChannelPositionedByteSource channelSource =
                new ChannelPositionedByteSource(fs.open(path, Set.of(StandardOpenOption.READ)));
        Magic magic = channelSource.magic();
        if (magic == Magic.GZIP || magic == Magic.ZIP) {
            try {
                return new InflatingByteSource(path, channelSource, magic);
            } catch (Throwable t) {
                channelSource.close();
                throw t;
            }
        }
        return channelSource;
    }

    /**
     * Reads bytes starting at {@code position} into {@code dst}.
     *
     * @param dst the buffer to read into; must be array-backed.
     * @return the number of bytes read, possibly fewer than {@code dst}'s remaining capacity; {@code 0}
     * only if the end of the source has been reached.
     */
    int read(ByteBuffer dst, long position) throws IOException;

    /**
     * @return the total number of bytes this source provides, or {@code -1} while that is not yet known
     * because the source has not been produced in full.
     */
    long size() throws IOException;

    /**
     * @return the observed compression ratio of this source - compressed bytes per decompressed byte - or
     * {@code 1.0} if this source is not compressed, or if no decompressed bytes have been served yet.
     */
    double compressionRatio();

    /**
     * @return the {@link Magic} detected at the head of this source's bytes, or {@link Magic#NONE}.
     */
    Magic magic() throws IOException;

    @Override
    void close() throws IOException;
}
