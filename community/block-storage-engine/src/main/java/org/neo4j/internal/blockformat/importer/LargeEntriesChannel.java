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
import java.util.concurrent.atomic.AtomicLong;
import org.neo4j.internal.blockformat.importer.EntitiesToImportLater.Codec;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.fs.StoreChannel;

/**
 * A temporary channel for writing large entity IR records into
 */
public class LargeEntriesChannel implements Closeable {

    public static final int RECORD_SIZE = Byte.BYTES + Long.BYTES + Integer.BYTES;

    private final AtomicLong nextPosition = new AtomicLong();

    private final StoreChannel channel;

    public LargeEntriesChannel(ImportFilesDataManager filesDataManager) throws IOException {
        this.channel = filesDataManager.fileSystem().write(filesDataManager.pathForLargeValues());
    }

    public LargeEntriesChannel(FileSystemAbstraction fs, Path largeEntriesPath) throws IOException {
        this.channel = fs.write(largeEntriesPath);
    }

    /**
     * Writes the compact IR record for a large entry into a buffer for writing to an IR file
     * @param irBuffer the buffer to write into
     * @param position the position of the full IR record in the large entries channel
     * @param size the size of the full IR record
     */
    public static void writeEntry(ByteBuffer irBuffer, long position, int size) {
        irBuffer.put(Codec.LARGE_ENTRY_HEADER_FLAG).putLong(position).putInt(size);
    }

    /**
     * Writes the compact IR record for a large entry into a buffer for writing to an IR file
     * @param offsetInBuffer the offset in the buffer to write the compact IR record
     * @param irBuffer the buffer to write into
     * @param position the position of the full IR record in the large entries channel
     * @param size the size of the full IR record
     */
    public static void writeEntry(ByteBuffer irBuffer, int offsetInBuffer, long position, int size) {
        irBuffer.put(offsetInBuffer, Codec.LARGE_ENTRY_HEADER_FLAG)
                .putLong(offsetInBuffer + Byte.BYTES, position)
                .putInt(offsetInBuffer + Byte.BYTES + Long.BYTES, size);
    }

    /**
     * Writes the full IR record into the large entries channel
     * @param temporaryLargeBuffer the full IR record encoded in a buffer
     * @return the position of full IR record in the channel
     * @throws IOException if unable to write the full IR record
     */
    public long write(ByteBuffer temporaryLargeBuffer) throws IOException {
        long position = nextPosition.getAndAdd(temporaryLargeBuffer.limit());
        channel.writeAll(temporaryLargeBuffer, position);
        return position;
    }

    /**
     * Reads the full IR record from the channel
     * @param irBuffer the buffer that contains the compact IR record
     * @return a buffer that contains the full IR record
     * @throws IOException if unable to read the full IR record
     */
    public ByteBuffer read(ByteBuffer irBuffer) throws IOException {
        byte headerByte = irBuffer.get();
        assert (headerByte | Codec.LARGE_ENTRY_HEADER_FLAG) == Codec.LARGE_ENTRY_HEADER_FLAG;
        long position = irBuffer.getLong();
        int size = irBuffer.getInt();
        ByteBuffer largeEntryBuffer = ByteBuffer.allocate(size);
        channel.readAll(largeEntryBuffer, position);
        return largeEntryBuffer.flip();
    }

    @Override
    public void close() throws IOException {
        channel.close();
    }
}
