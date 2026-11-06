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

import static java.lang.Math.toIntExact;
import static org.neo4j.io.ByteUnit.kibiBytes;
import static org.neo4j.io.ByteUnit.mebiBytes;
import static org.neo4j.io.pagecache.PagedFile.PF_SHARED_WRITE_LOCK;
import static org.neo4j.io.pagecache.PagedFile.PF_TRANSIENT;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import org.neo4j.function.ThrowingSupplier;
import org.neo4j.internal.batchimport.cache.LongArray;
import org.neo4j.internal.batchimport.cache.NumberArrayFactories;
import org.neo4j.internal.helpers.collection.LfuCache;
import org.neo4j.io.IOUtils;
import org.neo4j.io.fs.StoreChannel;
import org.neo4j.io.memory.ByteBuffers;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.io.pagecache.PageCursor;
import org.neo4j.io.pagecache.PagedFile;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.util.FeatureToggles;
import org.neo4j.util.Preconditions;

interface RelationshipsIRGrouping extends AutoCloseable {

    int IR_MARKER_NUM_LONGS = 6;
    int IR_MARKER_RECORD_SIZE = IR_MARKER_NUM_LONGS * Long.BYTES;

    int MAX_BUFFER_SIZE = 1 << 30;

    int CHANNEL_READ_RECORD_COUNT = FeatureToggles.getInteger(
            RelationshipsIRGrouping.class, "channelReadRecordCount", (int) mebiBytes(16) / IR_MARKER_RECORD_SIZE);

    interface Writer extends AutoCloseable {
        /**
         * Update the IR record tracking with the provided arguments and returns the slot used to record the information
         */
        long set(
                long previousIrSlot,
                long idInIr,
                long startNodeId,
                long endNodeId,
                long typeAndPropertiesSize,
                long propertiesPtr)
                throws IOException;

        @Override
        default void close() throws IOException {
            // do what thou whilst
        }
    }

    interface Reader extends AutoCloseable {
        /**
         * Gets the IR record information at the slot provided. <strong>NOTE</strong> the array returned is reused between
         * subsequent get calls and so must <strong>NOT</strong> be used after the get-call without copying first.
         */
        long[] get(long irSlot) throws IOException;

        @Override
        default void close() throws IOException {
            // do what thou whilst
        }
    }

    Reader reader() throws IOException;

    Writer writer() throws IOException;

    @Override
    void close() throws IOException;

    /**
     * Returns an IR grouping store backed by a {@link LongArray}
     */
    static RelationshipsIRGrouping arrayBackedGrouping(int relationshipsPerRange, MemoryTracker memoryTracker) {
        return new RelationshipsIRGrouping() {

            private static final int MIN_IR_RECORDS_PER_CHUNK = 1024;
            private static final int MAX_IR_RECORDS_PER_CHUNK = 10 * 1024 * 1024;

            private final LongArray irPositions = NumberArrayFactories.OFF_HEAP.newDynamicLongArray(
                    Math.clamp(relationshipsPerRange, MIN_IR_RECORDS_PER_CHUNK, MAX_IR_RECORDS_PER_CHUNK)
                            * IR_MARKER_NUM_LONGS,
                    0,
                    memoryTracker);

            private long nextRecordSlot;

            @Override
            public Writer writer() {
                return (previousIrSlot, idInIr, startNodeId, endNodeId, typeAndPropertiesSize, propertiesPtr) -> {
                    long irSlot = nextRecordSlot++;
                    long irPosition = irSlot * IR_MARKER_NUM_LONGS;
                    irPositions.set(irPosition++, previousIrSlot);
                    irPositions.set(irPosition++, idInIr);
                    irPositions.set(irPosition++, startNodeId);
                    irPositions.set(irPosition++, endNodeId);
                    irPositions.set(irPosition++, typeAndPropertiesSize);
                    irPositions.set(irPosition, propertiesPtr);
                    return irSlot;
                };
            }

            @Override
            public Reader reader() {
                var recordArray = new long[IR_MARKER_NUM_LONGS];
                return irSlot -> {
                    long irPosition = irSlot * IR_MARKER_NUM_LONGS;
                    recordArray[0] = irPositions.get(irPosition++);
                    recordArray[1] = irPositions.get(irPosition++);
                    recordArray[2] = irPositions.get(irPosition++);
                    recordArray[3] = irPositions.get(irPosition++);
                    recordArray[4] = irPositions.get(irPosition++);
                    recordArray[5] = irPositions.get(irPosition);
                    return recordArray;
                };
            }

            @Override
            public void close() {
                irPositions.close();
            }
        };
    }

    interface AdaptiveLifecycle {
        StoreChannel createChannel() throws IOException;

        void onWritingComplete() throws IOException;

        void onReadingComplete() throws IOException;
    }

    /**
     * Returns an IR grouping store backed by a {@link org.neo4j.io.fs.StoreChannel} on the filesystem
     */
    static RelationshipsIRGrouping adaptiveGrouping(
            AdaptiveLifecycle adaptiveLifecycle, int offHeapAllowedForRange, MemoryTracker memoryTracker)
            throws IOException {
        return new RelationshipsIRGrouping() {

            private final long[] recordArray = new long[IR_MARKER_NUM_LONGS];

            private long nextRecordSlot;

            private StoreChannel channel;

            private ByteBuffer irBuffer;

            @Override
            public Writer writer() {
                var bufferSize = Math.max(offHeapAllowedForRange, (int) kibiBytes(1));
                irBuffer = ByteBuffers.allocateDirect(bufferSize, ByteOrder.LITTLE_ENDIAN, memoryTracker);
                return new Writer() {
                    @Override
                    public long set(
                            long previousIrSlot,
                            long idInIr,
                            long startNodeId,
                            long endNodeId,
                            long typeAndPropertiesSize,
                            long propertiesPtr)
                            throws IOException {
                        if (irBuffer.remaining() < IR_MARKER_RECORD_SIZE) {
                            //noinspection resource
                            channel().writeAll(irBuffer.flip());
                            irBuffer.clear();
                        }

                        irBuffer.putLong(previousIrSlot)
                                .putLong(idInIr)
                                .putLong(startNodeId)
                                .putLong(endNodeId)
                                .putLong(typeAndPropertiesSize)
                                .putLong(propertiesPtr);
                        return nextRecordSlot++;
                    }

                    @Override
                    public void close() throws IOException {
                        try {
                            if (nextRecordSlot == 0) {
                                releaseBuffer();
                                return;
                            }

                            if (channel == null) {
                                irBuffer.flip();
                            } else {
                                if (irBuffer.position() > 0) {
                                    channel.writeAll(irBuffer.flip());
                                    channel.flush();
                                    channel.position(0);
                                }

                                releaseBuffer();
                            }
                        } finally {
                            adaptiveLifecycle.onWritingComplete();
                        }
                    }
                };
            }

            @Override
            public Reader reader() throws IOException {
                if (nextRecordSlot == 0) {
                    return irSlot -> {
                        throw new IllegalStateException("Unable to read any IR records as none were written");
                    };
                }

                if (irBuffer == null) {
                    assert channel != null;
                    return lfuBackedReader();
                } else {
                    return bufferBackedReader();
                }
            }

            @Override
            public void close() throws IOException {
                IOUtils.closeAll(this::releaseBuffer, channel);
            }

            private void releaseBuffer() {
                if (irBuffer != null) {
                    ByteBuffers.releaseBuffer(irBuffer, memoryTracker);
                    irBuffer = null;
                }
            }

            private StoreChannel channel() throws IOException {
                if (channel == null) {
                    channel = adaptiveLifecycle.createChannel();
                }

                return channel;
            }

            private Reader bufferBackedReader() throws IOException {
                return new Reader() {
                    @Override
                    public long[] get(long irSlot) {
                        return fillFromBuffer(
                                irBuffer.position(Math.toIntExact(irSlot * IR_MARKER_RECORD_SIZE)), recordArray);
                    }

                    @Override
                    public void close() throws IOException {
                        releaseBuffer();
                        adaptiveLifecycle.onReadingComplete();
                    }
                };
            }

            private Reader lfuBackedReader() {
                long totalIrChannelSize = nextRecordSlot * IR_MARKER_RECORD_SIZE;
                int chunkSize = CHANNEL_READ_RECORD_COUNT * IR_MARKER_RECORD_SIZE;
                var irCache = new LfuCache<Long, ByteBuffer>(
                        "RelationshipsIRGroupingChannelLoader",
                        Math.max(1, Math.ceilDiv(offHeapAllowedForRange, chunkSize)),
                        (slot, buffer) -> ByteBuffers.releaseBuffer(buffer, memoryTracker));

                return new Reader() {
                    @Override
                    public long[] get(long irSlot) throws IOException {
                        return fillFromBuffer(chunk(irSlot).position(chunkOffset(irSlot)), recordArray);
                    }

                    @Override
                    public void close() throws IOException {
                        irCache.clear();
                        adaptiveLifecycle.onReadingComplete();
                    }

                    private long chunkIndex(long slotIx) {
                        return slotIx / CHANNEL_READ_RECORD_COUNT;
                    }

                    private int chunkOffset(long slotIx) {
                        return (int) (slotIx % CHANNEL_READ_RECORD_COUNT) * IR_MARKER_RECORD_SIZE;
                    }

                    private ByteBuffer chunk(long irSlot) throws IOException {
                        try {
                            return irCache.computeIfAbsent(chunkIndex(irSlot), chunkId -> {
                                try {
                                    var chunkBuffer = ByteBuffers.allocateDirect(
                                            chunkSize, ByteOrder.LITTLE_ENDIAN, memoryTracker);
                                    long position = chunkId * chunkSize;
                                    chunkBuffer.limit(toIntExact(Math.min(totalIrChannelSize - position, chunkSize)));
                                    channel.readAll(chunkBuffer, position);
                                    return chunkBuffer;
                                } catch (IOException ex) {
                                    throw new UncheckedIOException(ex);
                                }
                            });
                        } catch (UncheckedIOException ex) {
                            throw ex.getCause();
                        }
                    }
                };
            }

            private long[] fillFromBuffer(ByteBuffer buffer, long[] result) {
                result[0] = buffer.getLong();
                result[1] = buffer.getLong();
                result[2] = buffer.getLong();
                result[3] = buffer.getLong();
                result[4] = buffer.getLong();
                result[5] = buffer.getLong();
                return result;
            }
        };
    }

    /**
     * Returns an IR grouping store backed by a {@link PageCache}
     */
    static RelationshipsIRGrouping pageCacheBackedGrouping(
            ThrowingSupplier<PagedFile, IOException> pagedFileSupplier, CursorContext cursorContext)
            throws IOException {
        var pagedFile = pagedFileSupplier.get();
        int payloadSize = pagedFile.payloadSize();
        int recordsPerPage = payloadSize / IR_MARKER_RECORD_SIZE;
        return new RelationshipsIRGrouping() {

            private final PageCursor cursor = openIrCursor(pagedFile, recordsPerPage, cursorContext);

            private long nextRecordSlot;

            @Override
            public Writer writer() {
                return (previousIrSlot, idInIr, startNodeId, endNodeId, typeAndPropertiesSize, propertiesPtr) -> {
                    long irSlot = nextRecordSlot++;
                    positionCursor(irSlot);
                    cursor.putLong(previousIrSlot);
                    cursor.putLong(idInIr);
                    cursor.putLong(startNodeId);
                    cursor.putLong(endNodeId);
                    cursor.putLong(typeAndPropertiesSize);
                    cursor.putLong(propertiesPtr);
                    checkBounds(irSlot);
                    return irSlot;
                };
            }

            @Override
            public Reader reader() {
                var recordArray = new long[IR_MARKER_NUM_LONGS];
                return irSlot -> {
                    positionCursor(irSlot);
                    recordArray[0] = cursor.getLong();
                    recordArray[1] = cursor.getLong();
                    recordArray[2] = cursor.getLong();
                    recordArray[3] = cursor.getLong();
                    recordArray[4] = cursor.getLong();
                    recordArray[5] = cursor.getLong();
                    checkBounds(irSlot);
                    return recordArray;
                };
            }

            @Override
            public void close() throws IOException {
                IOUtils.closeAll(cursor, pagedFile);
            }

            private void positionCursor(long irSlot) throws IOException {
                long pageId = irSlot / recordsPerPage;
                int pageOffset = (int) ((irSlot % recordsPerPage) * IR_MARKER_RECORD_SIZE);
                if (!cursor.next(pageId)) {
                    cursor.checkAndClearCursorException();
                    throw new IOException("Unable to access page " + pageId + " holding IR record " + irSlot);
                }
                cursor.setOffset(pageOffset);
            }

            private void checkBounds(long irSlot) throws IOException {
                if (cursor.checkAndClearBoundsFlag()) {
                    throw new IOException("IR record " + irSlot + " does not fit within the page payload of "
                            + payloadSize + " bytes");
                }
            }

            private static PageCursor openIrCursor(PagedFile pagedFile, int recordsPerPage, CursorContext cursorContext)
                    throws IOException {
                try {
                    Preconditions.checkArgument(
                            recordsPerPage > 0,
                            "A page payload of %d bytes cannot hold an IR record of %d bytes",
                            pagedFile.payloadSize(),
                            IR_MARKER_RECORD_SIZE);
                    return pagedFile.io(0, PF_TRANSIENT | PF_SHARED_WRITE_LOCK, cursorContext);
                } catch (Throwable e) {
                    pagedFile.close();
                    throw e;
                }
            }
        };
    }
}
