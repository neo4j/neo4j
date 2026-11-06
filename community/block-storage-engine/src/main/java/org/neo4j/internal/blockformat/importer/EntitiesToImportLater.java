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

import static java.lang.Math.clamp;
import static java.lang.Math.floorDiv;

import java.io.Closeable;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.LongAdder;
import java.util.concurrent.locks.LockSupport;
import org.eclipse.collections.api.factory.Lists;
import org.neo4j.batchimport.api.InputIterator;
import org.neo4j.batchimport.api.input.InputChunk;
import org.neo4j.batchimport.api.input.InputEntityVisitor;
import org.neo4j.function.ThrowingAction;
import org.neo4j.internal.blockformat.BlockByteBuffer;
import org.neo4j.internal.blockformat.GraphUpdates;
import org.neo4j.internal.blockformat.PropertyValueFormat;
import org.neo4j.io.IOUtils;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.fs.StoreChannel;
import org.neo4j.io.memory.ByteBuffers;
import org.neo4j.memory.EmptyMemoryTracker;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.util.Preconditions;
import org.neo4j.values.storable.Value;

/**
 * Intermediary store for bucket-sorting entities and their data. Data is written using the {@link BaseWriter}
 * where the data ends up in one of the buckets, based on some ID deciding which bucket.
 * Later the data can be {@link #read(int) read} one bucket at a time.
 */
abstract class EntitiesToImportLater<C extends EntitiesToImportLater.Codec> implements Closeable {

    final Range[] ranges;
    final int chunkSize;
    final NodeIdRange nodeIdRange;
    final LongAdder count = new LongAdder();
    final AtomicReference<Throwable> writeError = new AtomicReference<>();
    final LargeEntriesChannel largeEntries;
    private final GraphUpdates.VersionCustomizations versionCustomizations;

    EntitiesToImportLater(
            FileSystemAbstraction fs,
            Path baseFile,
            GraphUpdates.VersionCustomizations versionCustomizations,
            NodeIdRange nodeIdRange,
            int chunkSize,
            MemoryTracker memoryTracker)
            throws IOException {
        this.nodeIdRange = nodeIdRange;
        this.ranges = new Range[nodeIdRange.numRanges()];
        this.chunkSize = chunkSize;
        this.largeEntries = new LargeEntriesChannel(fs, baseFile.resolveSibling(baseFile.getFileName() + "-large"));
        this.versionCustomizations = versionCustomizations;
        initRanges(fs, baseFile, memoryTracker);
    }

    private void initRanges(FileSystemAbstraction fs, Path baseFile, MemoryTracker memoryTracker) throws IOException {
        int maxNumBuffers = NodeIdRange.MAX_NUM_RANGES;
        int numBuffersPerRange = clamp(floorDiv(maxNumBuffers, nodeIdRange.numRanges()), 1, 5);

        for (int rangeIndex = 0; rangeIndex < nodeIdRange.numRanges(); rangeIndex++) {
            NodeIdRange.Range range = nodeIdRange.range(rangeIndex);
            Path rangePath = rangeFileName(baseFile, range);
            ranges[rangeIndex] = new Range(
                    fs, rangePath, chunkSize, rangeIndex, numBuffersPerRange, this::healthCheck, memoryTracker);
        }
    }

    private Path rangeFileName(Path baseFile, NodeIdRange.Range range) {
        var rangeFileName =
                baseFile.getFileName().toString() + "-range-" + range.fromInclusive() + '-' + range.toExclusive();
        return baseFile.resolveSibling(rangeFileName);
    }

    private void healthCheck() throws IOException {
        Throwable error = writeError.get();
        if (error != null) {
            if (error instanceof IOException ioe) {
                throw ioe;
            }
            throw new IOException(error);
        }
    }

    Range range(long id) {
        return ranges[rangeIndex(id)];
    }

    private int rangeIndex(long id) {
        return (int) (id / nodeIdRange.numNodesPerRange());
    }

    long count() {
        return count.sum();
    }

    abstract C newCodec();

    InputIterator read(int rangeIndex) throws IOException {
        var range = ranges[rangeIndex];
        return new InputIterator() {
            private final StoreChannel readChannel = range.openReadChannel();
            private final AtomicBoolean noticedEnd = new AtomicBoolean();
            private long nextChunkPosition;

            @Override
            public InputChunk newChunk() {
                return new Chunk(chunkSize, newCodec(), largeEntries);
            }

            @Override
            public synchronized boolean next(InputChunk chunk) {
                if (noticedEnd.get()) {
                    return false;
                }
                var ourChunk = (Chunk) chunk;
                ourChunk.fillFrom(readChannel, nextChunkPosition, noticedEnd);
                nextChunkPosition += chunkSize;
                return true;
            }

            @Override
            public void close() throws IOException {
                range.close();
            }
        };
    }

    InputIterator readAll() {
        return new InputIterator() {
            private int index = -1;
            private InputIterator current;

            @Override
            public InputChunk newChunk() {
                return new Chunk(chunkSize, newCodec(), largeEntries);
            }

            @Override
            public synchronized boolean next(InputChunk chunk) throws IOException {
                while (index < ranges.length) {
                    if (current == null) {
                        if (index + 1 >= ranges.length) {
                            break;
                        }
                        current = read(++index);
                    }
                    if (current.next(chunk)) {
                        return true;
                    }
                    current = null;
                }
                return false;
            }

            @Override
            public void close() {}
        };
    }

    protected static Value decodeValue(ByteBuffer buffer) {
        return PropertyValueFormat.readStandalone(BlockByteBuffer.wrap(buffer.duplicate()));
    }

    /**
     * The interaction point for writing relationships.
     */
    class BaseWriter implements AutoCloseable {
        final C codec;
        private final StandaloneKeyValueEncoding keyValueEncoding =
                new StandaloneKeyValueEncoding(versionCustomizations);

        BaseWriter() {
            this.codec = newCodec();
        }

        int write(int size, long rangeDecidingId) throws IOException {
            try {
                @SuppressWarnings("resource")
                var range = range(rangeDecidingId);
                if (size + InternalBuffer.CHUNK_HEADER_SIZE > chunkSize) {
                    // Write to an external simple append buffer/channel (these should be very rare)
                    ByteBuffer temporaryLargeBuffer = ByteBuffer.allocate(size);
                    codec.encode(temporaryLargeBuffer, 0);
                    assert (temporaryLargeBuffer.get(0) & Codec.LARGE_ENTRY_HEADER_FLAG) == 0;
                    long position = largeEntries.write(temporaryLargeBuffer);
                    // And write a pointer to it in the chunk
                    try (WriteCompletion completion = range.allocateSpace(LargeEntriesChannel.RECORD_SIZE)) {
                        LargeEntriesChannel.writeEntry(
                                completion.internalBuffer().buffer, completion.offset, position, size);
                    }
                } else {
                    try (WriteCompletion completion = range.allocateSpace(size)) {
                        ByteBuffer buffer = completion.internalBuffer().buffer;
                        codec.encode(buffer, completion.offset());
                        assert (buffer.get(completion.offset) & Codec.LARGE_ENTRY_HEADER_FLAG) == 0;
                    }
                }
                count.increment();
                return range.rangeIndex;
            } catch (Throwable e) {
                writeError.compareAndSet(null, e);
                throw e;
            }
        }

        ByteBuffer encodeProperties(Iterable<InputProperty> rawProperties) {
            return keyValueEncoding.encodeProperties(rawProperties);
        }

        ByteBuffer encodeSingleValue(Value value) {
            return keyValueEncoding.encodeSingleValue(value);
        }

        @Override
        public void close() {}
    }

    abstract static class Codec {
        static final byte LARGE_ENTRY_HEADER_FLAG = (byte) 0b10000000;
        static final byte NODE_MARKER_HEADER_FLAG = (byte) 0b01000000;
        static final byte RECORD_TYPE_MASK = (byte) 0b11000000;

        /**
         * The msb bit in the first byte must be left as 0 (it's reserved).
         */
        abstract void encode(ByteBuffer buffer, int offset);

        abstract void decode(ByteBuffer buffer, InputEntityVisitor visitor) throws IOException;
    }

    static void decodeRawProperties(ByteBuffer properties, InputEntityVisitor visitor) {
        StandaloneKeyValueEncoding.decodeRawProperties(properties, visitor);
    }

    static class Chunk implements InputChunk {
        private final ByteBuffer buffer;
        private final Codec reader;
        private final LargeEntriesChannel largeEntries;

        private boolean newChunk;
        private StoreChannel readChannel;
        private long positionToRead;
        private AtomicBoolean noticedEnd;

        Chunk(int chunkSize, Codec reader, LargeEntriesChannel largeEntries) {
            this.buffer = ByteBuffer.allocate(chunkSize);
            this.reader = reader;
            this.largeEntries = largeEntries;
        }

        @Override
        public boolean next(InputEntityVisitor visitor) throws IOException {
            if (newChunk) {
                newChunk = false;
                try {
                    readChannel.readAll(buffer.clear(), positionToRead);
                    buffer.flip();
                    int chunkSize = buffer.getInt();
                    buffer.limit(buffer.position() + chunkSize);
                } catch (IllegalStateException e) {
                    noticedEnd.set(true);
                    return false;
                }
            }
            if (buffer.remaining() <= 0) {
                return false;
            }

            byte headerPeek = buffer.get(buffer.position());
            if ((headerPeek & Codec.LARGE_ENTRY_HEADER_FLAG) != 0) {
                reader.decode(largeEntries.read(buffer), visitor);
            } else {
                reader.decode(buffer, visitor);
            }
            return true;
        }

        void fillFrom(StoreChannel readChannel, long positionToRead, AtomicBoolean noticedEnd) {
            this.readChannel = readChannel;
            this.positionToRead = positionToRead;
            this.noticedEnd = noticedEnd;
            this.newChunk = true;
        }

        @Override
        public void close() {
            ByteBuffers.releaseBuffer(buffer, EmptyMemoryTracker.INSTANCE);
        }
    }

    @Override
    public void close() throws IOException {
        IOUtils.closeAll(Lists.mutable.<Closeable>of(ranges).with(largeEntries));
    }

    /**
     * Represents relationships that fall in a certain range of node IDs.
     * Basically a {@link StoreChannel} and some means of buffering written relationship data and flushing on full.
     */
    static final class Range implements Closeable {

        private final AtomicLong nextWriteChannelPosition = new AtomicLong();

        private final StoreChannel writeChannel;
        private final Path path;
        final WriteBuffer sharedWriteBuffer;
        private final FileSystemAbstraction fs;
        final int rangeIndex;

        private boolean writingPhase = true;

        Range(
                FileSystemAbstraction fs,
                Path path,
                int chunkSize,
                int rangeIndex,
                int numBuffers,
                ThrowingAction<IOException> healthCheck,
                MemoryTracker memoryTracker)
                throws IOException {
            this.fs = fs;
            this.rangeIndex = rangeIndex;
            this.writeChannel = fs.write(path);
            this.path = path;
            this.sharedWriteBuffer = new WriteBuffer(this, chunkSize, numBuffers, healthCheck, memoryTracker);
        }

        StoreChannel openReadChannel() throws IOException {
            Preconditions.checkState(writingPhase, "Attempting to open a second read channel");
            writingPhase = false;
            sharedWriteBuffer.forceFlushAll();
            closeWriters();
            return fs.read(path);
        }

        @Override
        public void close() throws IOException {
            try {
                closeWriters();
            } finally {
                fs.deleteFile(path);
            }
        }

        void write(ByteBuffer buffer) throws IOException {
            long position = nextWriteChannelPosition.getAndAdd(buffer.capacity());
            writeChannel.writeAll(buffer.position(buffer.capacity()).flip(), position);
        }

        WriteCompletion allocateSpace(int size) throws IOException {
            return sharedWriteBuffer.allocateSpace(size);
        }

        private void closeWriters() throws IOException {
            IOUtils.closeAll(sharedWriteBuffer, writeChannel);
        }
    }

    /**
     * Basically a {@link ByteBuffer} with {@link AtomicLong} for position.
     */
    private static class InternalBuffer implements Closeable {
        private static final int CHUNK_HEADER_SIZE = Integer.BYTES;

        private final AtomicInteger position = new AtomicInteger();
        private final AtomicInteger writtenPosition = new AtomicInteger();

        private final Range range;
        private final int bufferIndex;
        private final MemoryTracker memoryTracker;
        private ByteBuffer buffer;

        InternalBuffer(Range range, int chunkSize, int bufferIndex, MemoryTracker memoryTracker) {
            this.range = range;
            this.bufferIndex = bufferIndex;
            this.memoryTracker = memoryTracker;

            memoryTracker.allocateHeap(chunkSize);
            this.buffer = ByteBuffer.allocate(chunkSize);
            initialize();
        }

        private void initialize() {
            buffer.clear().putInt(0);
            writtenPosition.set(CHUNK_HEADER_SIZE);
            position.set(CHUNK_HEADER_SIZE);
        }

        private void forceFlush() throws IOException {
            var targetPosition = writtenPosition.get();
            if (targetPosition > CHUNK_HEADER_SIZE) {
                doFlush(targetPosition);
            }
        }

        private void internalFlushBuffer(int targetPosition) throws IOException {
            while (writtenPosition.get() != targetPosition) {
                LockSupport.parkNanos(1_000);
            }

            doFlush(targetPosition);
        }

        private void doFlush(int targetPosition) throws IOException {
            // Ths size of the chunk is w/o the size field. Also, the full chunk is always
            // written even if the end is empty and that's to help concurrent reading of chunks.
            buffer.putInt(0, targetPosition - CHUNK_HEADER_SIZE);
            range.write(buffer.position(buffer.capacity()).flip());
            initialize();
        }

        void registerWritten(int size) {
            writtenPosition.addAndGet(size);
        }

        @Override
        public void close() throws IOException {
            if (buffer == null) {
                return;
            }

            try {
                forceFlush();
            } finally {
                memoryTracker.releaseHeap(buffer.capacity());
                buffer = null;
            }
        }
    }

    /**
     * Write buffer, that is in reality one or more {@link InternalBuffer} so that filling one
     * atomically flips over to the next buffer so that writers won't need to contend so much on flushing.
     */
    private static final class WriteBuffer implements Closeable {
        private final int chunkSize;
        private final InternalBuffer[] internalBuffers;
        private final ThrowingAction<IOException> healthCheck;
        private final AtomicInteger currentBufferIndex = new AtomicInteger(0);

        WriteBuffer(
                Range range,
                int chunkSize,
                int numBuffers,
                ThrowingAction<IOException> healthCheck,
                MemoryTracker memoryTracker) {
            this.internalBuffers = new InternalBuffer[numBuffers];
            this.healthCheck = healthCheck;
            for (int i = 0; i < internalBuffers.length; i++) {
                this.internalBuffers[i] = new InternalBuffer(range, chunkSize, i, memoryTracker);
            }
            this.chunkSize = chunkSize;
        }

        private int internalBufferIndex(int bufferIndex) {
            return bufferIndex % internalBuffers.length;
        }

        private InternalBuffer internalBuffer(int bufferIndex) {
            return internalBuffers[internalBufferIndex(bufferIndex)];
        }

        private void flushBuffer(int bufferIndex, int targetPosition, InternalBuffer internalBuffer)
                throws IOException {
            assert bufferIndex % internalBuffers.length == internalBuffer.bufferIndex;
            internalBuffer.internalFlushBuffer(targetPosition);
        }

        @Override
        public void close() throws IOException {
            IOUtils.closeAll(internalBuffers);
        }

        void forceFlushAll() throws IOException {
            for (var buffer : internalBuffers) {
                buffer.forceFlush();
            }
        }

        WriteCompletion allocateSpace(int size) throws IOException {
            if (size + InternalBuffer.CHUNK_HEADER_SIZE > chunkSize) {
                throw new IllegalArgumentException("Size of entry (" + size + " + " + InternalBuffer.CHUNK_HEADER_SIZE
                        + " bytes header) cannot be larger than bufferSize:" + chunkSize);
            }

            int bufferIndex;
            InternalBuffer internalBuffer;
            int ourPosition = -1;
            int updatedPosition;
            boolean valid;
            int round = 0;
            do {
                bufferIndex = currentBufferIndex.get();
                internalBuffer = internalBuffer(bufferIndex);
                if (internalBuffer.position.get() > chunkSize) {
                    valid = false;
                } else {
                    updatedPosition = internalBuffer.position.addAndGet(size);
                    ourPosition = updatedPosition - size;
                    if (updatedPosition > chunkSize) {
                        valid = false;
                        currentBufferIndex.compareAndSet(bufferIndex, bufferIndex + 1);
                        if (ourPosition <= chunkSize) {
                            // We're the ones who tipped it over the edge, so we're responsible for flushing it
                            flushBuffer(bufferIndex, ourPosition, internalBuffer);
                        }
                    } else {
                        valid = true;
                    }
                }
                if (!valid) {
                    if (++round == 100_000) {
                        healthCheck.apply();
                        round = 0;
                    }
                }
            } while (!valid);
            return new WriteCompletion(internalBuffer, size, ourPosition);
        }
    }

    record WriteCompletion(InternalBuffer internalBuffer, int size, int offset) implements AutoCloseable {
        @Override
        public void close() {
            internalBuffer.registerWritten(size);
        }
    }

    public record InputProperty(int propertyKeyId, Value value, boolean identifier) {}
}
