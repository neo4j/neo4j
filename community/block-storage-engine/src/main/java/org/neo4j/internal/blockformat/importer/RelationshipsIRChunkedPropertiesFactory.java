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

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.OpenOption;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Set;
import org.eclipse.collections.api.factory.Lists;
import org.eclipse.collections.api.list.MutableList;
import org.neo4j.internal.blockformat.importer.ByteBufferPool.BufferType;
import org.neo4j.internal.blockformat.importer.ByteBuffersObjectPool.BorrowFromPoolException;
import org.neo4j.internal.blockformat.importer.PropertiesEncoder.EncodedProperties;
import org.neo4j.io.IOUtils;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.fs.StoreChannel;
import org.neo4j.util.VisibleForTesting;

/**
 * Factory used to create objects for writing chunks of relationship properties to later be read back in a sorted
 * order, using some external sorting mechanism and the pointer returned from
 * {@link RelationshipsIRChunkedProperties#append(EncodedProperties)}
 */
class RelationshipsIRChunkedPropertiesFactory {

    private final FileSystemAbstraction fs;

    private final ByteBufferPool bufferPool;

    private final int maxBufferCountPerChunk;

    @VisibleForTesting
    RelationshipsIRChunkedPropertiesFactory(
            FileSystemAbstraction fs, ByteBufferPool bufferPool, int maxBufferCountPerChunk) {
        this.fs = fs;
        this.bufferPool = bufferPool;
        this.maxBufferCountPerChunk = maxBufferCountPerChunk;
    }

    /**
     * Writes the relationships properties to the file system for later reading back in a specific order. This
     * mechanism is only suitable for a small number of total properties as it will operate over a number of
     * relationships chunks
     * @param propertiesChannel the channel to read/write the properties from/to
     * @return the properties handler
     * @throws IOException if unable to create the handler
     */
    RelationshipsIRChunkedProperties forSparse(Path propertiesChannel) throws IOException {
        return new ChannelBackedChunkedProperties(propertiesChannel);
    }

    /**
     * Writes the relationships properties to a series of buffers for later reading back in a specific order. This
     * mechanism is only suitable for processing a single chunk of relationships, i.e. the case when there are many
     * chunks in a dense range of relationships
     * @return the properties handler
     * @throws IOException if unable to create the handler
     */
    RelationshipsIRChunkedProperties forDense() throws IOException {
        return new DenseRelationshipsChunkedProperties();
    }

    /**
     * Handles the writing of properties and returning a pointer to that data for later reading
     */
    interface RelationshipsIRChunkedProperties extends AutoCloseable {
        /**
         * Indicates that no properties where written - the {@link EncodedProperties} was either null or empty
         */
        int NO_POINTER = -1;
        /**
         * Indicates that no further properties could be written
         */
        int BUFFERS_EXHAUSTED = Integer.MIN_VALUE;

        /**
         * @param encodedProperties the properties to write
         * @return a flag to indicated if this handler could write the properties
         */
        boolean canAppend(EncodedProperties encodedProperties);

        /**
         * @param encodedProperties the properties to write
         * @return the pointer to the newly written properties for later access via
         * {@link RelationshipsIRChunkedProperties#get(int, int)}
         * @throws IOException if unable to write the properties
         */
        int append(EncodedProperties encodedProperties) throws IOException;

        /**
         * Indicates to this handler that we have switched from writing mode to reading mode
         * @throws IOException if unable to perform the flip
         */
        void flip() throws IOException;

        /**
         * @param ptr the pointer to some previously written properties data
         * @param size the size of the properties
         * @return a buffer containing some previously written properties data
         */
        ByteBuffer get(int ptr, int size);

        @Override
        void close() throws IOException;
    }

    private class ChannelBackedChunkedProperties implements RelationshipsIRChunkedProperties {

        private static final Set<OpenOption> WRITE_OPTS =
                Set.of(StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.APPEND);

        private static final Set<OpenOption> READ_OPTS = Set.of(StandardOpenOption.READ);

        private final Path propertiesPath;

        private final int bufferSize;

        private final int maxPropertiesSize;

        private StoreChannel propertiesChannel;

        private ByteBuffer writeBuffer;

        private ByteBuffer[] readBuffers;

        private int currentPropertiesTotal;

        private ChannelBackedChunkedProperties(Path propertiesPath) throws IOException {
            this.propertiesPath = propertiesPath;
            this.writeBuffer = bufferPool.acquire(BufferType.PROPERTIES);
            this.bufferSize = writeBuffer.capacity();
            this.maxPropertiesSize = bufferSize * maxBufferCountPerChunk;
            this.propertiesChannel = fs.open(propertiesPath, WRITE_OPTS);
        }

        @Override
        public boolean canAppend(EncodedProperties encodedProperties) {
            int size = encodedProperties == null ? 0 : encodedProperties.size();
            if (size == 0) {
                return true;
            }
            return currentPropertiesTotal + size <= maxPropertiesSize;
        }

        @Override
        public int append(EncodedProperties encodedProperties) throws IOException {
            int size = encodedProperties == null ? 0 : encodedProperties.size();
            if (size == 0) {
                return NO_POINTER;
            }

            if (currentPropertiesTotal >= maxPropertiesSize) {
                return BUFFERS_EXHAUSTED;
            }

            if (size > writeBuffer.remaining()) {
                propertiesChannel.writeAll(writeBuffer.flip());
                writeBuffer.clear();
            }

            if (size > writeBuffer.capacity()) {
                propertiesChannel.writeAll(encodedProperties.buffer().raw());
            } else {
                writeBuffer.put(encodedProperties.buffer().raw());
            }

            // reset it back if we need to do another write
            encodedProperties.buffer().flip();
            int ptr = currentPropertiesTotal;
            currentPropertiesTotal += size;
            return ptr;
        }

        @Override
        public void flip() throws IOException {
            if (writeBuffer.position() > 0) {
                propertiesChannel.writeAll(writeBuffer.flip());
            }

            propertiesChannel.close();
            releaseWriteBuffer();

            propertiesChannel = fs.open(propertiesPath, READ_OPTS);
            readBuffers = new ByteBuffer[toIntExact(Math.ceilDiv(currentPropertiesTotal, bufferSize))];
            int remaining = currentPropertiesTotal;
            for (int i = 0; i < readBuffers.length; i++) {
                var buffer = bufferPool.acquire(BufferType.PROPERTIES);
                readBuffers[i] = buffer;

                propertiesChannel.readAll(buffer.limit(Math.min(remaining, bufferSize)));
                remaining -= buffer.limit();
            }
        }

        @Override
        public ByteBuffer get(int ptr, int size) {
            int bufferIx = ptr / bufferSize;
            int bufferOffset = ptr % bufferSize;
            if (bufferOffset + size <= bufferSize) {
                return readBuffers[bufferIx].slice(bufferOffset, size).order(ByteOrder.LITTLE_ENDIAN);
            }

            var buffer = ByteBuffer.allocate(size).order(ByteOrder.LITTLE_ENDIAN);
            int pos = 0;
            while (size > 0) {
                var bufferChunk = readBuffers[bufferIx];
                int length = Math.min(bufferSize - bufferOffset, size);
                buffer.put(pos, bufferChunk, bufferOffset, length);
                bufferOffset = 0;
                pos += length;
                size -= length;
                bufferIx++;
            }
            return buffer;
        }

        @Override
        public void close() throws IOException {
            var toClose = Lists.mutable.<AutoCloseable>empty();
            toClose.add(this::releaseWriteBuffer);
            toClose.add(propertiesChannel);
            if (readBuffers != null) {
                for (var readBuffer : readBuffers) {
                    toClose.add(() -> bufferPool.release(BufferType.PROPERTIES, readBuffer));
                }
            }
            IOUtils.closeAll(toClose);
        }

        private void releaseWriteBuffer() {
            if (writeBuffer != null) {
                bufferPool.release(BufferType.PROPERTIES, writeBuffer);
                writeBuffer = null;
            }
        }
    }

    private class DenseRelationshipsChunkedProperties implements RelationshipsIRChunkedProperties {

        private final MutableList<ByteBuffer> buffers = Lists.mutable.empty();

        private final int bufferSize;

        private int nextPtr;

        private DenseRelationshipsChunkedProperties() throws BorrowFromPoolException {
            var buffer = bufferPool.acquire(BufferType.PROPERTIES);
            buffers.add(buffer);
            this.bufferSize = buffer.capacity();
        }

        @Override
        public boolean canAppend(EncodedProperties encodedProperties) {
            int size = encodedProperties == null ? 0 : encodedProperties.size();
            if (size == 0) {
                return true;
            }

            int currentBufferCount = buffers.size();
            var tailBuffer = buffers.get(currentBufferCount - 1);
            long maxBufferCapacity = (maxBufferCountPerChunk - currentBufferCount) * (long) bufferSize;
            return size <= tailBuffer.remaining() + maxBufferCapacity;
        }

        @Override
        public int append(EncodedProperties encodedProperties) throws IOException {
            int size = encodedProperties == null ? 0 : encodedProperties.size();
            if (size == 0) {
                return NO_POINTER;
            }

            if (!canAppend(encodedProperties)) {
                return BUFFERS_EXHAUSTED;
            }

            int ptr = nextPtr;
            nextPtr += size;

            var properties = encodedProperties.buffer().raw();

            int propsPos = 0;
            while (size > 0) {
                var tailBuffer = buffers.get(buffers.size() - 1);
                int appendPos = tailBuffer.position();

                int canWrite = tailBuffer.remaining();
                if (size <= canWrite) {
                    tailBuffer.put(appendPos, properties, propsPos, size).position(appendPos + size);
                    break;
                } else {
                    if (canWrite == 0) {
                        buffers.add(bufferPool.acquire(BufferType.PROPERTIES));
                    } else {
                        tailBuffer
                                .put(appendPos, properties, propsPos, canWrite)
                                .position(appendPos + canWrite);
                        propsPos += canWrite;
                        size -= canWrite;
                    }
                }
            }

            return ptr;
        }

        @Override
        public void flip() {
            // no-op as we keep data in list of buffers
        }

        @Override
        public ByteBuffer get(int ptr, int size) {
            int bufferIx = ptr / bufferSize;
            int bufferOffset = ptr % bufferSize;
            if (bufferOffset + size <= bufferSize) {
                return buffers.get(bufferIx).slice(bufferOffset, size).order(ByteOrder.LITTLE_ENDIAN);
            }

            var buffer = ByteBuffer.allocate(size).order(ByteOrder.LITTLE_ENDIAN);
            int pos = 0;
            while (size > 0) {
                var bufferChunk = buffers.get(bufferIx);
                int length = Math.min(bufferSize - bufferOffset, size);
                buffer.put(pos, bufferChunk, bufferOffset, length);
                bufferOffset = 0;
                pos += length;
                size -= length;
                bufferIx++;
            }
            return buffer;
        }

        @Override
        public void close() throws IOException {
            IOUtils.closeAll(buffers.stream()
                    .map(buffer -> (AutoCloseable) () -> bufferPool.release(BufferType.PROPERTIES, buffer))
                    .toList());
        }
    }
}
