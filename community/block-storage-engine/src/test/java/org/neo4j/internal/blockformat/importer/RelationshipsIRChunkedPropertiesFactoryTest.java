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

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Set;
import org.eclipse.collections.api.factory.Sets;
import org.eclipse.collections.api.factory.primitive.IntObjectMaps;
import org.junit.jupiter.api.Test;
import org.neo4j.internal.blockformat.BlockByteBuffer;
import org.neo4j.internal.blockformat.importer.PropertiesEncoder.EncodedProperties;
import org.neo4j.internal.blockformat.importer.RelationshipsIRChunkedPropertiesFactory.RelationshipsIRChunkedProperties;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.test.RandomSupport;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.RandomSupportExtension;
import org.neo4j.test.extension.testdirectory.TestDirectoryExtension;
import org.neo4j.test.utils.TestDirectory;

@TestDirectoryExtension
@RandomSupportExtension
class RelationshipsIRChunkedPropertiesFactoryTest {

    @Inject
    private TestDirectory directory;

    @Inject
    private FileSystemAbstraction fs;

    @Inject
    private RandomSupport random;

    @Test
    void appendingEmptyPropertiesShouldNotReturnPointer() throws IOException {
        var propertiesFactory = new RelationshipsIRChunkedPropertiesFactory(fs, createPool(16), 1);
        try (var chunkedProperties = propertiesFactory.forDense()) {
            assertThat(chunkedProperties.append(null)).isEqualTo(RelationshipsIRChunkedProperties.NO_POINTER);

            assertThat(chunkedProperties.append(new EncodedProperties(BlockByteBuffer.EMPTY, false)))
                    .isEqualTo(RelationshipsIRChunkedProperties.NO_POINTER);
        }

        var props = directory.file("props");
        try (var chunkedProperties = propertiesFactory.forSparse(props)) {
            assertThat(chunkedProperties.append(null)).isEqualTo(RelationshipsIRChunkedProperties.NO_POINTER);

            assertThat(chunkedProperties.append(new EncodedProperties(BlockByteBuffer.EMPTY, false)))
                    .isEqualTo(RelationshipsIRChunkedProperties.NO_POINTER);
        }
    }

    @Test
    void appendingTooManyPropertiesShouldExhaustChunking() throws IOException {
        int bufferSize = 16;
        var properties = new EncodedProperties(BlockByteBuffer.allocate(bufferSize), false);

        var propertiesFactory = new RelationshipsIRChunkedPropertiesFactory(fs, createPool(bufferSize), 1);
        try (var chunkedProperties = propertiesFactory.forDense()) {
            assertThat(chunkedProperties.append(properties)).isZero();
            assertThat(chunkedProperties.append(properties))
                    .isEqualTo(RelationshipsIRChunkedProperties.BUFFERS_EXHAUSTED);
        }

        var props = directory.file("props");
        try (var chunkedProperties = propertiesFactory.forSparse(props)) {
            assertThat(chunkedProperties.append(properties)).isZero();
            assertThat(chunkedProperties.append(properties))
                    .isEqualTo(RelationshipsIRChunkedProperties.BUFFERS_EXHAUSTED);
        }
    }

    @Test
    void roundTripSparseWherePropertiesSmallerThanBufferSize() throws IOException {
        int bufferSize = 1024;
        int maxBuffers = random.nextInt(4, 8);
        int totalSizeAllowed = bufferSize * maxBuffers;
        var props = directory.file("props");

        var propertiesFactory = new RelationshipsIRChunkedPropertiesFactory(fs, createPool(bufferSize), maxBuffers);
        try (var chunkedProperties = propertiesFactory.forSparse(props)) {
            var allProperties = IntObjectMaps.mutable.<ByteBuffer>empty();

            int allocated = 0;
            while (allocated < totalSizeAllowed) {
                int size = Math.min(random.nextInt(69, bufferSize / 2), totalSizeAllowed - allocated);
                var buffer = ByteBuffer.wrap(random.nextBytes(size)).order(ByteOrder.LITTLE_ENDIAN);

                int ptr = chunkedProperties.append(
                        new EncodedProperties(BlockByteBuffer.wrapAndRetainByteOrder(buffer), false));
                assertThat(ptr).isGreaterThanOrEqualTo(0);
                allProperties.put(ptr, buffer);

                allocated += size;
            }

            chunkedProperties.flip();
            allProperties.forEachKeyValue(
                    (ptr, actualBuffer) -> assertThat(chunkedProperties.get(ptr, actualBuffer.capacity()))
                            .as("should return the correct buffer for appended pointer")
                            .isEqualTo(actualBuffer));
        }
    }

    @Test
    void roundTripDenseWherePropertiesSmallerThanBufferSize() throws IOException {
        int bufferSize = 1024;
        int maxBuffers = random.nextInt(8, 16);
        int totalSizeAllowed = bufferSize * maxBuffers;

        var propertiesFactory = new RelationshipsIRChunkedPropertiesFactory(fs, createPool(bufferSize), maxBuffers);
        try (var chunkedProperties = propertiesFactory.forDense()) {
            var allProperties = IntObjectMaps.mutable.<ByteBuffer>empty();

            int allocated = 0;
            while (allocated < totalSizeAllowed) {
                int size = Math.min(random.nextInt(69, bufferSize / 2), totalSizeAllowed - allocated);
                var buffer = ByteBuffer.wrap(random.nextBytes(size)).order(ByteOrder.LITTLE_ENDIAN);

                int ptr = chunkedProperties.append(
                        new EncodedProperties(BlockByteBuffer.wrapAndRetainByteOrder(buffer), false));
                assertThat(ptr).isGreaterThanOrEqualTo(0);
                allProperties.put(ptr, buffer);

                allocated += size;
            }

            allProperties.forEachKeyValue(
                    (ptr, actualBuffer) -> assertThat(chunkedProperties.get(ptr, actualBuffer.capacity()))
                            .as("should return the correct buffer for appended pointer")
                            .isEqualTo(actualBuffer));
        }
    }

    @Test
    void roundTripSparseWherePropertiesAllFitInBufferSize() throws IOException {
        int bufferSize = 1024;
        int maxBuffers = 4;
        var props = directory.file("props");

        var propertiesFactory = new RelationshipsIRChunkedPropertiesFactory(fs, createPool(bufferSize), maxBuffers);
        try (var chunkedProperties = propertiesFactory.forSparse(props)) {
            var allProperties = IntObjectMaps.mutable.<ByteBuffer>empty();

            for (int i = 0; i < maxBuffers; i++) {
                var buffer = ByteBuffer.wrap(random.nextBytes(bufferSize)).order(ByteOrder.LITTLE_ENDIAN);

                int ptr = chunkedProperties.append(
                        new EncodedProperties(BlockByteBuffer.wrapAndRetainByteOrder(buffer), false));
                assertThat(ptr).isGreaterThanOrEqualTo(0);
                allProperties.put(ptr, buffer);
            }

            chunkedProperties.flip();
            allProperties.forEachKeyValue(
                    (ptr, actualBuffer) -> assertThat(chunkedProperties.get(ptr, actualBuffer.capacity()))
                            .as("should return the correct buffer for appended pointer")
                            .isEqualTo(actualBuffer));
        }
    }

    @Test
    void roundTripDenseWherePropertiesAllFitInBufferSize() throws IOException {
        int bufferSize = 1024;
        int maxBuffers = 8;

        var propertiesFactory = new RelationshipsIRChunkedPropertiesFactory(fs, createPool(bufferSize), maxBuffers);
        try (var chunkedProperties = propertiesFactory.forDense()) {
            var allProperties = IntObjectMaps.mutable.<ByteBuffer>empty();

            for (int i = 0; i < maxBuffers; i++) {
                var buffer = ByteBuffer.wrap(random.nextBytes(bufferSize)).order(ByteOrder.LITTLE_ENDIAN);

                int ptr = chunkedProperties.append(
                        new EncodedProperties(BlockByteBuffer.wrapAndRetainByteOrder(buffer), false));
                assertThat(ptr).isGreaterThanOrEqualTo(0);
                allProperties.put(ptr, buffer);
            }

            allProperties.forEachKeyValue(
                    (ptr, actualBuffer) -> assertThat(chunkedProperties.get(ptr, actualBuffer.capacity()))
                            .as("should return the correct buffer for appended pointer")
                            .isEqualTo(actualBuffer));
        }
    }

    @Test
    void roundTripSparseWherePropertiesLargerThanBufferSize() throws IOException {
        int bufferSize = 1024;
        int maxBuffers = random.nextInt(4, 8);
        int totalSizeAllowed = bufferSize * maxBuffers;
        var props = directory.file("props");

        var propertiesFactory = new RelationshipsIRChunkedPropertiesFactory(fs, createPool(bufferSize), maxBuffers);
        try (var chunkedProperties = propertiesFactory.forSparse(props)) {
            var allProperties = IntObjectMaps.mutable.<ByteBuffer>empty();

            int allocated = 0;
            while (allocated < totalSizeAllowed) {
                int size = Math.min(random.nextInt(bufferSize + 13, bufferSize + 69), totalSizeAllowed - allocated);
                var buffer = ByteBuffer.wrap(random.nextBytes(size)).order(ByteOrder.LITTLE_ENDIAN);

                int ptr = chunkedProperties.append(
                        new EncodedProperties(BlockByteBuffer.wrapAndRetainByteOrder(buffer), false));
                assertThat(ptr).isGreaterThanOrEqualTo(0);
                allProperties.put(ptr, buffer);

                allocated += size;
            }

            chunkedProperties.flip();
            allProperties.forEachKeyValue(
                    (ptr, actualBuffer) -> assertThat(chunkedProperties.get(ptr, actualBuffer.capacity()))
                            .as("should return the correct buffer for appended pointer")
                            .isEqualTo(actualBuffer));
        }
    }

    @Test
    void roundTripDenseWherePropertiesLargerThanBufferSize() throws IOException {
        int bufferSize = 1024;
        int maxBuffers = random.nextInt(16, 32);
        int totalSizeAllowed = bufferSize * maxBuffers;

        var propertiesFactory = new RelationshipsIRChunkedPropertiesFactory(fs, createPool(bufferSize), maxBuffers);
        try (var chunkedProperties = propertiesFactory.forDense()) {
            var allProperties = IntObjectMaps.mutable.<ByteBuffer>empty();

            int allocated = 0;
            while (allocated < totalSizeAllowed) {
                int size = Math.min(random.nextInt(bufferSize + 13, bufferSize + 69), totalSizeAllowed - allocated);
                var buffer = ByteBuffer.wrap(random.nextBytes(size)).order(ByteOrder.LITTLE_ENDIAN);

                int ptr = chunkedProperties.append(
                        new EncodedProperties(BlockByteBuffer.wrapAndRetainByteOrder(buffer), false));
                assertThat(ptr).isGreaterThanOrEqualTo(0);
                allProperties.put(ptr, buffer);

                allocated += size;
            }

            allProperties.forEachKeyValue(
                    (ptr, actualBuffer) -> assertThat(chunkedProperties.get(ptr, actualBuffer.capacity()))
                            .as("should return the correct buffer for appended pointer")
                            .isEqualTo(actualBuffer));
        }
    }

    @Test
    void denseCanAppendShouldAccountForRemainingCapacityAcrossBuffers() throws IOException {
        int bufferSize = 16;
        var propertiesFactory = new RelationshipsIRChunkedPropertiesFactory(fs, createPool(bufferSize), 2);
        try (var chunkedProperties = propertiesFactory.forDense()) {
            var tooLarge = new EncodedProperties(BlockByteBuffer.allocate(2 * bufferSize + 1), false);
            assertThat(chunkedProperties.canAppend(tooLarge)).isFalse();
            assertThat(chunkedProperties.append(tooLarge))
                    .isEqualTo(RelationshipsIRChunkedProperties.BUFFERS_EXHAUSTED);
        }

        try (var chunkedProperties = propertiesFactory.forDense()) {
            var spanning = ByteBuffer.wrap(random.nextBytes(bufferSize + 1)).order(ByteOrder.LITTLE_ENDIAN);
            var spanningProperties = new EncodedProperties(BlockByteBuffer.wrapAndRetainByteOrder(spanning), false);
            assertThat(chunkedProperties.canAppend(spanningProperties)).isTrue();
            int ptr = chunkedProperties.append(spanningProperties);
            assertThat(ptr).isZero();
            assertThat(chunkedProperties.get(ptr, spanning.capacity())).isEqualTo(spanning);
        }
    }

    @Test
    void denseFailedAppendShouldLeaveChunkUnchanged() throws IOException {
        int bufferSize = 16;
        var propertiesFactory = new RelationshipsIRChunkedPropertiesFactory(fs, createPool(bufferSize), 2);
        try (var chunkedProperties = propertiesFactory.forDense()) {
            var tooLarge = new EncodedProperties(BlockByteBuffer.allocate(2 * bufferSize + 1), false);
            assertThat(chunkedProperties.append(tooLarge))
                    .isEqualTo(RelationshipsIRChunkedProperties.BUFFERS_EXHAUSTED);

            var buffer = ByteBuffer.wrap(random.nextBytes(bufferSize)).order(ByteOrder.LITTLE_ENDIAN);
            int ptr = chunkedProperties.append(
                    new EncodedProperties(BlockByteBuffer.wrapAndRetainByteOrder(buffer), false));
            assertThat(ptr).isZero();
            assertThat(chunkedProperties.get(ptr, buffer.capacity())).isEqualTo(buffer);
        }
    }

    private ByteBufferPool createPool(int bufferSize) {
        return new ByteBufferPool() {

            private final Set<ByteBuffer> buffers = Sets.mutable.empty();

            @Override
            public ByteBuffer acquire(BufferType type) {
                assertThat(type).isEqualTo(BufferType.PROPERTIES);
                var buffer = ByteBuffer.allocate(bufferSize).order(ByteOrder.LITTLE_ENDIAN);
                buffers.add(buffer);
                return buffer;
            }

            @Override
            public void release(BufferType type, ByteBuffer buffer) {
                assertThat(type).isEqualTo(BufferType.PROPERTIES);
                buffers.remove(buffer);
            }

            @Override
            public void close() {
                assertThat(buffers).as("all buffers should have been released").isEmpty();
            }
        };
    }
}
