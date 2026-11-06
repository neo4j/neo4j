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

import static java.lang.Math.ceilDiv;
import static org.apache.commons.lang3.ArrayUtils.EMPTY_BYTE_ARRAY;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.neo4j.internal.blockformat.BlockConstants.NULL;
import static org.neo4j.internal.blockformat.GraphUpdates.VersionCustomizations.SUPPORT_EVERYTHING;
import static org.neo4j.io.ByteUnit.kibiBytes;
import static org.neo4j.test.Race.throwing;
import static org.neo4j.values.storable.Values.NO_VALUE;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;
import org.eclipse.collections.api.factory.primitive.IntLists;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.neo4j.adversaries.CountingAdversary;
import org.neo4j.adversaries.fs.AdversarialFileSystemAbstraction;
import org.neo4j.batchimport.api.InputIterator;
import org.neo4j.batchimport.api.input.ApplicationMode;
import org.neo4j.batchimport.api.input.InputChunk;
import org.neo4j.internal.batchimport.input.InputEntity;
import org.neo4j.internal.blockformat.BlockStorageEngineFactory;
import org.neo4j.internal.blockformat.importer.EntitiesToImportLater.InputProperty;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.memory.EmptyMemoryTracker;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.test.Race;
import org.neo4j.test.RandomSupport;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.RandomSupportExtension;
import org.neo4j.test.extension.testdirectory.TestDirectoryExtension;
import org.neo4j.test.utils.TestDirectory;
import org.neo4j.values.storable.RandomValues;
import org.neo4j.values.storable.RandomValuesUtils;
import org.neo4j.values.storable.Values;

@TestDirectoryExtension
@RandomSupportExtension
class RelationshipsToImportLaterTest {
    @Inject
    private FileSystemAbstraction fs;

    @Inject
    private TestDirectory directory;

    @Inject
    private RandomSupport random;

    private static final RandomValues.ConfigurationBuilder RANDOM_CONFIG_BUILDER =
            RandomValuesUtils.selectStorageEngineDependentConfigurationBuilder(BlockStorageEngineFactory.NAME);

    private RelationshipsToImportLater bucket;

    void start(FileSystemAbstraction fs, int chunkSize, int numRanges, long idsPerRange, MemoryTracker memoryTracker)
            throws IOException {
        bucket = new RelationshipsToImportLater(
                fs,
                directory.file("rels"),
                SUPPORT_EVERYTHING,
                NodeIdRange.fromNumRangesUnchecked(idsPerRange * numRanges, numRanges),
                chunkSize,
                memoryTracker);
    }

    @BeforeEach
    void setup() {
        random.withConfiguration(RANDOM_CONFIG_BUILDER.build()).reset();
    }

    @AfterEach
    void stop() throws IOException {
        bucket.close();
    }

    @Test
    void shouldDoMemoryTracking() throws IOException {
        int numberOfRanges = 3;

        var tracked = new AtomicLong();
        var memoryTracker = mock(MemoryTracker.class);
        doAnswer(call -> {
                    tracked.getAndAdd(call.getArgument(0, Long.class));
                    return null;
                })
                .when(memoryTracker)
                .allocateHeap(anyLong());
        doAnswer(call -> {
                    tracked.getAndAdd(-call.getArgument(0, Long.class));
                    return null;
                })
                .when(memoryTracker)
                .releaseHeap(anyLong());

        assertThat(tracked.get()).isZero();
        start(fs, 1024, numberOfRanges, 5, memoryTracker);

        long maxTracked = tracked.get();
        assertThat(maxTracked).isNotZero();

        long trackedPerRange = tracked.get() / numberOfRanges;
        bucket.ranges[0].close();
        assertThat(tracked.get())
                .as("should have released one range worth of buffer memory")
                .isEqualTo(maxTracked - trackedPerRange);

        bucket.close();
        assertThat(tracked.get())
                .as("should have released all the buffer memory")
                .isZero();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void shouldWriteAndReadSingleThreaded(boolean hasProperties) throws IOException {
        start(fs, 1024, 2, 5, EmptyMemoryTracker.INSTANCE);
        // given
        ApplicationMode mode = random.among(ApplicationMode.values());
        long relationshipId = 12345;
        var propertiesOffloaded = hasProperties && random.nextBoolean();
        var properties = ByteBuffer.wrap(hasProperties ? new byte[] {1, 2, 3} : EMPTY_BYTE_ARRAY);
        int rangeIndex;
        try (var writer = bucket.newWriter()) {
            // when
            rangeIndex = writer.writeFinal(mode, 2L, 8L, 1, relationshipId, properties, propertiesOffloaded);
            assertThat(rangeIndex).isEqualTo(1);
        }

        // then
        try (var itr = bucket.read(rangeIndex);
                var chunk = itr.newChunk()) {
            var ie = new InputEntity();
            var seen = false;
            while (itr.next(chunk)) {
                if (chunk.next(ie)) {
                    assertThat(seen).isFalse();
                    seen = true;
                    assertThat(ie.applicationMode).isEqualTo(mode);
                    assertThat(ie.longStartId).isEqualTo(2L);
                    assertThat(ie.longEndId).isEqualTo(8L);
                    assertThat(ie.intType).isEqualTo(1);
                    assertThat(ie.longId).isEqualTo(relationshipId);
                    assertThat(ie.encodedProperties).isEqualTo(ByteBuffer.wrap(properties.array()));
                    assertThat(ie.propertiesOffloaded).isEqualTo(propertiesOffloaded);
                }
            }
            assertThat(seen).isTrue();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void shouldWriteAndReadWithRawPropertiesSingleThreaded(boolean hasProperties) throws IOException {
        // given
        start(fs, 1024, 2, 5, EmptyMemoryTracker.INSTANCE);
        ApplicationMode mode = random.among(ApplicationMode.values());
        long relationshipId = 12345;
        int removedPropertyKeyId = 3;
        List<InputProperty> properties = hasProperties
                ? List.of(
                        new InputProperty(1, Values.of("abc"), random.nextBoolean()),
                        new InputProperty(2, Values.of(101), random.nextBoolean()),
                        new InputProperty(removedPropertyKeyId, NO_VALUE, false))
                : List.of();
        int rangeIndex;
        try (var writer = bucket.newWriter()) {
            // when
            rangeIndex = writer.writeInitial(mode, 2L, 8L, 1, relationshipId, properties);
            assertThat(rangeIndex).isEqualTo(0);
        }

        // then
        try (var itr = bucket.read(rangeIndex);
                var chunk = itr.newChunk()) {
            var ie = new InputEntity();
            var seen = false;
            while (itr.next(chunk)) {
                if (chunk.next(ie)) {
                    assertThat(seen).isFalse();
                    seen = true;
                    assertThat(ie.applicationMode).isEqualTo(mode);
                    assertThat(ie.longStartId).isEqualTo(2L);
                    assertThat(ie.longEndId).isEqualTo(8L);
                    assertThat(ie.intType).isEqualTo(1);
                    assertThat(ie.longId).isEqualTo(relationshipId);
                    assertThat(ie.encodedProperties).isNull();
                    assertThat(ie.propertiesOffloaded).isEqualTo(false);
                    assertThat(asInputProperties(ie.properties))
                            .isEqualTo(properties.stream()
                                    .filter(p -> p.value() != NO_VALUE)
                                    .toList());
                    if (hasProperties) {
                        assertThat(ie.intRemovedProperties).isEqualTo(IntLists.mutable.of(removedPropertyKeyId));
                    } else {
                        assertThat(ie.intRemovedProperties.isEmpty()).isTrue();
                    }
                }
            }
            assertThat(seen).isTrue();
        }
    }

    @RepeatedTest(100)
    void shouldWriteAndReadMultiThreadedRepeated() throws Throwable {
        shouldWriteAndReadMultiThreaded(1024 * 2);
    }

    @ParameterizedTest
    @ValueSource(ints = {1024 * 2, 1024 * 1024, 2 * 1024 * 1024})
    void shouldWriteAndReadMultiThreaded(int chunkSize) throws Throwable {
        // given
        int numRanges = random.intBetween(1, NodeIdRange.MAX_NUM_RANGES);
        long highNodeId = 10_000_000_000L;
        long idsPerRange = ceilDiv(highNodeId, numRanges);
        start(fs, chunkSize, numRanges, idsPerRange, EmptyMemoryTracker.INSTANCE);
        int threads = 4;

        // when
        var writeRace = new Race();
        var writeChecksum = new LongAdder();
        int writesPerThread = Integer.min(chunkSize, 1_000_000);
        writeRace.addContestants(
                threads, c -> throwing(randomWritesTask(c, writesPerThread, highNodeId, writeChecksum)));
        writeRace.go(5, TimeUnit.MINUTES);

        // then
        var readChecksum = new LongAdder();
        for (int rangeIndex = 0; rangeIndex < numRanges; rangeIndex++) {
            try (var reader = bucket.read(rangeIndex)) {
                var readRace = new Race();
                readRace.addContestant(throwing(() -> {
                    long checksum = 0;
                    try (var chunk = reader.newChunk()) {
                        var visitor = new InputEntity();
                        while (reader.next(chunk)) {
                            while (chunk.next(visitor)) {
                                long thisChecksum = checksum(
                                        visitor.longStartId,
                                        visitor.longEndId,
                                        visitor.intType,
                                        visitor.longId,
                                        visitor.applicationMode);
                                if (visitor.encodedProperties != null) {
                                    thisChecksum += checksum(visitor.encodedProperties, visitor.propertiesOffloaded);
                                } else {
                                    thisChecksum += checksum(asInputProperties(visitor.properties));
                                }
                                checksum += thisChecksum;
                            }
                        }
                    }
                    readChecksum.add(checksum);
                }));
                readRace.goUnchecked();
            }
        }
        assertThat(readChecksum.sum()).isEqualTo(writeChecksum.sum());
    }

    @Test
    void shouldExitOnWriteError() throws IOException {
        // given
        var adversarialFs = new AdversarialFileSystemAbstraction(new CountingAdversary(1_000, false), fs);
        int numRanges = 4;
        int idsPerRange = 100;
        long highNodeId = numRanges * idsPerRange;
        int chunkSize = 2048;
        start(adversarialFs, chunkSize, numRanges, idsPerRange, EmptyMemoryTracker.INSTANCE);

        // when
        var writeRace = new Race();
        var writeChecksum = new LongAdder();
        int writesPerThread = 10_000;
        writeRace.addContestants(4, c -> throwing(randomWritesTask(c, writesPerThread, highNodeId, writeChecksum)));
        assertThatThrownBy(writeRace::go);
    }

    @Test
    void shouldHandleEntriesLargerThanMaxBufferSize() throws IOException {
        // given
        start(fs, (int) kibiBytes(100), 1, 1_000, EmptyMemoryTracker.INSTANCE);
        List<InputProperty> properties = new ArrayList<>();
        for (int i = 0; i < 100; i++) {
            properties.add(new InputProperty(i, Values.of("abcdefghij".repeat(200)), false));
        }

        // when
        long startNode = 10;
        long endNode = 11;
        int type = 12;
        long relationshipId = 13;
        try (var writer = bucket.newWriter()) {
            writer.writeInitial(ApplicationMode.CREATE, startNode, endNode, type, relationshipId, properties);
        }

        // then
        try (InputIterator reader = bucket.read(0);
                InputChunk chunk = reader.newChunk()) {
            assertThat(reader.next(chunk)).isTrue();
            InputEntity entity = new InputEntity();
            assertThat(chunk.next(entity)).isTrue();
            assertThat(entity.longStartId).isEqualTo(startNode);
            assertThat(entity.longEndId).isEqualTo(endNode);
            assertThat(entity.intType).isEqualTo(type);
            assertThat(asInputProperties(entity.properties)).isEqualTo(properties);
        }
    }

    private Race.ThrowingRunnable randomWritesTask(
            int taskId, int writesPerThread, long highNodeId, LongAdder writeChecksum) {
        return () -> {
            var rng = new Random(random.seed() + taskId);
            long checksum = 0;
            try (var writer = bucket.newWriter()) {
                for (int i = 0; i < writesPerThread; i++) {
                    long startNodeId = rng.nextLong(0, highNodeId);
                    long endNodeId = rng.nextLong(0, highNodeId);
                    int type = randomTypeId(rng);
                    long relationshipId = randomRelationshipId(rng);
                    long propertiesChecksum;
                    ApplicationMode mode = ApplicationMode.values()[rng.nextInt(ApplicationMode.values().length)];
                    if (rng.nextBoolean()) {
                        // Encoded properties
                        var properties = randomEncodedProperties(rng);
                        var propertiesOffloaded = rng.nextBoolean();
                        writer.writeFinal(
                                mode, startNodeId, endNodeId, type, relationshipId, properties, propertiesOffloaded);
                        propertiesChecksum = checksum(properties, propertiesOffloaded);
                    } else {
                        // Raw properties
                        var properties = randomRawProperties(rng);
                        writer.writeInitial(mode, startNodeId, endNodeId, type, relationshipId, properties);
                        propertiesChecksum = checksum(properties);
                    }
                    long thisChecksum =
                            checksum(startNodeId, endNodeId, type, relationshipId, mode) + propertiesChecksum;
                    checksum += thisChecksum;
                }
            }
            writeChecksum.add(checksum);
        };
    }

    static List<InputProperty> asInputProperties(List<InputEntity.Property> properties) {
        List<InputProperty> result = new ArrayList<>();
        properties.forEach(p -> result.add(new InputProperty(p.keyId(), p.asValue(), p.identifier())));
        return result;
    }

    private long checksum(long startNodeId, long endNodeId, int type, long relationshipId, ApplicationMode mode) {
        return startNodeId + endNodeId + type + relationshipId + mode.ordinal();
    }

    private long checksum(ByteBuffer properties, boolean propertiesOffloaded) {
        long checksum = 0;
        int propertiesSize = properties.limit();
        checksum += propertiesSize;
        int offset = properties.position();
        for (int i = 0; i < propertiesSize; i++) {
            checksum += properties.get(offset + i);
        }
        checksum += propertiesOffloaded ? 1 : 0;
        return checksum;
    }

    private long checksum(List<InputProperty> properties) {
        long checksum = 0;
        for (var property : properties) {
            checksum += property.propertyKeyId() + property.value().hashCode() + (property.identifier() ? 1 : 0);
        }
        return checksum;
    }

    private ByteBuffer randomEncodedProperties(Random rng) {
        int length = rng.nextInt(100);
        byte[] data = new byte[length];
        rng.nextBytes(data);
        return ByteBuffer.wrap(data);
    }

    private List<InputProperty> randomRawProperties(Random rng) {
        int numProperties = rng.nextInt(0, 4);
        var randomValues = RandomValues.create(rng, RANDOM_CONFIG_BUILDER.build());
        List<InputProperty> properties = new ArrayList<>();
        for (int i = 0; i < numProperties; i++) {
            properties.add(new InputProperty(i, randomValues.nextValue(), randomValues.nextBoolean()));
        }
        return properties;
    }

    private long randomRelationshipId(Random rng) {
        return rng.nextBoolean() ? rng.nextLong() : NULL;
    }

    private int randomTypeId(Random rng) {
        return rng.nextInt(0xFFFFFF);
    }
}
