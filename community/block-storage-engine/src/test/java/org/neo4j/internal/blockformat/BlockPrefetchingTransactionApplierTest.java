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
package org.neo4j.internal.blockformat;

import static java.util.stream.Collectors.groupingBy;
import static org.apache.commons.lang3.ArrayUtils.EMPTY_BYTE_ARRAY;
import static org.assertj.core.api.Assertions.assertThat;
import static org.neo4j.internal.blockformat.StoreTestUtilities.blockStoresForLatestKernelVersion;
import static org.neo4j.io.pagecache.context.CursorContext.NULL_CONTEXT;
import static org.neo4j.memory.EmptyMemoryTracker.INSTANCE;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.neo4j.collection.trackable.HeapTrackingArrayList;
import org.neo4j.collection.trackable.HeapTrackingLongArrayList;
import org.neo4j.common.EntityType;
import org.neo4j.configuration.Config;
import org.neo4j.configuration.GraphDatabaseInternalSettings;
import org.neo4j.graphdb.Vector;
import org.neo4j.internal.blockformat.BlockCommand.Mode;
import org.neo4j.internal.blockformat.RelationshipsCommand.IdMap;
import org.neo4j.internal.blockformat.VectorPropertyValueRecord.VectorRecordId;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.io.pagecache.impl.muninn.StoreFile;
import org.neo4j.io.pagecache.prefetch.PagePrefetcher;
import org.neo4j.io.pagecache.prefetch.PagesSupplier;
import org.neo4j.io.pagecache.prefetch.PrefetchSource;
import org.neo4j.kernel.KernelVersion;
import org.neo4j.kernel.lifecycle.LifeSupport;
import org.neo4j.kernel.lifecycle.LifecycleAdapter;
import org.neo4j.storageengine.api.LogMetadataProviderImpl;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.LifeExtension;
import org.neo4j.test.extension.pagecache.EphemeralPageCacheExtension;
import org.neo4j.test.utils.TestDirectory;
import org.neo4j.wal.EmptyLogTailMetadata;

@EphemeralPageCacheExtension
@ExtendWith(LifeExtension.class)
class BlockPrefetchingTransactionApplierTest {
    @Inject
    private FileSystemAbstraction fs;

    @Inject
    private TestDirectory directory;

    @Inject
    private PageCache pageCache;

    @Inject
    private LifeSupport life;

    private Stores stores;
    private BlockCommandSerialization serialization;

    @BeforeEach
    void setUp() throws IOException {
        setUp(true);
    }

    private void setUp(boolean vectorsEnabled) throws IOException {
        var version = vectorsEnabled ? KernelVersion.VERSION_VECTOR_TYPE_INTRODUCED : KernelVersion.V2025_08;
        serialization = BlockCommandReaderFactory.INSTANCE.get(version);
        var config = Config.newBuilder()
                .set(GraphDatabaseInternalSettings.latest_kernel_version, version.version())
                .build();
        stores = life.add(blockStoresForLatestKernelVersion(
                        fs,
                        BlockDatabaseLayout.ofFlat(directory.directory("store")),
                        pageCache,
                        new LogMetadataProviderImpl(new EmptyLogTailMetadata(config)))
                .with(VectorStoreHolderFactory.defaultWith(DirectVectorStoreCreator.of(() -> stores.vectorStores)))
                .build());
    }

    @ParameterizedTest
    @ValueSource(longs = {0, 1, 100, 3465, 2632572})
    void shouldPrefetchOnCreatedX1Record(long nodeId) throws Exception {
        var prefetcher = new TestPrefetcher();
        try (var applier = applier(prefetcher)) {
            applier.handle(nodeCommand(Mode.CREATE, nodeId));
        }
        assertThat(prefetcher.tasks)
                .containsExactlyInAnyOrder(new PrefetchTask(stores.x1Store.storeFile, stores.x1Store.idPage(nodeId)));
    }

    @Test
    void shouldPrefetchOnMultipleCreatedX1Records() throws Exception {
        var prefetcher = new TestPrefetcher();
        var ids = List.of(0, 1, 100, 2632572, 3465);
        try (var applier = applier(prefetcher)) {
            for (int nodeId : ids) {
                applier.handle(nodeCommand(Mode.CREATE, nodeId));
            }
        }
        var expected = new PrefetchTask(
                stores.x1Store.storeFile,
                ids.stream()
                        .map(nodeId -> stores.x1Store.idPage(nodeId))
                        .distinct()
                        .sorted()
                        .toList());
        assertThat(prefetcher.tasks).containsExactlyInAnyOrder(expected);
    }

    @ParameterizedTest
    @ValueSource(longs = {0, 1, 100, 3465, 2632572})
    void shouldPrefetchOnCreatedDynamicNodeRecord(long dynamicRecordId) throws Exception {
        long nodeId = 999;
        var prefetcher = new TestPrefetcher();
        try (var applier = applier(prefetcher)) {
            var command = nodeCommand(Mode.CREATE, nodeId);
            command.setXD(null, usedDynamicRecord(stores.dynamicNodeStore, dynamicRecordId));
            applier.handle(command);
        }
        assertThat(prefetcher.tasks)
                .containsExactlyInAnyOrder(
                        new PrefetchTask(stores.x1Store.storeFile, stores.x1Store.idPage(nodeId)),
                        new PrefetchTask(
                                stores.dynamicNodeStore.storeFile, stores.dynamicNodeStore.idPage(dynamicRecordId)));
    }

    @ParameterizedTest
    @ValueSource(longs = {0, 1, 100, 3465, 2632572})
    void shouldPrefetchOnDeletedX1Record(long nodeId) throws Exception {
        var prefetcher = new TestPrefetcher();
        try (var applier = applier(prefetcher)) {
            applier.handle(nodeCommand(Mode.DELETE, nodeId));
        }
        assertThat(prefetcher.tasks)
                .containsExactlyInAnyOrder(new PrefetchTask(stores.x1Store.storeFile, stores.x1Store.idPage(nodeId)));
    }

    @ParameterizedTest
    @ValueSource(longs = {0, 1, 100, 3465, 2632572})
    void shouldPrefetchOnDeletedDynamicRecord(long dynamicRecordId) throws Exception {
        long nodeId = 0;
        var prefetcher = new TestPrefetcher();
        try (var applier = applier(prefetcher)) {
            var command = nodeCommand(Mode.DELETE, nodeId);
            command.setXD(usedDynamicRecord(stores.dynamicNodeStore, dynamicRecordId), null);
            applier.handle(command);
        }
        assertThat(prefetcher.tasks)
                .containsExactlyInAnyOrder(
                        new PrefetchTask(stores.x1Store.storeFile, stores.x1Store.idPage(nodeId)),
                        new PrefetchTask(
                                stores.dynamicNodeStore.storeFile, stores.dynamicNodeStore.idPage(dynamicRecordId)));
    }

    @ParameterizedTest
    @ValueSource(longs = {0, 1, 100, 3465, 2632572})
    void shouldPrefetchOnUpdatedX1Record(long nodeId) throws Exception {
        var prefetcher = new TestPrefetcher();
        try (var applier = applier(prefetcher)) {
            var command = nodeCommand(Mode.UPDATE, nodeId);
            command.setX1(null, new byte[5]);
            applier.handle(command);
        }
        assertThat(prefetcher.tasks)
                .containsExactlyInAnyOrder(new PrefetchTask(stores.x1Store.storeFile, stores.x1Store.idPage(nodeId)));
    }

    @ParameterizedTest
    @ValueSource(longs = {0, 1, 100, 3465, 2632572})
    void shouldPrefetchOnUpdatedXDRecord(long dynamicRecordId) throws Exception {
        long nodeId = 0;
        var prefetcher = new TestPrefetcher();
        try (var applier = applier(prefetcher)) {
            var command = nodeCommand(Mode.UPDATE, nodeId);
            var xdRecord = usedDynamicRecord(stores.dynamicNodeStore, dynamicRecordId);
            command.setXD(xdRecord, xdRecord);
            applier.handle(command);
        }
        assertThat(prefetcher.tasks)
                .containsExactlyInAnyOrder(new PrefetchTask(
                        stores.dynamicNodeStore.storeFile, stores.dynamicNodeStore.idPage(dynamicRecordId)));
    }

    @ParameterizedTest
    @ValueSource(longs = {0, 1, 100, 3465, 2632572})
    void shouldPrefetchOnCreatedRelX1Record(long nodeId) throws Exception {
        var prefetcher = new TestPrefetcher();
        try (var applier = applier(prefetcher)) {
            applier.handle(relsCommand(Mode.CREATE, nodeId));
        }
        assertThat(prefetcher.tasks)
                .containsExactlyInAnyOrder(new PrefetchTask(stores.x1Store.storeFile, stores.x1Store.idPage(nodeId)));
    }

    @ParameterizedTest
    @ValueSource(longs = {0, 1, 100, 3465, 2632572})
    void shouldPrefetchOnCreatedDynamicRelRecord(long dynamicRecordId) throws Exception {
        long nodeId = 999;
        var prefetcher = new TestPrefetcher();
        try (var applier = applier(prefetcher)) {
            var command = relsCommand(Mode.CREATE, nodeId);
            command.setXD(null, usedDynamicRecord(stores.dynamicRelationshipStore, dynamicRecordId));
            applier.handle(command);
        }
        assertThat(prefetcher.tasks)
                .containsExactlyInAnyOrder(
                        new PrefetchTask(stores.x1Store.storeFile, stores.x1Store.idPage(nodeId)),
                        new PrefetchTask(
                                stores.dynamicRelationshipStore.storeFile,
                                stores.dynamicRelationshipStore.idPage(dynamicRecordId)));
    }

    @ParameterizedTest
    @ValueSource(longs = {0, 1, 100, 3465, 2632572})
    void shouldPrefetchOnDeletedRelX1Record(long nodeId) throws Exception {
        var prefetcher = new TestPrefetcher();
        try (var applier = applier(prefetcher)) {
            applier.handle(relsCommand(Mode.DELETE, nodeId));
        }
        assertThat(prefetcher.tasks)
                .containsExactlyInAnyOrder(new PrefetchTask(stores.x1Store.storeFile, stores.x1Store.idPage(nodeId)));
    }

    @ParameterizedTest
    @ValueSource(longs = {0, 1, 100, 3465, 2632572})
    void shouldPrefetchOnDeletedRelDynamicRecord(long dynamicRecordId) throws Exception {
        long nodeId = 0;
        var prefetcher = new TestPrefetcher();
        try (var applier = applier(prefetcher)) {
            var command = relsCommand(Mode.DELETE, nodeId);
            command.setXD(usedDynamicRecord(stores.dynamicRelationshipStore, dynamicRecordId), null);
            applier.handle(command);
        }
        assertThat(prefetcher.tasks)
                .containsExactlyInAnyOrder(
                        new PrefetchTask(stores.x1Store.storeFile, stores.x1Store.idPage(nodeId)),
                        new PrefetchTask(
                                stores.dynamicRelationshipStore.storeFile,
                                stores.dynamicRelationshipStore.idPage(dynamicRecordId)));
    }

    @ParameterizedTest
    @ValueSource(longs = {0, 1, 100, 3465, 2632572})
    void shouldPrefetchOnUpdatedRelX1Record(long nodeId) throws Exception {
        var prefetcher = new TestPrefetcher();
        try (var applier = applier(prefetcher)) {
            var command = relsCommand(Mode.UPDATE, nodeId);
            command.setX1(null, new byte[5]);
            applier.handle(command);
        }
        assertThat(prefetcher.tasks)
                .containsExactlyInAnyOrder(new PrefetchTask(stores.x1Store.storeFile, stores.x1Store.idPage(nodeId)));
    }

    @ParameterizedTest
    @ValueSource(longs = {0, 1, 100, 3465, 2632572})
    void shouldPrefetchOnUpdatedRelXDRecord(long dynamicRecordId) throws Exception {
        long nodeId = 0;
        var prefetcher = new TestPrefetcher();
        try (var applier = applier(prefetcher)) {
            var command = relsCommand(Mode.UPDATE, nodeId);
            var xdRecord = usedDynamicRecord(stores.dynamicRelationshipStore, dynamicRecordId);
            command.setXD(xdRecord, xdRecord);
            applier.handle(command);
        }
        assertThat(prefetcher.tasks)
                .containsExactlyInAnyOrder(new PrefetchTask(
                        stores.dynamicRelationshipStore.storeFile,
                        stores.dynamicRelationshipStore.idPage(dynamicRecordId)));
    }

    @ParameterizedTest
    @ValueSource(longs = {0, 1, 100, 3465, 2632572})
    void shouldPrefetchOnCreatedRelIdMappingRecord(long relId) throws Exception {
        long nodeId = 0;
        var prefetcher = new TestPrefetcher();
        try (var applier = applier(prefetcher)) {
            var command = relsCommand(Mode.CREATE, nodeId);
            command.createdSparseIdMaps = HeapTrackingArrayList.newArrayList(command.memoryTracker);
            command.createdSparseIdMaps.add(new IdMap(relId, 3, 9));
            applier.handle(command);
        }
        assertThat(prefetcher.tasks)
                .containsExactlyInAnyOrder(
                        new PrefetchTask(stores.x1Store.storeFile, stores.x1Store.idPage(nodeId)),
                        new PrefetchTask(
                                stores.relationshipIdMapStore.storeFile, stores.relationshipIdMapStore.idPage(relId)));
    }

    @ParameterizedTest
    @ValueSource(longs = {0, 1, 100, 3465, 2632572})
    void shouldPrefetchOnDeletedRelIdMappingRecord(long relId) throws Exception {
        long nodeId = 0;
        var prefetcher = new TestPrefetcher();
        try (var applier = applier(prefetcher)) {
            var command = relsCommand(Mode.CREATE, nodeId);
            command.deletedSparseIdMaps = HeapTrackingLongArrayList.newLongArrayList(command.memoryTracker);
            command.deletedSparseIdMaps.add(relId);
            applier.handle(command);
        }
        assertThat(prefetcher.tasks)
                .containsExactlyInAnyOrder(
                        new PrefetchTask(stores.x1Store.storeFile, stores.x1Store.idPage(nodeId)),
                        new PrefetchTask(
                                stores.relationshipIdMapStore.storeFile, stores.relationshipIdMapStore.idPage(relId)));
    }

    @ParameterizedTest
    @ValueSource(longs = {0, 1, 100, 3465, 2632572})
    void shouldPrefetchOnCreatedNodeBigPropertyValueRecord(long recordId) throws Exception {
        long nodeId = 0;
        var prefetcher = new TestPrefetcher();
        try (var applier = applier(prefetcher)) {
            var command = nodeCommand(Mode.UPDATE, nodeId);
            command.createdBigValueRecord(new BigPropertyValueRecord(recordId, 1, (byte) 1, BlockByteBuffer.EMPTY));
            applier.handle(command);
        }
        assertThat(prefetcher.tasks)
                .containsExactlyInAnyOrder(new PrefetchTask(
                        stores.bigPropertyValueStore.storeFile, stores.bigPropertyValueStore.idPage(recordId)));
    }

    @ParameterizedTest
    @ValueSource(longs = {0, 1, 100, 3465, 2632572})
    void shouldPrefetchOnDeletedNodeBigPropertyValueRecord(long recordId) throws Exception {
        long nodeId = 0;
        var prefetcher = new TestPrefetcher();
        try (var applier = applier(prefetcher)) {
            var command = nodeCommand(Mode.UPDATE, nodeId);
            command.deletedBigValueRecord(new BigPropertyValueRecord(recordId, 1, (byte) 1, BlockByteBuffer.EMPTY));
            applier.handle(command);
        }
        assertThat(prefetcher.tasks)
                .containsExactlyInAnyOrder(new PrefetchTask(
                        stores.bigPropertyValueStore.storeFile, stores.bigPropertyValueStore.idPage(recordId)));
    }

    @ParameterizedTest
    @ValueSource(longs = {0, 1, 100, 3465, 2632572})
    void shouldPrefetchOnCreatedRelBigPropertyValueRecord(long recordId) throws Exception {
        long nodeId = 0;
        var prefetcher = new TestPrefetcher();
        try (var applier = applier(prefetcher)) {
            var command = relsCommand(Mode.UPDATE, nodeId);
            command.createdBigValueRecord(new BigPropertyValueRecord(recordId, 1, (byte) 1, BlockByteBuffer.EMPTY));
            applier.handle(command);
        }
        assertThat(prefetcher.tasks)
                .containsExactlyInAnyOrder(new PrefetchTask(
                        stores.bigPropertyValueStore.storeFile, stores.bigPropertyValueStore.idPage(recordId)));
    }

    @ParameterizedTest
    @ValueSource(longs = {0, 1, 100, 3465, 2632572})
    void shouldPrefetchOnDeletedRelBigPropertyValueRecord(long recordId) throws Exception {
        long nodeId = 0;
        var prefetcher = new TestPrefetcher();
        try (var applier = applier(prefetcher)) {
            var command = relsCommand(Mode.UPDATE, nodeId);
            command.deletedBigValueRecord(new BigPropertyValueRecord(recordId, 1, (byte) 1, BlockByteBuffer.EMPTY));
            applier.handle(command);
        }
        assertThat(prefetcher.tasks)
                .containsExactlyInAnyOrder(new PrefetchTask(
                        stores.bigPropertyValueStore.storeFile, stores.bigPropertyValueStore.idPage(recordId)));
    }

    @ParameterizedTest
    @ValueSource(longs = {0, 1, 100, 3465, 2632572})
    void shouldPrefetchOnCreatedNodeVectorValueRecord(long recordId) throws Exception {
        long nodeId = 0;
        var prefetcher = new TestPrefetcher();
        stores.vectorStores.getOrCreateNew(Vector.CoordinateType.FLOAT32, 56);
        try (var applier = applier(prefetcher)) {
            var command = nodeCommand(Mode.UPDATE, nodeId);
            command.createdVectorValueRecord(new VectorPropertyValueRecord(
                    new VectorRecordId(new VectorStoreIdType(Vector.CoordinateType.FLOAT32, 56), recordId),
                    nodeId,
                    EntityType.NODE,
                    (byte) 1,
                    BlockByteBuffer.EMPTY));
            applier.handle(command);
        }
        var vectorStore = stores.vectorStores.get(Vector.CoordinateType.FLOAT32, 56);
        assertThat(prefetcher.tasks)
                .containsExactlyInAnyOrder(new PrefetchTask(vectorStore.storeFile(), vectorStore.idPage(recordId)));
    }

    @ParameterizedTest
    @ValueSource(longs = {0, 1, 100, 3465, 2632572})
    void shouldPrefetchOnDeletedNodeVectorValueRecord(long recordId) throws Exception {
        long nodeId = 0;
        var prefetcher = new TestPrefetcher();
        stores.vectorStores.getOrCreateNew(Vector.CoordinateType.INTEGER16, 6);
        try (var applier = applier(prefetcher)) {
            var command = nodeCommand(Mode.UPDATE, nodeId);
            command.deletedVectorValueRecord(new VectorPropertyValueRecord(
                    new VectorRecordId(new VectorStoreIdType(Vector.CoordinateType.INTEGER16, 6), recordId),
                    nodeId,
                    EntityType.NODE,
                    (byte) 1,
                    BlockByteBuffer.EMPTY));
            applier.handle(command);
        }
        var vectorStore = stores.vectorStores.get(Vector.CoordinateType.INTEGER16, 6);
        assertThat(prefetcher.tasks)
                .containsExactlyInAnyOrder(new PrefetchTask(vectorStore.storeFile(), vectorStore.idPage(recordId)));
    }

    @ParameterizedTest
    @ValueSource(longs = {0, 1, 100, 3465, 2632572})
    void shouldPrefetchOnCreatedRelVectorValueRecord(long recordId) throws Exception {
        long nodeId = 0;
        var prefetcher = new TestPrefetcher();
        stores.vectorStores.getOrCreateNew(Vector.CoordinateType.FLOAT64, 486);
        try (var applier = applier(prefetcher)) {
            var command = relsCommand(Mode.UPDATE, nodeId);
            command.createdVectorValueRecord(new VectorPropertyValueRecord(
                    new VectorRecordId(new VectorStoreIdType(Vector.CoordinateType.FLOAT64, 486), recordId),
                    nodeId,
                    EntityType.RELATIONSHIP,
                    (byte) 1,
                    BlockByteBuffer.EMPTY));
            applier.handle(command);
        }
        var vectorStore = stores.vectorStores.get(Vector.CoordinateType.FLOAT64, 486);
        assertThat(prefetcher.tasks)
                .containsExactlyInAnyOrder(new PrefetchTask(vectorStore.storeFile(), vectorStore.idPage(recordId)));
    }

    @ParameterizedTest
    @ValueSource(longs = {0, 1, 100, 3465, 2632572})
    void shouldPrefetchOnDeletedRelVectorValueRecord(long recordId) throws Exception {
        long nodeId = 0;
        var prefetcher = new TestPrefetcher();
        stores.vectorStores.getOrCreateNew(Vector.CoordinateType.INTEGER8, 1);
        try (var applier = applier(prefetcher)) {
            var command = relsCommand(Mode.UPDATE, nodeId);
            command.deletedVectorValueRecord(new VectorPropertyValueRecord(
                    new VectorRecordId(new VectorStoreIdType(Vector.CoordinateType.INTEGER8, 1), recordId),
                    nodeId,
                    EntityType.RELATIONSHIP,
                    (byte) 1,
                    BlockByteBuffer.EMPTY));
            applier.handle(command);
        }
        var vectorStore = stores.vectorStores.get(Vector.CoordinateType.INTEGER8, 1);
        assertThat(prefetcher.tasks)
                .containsExactlyInAnyOrder(new PrefetchTask(vectorStore.storeFile(), vectorStore.idPage(recordId)));
    }

    @Test
    void shouldNotPrefetchVectorValueRecordIfVectorStoreHasNotBeenCreatedYet() throws Exception {
        long nodeId = 0;
        long recordId = 0;
        var prefetcher = new TestPrefetcher();
        try (var applier = applier(prefetcher)) {
            var command = nodeCommand(Mode.UPDATE, nodeId);
            command.createdVectorValueRecord(new VectorPropertyValueRecord(
                    new VectorRecordId(new VectorStoreIdType(Vector.CoordinateType.FLOAT32, 56), recordId),
                    nodeId,
                    EntityType.NODE,
                    (byte) 1,
                    BlockByteBuffer.EMPTY));
            applier.handle(command);
        }
        assertThat(prefetcher.tasks).isEmpty();
    }

    @Test
    void shouldPrefetchMultipleVectorValueRecords() throws Exception {
        long nodeId = 0;
        var prefetcher = new TestPrefetcher();

        record Case(long recordId, VectorStoreIdType idType) {}
        var cases = List.of(
                new Case(0, new VectorStoreIdType(Vector.CoordinateType.FLOAT32, 56)),
                new Case(560, new VectorStoreIdType(Vector.CoordinateType.INTEGER64, 888)),
                new Case(27637, new VectorStoreIdType(Vector.CoordinateType.INTEGER8, 4096)),
                new Case(1, new VectorStoreIdType(Vector.CoordinateType.FLOAT64, 1)),
                new Case(100000, new VectorStoreIdType(Vector.CoordinateType.FLOAT64, 1)),
                new Case(64574, new VectorStoreIdType(Vector.CoordinateType.FLOAT64, 1)));

        try (var applier = applier(prefetcher)) {
            for (var aCase : cases) {
                stores.vectorStores.getOrCreateNew(
                        aCase.idType().coordinate(), aCase.idType().dimensions());
                var command = nodeCommand(Mode.UPDATE, aCase.recordId);
                command.createdVectorValueRecord(new VectorPropertyValueRecord(
                        new VectorRecordId(aCase.idType(), aCase.recordId),
                        nodeId,
                        EntityType.NODE,
                        (byte) 1,
                        BlockByteBuffer.EMPTY));
                applier.handle(command);
            }
        }

        var expected = cases.stream()
                // Group by which store
                .collect(groupingBy(Case::idType))
                .entrySet()
                .stream()
                // For each store:
                .map(entry -> {
                    var vectorStore = stores.vectorStores.get(
                            entry.getKey().coordinate(), entry.getKey().dimensions());
                    var pages = entry.getValue().stream()
                            .mapToLong(Case::recordId)
                            .map(vectorStore::idPage)
                            .distinct()
                            .sorted()
                            .boxed()
                            .toList();
                    return new PrefetchTask(vectorStore.storeFile(), pages);
                })
                .toList();
        assertThat(prefetcher.tasks).containsExactlyInAnyOrderElementsOf(expected);
    }

    @Test
    void shouldStartPrefetchingVectorsAfterUpgrade() throws Exception {
        long nodeId = 0;
        long recordId = 0;
        var prefetcher = new TestPrefetcher();

        stores.shutdown();
        setUp(false);

        try (var applier = applier(prefetcher)) {
            // Enable vector stores after applier has been created.
            stores.resetVectorStores(VectorStoreHolderFactory.Method.ENABLE_VIA_UPGRADE);
            stores.vectorStores.getOrCreateNew(Vector.CoordinateType.FLOAT32, 56);

            var command = nodeCommand(Mode.UPDATE, nodeId);
            command.createdVectorValueRecord(new VectorPropertyValueRecord(
                    new VectorRecordId(new VectorStoreIdType(Vector.CoordinateType.FLOAT32, 56), recordId),
                    nodeId,
                    EntityType.NODE,
                    (byte) 1,
                    BlockByteBuffer.EMPTY));
            applier.handle(command);
        }
        var vectorStore = stores.vectorStores.get(Vector.CoordinateType.FLOAT32, 56);
        assertThat(prefetcher.tasks)
                .containsExactlyInAnyOrder(new PrefetchTask(vectorStore.storeFile(), vectorStore.idPage(recordId)));
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void shouldNotPrefetchNodeThatTurnsDense(boolean nodeCreatedNow) throws IOException {
        // when
        long nodeId = 11;
        var prefetcher = new TestPrefetcher();
        try (var applier = applier(prefetcher)) {
            var relationships = relsCommand(nodeCreatedNow ? Mode.CREATE : Mode.UPDATE, nodeId);
            relationships.denseEdge = true;
            relationships.denseRelationships = HeapTrackingArrayList.newArrayList(relationships.memoryTracker);
            relationships.denseRelationships.add(new RelationshipsCommand.DenseRelationship(
                    0, 1, 2, true, Mode.CREATE, EMPTY_BYTE_ARRAY, false, null, false, null));
            applier.handle(relationships);
        }

        // then
        var expectedTasks = nodeCreatedNow
                ? List.of(new PrefetchTask(stores.x1Store.storeFile, stores.x1Store.idPage(nodeId)))
                : Collections.emptyList();
        assertThat(prefetcher.tasks).isEqualTo(expectedTasks);
    }

    @ParameterizedTest
    @EnumSource(Mode.class)
    void shouldPrefetchDenseNodeWritesForAlreadyDenseNode(Mode denseRelationshipMode) throws Exception {
        // given an existing dense node
        long nodeId = 123;
        try (var updater = stores.denseStore.newUpdater(NULL_CONTEXT)) {
            updater.createDenseNode(nodeId);
        }

        // when
        long expectedPageId = stores.denseStore.rootPageId(nodeId, NULL_CONTEXT).orElseThrow();
        var prefetcher = new TestPrefetcher();
        try (var applier = applier(prefetcher)) {
            var relationships = relsCommand(Mode.UPDATE, nodeId);
            relationships.denseRelationships = HeapTrackingArrayList.newArrayList(relationships.memoryTracker);
            relationships.denseRelationships.add(new RelationshipsCommand.DenseRelationship(
                    1, 2, 3, true, denseRelationshipMode, EMPTY_BYTE_ARRAY, false, null, false, null));
            applier.handle(relationships);
        }

        // then
        assertThat(prefetcher.tasks)
                .containsExactlyInAnyOrder(new PrefetchTask(stores.denseStore.storeFile(), expectedPageId));
    }

    @Test
    void shouldPrefetchDenseNodeThatGetsDeleted() throws Exception {
        // given an existing dense node
        long nodeId = 456;
        try (var updater = stores.denseStore.newUpdater(NULL_CONTEXT)) {
            updater.createDenseNode(nodeId);
        }

        // when
        long expectedPageId = stores.denseStore.rootPageId(nodeId, NULL_CONTEXT).orElseThrow();
        var prefetcher = new TestPrefetcher();
        try (var applier = applier(prefetcher)) {
            var relationships = relsCommand(Mode.DELETE, nodeId);
            // This must be set when node turns dense the first time and also when dense node gets deleted
            relationships.denseEdge = true;
            applier.handle(relationships);
        }

        // then
        assertThat(prefetcher.tasks)
                .containsExactlyInAnyOrder(
                        new PrefetchTask(stores.denseStore.storeFile(), expectedPageId),
                        new PrefetchTask(stores.x1Store.storeFile, stores.x1Store.idPage(nodeId)));
    }

    NodeCommand nodeCommand(Mode mode, long nodeId) {
        var command = new NodeCommand(serialization, nodeId, mode, INSTANCE);
        if (mode == Mode.CREATE) {
            command.setX1(null, new byte[10]);
        }
        return command;
    }

    RelationshipsCommand relsCommand(Mode mode, long nodeId) {
        var command = new RelationshipsCommand(serialization, nodeId, mode, INSTANCE);
        if (mode == Mode.CREATE) {
            command.setX1(null, new byte[10]);
        }
        return command;
    }

    private DynamicRecord usedDynamicRecord(DynamicStore store, long id) {
        DynamicRecord record = store.newRecord();
        record.inUse = true;
        record.id = id;
        record.idSize = 1;
        record.data.position(123).flip();
        return record;
    }

    private BlockPrefetchingTransactionApplier applier(PagePrefetcher pagePrefetcher) {
        return new BlockPrefetchingTransactionApplier(pagePrefetcher, stores);
    }

    private record PrefetchTask(StoreFile storeFile, List<Long> pages) {
        PrefetchTask(StoreFile storeFile, long... pages) {
            this(storeFile, Arrays.stream(pages).boxed().toList());
        }
    }

    private static class TestPrefetcher extends LifecycleAdapter implements PagePrefetcher {
        private final List<PrefetchTask> tasks = new ArrayList<>();

        @Override
        public void submit(PrefetchSource source, StoreFile storeFile, PagesSupplier pages) {
            try {
                tasks.add(new PrefetchTask(storeFile, pages.pageIds(NULL_CONTEXT)));
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        }
    }
}
