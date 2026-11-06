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

import static java.lang.Math.ceilDiv;
import static org.assertj.core.api.Assertions.assertThat;
import static org.neo4j.internal.blockformat.StoreTestUtilities.blockStoresForLatestKernelVersion;
import static org.neo4j.io.pagecache.context.CursorContext.NULL_CONTEXT;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.neo4j.configuration.Config;
import org.neo4j.internal.blockformat.BlockAnalysis.RecordType;
import org.neo4j.internal.blockformat.id.BlockTransactionIdSequenceProvider;
import org.neo4j.internal.kernel.api.exceptions.ConstraintViolationTransactionFailureException;
import org.neo4j.io.fs.EphemeralFileSystemAbstraction;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.kernel.lifecycle.LifeSupport;
import org.neo4j.lock.ActiveLock;
import org.neo4j.lock.LockTracer;
import org.neo4j.lock.LockType;
import org.neo4j.lock.ResourceLocker;
import org.neo4j.lock.ResourceType;
import org.neo4j.memory.EmptyMemoryTracker;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.storageengine.api.LogMetadataProvider;
import org.neo4j.storageengine.api.LogMetadataProviderImpl;
import org.neo4j.storageengine.api.StorageProperty;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.pagecache.EphemeralPageCacheExtension;
import org.neo4j.test.utils.TestDirectory;
import org.neo4j.wal.EmptyLogTailMetadata;

@EphemeralPageCacheExtension
class RelationshipIdGeneratorTest {
    private final int TYPE = 42;
    private final int OTHER_TYPE = 142;
    private final long SOURCE_NODE = 20;
    private final long TARGET_NODE = 30;
    private final long OTHER_NODE = 40;
    private static final ArrayList<StorageProperty> NO_PROPERTIES = new ArrayList<>();
    private RelationshipIdGenerator idGenerator;
    private ResourceLocker resourceLocker;
    private RelationshipIdCache idCache;
    private Stores stores;
    static final BlockCommand.Dispatcher NO_MONITOR = new BlockCommand.Dispatcher.Adapter();

    @Inject
    TestDirectory directory;

    @Inject
    EphemeralFileSystemAbstraction fs;

    @Inject
    PageCache pageCache;

    private final LifeSupport life = new LifeSupport();
    private BlockCachedStoreCursors cursors;
    private GraphUpdates graphUpdates;

    private HashMap<Long, Integer> exclusiveAcquires;
    private HashMap<Long, Integer> exclusiveReleases;
    private LockTracer lockTracer;
    private TimestampTombstonesFormat tombstones;
    private CursorAccessPatternTracer.TracingCursorAccessPatternTracer accessPatternTracer;
    private LogMetadataProvider logMetadataProvider;

    @BeforeEach
    void startStore() throws IOException {
        final var logTailMetadata = new EmptyLogTailMetadata(Config.defaults());
        logMetadataProvider = new LogMetadataProviderImpl(logTailMetadata);
        stores = blockStoresForLatestKernelVersion(
                        fs, BlockDatabaseLayout.ofFlat(directory.directory("db")), pageCache, logMetadataProvider)
                .build();
        life.add(stores);
        life.start();
        cursors = new BlockCachedStoreCursors(stores, NULL_CONTEXT);
        idGenerator = new RelationshipIdGenerator(stores.relationshipIdMapStore);
        resourceLocker = new ResourceLocker() {
            @Override
            public boolean tryExclusiveLock(ResourceType resourceType, long resourceId) {
                acquireExclusive(LockTracer.NONE, resourceType, resourceId);
                return true;
            }

            @Override
            public boolean trySharedLock(ResourceType resourceType, long resourceId) {
                return false;
            }

            @Override
            public void acquireExclusive(LockTracer tracer, ResourceType resourceType, long... resourceIds) {
                assertThat(resourceType).isIn(ResourceType.NODE_LOCAL_IDS, ResourceType.NODE_RELATIONSHIPS);
                for (var resourceId : resourceIds) {
                    exclusiveAcquires.merge(resourceId, 1, (x, y) -> x + 1);
                }
            }

            @Override
            public void releaseExclusive(ResourceType resourceType, long... resourceIds) {
                assertThat(resourceType).isIn(ResourceType.NODE_LOCAL_IDS, ResourceType.NODE_RELATIONSHIPS);
                for (var resourceId : resourceIds) {
                    exclusiveReleases.merge(resourceId, 1, (x, y) -> x + 1);
                }
            }

            @Override
            public void acquireShared(LockTracer tracer, ResourceType resourceType, long... resourceIds) {
                throw new RuntimeException();
            }

            @Override
            public void releaseShared(ResourceType resourceType, long... resourceIds) {
                throw new RuntimeException();
            }

            @Override
            public Collection<ActiveLock> activeLocks(MemoryTracker memoryTracker) {
                throw new RuntimeException();
            }

            @Override
            public boolean holdsLock(long id, ResourceType resource, LockType lockType) {
                throw new RuntimeException();
            }
        };
        lockTracer = LockTracer.NONE;
        tombstones = TimestampTombstonesFormat.forTesting(0L, 0L);
        accessPatternTracer = new CursorAccessPatternTracer.TracingCursorAccessPatternTracer();
        idCache = new RelationshipIdCache(stores, accessPatternTracer, tombstones, EmptyMemoryTracker.INSTANCE);
        reset();
    }

    void reset() {
        tombstones.initialize(() -> 0L, 0L);
        idCache.initialize(NULL_CONTEXT, cursors);
        graphUpdates = BlockCommandReaderFactory.INSTANCE
                .get(logMetadataProvider.kernelVersion())
                .instantiateGraphUpdates(
                        stores,
                        new CommitSerializationBuffers(stores),
                        tombstones,
                        EmptyMemoryTracker.INSTANCE,
                        NULL_CONTEXT,
                        cursors,
                        new BlockTransactionIdSequenceProvider(stores.idGeneratorSupplier),
                        false);
        exclusiveAcquires = new HashMap<>();
        exclusiveReleases = new HashMap<>();
        accessPatternTracer.clear();
    }

    @AfterEach
    void stopStore() {
        life.shutdown();
        cursors.close();
    }

    @Test
    void canReserveLocalIdOnNewNodes() {
        createNode(SOURCE_NODE);
        createNode(TARGET_NODE);
        // Note, no store()

        var relationshipId = reserveRelationshipId(SOURCE_NODE, TARGET_NODE, TYPE);
        // Will use SOURCE_NODE as owner here even though it is not important in this case.
        assertLocalId(relationshipId, SOURCE_NODE, TYPE, 0);

        // Reserving anothher one, same source and type but different target should use next id
        relationshipId = reserveRelationshipId(SOURCE_NODE, TARGET_NODE + 1, TYPE);
        assertLocalId(relationshipId, SOURCE_NODE, TYPE, 1);

        // Yet another one but different type should use first local id
        relationshipId = reserveRelationshipId(SOURCE_NODE, TARGET_NODE, OTHER_TYPE);
        assertLocalId(relationshipId, SOURCE_NODE, OTHER_TYPE, 0);
    }

    @Test
    void canReserveLocalIdOnExistingEmptyNode() {
        createNode(SOURCE_NODE);
        createNode(TARGET_NODE);
        store();

        var relationshipId = reserveRelationshipId(SOURCE_NODE, TARGET_NODE, TYPE);
        // Will use SOURCE_NODE as owner here even though it is not important in this case.
        assertLocalId(relationshipId, SOURCE_NODE, TYPE, 0);
        assertNodeLocked(SOURCE_NODE);
        assertNodeNotLocked(TARGET_NODE);

        // Reserving anothher one, same source and type but different target should use next id
        relationshipId = reserveRelationshipId(SOURCE_NODE, TARGET_NODE + 1, TYPE);
        assertLocalId(relationshipId, SOURCE_NODE, TYPE, 1);

        // Yet another one but different type should use first local id
        relationshipId = reserveRelationshipId(SOURCE_NODE, TARGET_NODE, OTHER_TYPE);
        assertLocalId(relationshipId, SOURCE_NODE, OTHER_TYPE, 0);
        // Locks should still hold
        assertNodeLocked(SOURCE_NODE);
        assertNodeNotLocked(TARGET_NODE);
    }

    @Test
    void canReserveLocalIdOnExistingSparseNode() {
        createNode(SOURCE_NODE);
        createNode(TARGET_NODE);
        createRelationship(SOURCE_NODE, TARGET_NODE, TYPE); // local id 0
        createRelationship(SOURCE_NODE, TARGET_NODE, TYPE); // local id 1
        store();

        var relationshipId = reserveRelationshipId(SOURCE_NODE, TARGET_NODE, TYPE);
        // Will use SOURCE_NODE as owner here even though it is not important in this case.
        assertLocalId(relationshipId, SOURCE_NODE, TYPE, 2);
        assertNodeLocked(SOURCE_NODE);
        assertNodeNotLocked(TARGET_NODE);
    }

    @Test
    void canReserveLocalIdOnExistingSparseNodeWithManyRelationships() {
        createNode(SOURCE_NODE);
        createNode(TARGET_NODE);
        final var LOCAL_ID = RelationshipIdCache.NUM_IDS_PER_OFFSET + 1;
        for (var i = 0; i < LOCAL_ID; i++) {
            createRelationship(SOURCE_NODE, TARGET_NODE, TYPE);
        }
        store();

        var relationshipId = reserveRelationshipId(SOURCE_NODE, TARGET_NODE, TYPE);
        // Will use SOURCE_NODE as owner here even though it is not important in this case.
        assertLocalId(relationshipId, SOURCE_NODE, TYPE, LOCAL_ID);
    }

    @Test
    void reservesTargetWhenSourceIsBig() {
        createNode(SOURCE_NODE);
        // Source has many relationships to many nodes
        final var LOCAL_ID = RelationshipIdCache.NUM_IDS_PER_OFFSET * 2;
        for (var i = 0; i < LOCAL_ID; i++) {
            var targetNodeId = TARGET_NODE + i;
            createNode(targetNodeId);
            createRelationship(SOURCE_NODE, targetNodeId, TYPE);
        }
        store();

        var relationshipId = reserveRelationshipId(SOURCE_NODE, TARGET_NODE, TYPE);
        // Will use target as owner here since source should be of xd size
        assertLocalId(relationshipId, TARGET_NODE, TYPE, 0);
    }

    @Test
    void reservesOnTargetWhenNoMoreLocalIdsOnSourceForNewNodes() {
        createNode(SOURCE_NODE);
        createNode(TARGET_NODE);
        // Note, no store()

        var schemes = new ArrayList<RelationshipId.LocalScheme>();
        RelationshipId.LocalScheme currentScheme = null;
        long relationshipId;
        int count = 0;
        while (true) {
            relationshipId = reserveRelationshipId(SOURCE_NODE, TARGET_NODE, TYPE);
            if (RelationshipId.isMapped(relationshipId)) {
                break;
            }
            count++;
            var scheme = RelationshipId.LocalScheme.decode(relationshipId);
            if (currentScheme == null || currentScheme != scheme) {
                currentScheme = scheme;
                schemes.add(scheme);
            }
        }
        // Both nodes should be locked at this point
        assertNodeLocked(SOURCE_NODE);
        assertNodeLocked(TARGET_NODE);
        // Should be one scheme for source and another for target when source ran out of ids
        assertThat(schemes).hasSize(2);
        var sourceScheme = schemes.get(0);
        var targetScheme = schemes.get(1);
        // Should have used all ids
        assertThat(count).isEqualTo(sourceScheme.maxLocalId() + 1 + targetScheme.maxLocalId() + 1);
        assertThat(sourceScheme.isOutgoing()).isTrue();
        assertThat(targetScheme.isOutgoing()).isFalse();
    }

    @Test
    void reservesMappedWhenTypeIsTooBig() {
        // Determine the biggest possible type id and use something bigger than that
        int biggestTypeId = 0;
        for (var scheme : RelationshipId.schemes) {
            if (scheme != null) {
                int maxType = scheme.maxType();
                if (maxType > biggestTypeId) {
                    biggestTypeId = maxType;
                }
            }
        }
        biggestTypeId += 1;
        createNode(SOURCE_NODE);
        createNode(TARGET_NODE);
        var relationshipId = reserveRelationshipId(SOURCE_NODE, TARGET_NODE, biggestTypeId);

        assertThat(RelationshipId.isMapped(relationshipId)).isTrue();
        // Nothing should be locked here
        assertNodeNotLocked(SOURCE_NODE);
        assertNodeNotLocked(TARGET_NODE);
    }

    @Test
    void reserveMappedWhenBothNodesAreDense() {
        createDenseNodes(SOURCE_NODE, TARGET_NODE, TYPE);
        store();

        var relationshipId = reserveRelationshipId(SOURCE_NODE, TARGET_NODE, TYPE);

        assertThat(RelationshipId.isMapped(relationshipId)).isTrue();
        // Nothing should be locked here and not even locked for a moment!
        assertNodeNeverLocked(SOURCE_NODE);
        assertNodeNeverLocked(TARGET_NODE);
    }

    @Test
    void reservesPerType() {
        // Local ids should be per type
        createNode(SOURCE_NODE);
        createNode(TARGET_NODE);

        var relationshipIdForType = reserveRelationshipId(SOURCE_NODE, TARGET_NODE, TYPE);
        assertLocalId(relationshipIdForType, SOURCE_NODE, TYPE, 0);

        var relationshipIdForOtherType = reserveRelationshipId(SOURCE_NODE, TARGET_NODE, OTHER_TYPE);
        // This should also have local id 0
        assertLocalId(relationshipIdForOtherType, SOURCE_NODE, OTHER_TYPE, 0);
    }

    @Test
    void shouldReserveOnSparseIfOneIsDense() {
        // Make SOURCE_NODE dense
        createDenseNodes(SOURCE_NODE, OTHER_NODE, TYPE);
        createNode(TARGET_NODE);
        // Make TARGET_NODE sparse with one relationship
        createRelationship(TARGET_NODE, OTHER_NODE, TYPE); // local id 0
        store();

        // Should pick target as owner of local id
        var relationshipIdForType = reserveRelationshipId(SOURCE_NODE, TARGET_NODE, TYPE);
        assertLocalId(relationshipIdForType, TARGET_NODE, TYPE, 1);
    }

    @Test
    void shouldReserveOnNewNodeIfOneIsNew() {
        createNode(SOURCE_NODE);
        createNode(OTHER_NODE);
        createRelationship(SOURCE_NODE, OTHER_NODE, TYPE);
        store();
        createNode(TARGET_NODE); // Not stored

        // Should pick target as owner of local id
        var relationshipIdForType = reserveRelationshipId(SOURCE_NODE, TARGET_NODE, TYPE);
        assertLocalId(relationshipIdForType, TARGET_NODE, TYPE, 0);
    }

    @Test
    void shouldUseLocalIdIfThereIsSpaceOnSourceNodeWhenTargetIsDense() {
        // Nodes are not created in the same transaction as the id
        // Target is dense
        // Should use local id from the source node since it has space for it
        createDenseNodes(TARGET_NODE, OTHER_NODE, TYPE);
        createNode(SOURCE_NODE);
        store();

        var relationshipId = idGenerator.reserveId(
                SOURCE_NODE, TARGET_NODE, TYPE, resourceLocker, lockTracer, idCache, false, false, NULL_CONTEXT);
        assertLocalId(relationshipId, SOURCE_NODE, TYPE, 0);
        assertNodeLocked(SOURCE_NODE);
        assertNodeNotLocked(TARGET_NODE);
    }

    @Test
    void shouldNotReadDenseRelationshipsForLoop() {
        // Nodes are not created in the same transaction as the id
        // Target is dense
        createDenseNodes(SOURCE_NODE, OTHER_NODE, TYPE);
        store();

        var relationshipIdDenseType = idGenerator.reserveId(
                SOURCE_NODE, SOURCE_NODE, TYPE, resourceLocker, lockTracer, idCache, false, false, NULL_CONTEXT);
        assertThat(RelationshipId.isMapped(relationshipIdDenseType)).isTrue();
        assertThat(accessPatternTracer.sum(CursorAccessPatternTracer.TracingThreadAccess::getDenseNodeSeeks))
                .isZero();

        var relationshipSparseType = idGenerator.reserveId(
                SOURCE_NODE, SOURCE_NODE, OTHER_TYPE, resourceLocker, lockTracer, idCache, false, false, NULL_CONTEXT);
        assertLocalId(relationshipSparseType, SOURCE_NODE, OTHER_TYPE, 0);
        assertThat(accessPatternTracer.sum(CursorAccessPatternTracer.TracingThreadAccess::getDenseNodeSeeks))
                .isZero();
    }

    @MethodSource("permutations")
    @ParameterizedTest(name = "sourceType:{0}, targetType:{1}")
    void shouldCreateLocalIds(RecordType sourceType, RecordType targetType) {
        // Create other node so we have something to connect with
        createNode(OTHER_NODE);
        store();

        // Then create nodes, if they should be in store
        createNodeForTypeAndStore(sourceType, SOURCE_NODE, OTHER_NODE);
        createNodeForTypeAndStore(targetType, TARGET_NODE, OTHER_NODE);

        createNodeForTxState(sourceType, SOURCE_NODE);
        createNodeForTxState(targetType, TARGET_NODE);
        // Note, no store()

        // Allocate until we see mapped ids
        int numLocalIds = 0;
        while (!RelationshipId.isMapped(reserveRelationshipId(SOURCE_NODE, TARGET_NODE, TYPE))) {
            numLocalIds++;
        }

        // Check expected number of local ids
        assertThat(numLocalIds).isEqualTo(expectedLocalIds(sourceType) + expectedLocalIds(targetType));

        // And the number of loads
        assertThat(accessPatternTracer.sum(CursorAccessPatternTracer.TracingThreadAccess::getNodeLoads))
                .isZero();
        assertThat(accessPatternTracer.sum(CursorAccessPatternTracer.TracingThreadAccess::getDenseNodeSeeks))
                .isZero();
        assertThat(accessPatternTracer.sum(
                        CursorAccessPatternTracer.TracingThreadAccess::getRelationshipsRecordX1Loads))
                .isEqualTo(numX1LoadsForLocalIds(sourceType) + numX1LoadsForLocalIds(targetType));
        assertThat(accessPatternTracer.sum(
                        CursorAccessPatternTracer.TracingThreadAccess::getRelationshipsRecordXDLoads))
                .isEqualTo(numXDLoadsForLocalIds(sourceType) + numXDLoadsForLocalIds(targetType));
    }

    @MethodSource("recordTypes")
    @ParameterizedTest
    void shouldCreateLocalIdsForLoops(RecordType type) {
        // Create other node so we have something to connect with
        createNode(OTHER_NODE);
        store();

        // Then create nodes, if they should be in store
        createNodeForTypeAndStore(type, SOURCE_NODE, OTHER_NODE);

        createNodeForTxState(type, SOURCE_NODE);
        // Note, no store()

        // Allocate until we see mapped ids
        int numLocalIds = 0;
        while (!RelationshipId.isMapped(reserveRelationshipId(SOURCE_NODE, SOURCE_NODE, TYPE))) {
            numLocalIds++;
        }

        // Check expected number of local ids
        assertThat(numLocalIds).isEqualTo(expectedLocalIds(type));

        // And the number of loads
        assertThat(accessPatternTracer.sum(CursorAccessPatternTracer.TracingThreadAccess::getNodeLoads))
                .isZero();
        assertThat(accessPatternTracer.sum(CursorAccessPatternTracer.TracingThreadAccess::getDenseNodeSeeks))
                .isZero();
        assertThat(accessPatternTracer.sum(
                        CursorAccessPatternTracer.TracingThreadAccess::getRelationshipsRecordX1Loads))
                .isEqualTo(numX1LoadsForLocalIds(type));
        assertThat(accessPatternTracer.sum(
                        CursorAccessPatternTracer.TracingThreadAccess::getRelationshipsRecordXDLoads))
                .isEqualTo(numXDLoadsForLocalIds(type));
    }

    static Stream<Arguments> permutations() {
        List<Arguments> permutations = new ArrayList<>();
        for (RecordType sourceType : relevantRecordTypes()) {
            for (RecordType targetType : relevantRecordTypes()) {
                permutations.add(Arguments.arguments(sourceType, targetType));
            }
        }
        return permutations.stream();
    }

    static Stream<Arguments> recordTypes() {
        return relevantRecordTypes().stream().map(Arguments::arguments);
    }

    static List<RecordType> relevantRecordTypes() {
        return Arrays.stream(RecordType.values())
                .filter(t -> t != RecordType.HUGE)
                .toList();
    }

    void createNodeForTypeAndStore(RecordType type, long nodeId, long otherNodeId) {
        if (type != RecordType.NONE) {
            createNode(nodeId);
            for (int i = 0; i < numRelsForType(type); i++) {
                long relId = createRelationship(nodeId, otherNodeId, TYPE);
                assertThat(RelationshipId.isMapped(relId)).isFalse();
                assertThat(RelationshipId.LocalScheme.decode(relId).nodeId(relId))
                        .isEqualTo(nodeId);
            }
            store();
        }
    }

    void createNodeForTxState(RecordType type, long nodeId) {
        if (type == RecordType.NONE) {
            createNode(nodeId);
        }
    }

    private static int numRelsForType(RecordType type) {
        return switch (type) {
            case NONE -> 0;
            case X1 -> 5;
            case XD -> 50;
            case DENSE -> 500;
            case HUGE -> throw new IllegalArgumentException("Unexpected type: " + type);
        };
    }

    private static int expectedLocalIds(RecordType type) {
        int maxLocalId = RelationshipId.schemes[1].maxLocalId();
        return switch (type) {
            case NONE, X1, XD -> maxLocalId + 1 - numRelsForType(type);
            case DENSE -> 0;
            case HUGE -> throw new IllegalArgumentException("Unexpected type: " + type);
        };
    }

    private static int numX1LoadsForLocalIds(RecordType type) {
        int maxLocalId = RelationshipId.schemes[1].maxLocalId();
        return switch (type) {
            case NONE, DENSE -> 0;
            case X1, XD ->
                ceilDiv(
                        maxLocalId - numRelsForType(type) / RelationshipIdCache.NUM_IDS_PER_OFFSET,
                        RelationshipIdCache.NUM_IDS_PER_OFFSET);
            case HUGE -> throw new IllegalArgumentException("Unexpected type: " + type);
        };
    }

    private static int numXDLoadsForLocalIds(RecordType type) {
        return switch (type) {
            case NONE, X1, DENSE -> 0;
            case XD -> numX1LoadsForLocalIds(type);
            case HUGE -> throw new IllegalArgumentException("Unexpected type: " + type);
        };
    }

    private long createRelationship(long source, long target, int type) {
        var relationshipId = reserveRelationshipId(source, target, type);
        graphUpdates.createRelationship(relationshipId, type, source, target, NO_PROPERTIES);
        return relationshipId;
    }

    private long reserveRelationshipId(long source, long target, int type) {
        return idGenerator.reserveId(
                source,
                target,
                type,
                resourceLocker,
                lockTracer,
                idCache,
                !nodeExists(source),
                !nodeExists(target),
                NULL_CONTEXT);
    }

    private boolean nodeExists(long id) {
        return stores.x1Store.exists(cursors, id);
    }

    private void createNode(long id) {
        graphUpdates.create(id);
    }

    private void createDenseNodes(long id1, long id2, int type) {
        graphUpdates.create(id1);
        graphUpdates.create(id2);
        // Make both nodes dense by adding relationships between them
        for (var i = 0; i < MutableRelationships.MAX_SPARSE_RELS_PER_TYPE + 1; i++) {
            var relationshipId = reserveRelationshipId(id1, id2, type);
            graphUpdates.createRelationship(relationshipId, type, id1, id2, NO_PROPERTIES);
        }
    }

    void assertLocalId(long relationshipId, long expectedNodeId, int expectedType, int expectedLocalId) {
        assertThat(RelationshipId.isMapped(relationshipId)).isFalse();
        var scheme = RelationshipId.LocalScheme.decode(relationshipId);
        assertThat(scheme.localId(relationshipId)).isEqualTo(expectedLocalId);
        assertThat(scheme.nodeId(relationshipId)).isEqualTo(expectedNodeId);
        assertThat(scheme.type(relationshipId)).isEqualTo(expectedType);
    }

    int nodeLockCount(long nodeId) {
        return exclusiveAcquires.getOrDefault(nodeId, 0) - exclusiveReleases.getOrDefault(nodeId, 0);
    }

    void assertNodeLocked(long nodeId) {
        assertThat(nodeLockCount(nodeId)).isGreaterThan(0);
    }

    void assertNodeNotLocked(long nodeId) {
        assertThat(nodeLockCount(nodeId)).isEqualTo(0);
    }

    void assertNodeNeverLocked(long nodeId) {
        assertThat(exclusiveAcquires.getOrDefault(nodeId, 0)).isEqualTo(0);
    }

    void store() {
        try {
            try (MinimalTestBlockTransactionApplier applier =
                    new MinimalTestBlockTransactionApplier(stores, NO_MONITOR, cursors, logMetadataProvider)) {
                graphUpdates.extractUpdates(applier);
            }
            reset();
        } catch (ConstraintViolationTransactionFailureException e) {
            throw new RuntimeException(e);
        }
    }
}
