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

import static org.assertj.core.api.Assertions.assertThat;
import static org.neo4j.internal.blockformat.MutableRelationships.Relationship;
import static org.neo4j.internal.blockformat.StoreTestUtilities.DEFAULT_INTERNAL_RECORD_SIZES;
import static org.neo4j.internal.blockformat.StoreTestUtilities.blockStoresForLatestKernelVersion;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.neo4j.configuration.Config;
import org.neo4j.internal.blockformat.CursorAccessPatternTracer.TracingCursorAccessPatternTracer;
import org.neo4j.internal.blockformat.id.BlockTransactionIdSequenceProvider;
import org.neo4j.internal.kernel.api.exceptions.ConstraintViolationTransactionFailureException;
import org.neo4j.io.fs.EphemeralFileSystemAbstraction;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.kernel.lifecycle.LifeSupport;
import org.neo4j.memory.EmptyMemoryTracker;
import org.neo4j.storageengine.api.LogMetadataProvider;
import org.neo4j.storageengine.api.LogMetadataProviderImpl;
import org.neo4j.storageengine.api.StorageProperty;
import org.neo4j.test.RandomSupport;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.LifeExtension;
import org.neo4j.test.extension.RandomExtension;
import org.neo4j.test.extension.pagecache.EphemeralPageCacheExtension;
import org.neo4j.test.utils.TestDirectory;
import org.neo4j.wal.EmptyLogTailMetadata;

@EphemeralPageCacheExtension
@ExtendWith({RandomExtension.class, LifeExtension.class})
class RelationshipIdCacheTest {
    private static final BlockCommand.Dispatcher NO_MONITOR = new BlockCommand.Dispatcher.Adapter();
    private static final ArrayList<StorageProperty> NO_PROPERTIES = new ArrayList<>();
    private static final long STARTTIME_OF_OLDEST_TX = 0;
    private static final long CURRENT_TIMESTAMP = 1;

    @Inject
    PageCache pageCache;

    @Inject
    LifeSupport life;

    @Inject
    RandomSupport random;

    @Inject
    TestDirectory directory;

    @Inject
    EphemeralFileSystemAbstraction fs;

    private Stores stores;
    private BlockCachedStoreCursors storeCursors;
    private RelationshipIdCache idCache;
    private TracingCursorAccessPatternTracer cursorAccessPatternTracing;
    private LogMetadataProvider logMetadataProvider;
    private GraphUpdates.SerializationContext serializationContext;

    @BeforeEach
    void beforeEach() throws IOException {
        fs.clear();
        final var logTailMetadata = new EmptyLogTailMetadata(Config.defaults());
        logMetadataProvider = new LogMetadataProviderImpl(logTailMetadata);
        stores = blockStoresForLatestKernelVersion(
                        fs, BlockDatabaseLayout.ofFlat(directory.directory("db")), pageCache, logMetadataProvider)
                .with(new TracingCursorAccessPatternTracer())
                .build();
        life.add(stores);
        life.start();
        storeCursors = new BlockCachedStoreCursors(stores, CursorContext.NULL_CONTEXT);
        var tombstones = TimestampTombstonesFormat.forTesting(STARTTIME_OF_OLDEST_TX, CURRENT_TIMESTAMP);
        cursorAccessPatternTracing = new TracingCursorAccessPatternTracer(false);
        idCache = new RelationshipIdCache(stores, cursorAccessPatternTracing, tombstones, EmptyMemoryTracker.INSTANCE);
        idCache.initialize(CursorContext.NULL_CONTEXT, storeCursors);
        var kernelVersion = logMetadataProvider.kernelVersion();
        serializationContext = GraphUpdates.serializationContext(
                BlockCommandReaderFactory.INSTANCE.get(kernelVersion),
                stores.layoutVersion().latestSupportedVersion(kernelVersion),
                stores,
                tombstones,
                new CommitSerializationBuffers(stores),
                storeCursors,
                CursorContext.NULL_CONTEXT,
                EmptyMemoryTracker.INSTANCE,
                new BlockTransactionIdSequenceProvider(stores.idGeneratorSupplier),
                false);
    }

    private void write(long nodeId, MutableRelationships mutable) {
        try {
            var command = mutable.serialize(nodeId, serializationContext);
            try (var applier =
                    new MinimalTestBlockTransactionApplier(stores, NO_MONITOR, storeCursors, logMetadataProvider)) {
                applier.accept(command);
            }
        } catch (ConstraintViolationTransactionFailureException ignored) {
        }
    }

    @AfterEach
    void afterEach() throws IOException {
        life.shutdown();
        serializationContext.close();
        storeCursors.close();
    }

    @Test
    void reserveOnNewNode() {
        final var nodeId = 12L;
        final var type = 7;
        final var maxLocalIds = Integer.MAX_VALUE;
        int expectedId = 0;

        for (int offset = 0; offset <= RelationshipIdCache.MAX_OFFSET; offset++) {
            // This should fail since the cache is empty (first time) or exhausted
            var id = idCache.reserve(nodeId, type, maxLocalIds);
            assertThat(id).isLessThan(0);

            // Fills the cache and reserves one id
            id = idCache.readAndReserve(nodeId, type, maxLocalIds, false);
            assertThat(id).isEqualTo(expectedId);
            assertThat(idCache.isFull(nodeId, type)).isFalse();
            expectedId++;

            // Should be able to allocate from cache now until it needs to be refilled
            for (int i = 1; i < RelationshipIdCache.NUM_IDS_PER_OFFSET; i++) {
                id = idCache.reserve(nodeId, type, maxLocalIds);
                assertThat(id).isEqualTo(expectedId);
                expectedId++;
            }

            // Should fail whenever cache is empty
            id = idCache.reserve(nodeId, type, maxLocalIds);
            assertThat(id).isLessThan(0);

            // Since we are not on the last offset it should not be full
            // Should be not be full until last offset
            assertThat(idCache.isFull(nodeId, type)).isEqualTo(offset == RelationshipIdCache.MAX_OFFSET);
        }
    }

    @Test
    void reserveOnNodeWithRandomRelationships() {
        // Write a node with random number of relationships with random local ids.
        final var nodeId = 1_000L;
        final var type = 1;
        final var outgoing = true;
        final var scheme = RelationshipId.LocalScheme.get(nodeId, type, outgoing);
        final var inUse = new HashSet<Integer>();
        writeNewNodeWithRandomRelationships(scheme, nodeId, type, outgoing, inUse);

        // Verify that it is possible to reserve up to the limits enforced by the scheme
        reserve(scheme, nodeId, type, outgoing, inUse);
    }

    @Test
    void reserveOnNodeWithTombstones() {
        final var nodeId = 1_000L;
        final var type = 1;
        final var outgoing = true;
        final var scheme = RelationshipId.LocalScheme.get(nodeId, type, outgoing);
        final var inUse = new HashSet<Integer>();
        final var relationships = writeNewNodeWithRandomRelationships(scheme, nodeId, type, outgoing, inUse);

        // Now delete at least one of these relationships to create tombstones
        var mutable = MutableRelationships.update();
        final var toDelete =
                random.selection(relationships.toArray(new Relationship[0]), 1, relationships.size(), false);
        for (var r : toDelete) {
            // Make this a tombstone
            var deleted = Relationship.delete(r.relationshipId, nodeId, r.otherNodeId, type, outgoing);
            mutable.track(deleted);
        }
        write(nodeId, mutable);

        // The deleted relationships should still be considered in use.
        // Verify that those are not reserved.
        reserve(scheme, nodeId, type, outgoing, inUse);
    }

    @Test
    void reserveOnDenseNode() {
        final var nodeId = 1_000L;
        final var type = 1;
        final var outgoing = true;
        final var scheme = RelationshipId.LocalScheme.get(nodeId, type, outgoing);
        writeDenseNode(scheme, nodeId, type, outgoing);

        // Reserve should fail since it is not cached at all
        var id = idCache.reserve(nodeId, type, scheme.maxLocalId());
        assertThat(id).isLessThan(0);

        // Read and reserve should fail and detect that the node + type is dense
        // and mark it as full.
        id = idCache.readAndReserve(nodeId, type, scheme.maxLocalId(), false);
        assertThat(id).isLessThan(0);
        assertThat(idCache.isFull(nodeId, type)).isTrue();
        assertThat(cursorAccessPatternTracing.allTracers.stream()
                        .mapToLong(CursorAccessPatternTracer.TracingThreadAccess::getDenseNodeSeeks)
                        .sum())
                .isZero();
    }

    @Test
    void reserveSparseTypeOnDenseNode() {
        final var nodeId = 1_000L;
        final var outgoing = true;
        final var denseType = 1;
        final var denseScheme = RelationshipId.LocalScheme.get(nodeId, denseType, outgoing);
        final var sparseType = getFilterTrueNegativeFor(denseType);
        final var sparseScheme = RelationshipId.LocalScheme.get(nodeId, sparseType, outgoing);
        writeDenseNode(denseScheme, nodeId, denseType, outgoing);

        var id = idCache.readAndReserve(nodeId, sparseType, sparseScheme.maxLocalId(), false);
        assertThat(id).isEqualTo(0);
    }

    @Test
    void reserveSparseTypeOnDenseNodeWithTombstones() {
        final var nodeId = 1_000L;
        final var outgoing = true;
        final var denseType = 1;
        final var denseScheme = RelationshipId.LocalScheme.get(nodeId, denseType, outgoing);
        final var sparseType = getFilterTrueNegativeFor(denseType);
        final var sparseScheme = RelationshipId.LocalScheme.get(nodeId, sparseType, outgoing);
        writeDenseNode(denseScheme, nodeId, denseType, outgoing);

        // Create a sparse relationship and delete it to make a tombstone of it
        var mutable = MutableRelationships.update();
        var relationshipId = sparseScheme.encode(nodeId, sparseType, 0);
        mutable.track(Relationship.create(relationshipId, nodeId, nodeId + 1, sparseType, outgoing, NO_PROPERTIES));
        write(nodeId, mutable);
        mutable = MutableRelationships.update();
        mutable.track(Relationship.delete(relationshipId, nodeId, nodeId + 1, sparseType, outgoing));
        write(nodeId, mutable);

        var id = idCache.readAndReserve(nodeId, sparseType, sparseScheme.maxLocalId(), false);
        assertThat(id).isEqualTo(1); // Should not use 0 since there is a tombstone for it
    }

    @Test
    void reserveIgnoresLocalIdsOwnedByOtherNodes() {
        final var nodeId = 1_000L;
        final var type = 1;
        final var mutable = MutableRelationships.create();
        for (int localId = 0; localId < 10; localId++) {
            var otherNodeId = 2_000L + localId;
            var scheme = RelationshipId.LocalScheme.get(otherNodeId, type, true);
            var relationshipId = scheme.encode(otherNodeId, type, localId);
            mutable.track(Relationship.create(relationshipId, nodeId, otherNodeId, type, false, NO_PROPERTIES));
        }
        write(nodeId, mutable);

        var scheme = RelationshipId.LocalScheme.get(nodeId, type, true);
        var id = idCache.readAndReserve(nodeId, type, scheme.maxLocalId(), false);
        assertThat(id).isEqualTo(0);
    }

    @Test
    void reserveConsidersOwnLocalIdsInBothDirections() {
        final var nodeId = 1_000L;
        final var type = 1;
        final var incomingScheme = RelationshipId.LocalScheme.get(nodeId, type, false);
        final var mutable = MutableRelationships.create();
        final var inUse = new HashSet<Integer>();
        for (int localId = 0; localId < 10; localId++) {
            var relationshipId = incomingScheme.encode(nodeId, type, localId);
            mutable.track(Relationship.create(relationshipId, nodeId, 2_000L + localId, type, false, NO_PROPERTIES));
            inUse.add(localId);
        }
        write(nodeId, mutable);

        var outgoingScheme = RelationshipId.LocalScheme.get(nodeId, type, true);
        var id = idCache.readAndReserve(nodeId, type, outgoingScheme.maxLocalId(), false);
        assertThat(inUse).doesNotContain(id);
    }

    @Test
    void reserveKeepsTypesDifferingOnlyAboveNineteenBitsApart() {
        final var nodeId = 1_000L;
        final var type = 1;
        final var otherType = type + (1 << 19);
        final var scheme = RelationshipId.LocalScheme.get(nodeId, type, true);
        final var otherScheme = RelationshipId.LocalScheme.get(nodeId, otherType, true);
        final var mutable = MutableRelationships.create();
        mutable.track(Relationship.create(scheme.encode(nodeId, type, 0), nodeId, 2_000L, type, true, NO_PROPERTIES));
        final var otherInUse = new HashSet<Integer>();
        for (int localId = 1; localId <= 2; localId++) {
            var relationshipId = otherScheme.encode(nodeId, otherType, localId);
            mutable.track(
                    Relationship.create(relationshipId, nodeId, 2_000L + localId, otherType, true, NO_PROPERTIES));
            otherInUse.add(localId);
        }
        write(nodeId, mutable);

        assertThat(idCache.readAndReserve(nodeId, type, scheme.maxLocalId(), false))
                .isEqualTo(1);
        reserve(otherScheme, nodeId, otherType, true, otherInUse);
    }

    private ArrayList<Relationship> writeNewNodeWithRandomRelationships(
            RelationshipId.LocalScheme scheme, long nodeId, int type, boolean outgoing, HashSet<Integer> usedLocalIds) {
        final var mutable = MutableRelationships.create();
        // Do NOT make this dense here
        final var numberOfInUse = random.nextInt(1, MutableRelationships.MAX_SPARSE_RELS_PER_TYPE);
        final var list = new ArrayList<Relationship>();
        for (var i = 0; i < numberOfInUse; i++) {
            var localId = random.nextInt(scheme.maxLocalId() + 1);
            if (!usedLocalIds.contains(localId)) {
                var relationshipId = scheme.encode(nodeId, type, localId);
                var relationship = Relationship.create(
                        relationshipId, nodeId, random.nextLong(0xffff_ffff), type, outgoing, NO_PROPERTIES);
                mutable.track(relationship);
                usedLocalIds.add(localId);
                list.add(relationship);
            }
        }
        write(nodeId, mutable);
        return list;
    }

    private void writeDenseNode(RelationshipId.LocalScheme scheme, long nodeId, int type, boolean outgoing) {
        final var mutable = MutableRelationships.create();
        var otherNodeId = 10L;
        for (var i = 0; i < 10_000; i++) {
            // Use a mapped id
            var relationshipId = (long) i;
            var relationship = Relationship.create(relationshipId, nodeId, otherNodeId++, type, true, NO_PROPERTIES);
            mutable.track(relationship);
        }
        write(nodeId, mutable);
    }

    private void reserve(
            RelationshipId.LocalScheme scheme, long nodeId, int type, boolean outgoing, HashSet<Integer> inUse) {
        // Try to reserve until it is not possible anymore
        final var reserved = new HashSet<Integer>();
        while (true) {
            // Try from cache without reading
            var localId = idCache.reserve(nodeId, type, scheme.maxLocalId());
            if (localId == -1) {
                if (idCache.isFull(nodeId, type)) {
                    break;
                }
                localId = idCache.readAndReserve(nodeId, type, scheme.maxLocalId(), false);
                if (localId == -1) {
                    break;
                }
            }
            // Should not be among the ones initially in use
            assertThat(inUse).doesNotContain(localId);
            // Should not be among what already has been reserved
            assertThat(reserved).doesNotContain(localId);
            reserved.add(localId);
        }
        // This should fail since the cache is full
        var id = idCache.reserve(nodeId, type, scheme.maxLocalId());
        assertThat(id).isLessThan(0);
        assertThat(idCache.isFull(nodeId, type)).isTrue();
        // Should have used up all of the available ids
        assertThat(inUse.size() + reserved.size()).isEqualTo(scheme.maxLocalId() + 1);
    }

    private int getFilterTrueNegativeFor(int type) {
        var filter =
                RelationshipTypeBloomFilter.empty(DEFAULT_INTERNAL_RECORD_SIZES.relationshipTypeBloomFilterNumLongs);
        filter.add(type);
        return getFilterTrueNegativeFor(type, filter);
    }

    private int getFilterTrueNegativeFor(int type, RelationshipTypeBloomFilter filter) {
        for (int trueNegative = type + 1; trueNegative < 1_000_000_000; trueNegative++) {
            if (!filter.mayHaveType(trueNegative)) {
                return trueNegative;
            }
        }
        throw new RuntimeException("Could not find true negative");
    }
}
