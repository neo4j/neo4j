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

import static java.util.Collections.emptyMap;
import static org.apache.commons.lang3.ArrayUtils.EMPTY_BYTE_ARRAY;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.neo4j.graphdb.Direction.BOTH;
import static org.neo4j.graphdb.Direction.INCOMING;
import static org.neo4j.graphdb.Direction.OUTGOING;
import static org.neo4j.internal.blockformat.BlockConstants.NULL;
import static org.neo4j.internal.blockformat.BlockFormatVersion.V1;
import static org.neo4j.internal.blockformat.BlockLimitations.MAX_NODE_ID;
import static org.neo4j.internal.blockformat.MutableRelationships.relationshipDataToString;
import static org.neo4j.internal.blockformat.StoreTestUtilities.blockStoresForLatestKernelVersion;
import static org.neo4j.internal.helpers.collection.Iterators.asSet;
import static org.neo4j.io.pagecache.context.CursorContext.NULL_CONTEXT;
import static org.neo4j.kernel.impl.api.FlatRelationshipModifications.relationship;
import static org.neo4j.kernel.lifecycle.LifecycleAdapter.onShutdown;
import static org.neo4j.memory.EmptyMemoryTracker.INSTANCE;
import static org.neo4j.storageengine.api.PropertySelection.ALL_PROPERTIES;
import static org.neo4j.test.Race.throwing;
import static org.neo4j.token.api.TokenConstants.ANY_RELATIONSHIP_TYPE;
import static org.neo4j.values.storable.Values.doubleValue;
import static org.neo4j.values.storable.Values.intValue;
import static org.neo4j.values.storable.Values.longValue;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArraySet;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.eclipse.collections.api.factory.Lists;
import org.eclipse.collections.api.factory.primitive.IntLists;
import org.eclipse.collections.api.factory.primitive.IntSets;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.Parameter;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.neo4j.common.EntityType;
import org.neo4j.graphdb.Direction;
import org.neo4j.internal.blockformat.counts.BlockDegreeUpdater;
import org.neo4j.internal.blockformat.dense.DenseRelationshipCursor;
import org.neo4j.internal.blockformat.dense.DenseRelationshipStore;
import org.neo4j.internal.blockformat.dense.DenseRelationshipUpdater;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.kernel.KernelVersion;
import org.neo4j.kernel.impl.api.FlatRelationshipModifications.RelationshipData;
import org.neo4j.kernel.lifecycle.LifeSupport;
import org.neo4j.storageengine.api.PropertyKeyValue;
import org.neo4j.storageengine.api.PropertySelection;
import org.neo4j.storageengine.api.RelationshipDirection;
import org.neo4j.storageengine.api.StorageProperty;
import org.neo4j.storageengine.api.cursor.StoreCursors;
import org.neo4j.test.LatestVersions;
import org.neo4j.test.OtherThreadExecutor;
import org.neo4j.test.Race;
import org.neo4j.test.RandomSupport;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.LifeExtension;
import org.neo4j.test.extension.RandomExtension;
import org.neo4j.test.extension.pagecache.PageCacheExtension;
import org.neo4j.test.utils.TestDirectory;
import org.neo4j.values.storable.Value;
import org.neo4j.values.storable.Values;

@PageCacheExtension
@ExtendWith({RandomExtension.class, LifeExtension.class})
@ParameterizedClass(name = "singleRoot={0}")
@ValueSource(booleans = {false, true})
class DenseRelationshipStoreTest {
    private static final KernelVersion KERNEL_VERSION = LatestVersions.LATEST_KERNEL_VERSION;

    @Parameter
    private boolean singleRoot;

    @Inject
    private PageCache pageCache;

    @Inject
    private TestDirectory directory;

    @Inject
    private RandomSupport random;

    @Inject
    private LifeSupport life;

    private DenseRelationshipStore store;
    private BlockCachedStoreCursors storeCursors;
    private Stores stores;
    private BlockLayoutVersion layoutVersion;
    private BlockFormatVersion version;

    @BeforeEach
    void start() throws IOException {
        start(false);
    }

    void start(boolean singleThreadedApply) throws IOException {
        stores = blockStoresForLatestKernelVersion(
                        directory.getFileSystem(), BlockDatabaseLayout.ofFlat(directory.homePath()), pageCache)
                .withSingleThreadedApply(singleThreadedApply)
                .withSingleRootDenseStore(singleRoot)
                .build();
        life.add(stores);
        store = stores.denseStore;
        storeCursors = new BlockCachedStoreCursors(stores, NULL_CONTEXT);
        life.add(onShutdown(storeCursors::close));
        layoutVersion = stores.layoutVersion();
        version = layoutVersion.latestSupportedVersion(KERNEL_VERSION);
        layoutVersion.assertValidVersion(version);
    }

    @Test
    void shouldCreateOutgoingRelationship() throws IOException {
        // given
        long sourceNodeId = 123;
        long targetNodeId = 456;
        long relationshipId = 1;
        int type = 89;
        Rel rel = newRel(
                relationshipId,
                sourceNodeId,
                type,
                targetNodeId,
                RelationshipDirection.OUTGOING,
                properties(new PropertyKeyValue(159, doubleValue(10.45D))));
        // when
        try (DenseRelationshipUpdater updater = store.newUpdater(NULL_CONTEXT)) {
            updater.createDenseNode(sourceNodeId);
            rel.insert(updater);
        }

        // then
        assertRelationships(sourceNodeId, type, BOTH, asSet(rel));
    }

    @Test
    void shouldCreateLotsOfRelationshipsAndGetBackTheFewOnesOfACertainTypeAndDirection() throws IOException {
        // given
        long nodeId = 1010;
        int type = 123;
        StorageProperty property = new PropertyKeyValue(1928, intValue(10));
        Rel out = newRel(100_000, nodeId, 123, 200_000, RelationshipDirection.OUTGOING, properties(property));
        Rel in = newRel(100_001, nodeId, 123, 200_001, RelationshipDirection.INCOMING, properties(property));
        try (DenseRelationshipUpdater updater = store.newUpdater(NULL_CONTEXT)) {
            updater.createDenseNode(nodeId);
            // Create some noise relations, these should not be read
            for (int i = 0; i < 10_000; i++) {
                int typeNotMatching = type + i + 1;
                updater.insertRelationship(
                        RelationshipId.toCompact(i),
                        nodeId,
                        typeNotMatching,
                        i,
                        i % 2 == 0,
                        version,
                        BlockByteBuffer.allocate(125),
                        false);
            }
            out.insert(updater);
            in.insert(updater);
        }

        // then
        assertRelationships(nodeId, type, BOTH, asSet(out, in));
        assertRelationships(nodeId, type, OUTGOING, asSet(out));
        assertRelationships(nodeId, type, INCOMING, asSet(in));
    }

    @Test
    void shouldDeleteNodeWithLotsOfRelationships() throws IOException {
        // given
        long nodeId = randomLargeNodeId();
        try (DenseRelationshipUpdater updater = store.newUpdater(NULL_CONTEXT)) {
            updater.createDenseNode(nodeId);
            for (int relationshipId = 0; relationshipId < 1_000; relationshipId++) {
                boolean outgoing = random.nextBoolean();
                long otherNodeId = randomLargeNodeId();
                int type = (relationshipId % 10) * random.nextInt(1, 100);
                updater.insertRelationship(
                        RelationshipId.toCompact(relationshipId),
                        nodeId,
                        type,
                        otherNodeId,
                        outgoing,
                        version,
                        BlockByteBuffer.allocate(125),
                        false);
            }
        }

        // when
        List<Rel> relationships = new ArrayList<>();
        try (DenseRelationshipCursor cursor = store.allocateCursor(NULL_CONTEXT, INSTANCE)) {
            store.getRelationships(cursor, nodeId, ANY_RELATIONSHIP_TYPE, BOTH, NULL, false, true);
            while (cursor.next()) {
                relationships.add(newRel(
                        cursor.relationshipId(),
                        cursor.originNodeId(),
                        cursor.type(),
                        cursor.neighbourNodeId(),
                        cursor.direction(),
                        propertiesAsMap(cursor, ALL_PROPERTIES)));
            }
        }
        try (DenseRelationshipUpdater updater = store.newUpdater(NULL_CONTEXT)) {
            for (Rel relationship : relationships) {
                updater.deleteRelationship(
                        RelationshipId.toCompact(relationship.relationshipId),
                        relationship.originNodeId,
                        relationship.type,
                        relationship.neighbourNodeId,
                        relationship.direction != RelationshipDirection.INCOMING);
            }
        }

        // then
        try (DenseRelationshipCursor cursor = store.allocateCursor(NULL_CONTEXT, INSTANCE)) {
            store.getRelationships(cursor, nodeId, ANY_RELATIONSHIP_TYPE, BOTH, NULL, false, true);
            assertThat(cursor.next()).isFalse();
        }
    }

    @Test
    void shouldLoadSerializedPropertiesWhenDeleteRelationships() throws IOException {
        // given
        long nodeId = randomLargeNodeId();
        Set<Rel> relationships = new HashSet<>();
        try (DenseRelationshipUpdater updater = store.newUpdater(NULL_CONTEXT)) {
            updater.createDenseNode(nodeId);
            for (int i = 0; i < 100; i++) {
                boolean outgoing = random.nextBoolean();
                long otherNodeId = randomLargeNodeId();
                Map<Integer, Value> properties = randomProperties(random.nextInt(3));
                Rel relationship = newRel(
                        i,
                        nodeId,
                        random.nextInt(4),
                        otherNodeId,
                        outgoing ? RelationshipDirection.OUTGOING : RelationshipDirection.INCOMING,
                        properties);
                relationship.insert(updater);
                relationships.add(relationship);
            }
        }
        assertRelationships(nodeId, ANY_RELATIONSHIP_TYPE, BOTH, relationships);

        while (!relationships.isEmpty()) {
            // when
            Rel relationship = random.among(new ArrayList<>(relationships));
            try (DenseRelationshipUpdater updater = store.newUpdater(NULL_CONTEXT)) {
                updater.deleteRelationship(
                        RelationshipId.toCompact(relationship.relationshipId),
                        relationship.originNodeId,
                        relationship.type,
                        relationship.neighbourNodeId,
                        relationship.isOutgoing());
            }
            relationships.remove(relationship);

            // then
            assertRelationships(nodeId, ANY_RELATIONSHIP_TYPE, BOTH, relationships);
        }
    }

    @Test
    void shouldGetRelationshipsToSpecificNeighbourNode() throws IOException {
        // given
        long nodeId = randomLargeNodeId();
        List<Rel> relationships = new ArrayList<>();
        int numOtherNodes = 100;
        int numTypes = 4;
        try (DenseRelationshipUpdater updater = store.newUpdater(NULL_CONTEXT)) {
            updater.createDenseNode(nodeId);
            for (int i = 0; i < numOtherNodes * 10; i++) {
                long otherNodeId = i % numOtherNodes;
                boolean outgoing = otherNodeId == nodeId || random.nextBoolean();
                int type = random.nextInt(numTypes);
                updater.insertRelationship(
                        RelationshipId.toCompact(i),
                        nodeId,
                        type,
                        otherNodeId,
                        outgoing,
                        version,
                        BlockByteBuffer.allocate(125),
                        false);
                relationships.add(newRel(
                        i,
                        nodeId,
                        type,
                        otherNodeId,
                        outgoing ? RelationshipDirection.OUTGOING : RelationshipDirection.INCOMING,
                        emptyMap()));
            }
        }

        // when/then
        try (DenseRelationshipCursor cursor = store.allocateCursor(NULL_CONTEXT, INSTANCE)) {
            for (Direction direction : new Direction[] {OUTGOING, INCOMING, BOTH}) {
                for (int type = -1; type < numTypes; type++) {
                    for (long otherNodeId = 0; otherNodeId < numOtherNodes; otherNodeId++) {
                        store.getRelationships(cursor, nodeId, type, direction, otherNodeId, false, true);
                        assertRelationships(cursor, subset(relationships, type, direction, otherNodeId));
                    }
                }
            }
        }
    }

    @Test
    void shouldGetSingleRelationship() throws IOException {
        // given
        long nodeId = randomLargeNodeId();
        List<Rel> relationships = new ArrayList<>();
        int numOtherNodes = 100;
        int numTypes = 4;
        try (var updater = store.newUpdater(NULL_CONTEXT)) {
            updater.createDenseNode(nodeId);
            for (int i = 0; i < numOtherNodes * 10; i++) {
                long otherNodeId = i % numOtherNodes;
                boolean outgoing = otherNodeId == nodeId || random.nextBoolean();
                int type = random.nextInt(numTypes);
                var rel = newRel(
                        i,
                        nodeId,
                        type,
                        otherNodeId,
                        outgoing ? RelationshipDirection.OUTGOING : RelationshipDirection.INCOMING,
                        emptyMap());
                rel.insert(updater);
                relationships.add(rel);
            }
        }

        // when/then
        try (var cursor = store.allocateCursor(NULL_CONTEXT, INSTANCE)) {
            for (var relationship : relationships) {
                store.getRelationship(
                        cursor,
                        relationship.originNodeId,
                        relationship.type,
                        relationship.direction.matches(OUTGOING) ? OUTGOING : INCOMING,
                        relationship.neighbourNodeId,
                        relationship.relationshipId,
                        true);
                assertRelationships(cursor, Set.of(relationship));
            }
        }
    }

    @Test
    void shouldReadMultiplePropertiesSeparately() throws IOException {
        // given
        final var sourceNodeId = 72L;
        final var targetNodeId = 1985L;
        final var relationshipId = 1299288492496388168L;
        final var type = 0;

        final var firstProp = new PropertyKeyValue(1, intValue(6));
        final var midProp = new PropertyKeyValue(2, longValue(1350604800000L));
        final var lastProp = new PropertyKeyValue(3, longValue(1350864000000L));

        final var rel = newRel(
                relationshipId,
                sourceNodeId,
                type,
                targetNodeId,
                RelationshipDirection.OUTGOING,
                properties(firstProp, midProp, lastProp));

        try (final var updater = store.newUpdater(NULL_CONTEXT)) {
            updater.createDenseNode(sourceNodeId);
            rel.insert(updater);
        }

        try (final var rels = store.allocateCursor(NULL_CONTEXT, INSTANCE);
                final var props = new BlockPropertyCursor(
                        stores,
                        CursorAccessPatternTracer.NO_TRACING,
                        NULL_CONTEXT,
                        storeCursors,
                        INSTANCE,
                        stores.cursorSelector())) {
            // when
            store.getRelationship(rels, sourceNodeId, type, OUTGOING, targetNodeId, relationshipId, true);
            assertThat(rels.next()).as("relationship exists").isTrue();

            // then
            readAndAssertProperty(rels, props, lastProp);
            readAndAssertProperty(rels, props, midProp);
        }
    }

    @Test
    void shouldUpdateRelationshipProperties() throws IOException {
        // given
        long nodeId = randomLargeNodeId();
        List<Rel> relationships = new ArrayList<>();
        try (DenseRelationshipUpdater updater = store.newUpdater(NULL_CONTEXT)) {
            updater.createDenseNode(nodeId);
            for (int i = 0; i < 10; i++) {
                long otherNodeId = nodeId + 1 + i;
                var properties = randomProperties(5);
                Rel relationship = newRel(i, nodeId, 0, otherNodeId, RelationshipDirection.OUTGOING, properties);
                relationships.add(relationship);
                relationship.insert(updater);
            }
        }

        // when
        try (DenseRelationshipUpdater updater = store.newUpdater(NULL_CONTEXT)) {
            Rel relationship = random.among(relationships);
            int numChanged = random.nextInt(1, 3);
            for (int i = 0; i < numChanged; i++) {
                int key = random.among(relationship.properties.keySet().toArray(new Integer[0]));
                Value existingValue = relationship.properties.get(key);
                Value updatedValue;
                do {
                    updatedValue = Values.of(random.nextInt());
                } while (updatedValue.equals(existingValue));
                relationship.properties.put(key, updatedValue);
            }
            int numRemoved = random.nextInt(1, 3);
            for (int i = 0; i < numRemoved; i++) {
                int key = random.among(relationship.properties.keySet().toArray(new Integer[0]));
                relationship.properties.remove(key);
            }
            int numAdded = random.nextInt(1, 3);
            for (int i = 0; i < numAdded; i++) {
                relationship.properties.put(20 + i, Values.of(random.nextInt()));
            }
            relationship.insert(updater);
        }

        // then
        assertRelationships(nodeId, -1, BOTH, asSet(relationships.iterator()));
    }

    @Test
    void shouldFindSelfRelationships() throws IOException {
        // given
        long nodeId = randomLargeNodeId();
        Rel relationship = newRel(0, nodeId, 0, nodeId, RelationshipDirection.LOOP, emptyMap());
        try (DenseRelationshipUpdater updater = store.newUpdater(NULL_CONTEXT)) {
            updater.createDenseNode(nodeId);
            relationship.insert(updater);
        }

        // when/then
        assertRelationships(nodeId, relationship.type, BOTH, asSet(relationship));
        assertRelationships(nodeId, relationship.type, OUTGOING, asSet(relationship));
        assertRelationships(nodeId, relationship.type, INCOMING, asSet(relationship));
        assertRelationships(nodeId, relationship.type, OUTGOING, nodeId, asSet(relationship));
        assertRelationships(nodeId, relationship.type, INCOMING, nodeId, asSet(relationship));
    }

    @Test
    void shouldGetDirectedGroupRelationshipsIncludingLoops() throws IOException {
        long nodeId = randomLargeNodeId();
        int type = 7;
        Rel out1 = newRel(0, nodeId, type, nodeId + 1, RelationshipDirection.OUTGOING, emptyMap());
        Rel out2 = newRel(1, nodeId, type, nodeId + 2, RelationshipDirection.OUTGOING, emptyMap());
        Rel in1 = newRel(2, nodeId, type, nodeId + 3, RelationshipDirection.INCOMING, emptyMap());
        Rel in2 = newRel(3, nodeId, type, nodeId + 4, RelationshipDirection.INCOMING, emptyMap());
        Rel loop = newRel(4, nodeId, type, nodeId, RelationshipDirection.LOOP, emptyMap());
        try (DenseRelationshipUpdater updater = store.newUpdater(NULL_CONTEXT)) {
            updater.createDenseNode(nodeId);
            for (Rel rel : List.of(out1, out2, in1, in2, loop)) {
                rel.insert(updater);
            }
        }

        assertRelationships(nodeId, type, OUTGOING, asSet(out1, out2, loop));
        assertRelationships(nodeId, type, INCOMING, asSet(in1, in2, loop));
        assertRelationships(nodeId, type, BOTH, asSet(out1, out2, in1, in2, loop));
    }

    @Test
    void shouldReturnEachLoopOnceForSelfNeighbour() throws IOException {
        long nodeId = randomLargeNodeId();
        int type = 7;
        Rel loop1 = newRel(0, nodeId, type, nodeId, RelationshipDirection.LOOP, emptyMap());
        Rel loop2 = newRel(1, nodeId, type, nodeId, RelationshipDirection.LOOP, emptyMap());
        Rel loop3 = newRel(2, nodeId, type, nodeId, RelationshipDirection.LOOP, emptyMap());
        Rel out1 = newRel(3, nodeId, type, nodeId + 1, RelationshipDirection.OUTGOING, emptyMap());
        Rel out2 = newRel(4, nodeId, type, nodeId + 2, RelationshipDirection.OUTGOING, emptyMap());
        Rel in1 = newRel(5, nodeId, type, nodeId + 3, RelationshipDirection.INCOMING, emptyMap());
        Rel in2 = newRel(6, nodeId, type, nodeId + 4, RelationshipDirection.INCOMING, emptyMap());
        try (DenseRelationshipUpdater updater = store.newUpdater(NULL_CONTEXT)) {
            updater.createDenseNode(nodeId);
            for (Rel rel : List.of(loop1, loop2, loop3, out1, out2, in1, in2)) {
                rel.insert(updater);
            }
        }

        for (int t : new int[] {type, ANY_RELATIONSHIP_TYPE}) {
            for (Direction direction : Direction.values()) {
                assertRelationships(nodeId, t, direction, nodeId, asSet(loop1, loop2, loop3));
            }
        }
    }

    @Test
    void shouldHandleConcurrentInserts() throws IOException {
        // given
        var nextNodeId = new AtomicLong();
        var nextMappedRelationshipId = new AtomicLong();
        var createdNodeIds = new CopyOnWriteArraySet<Long>();
        var numNodes = new AtomicInteger();
        var numInserts = new AtomicInteger();
        var race = new Race().withEndCondition(() -> numNodes.get() > 10 && numInserts.get() > 1_000);
        var numThreads = 4;
        var createdRelationshipBatches = new ArrayList<List<RelationshipData>>();
        for (var i = 0; i < numThreads; i++) {
            createdRelationshipBatches.add(new ArrayList<>());
        }
        race.addContestants(
                numThreads,
                c -> throwing(new Race.ThrowingRunnable() {
                    private final ThreadLocalRandom random = ThreadLocalRandom.current();
                    private final List<RelationshipData> batch = createdRelationshipBatches.get(c);

                    @Override
                    public void run() throws Exception {
                        try (var updater = store.newUpdater(NULL_CONTEXT)) {
                            long nodeId;
                            if (random.nextFloat() < 0.01) {
                                // create new node
                                nodeId = nextNodeId.getAndIncrement();
                                updater.createDenseNode(nodeId);
                                createdNodeIds.add(nodeId);
                                numNodes.incrementAndGet();
                            } else {
                                if (createdNodeIds.isEmpty()) {
                                    return;
                                }
                                do {
                                    nodeId = random.nextLong(nextNodeId.get());
                                } while (!createdNodeIds.contains(nodeId));
                            }

                            // insert into node
                            var count = random.nextInt(1, 10);
                            for (var i = 0; i < count; i++) {
                                var id = nextMappedRelationshipId.getAndIncrement();
                                var type = random.nextInt(5);
                                var otherNodeId = randomLargeNodeId();
                                var outgoing = random.nextBoolean();
                                updater.insertRelationship(
                                        RelationshipId.toCompact(id),
                                        nodeId,
                                        type,
                                        otherNodeId,
                                        outgoing,
                                        V1,
                                        BlockByteBuffer.allocate(0),
                                        false);
                                batch.add(relationship(
                                        id, type, outgoing ? nodeId : otherNodeId, outgoing ? otherNodeId : nodeId));
                            }
                            numInserts.addAndGet(count);
                        }
                    }
                }));

        // when
        race.goUnchecked();

        // then
        var expectedRelationships = new HashSet<RelationshipData>();
        var readRelationships = new HashSet<RelationshipData>();
        createdRelationshipBatches.forEach(expectedRelationships::addAll);
        try (var cursor = store.allocateCursor(NULL_CONTEXT, INSTANCE)) {
            createdNodeIds.forEach(nodeId -> {
                store.getRelationships(cursor, nodeId, -1, BOTH, NULL, false, true);
                while (cursor.next()) {
                    readRelationships.add(relationship(
                            cursor.relationshipId(),
                            cursor.type(),
                            cursor.direction().matches(OUTGOING) ? cursor.originNodeId() : cursor.neighbourNodeId(),
                            cursor.direction().matches(OUTGOING) ? cursor.neighbourNodeId() : cursor.originNodeId()));
                }
            });
        }
        assertThat(readRelationships).isEqualTo(expectedRelationships);
    }

    @Test
    void visitAllRelationships() throws IOException {
        // given
        final var type1 = 1;
        final var type2 = 2;
        final var type3 = 3;

        final var nodeId1 = randomLargeNodeId() - 4;
        final var nodeId2 = nodeId1 + 1;
        final var nodeId3 = nodeId1 + 2;
        final var nodeId4 = nodeId1 + 3;
        final var nodeId5 = nodeId1 + 4;

        // the order of params matches the order used in the dense store for ordering the relationships
        final var relationships = List.of(
                newRel(1, nodeId1, type1, nodeId1, RelationshipDirection.LOOP, emptyMap()),
                newRel(2, nodeId1, type2, nodeId4, RelationshipDirection.OUTGOING, emptyMap()),
                newRel(3, nodeId1, type2, nodeId5, RelationshipDirection.INCOMING, emptyMap()),
                newRel(4, nodeId2, type3, nodeId3, RelationshipDirection.OUTGOING, emptyMap()),
                newRel(5, nodeId2, type3, nodeId4, RelationshipDirection.OUTGOING, emptyMap()),
                newRel(4, nodeId3, type3, nodeId2, RelationshipDirection.INCOMING, emptyMap()),
                newRel(2, nodeId4, type2, nodeId1, RelationshipDirection.INCOMING, emptyMap()),
                newRel(5, nodeId4, type3, nodeId2, RelationshipDirection.INCOMING, emptyMap()),
                newRel(3, nodeId5, type2, nodeId1, RelationshipDirection.OUTGOING, emptyMap()));

        try (var updater = store.newUpdater(NULL_CONTEXT)) {
            updater.createDenseNode(nodeId1);
            updater.createDenseNode(nodeId2);
            updater.createDenseNode(nodeId3);
            updater.createDenseNode(nodeId4);
            updater.createDenseNode(nodeId5);

            final var denseRels = new ArrayList<>(relationships);
            // shuffle them up as we want to test that they are returned in sorted order and not insertion order
            Collections.shuffle(denseRels);

            for (final var denseRel : denseRels) {
                denseRel.insert(updater);
            }
        }

        // when
        final var actual = Lists.mutable.<Rel>empty();
        store.visitAllRelationships(
                NULL_CONTEXT,
                (relationshipId,
                        nodeId,
                        relationshipType,
                        otherNodeId,
                        direction,
                        data,
                        offloaded,
                        effectiveKeySize,
                        effectiveValueSize) -> {
                    assertThat(data.limit())
                            .as("Properties buffer should be empty")
                            .isEqualTo(0);
                    actual.add(newRel(relationshipId, nodeId, relationshipType, otherNodeId, direction, emptyMap()));
                    return false;
                });

        // then
        assertThat(relationships).containsExactlyElementsOf(actual);
    }

    @Test
    void performUpdates() throws IOException {
        // given
        final var type1 = 1;
        final var type2 = 2;
        final var type3 = 3;

        final var nodeId1 = randomLargeNodeId() - 4;
        final var nodeId2 = nodeId1 + 1;
        final var nodeId3 = nodeId1 + 2;
        final var nodeId4 = nodeId1 + 3;
        final var nodeId5 = nodeId1 + 4;

        // create them out-of-order re. the tree's internal ordering
        final var relationships = List.of(
                newRel(1, nodeId1, type1, nodeId1, RelationshipDirection.LOOP, emptyMap()),
                newRel(2, nodeId1, type2, nodeId4, RelationshipDirection.OUTGOING, emptyMap()),
                newRel(3, nodeId1, type2, nodeId5, RelationshipDirection.INCOMING, emptyMap()),
                newRel(4, nodeId2, type3, nodeId3, RelationshipDirection.OUTGOING, emptyMap()),
                newRel(5, nodeId2, type3, nodeId4, RelationshipDirection.OUTGOING, emptyMap()),
                newRel(4, nodeId3, type3, nodeId2, RelationshipDirection.INCOMING, emptyMap()),
                newRel(2, nodeId4, type2, nodeId1, RelationshipDirection.INCOMING, emptyMap()),
                newRel(5, nodeId4, type3, nodeId2, RelationshipDirection.INCOMING, emptyMap()),
                newRel(3, nodeId5, type2, nodeId1, RelationshipDirection.OUTGOING, emptyMap()));

        try (var updater = store.newUpdater(NULL_CONTEXT)) {
            updater.createDenseNode(nodeId1);
            updater.createDenseNode(nodeId2);
            updater.createDenseNode(nodeId3);
            updater.createDenseNode(nodeId4);
            updater.createDenseNode(nodeId5);

            for (final var denseRel : relationships) {
                denseRel.insert(updater);
            }
        }

        // when
        final var actualCounts = Lists.mutable.<DegreeCount>empty();
        store.performUpdates(NULL_CONTEXT, new BlockDegreeUpdater() {
            @Override
            public boolean increment(long nodeId, int relationshipType, RelationshipDirection direction, long delta) {
                actualCounts.add(new DegreeCount(nodeId, relationshipType, direction, delta));
                return false;
            }

            @Override
            public void close() {
                // no-op
            }
        });

        // then
        final var expectedCounts = Lists.immutable.of(
                new DegreeCount(nodeId1, type1, RelationshipDirection.LOOP, 1),
                new DegreeCount(nodeId1, type2, RelationshipDirection.OUTGOING, 1),
                new DegreeCount(nodeId1, type2, RelationshipDirection.INCOMING, 1),
                new DegreeCount(nodeId2, type3, RelationshipDirection.OUTGOING, 2),
                new DegreeCount(nodeId3, type3, RelationshipDirection.INCOMING, 1),
                new DegreeCount(nodeId4, type2, RelationshipDirection.INCOMING, 1),
                new DegreeCount(nodeId4, type3, RelationshipDirection.INCOMING, 1),
                new DegreeCount(nodeId5, type2, RelationshipDirection.OUTGOING, 1));
        assertThat(expectedCounts).containsExactlyElementsOf(actualCounts);
    }

    @ParameterizedTest
    @MethodSource("cases")
    void shouldPerformUpdatesForASingleDenseKey(TestCase testCase) throws IOException {
        // given
        try (var updater = store.newUpdater(NULL_CONTEXT)) {
            updater.createDenseNode(testCase.nodeId);

            int relId = 1;
            long neighborNodeId = testCase.nodeId + 1;
            List<Rel> relationships = new ArrayList<>();

            // Add the actual rels
            for (int i = 1; i <= testCase.count; i++) {
                long endNode = testCase.direction == RelationshipDirection.LOOP ? testCase.nodeId : neighborNodeId++;
                relationships.add(
                        newRel(relId++, testCase.nodeId, testCase.typeId, endNode, testCase.direction, emptyMap()));
            }

            // Add other directions
            var otherDirections = Arrays.stream(RelationshipDirection.values())
                    .filter(r -> r != testCase.direction)
                    .collect(Collectors.toSet());
            for (RelationshipDirection otherDirection : otherDirections) {
                long endNode = otherDirection == RelationshipDirection.LOOP ? testCase.nodeId : neighborNodeId++;
                relationships.add(
                        newRel(relId++, testCase.nodeId, testCase.typeId, endNode, otherDirection, emptyMap()));
            }

            // Add other type
            relationships.add(newRel(
                    relId++, testCase.nodeId, testCase.typeId + 1, neighborNodeId++, testCase.direction, emptyMap()));

            // Add other node
            long otherNode = testCase.nodeId + 1;
            updater.createDenseNode(otherNode);
            relationships.add(
                    newRel(relId, otherNode, testCase.typeId, neighborNodeId, testCase.direction, emptyMap()));

            for (final var denseRel : relationships) {
                denseRel.insert(updater);
            }
        }

        // when
        final var actualCounts = Lists.mutable.<DegreeCount>empty();
        store.performUpdates(
                testCase.nodeId,
                testCase.typeId,
                testCase.direction,
                NULL_CONTEXT,
                new BlockDegreeUpdater() {
                    @Override
                    public boolean increment(
                            long nodeId, int relationshipType, RelationshipDirection direction, long delta) {
                        actualCounts.add(new DegreeCount(nodeId, relationshipType, direction, delta));
                        return false;
                    }

                    @Override
                    public void close() {
                        // no-op
                    }
                },
                INSTANCE);

        // then
        final var expectedCounts = Lists.immutable.of(
                new DegreeCount(testCase.nodeId, testCase.typeId, testCase.direction, testCase.count));
        assertThat(expectedCounts).containsExactlyElementsOf(actualCounts);
    }

    private static Stream<TestCase> cases() {
        final var nodeId = 1;
        final var type = 1;

        return Stream.of(
                new TestCase(nodeId, type, RelationshipDirection.OUTGOING, 10),
                new TestCase(nodeId, type, RelationshipDirection.INCOMING, 20),
                new TestCase(nodeId, type, RelationshipDirection.LOOP, 30));
    }

    private record TestCase(long nodeId, int typeId, RelationshipDirection direction, int count) {}

    @Test
    void shouldReadPropertiesOffloadedCorrectly() throws IOException {
        // given
        var nodeId = 10L;
        var type = 1;
        var count = 10;
        var relationshipsWithPropertiesOffloaded = IntSets.mutable.empty();
        try (var updater = store.newUpdater(NULL_CONTEXT)) {
            updater.createDenseNode(nodeId);
            var value = BlockByteBuffer.wrap(EMPTY_BYTE_ARRAY);
            for (int i = 0; i < count; i++) {
                var propertiesOffloaded = random.nextBoolean();
                updater.insertRelationship(i, nodeId, 1, nodeId, true, V1, value, propertiesOffloaded);
                if (propertiesOffloaded) {
                    relationshipsWithPropertiesOffloaded.add(i);
                }
            }
        }

        // when
        try (var cursor = store.allocateCursor(NULL_CONTEXT, INSTANCE)) {
            store.getRelationships(cursor, nodeId, type, OUTGOING, nodeId, false, true);
            for (int i = 0; i < count; i++) {
                assertThat(cursor.next()).isTrue();
                assertThat(cursor.originNodeId()).isEqualTo(nodeId);
                assertThat(cursor.neighbourNodeId()).isEqualTo(nodeId);
                assertThat(cursor.type()).isEqualTo(type);
                var expectedPropertiesOffloaded = relationshipsWithPropertiesOffloaded.contains(i);
                assertThat(cursor.propertiesOffloaded()).isEqualTo(expectedPropertiesOffloaded);
                assertThat(cursor.hasProperties()).isEqualTo(expectedPropertiesOffloaded);
            }
            assertThat(cursor.next()).isFalse();
        }
    }

    @Test
    void shouldUseBatchedSingleWriterIfToldTo() throws Exception {
        // given
        life.clear();
        start(true);
        long nodeId = 0L;

        // when
        try (var updater = store.newUpdater(NULL_CONTEXT)) {
            updater.createDenseNode(nodeId);
            updater.insertRelationship(
                    RelationshipId.toCompact(0), nodeId, 0, 1, true, version, BlockByteBuffer.allocate(4), false);
            // Now the updater is definitely in use
            try (var t2 = new OtherThreadExecutor("T2")) {
                Future<Object> t2UpdaterFuture = t2.executeDontWait(() -> {
                    try (var t2Updater = store.newUpdater(NULL_CONTEXT)) {
                        t2Updater.insertRelationship(
                                RelationshipId.toCompact(1),
                                nodeId,
                                0,
                                1,
                                true,
                                version,
                                BlockByteBuffer.allocate(4),
                                false);
                    }
                    return null;
                });

                // then
                assertThatThrownBy(t2UpdaterFuture::get).cause().isInstanceOf(IllegalStateException.class);
            }
        }
    }

    @Test
    void shouldThrowOnAccessingPropertiesWhenToldNotToReadThem() throws IOException {
        // given
        long nodeId = 1;
        try (var updater = store.newUpdater(NULL_CONTEXT)) {
            updater.createDenseNode(nodeId);
            updater.insertRelationship(
                    0, nodeId, 0, 0, true, version, BlockByteBuffer.wrap(new byte[] {1, 2, 3, 4}), false);
        }

        // when/then
        try (var cursor = store.allocateCursor(NULL_CONTEXT, INSTANCE)) {
            store.getRelationships(cursor, nodeId, 0, OUTGOING, NULL, false, false);
            assertThat(cursor.next()).isTrue();
            assertThatThrownBy(cursor::hasProperties).isInstanceOf(IllegalStateException.class);
        }

        // then
    }

    private long randomLargeNodeId() {
        // Margins so callers can subtract up to 4 or add a few neighbour ids within [0, MAX_NODE_ID]
        return random.nextLong(4, MAX_NODE_ID - 10);
    }

    private Map<Integer, Value> properties(StorageProperty... properties) {
        Map<Integer, Value> map = new HashMap<>();
        for (StorageProperty property : properties) {
            map.put(property.propertyKeyId(), property.value());
        }
        return map;
    }

    private Map<Integer, Value> randomProperties(int numProperties) {
        Map<Integer, Value> properties = new HashMap<>();
        for (int p = 0; p < numProperties; p++) {
            properties.put(p, Values.of(random.nextInt()));
        }
        return properties;
    }

    private Set<Rel> subset(List<Rel> relationships, int type, Direction direction, long otherNodeId) {
        return relationships.stream()
                .filter(r -> (type == -1 || r.type == type)
                        && r.direction.matches(direction)
                        && r.neighbourNodeId == otherNodeId)
                .collect(Collectors.toSet());
    }

    private void assertRelationships(long sourceNodeId, int type, Direction direction, Set<Rel> expectedRelationships)
            throws IOException {
        assertRelationships(sourceNodeId, type, direction, NULL, expectedRelationships);
    }

    private void assertRelationships(
            long sourceNodeId, int type, Direction direction, long neighbourNodeId, Set<Rel> expectedRelationships)
            throws IOException {
        try (DenseRelationshipCursor cursor = store.allocateCursor(NULL_CONTEXT, INSTANCE)) {
            store.getRelationships(cursor, sourceNodeId, type, direction, neighbourNodeId, false, true);
            assertRelationships(cursor, expectedRelationships);
        }
    }

    private void assertRelationships(DenseRelationshipCursor cursor, Set<Rel> expectedRelationships) {
        List<Rel> readRelationships = new ArrayList<>();
        while (cursor.next()) {
            readRelationships.add(newRel(
                    cursor.relationshipId(),
                    cursor.originNodeId(),
                    cursor.type(),
                    cursor.neighbourNodeId(),
                    cursor.direction(),
                    propertiesAsMap(cursor, ALL_PROPERTIES)));
        }
        assertThat(readRelationships).containsExactlyInAnyOrderElementsOf(expectedRelationships);
    }

    private void readAndAssertProperty(
            DenseRelationshipCursor relationships, BlockPropertyCursor properties, StorageProperty property) {
        assertThatCode(() ->
                        relationships.properties(properties, PropertySelection.selection(property.propertyKeyId())))
                .as("reading the selected property")
                .doesNotThrowAnyException();
        assertThat(properties.next()).as("property exists").isTrue();
        assertThat(properties.propertyKey()).as("property key").isEqualTo(property.propertyKeyId());
        assertThat(properties.propertyValue()).as("property value").isEqualTo(property.value());
    }

    private static BlockByteBuffer serialize(Map<Integer, Value> properties) {
        var writer = MutableProperties.empty(0, EntityType.NODE);
        for (var key : properties.keySet()) {
            writer.addOrUpdate(key, properties.get(key));
        }
        var out = BlockByteBuffer.allocate(1024);
        var unchangedProperties = IntLists.mutable.empty();
        var changedProperties = IntLists.mutable.empty();
        GraphUpdates.SerializationContext ctx = new GraphUpdates.SerializationContext(
                BlockCommandReaderFactory.INSTANCE.get(KERNEL_VERSION),
                V1,
                null,
                null,
                null,
                null,
                null,
                StoreCursors.NULL,
                NULL_CONTEXT,
                INSTANCE,
                null,
                false,
                false,
                null);
        writer.merge(
                null,
                out,
                unchangedProperties,
                changedProperties,
                IntLists.mutable.empty(),
                false,
                ctx,
                NonInlineStorageContext.EMPTY);
        out.flip();
        return out;
    }

    @SuppressWarnings("SameParameterValue")
    private Map<Integer, Value> propertiesAsMap(DenseRelationshipCursor cursor, PropertySelection selection) {
        Map<Integer, Value> map = new HashMap<>();
        try (BlockPropertyCursor propertyCursor = new BlockPropertyCursor(
                stores,
                CursorAccessPatternTracer.NO_TRACING,
                NULL_CONTEXT,
                storeCursors,
                INSTANCE,
                stores.cursorSelector())) {
            cursor.properties(propertyCursor, selection);
            while (propertyCursor.next()) {
                map.put(propertyCursor.propertyKey(), propertyCursor.propertyValue());
            }
        }
        return map;
    }

    private Rel newRel(
            long relationshipId,
            long originNodeId,
            int type,
            long neighbourNodeId,
            RelationshipDirection direction,
            Map<Integer, Value> properties) {
        return new Rel(
                layoutVersion, version, relationshipId, originNodeId, type, neighbourNodeId, direction, properties);
    }

    private record Rel(
            BlockLayoutVersion layoutVersion,
            BlockFormatVersion version,
            long relationshipId,
            long originNodeId,
            int type,
            long neighbourNodeId,
            RelationshipDirection direction,
            Map<Integer, Value> properties) {
        boolean isOutgoing() {
            return direction != RelationshipDirection.INCOMING;
        }

        @Override
        public String toString() {
            return relationshipDataToString(originNodeId, type, direction, neighbourNodeId);
        }

        void insert(DenseRelationshipUpdater updater) {
            var data = serialize(properties);
            updater.insertRelationship(
                    RelationshipId.toCompact(relationshipId),
                    originNodeId,
                    type,
                    neighbourNodeId,
                    isOutgoing(),
                    version,
                    data,
                    false);
        }
    }

    private record DegreeCount(long nodeId, int relationship, RelationshipDirection direction, long count) {}
}
