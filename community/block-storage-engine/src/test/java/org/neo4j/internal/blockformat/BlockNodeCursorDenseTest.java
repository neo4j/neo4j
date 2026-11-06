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

import static java.util.stream.Collectors.toSet;
import static org.assertj.core.api.Assertions.assertThat;
import static org.neo4j.graphdb.Direction.BOTH;
import static org.neo4j.graphdb.Direction.INCOMING;
import static org.neo4j.graphdb.Direction.OUTGOING;
import static org.neo4j.internal.blockformat.BlockAnalysis.PartType.RELATIONSHIPS;
import static org.neo4j.internal.blockformat.BlockAnalysis.RecordType.DENSE;
import static org.neo4j.internal.blockformat.BlockAnalysis.layout;
import static org.neo4j.internal.blockformat.BlockConstants.NULL;
import static org.neo4j.io.pagecache.context.CursorContext.NULL_CONTEXT;
import static org.neo4j.storageengine.api.RelationshipSelection.ALL_RELATIONSHIPS;
import static org.neo4j.storageengine.api.RelationshipSelection.selection;
import static org.neo4j.values.storable.Values.stringValue;

import java.util.HashSet;
import java.util.Set;
import java.util.function.ToLongFunction;
import org.junit.jupiter.api.Test;
import org.neo4j.internal.id.IdGenerator;
import org.neo4j.kernel.impl.api.FlatRelationshipModifications.RelationshipData;
import org.neo4j.memory.EmptyMemoryTracker;
import org.neo4j.memory.LocalMemoryTracker;
import org.neo4j.storageengine.api.RelationshipSelection;
import org.neo4j.storageengine.util.EagerDegrees;
import org.neo4j.storageengine.util.SingleDegree;

class BlockNodeCursorDenseTest extends CursorsTest {
    private static final long MAX_ID = 1 << 30;

    @Test
    void shouldGetDegreesFromDenseNodeWithHighIds() {
        // given
        setHighId(
                random.nextLong(MAX_ID),
                stores.x1Store.idGenerator(),
                stores.dynamicNodeStore.idGenerator(),
                stores.relationshipIdMapStore.idGenerator());
        var node = node().labels(new int[] {1, 2, 3}).property(0, stringValue("Dude"));
        var nodeId = node.id();
        store();
        var numTypes = 250;
        var expectedDegrees = new EagerDegrees();
        Set<RelationshipData> expectedRelationships = new HashSet<>();

        // when
        for (var i = 0; i < 100; i++) {
            node = existingNode(nodeId);
            int count = random.nextInt(1, 100);
            for (int j = 0; j < count; j++) {
                int type = random.nextInt(numTypes);
                var otherNode = node();
                Node startNode;
                Node endNode;
                float dice = random.nextFloat();
                if (dice < 0.01) {
                    startNode = endNode = node;
                    expectedDegrees.add(type, 0, 0, 1);
                } else if (dice < 0.5) {
                    startNode = node;
                    endNode = otherNode;
                    expectedDegrees.add(type, 1, 0, 0);
                } else {
                    startNode = otherNode;
                    endNode = node;
                    expectedDegrees.add(type, 0, 1, 0);
                }
                long relationshipId =
                        startNode.relationshipAndReturn(type, endNode).id();
                RelationshipData relationship =
                        new RelationshipData(relationshipId, type, startNode.id(), endNode.id());
                expectedRelationships.add(relationship);
            }
            store();
            try (var nodeCursor = node.placeNodeCursorAt()) {
                // then
                assertThat(nodeCursor.labels()).isEqualTo(new int[] {1, 2, 3});
                var degrees = new EagerDegrees();
                nodeCursor.degrees(ALL_RELATIONSHIPS, degrees);
                assertThat(degrees).isEqualTo(expectedDegrees);
                var totalDegree = new SingleDegree();
                nodeCursor.degrees(ALL_RELATIONSHIPS, totalDegree);
                assertThat(totalDegree.getTotal()).isEqualTo(expectedDegrees.totalDegree());

                var relationshipCursor = cursorFactory.allocateRelationshipTraversalCursor(
                        NULL_CONTEXT, storeCursors, EmptyMemoryTracker.INSTANCE);
                for (int t = 0; t < numTypes; t++) {
                    int type = t;
                    Set<RelationshipData> expectedRelationshipsOfType = expectedRelationships.stream()
                            .filter(r -> r.type() == type)
                            .collect(toSet());
                    nodeCursor.relationships(relationshipCursor, selection(t, BOTH));
                    while (relationshipCursor.next()) {
                        var readRelationship = new RelationshipData(
                                relationshipCursor.entityReference(),
                                relationshipCursor.type(),
                                relationshipCursor.sourceNodeReference(),
                                relationshipCursor.targetNodeReference());
                        assertThat(expectedRelationshipsOfType.remove(readRelationship))
                                .isTrue();
                    }
                    assertThat(expectedRelationshipsOfType).isEmpty();
                }
            }
        }
    }

    @Test
    void shouldOnlySeekInDenseStoreForTypeThatItHasGot() {
        // given
        Node node = node();
        store();
        // node has relationships of type1 in both directions
        int type1 = 1;
        // node has only OUTGOING relationships of type2
        int type2 = 2;
        while (!analysis.matchesPhysicalLayout(node.id(), layout().add(RELATIONSHIPS, DENSE))) {
            node = existingNode(node.id());
            for (int i = 0; i < MutableRelationships.MAX_SPARSE_RELS_PER_TYPE + 50; i++) {
                Node otherNode = node();
                node.relationship(type1, otherNode);
                otherNode.relationship(type1, node);
                node.relationship(type2, otherNode);
            }
            store();
        }

        // when
        try (BlockNodeCursor nodeCursor =
                        cursorFactory.allocateNodeCursor(NULL_CONTEXT, storeCursors, EmptyMemoryTracker.INSTANCE);
                BlockRelationshipTraversalCursor relationshipsCursor =
                        cursorFactory.allocateRelationshipTraversalCursor(
                                NULL_CONTEXT, storeCursors, EmptyMemoryTracker.INSTANCE)) {
            nodeCursor.single(node.id());
            assertThat(nodeCursor.next()).isTrue();

            assertThat(selectionAccessesDenseStore(nodeCursor, relationshipsCursor, selection(type1, OUTGOING)))
                    .isTrue();
            assertThat(selectionAccessesDenseStore(nodeCursor, relationshipsCursor, selection(type1, INCOMING)))
                    .isTrue();
            assertThat(selectionAccessesDenseStore(nodeCursor, relationshipsCursor, selection(type1, BOTH)))
                    .isTrue();
            assertThat(selectionAccessesDenseStore(nodeCursor, relationshipsCursor, selection(type2, OUTGOING)))
                    .isTrue();
            assertThat(selectionAccessesDenseStore(nodeCursor, relationshipsCursor, selection(type2, INCOMING)))
                    .isTrue();
            assertThat(selectionAccessesDenseStore(nodeCursor, relationshipsCursor, selection(type2, BOTH)))
                    .isTrue();
            assertThat(selectionAccessesDenseStore(nodeCursor, relationshipsCursor, selection(type2 + 99, OUTGOING)))
                    .isFalse();
            assertThat(selectionAccessesDenseStore(nodeCursor, relationshipsCursor, selection(type2 + 99, INCOMING)))
                    .isFalse();
            assertThat(selectionAccessesDenseStore(nodeCursor, relationshipsCursor, selection(type2 + 99, BOTH)))
                    .isFalse();
        }
    }

    private boolean selectionAccessesDenseStore(
            BlockNodeCursor nodeCursor,
            BlockRelationshipTraversalCursor relationshipsCursor,
            RelationshipSelection selection) {
        return selectionAccessesWithRelationshipTraverse(
                nodeCursor,
                relationshipsCursor,
                selection,
                CursorAccessPatternTracer.TracingThreadAccess::getDenseNodeSeeks);
    }

    private boolean selectionAccessesRelsX1Store(
            BlockNodeCursor nodeCursor,
            BlockRelationshipTraversalCursor relationshipsCursor,
            RelationshipSelection selection) {
        return selectionAccessesWithRelationshipTraverse(
                nodeCursor,
                relationshipsCursor,
                selection,
                CursorAccessPatternTracer.TracingThreadAccess::getRelationshipsRecordX1Loads);
    }

    private boolean selectionAccessesRelsXDStore(
            BlockNodeCursor nodeCursor,
            BlockRelationshipTraversalCursor relationshipsCursor,
            RelationshipSelection selection) {
        return selectionAccessesWithRelationshipTraverse(
                nodeCursor,
                relationshipsCursor,
                selection,
                CursorAccessPatternTracer.TracingThreadAccess::getRelationshipsRecordXDLoads);
    }

    private boolean selectionAccessesWithRelationshipTraverse(
            BlockNodeCursor nodeCursor,
            BlockRelationshipTraversalCursor relationshipsCursor,
            RelationshipSelection selection,
            ToLongFunction<CursorAccessPatternTracer.TracingThreadAccess> access) {
        long seeksBefore = accessPatternSum(access);
        nodeCursor.relationships(relationshipsCursor, selection);
        while (relationshipsCursor.next()) { // just loop
        }
        long seeksAfter = accessPatternSum(access);
        return seeksAfter > seeksBefore;
    }

    @Test
    void shouldNotLeakHeapWhenAlternatingIncludeChangesFromThisTransaction() {
        Node node = node();
        store();
        while (!analysis.matchesPhysicalLayout(node.id(), layout().add(RELATIONSHIPS, DENSE))) {
            node = existingNode(node.id());
            for (int i = 0; i < MutableRelationships.MAX_SPARSE_RELS_PER_TYPE + 50; i++) {
                node.relationship(1, node());
            }
            store();
        }

        var memoryTracker = new LocalMemoryTracker();
        try (var relationshipsCursor =
                cursorFactory.allocateRelationshipTraversalCursor(NULL_CONTEXT, storeCursors, memoryTracker)) {
            traverseAllRelationships(relationshipsCursor, node.id(), false);
            long heapWithDenseCursor = memoryTracker.estimatedHeapMemory();
            assertThat(heapWithDenseCursor).isPositive();

            traverseAllRelationships(relationshipsCursor, node.id(), true);

            assertThat(memoryTracker.estimatedHeapMemory()).isEqualTo(heapWithDenseCursor);
        }
    }

    private static void traverseAllRelationships(
            BlockRelationshipTraversalCursor cursor, long nodeId, boolean includeChangesFromThisTransaction) {
        cursor.init(nodeId, NULL, ALL_RELATIONSHIPS, includeChangesFromThisTransaction);
        //noinspection StatementWithEmptyBody
        while (cursor.next()) {}
    }

    private void setHighId(long highId, IdGenerator... idGenerators) {
        for (IdGenerator idGenerator : idGenerators) {
            idGenerator.setHighId(highId);
            idGenerator.markHighestWrittenAtHighId();
        }
    }
}
