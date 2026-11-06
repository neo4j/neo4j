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
import static org.neo4j.graphdb.Direction.BOTH;
import static org.neo4j.graphdb.Direction.INCOMING;
import static org.neo4j.graphdb.Direction.OUTGOING;
import static org.neo4j.internal.blockformat.BlockAnalysis.PartType.RELATIONSHIPS;
import static org.neo4j.internal.blockformat.BlockAnalysis.RecordType.DENSE;
import static org.neo4j.internal.blockformat.BlockAnalysis.layout;
import static org.neo4j.io.pagecache.context.CursorContext.NULL_CONTEXT;
import static org.neo4j.memory.EmptyMemoryTracker.INSTANCE;
import static org.neo4j.storageengine.api.RelationshipSelection.ALL_RELATIONSHIPS;
import static org.neo4j.storageengine.api.RelationshipSelection.selection;

import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;
import org.neo4j.kernel.impl.api.FlatRelationshipModifications.RelationshipData;
import org.neo4j.storageengine.api.RelationshipSelection;

class BlockRelationshipsToTest extends CursorsTest {
    @Test
    void shouldFindConnectingRelationshipsForSparseNode() {
        shouldFindConnectingRelationships(1);
    }

    @Test
    void shouldFindConnectingRelationshipsForLargerSparseNode() {
        shouldFindConnectingRelationships(20);
    }

    @Test
    void shouldFindConnectingRelationshipsForDenseNode() {
        var center = node();
        var neighbours = new Node[] {node(), node(), node()};
        var expected = new HashSet<RelationshipData>();
        store();
        int attempts = 0;
        while (!analysis.matchesPhysicalLayout(center.id(), layout().add(RELATIONSHIPS, DENSE))) {
            assertThat(attempts++).isLessThan(100);
            var c = existingNode(center.id());
            for (int i = 0; i < MutableRelationships.MAX_SPARSE_RELS_PER_TYPE + 50; i++) {
                var neighbour = existingNode(neighbours[i % neighbours.length].id());
                expected.add(
                        i % 2 == 0 ? c.relationshipAndReturn(1, neighbour) : neighbour.relationshipAndReturn(1, c));
                expected.add(c.relationshipAndReturn(2, neighbour));
            }
            store();
        }
        assertConnectingRelationships(center, neighbours, expected);
    }

    private void shouldFindConnectingRelationships(int relationshipsPerNeighbourAndType) {
        var center = node();
        var neighbours = new Node[] {node(), node(), node()};
        var expected = new HashSet<RelationshipData>();
        for (Node neighbour : neighbours) {
            for (int type = 1; type <= 2; type++) {
                for (int i = 0; i < relationshipsPerNeighbourAndType; i++) {
                    expected.add(
                            i % 2 == 0
                                    ? center.relationshipAndReturn(type, neighbour)
                                    : neighbour.relationshipAndReturn(type, center));
                }
            }
        }
        store();
        assertConnectingRelationships(center, neighbours, expected);
    }

    private void assertConnectingRelationships(Node center, Node[] neighbours, Set<RelationshipData> expected) {
        List<RelationshipSelection> selections = List.of(
                ALL_RELATIONSHIPS,
                selection(1, OUTGOING),
                selection(1, INCOMING),
                selection(1, BOTH),
                selection(2, OUTGOING),
                selection(new int[] {1, 2}, BOTH),
                selection(7, BOTH));
        try (var nodeCursor = cursorFactory.allocateNodeCursor(NULL_CONTEXT, storeCursors, INSTANCE);
                var traversalCursor =
                        cursorFactory.allocateRelationshipTraversalCursor(NULL_CONTEXT, storeCursors, INSTANCE)) {
            for (Node neighbour : neighbours) {
                for (RelationshipSelection selection : selections) {
                    var baseline = readRelationships(center.id(), nodeCursor, traversalCursor, null, selection).stream()
                            .filter(relationship -> relationship.startNode() == neighbour.id()
                                    || relationship.endNode() == neighbour.id())
                            .collect(Collectors.toSet());
                    assertThat(baseline).isSubsetOf(expected);

                    nodeCursor.single(center.id());
                    assertThat(nodeCursor.next()).isTrue();
                    nodeCursor.relationshipsTo(traversalCursor, selection, neighbour.id());
                    var connecting = readRelationships(traversalCursor, null);
                    assertThat(connecting)
                            .as("selection %s to neighbour %d", selection, neighbour.id())
                            .isEqualTo(baseline);
                }
            }
        }
    }
}
