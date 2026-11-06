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
import static org.neo4j.values.storable.Values.intValue;
import static org.neo4j.values.storable.Values.longValue;
import static org.neo4j.values.storable.Values.stringValue;

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.StreamSupport;
import org.apache.commons.lang3.mutable.MutableLong;
import org.apache.commons.lang3.mutable.MutableObject;
import org.eclipse.collections.api.factory.primitive.IntSets;
import org.eclipse.collections.api.factory.primitive.LongLists;
import org.junit.jupiter.api.Test;
import org.neo4j.kernel.impl.api.FlatRelationshipModifications.RelationshipData;

class BlockStorageEngineCustomX1SizesGraphWritesIT extends AbstractBlockStorageEngineTest {
    @Override
    protected BlockStorageEngineForTest.Builder customizeStorageEngineBuilder(
            BlockStorageEngineForTest.Builder builder) {
        return builder.with(new Stores.BaseRecordUnitSizes(16, 49));
    }

    @Test
    void createSmallNodesWithRelationships() throws Exception {
        // given
        var nodeIds = LongLists.mutable.empty();
        var labels = IntSets.immutable.of(0, 1);
        var properties = properties(0, intValue(123));
        Map<Long, Set<RelationshipData>> relationships = new HashMap<>();

        // when
        createAndApplyTransaction(((target, context, storeCursors) -> {
            long prevNodeId = -1;
            for (int i = 0; i < 1_000; i++) {
                long nodeId = createNode(target, context, labels, properties);
                if (i > 0) {
                    var relationship = createRelationship(target, context, prevNodeId, 0, nodeId, properties);
                    relationships
                            .computeIfAbsent(prevNodeId, n -> new HashSet<>())
                            .add(relationship);
                    relationships.computeIfAbsent(nodeId, n -> new HashSet<>()).add(relationship);
                }
                prevNodeId = nodeId;
                nodeIds.add(nodeId);
            }
        }));

        // then
        for (var iterator = nodeIds.longIterator(); iterator.hasNext(); ) {
            long nodeId = iterator.next();
            assertContentsOfNode(nodeId, labels, properties, relationships.get(nodeId));
        }
    }

    @Test
    void createNodeThatMakesUseOfXdForItsProperties() throws Exception {
        // given
        var nodeId = new MutableLong();
        var labels = IntSets.immutable.of(0, 1);
        var properties = properties(
                0,
                stringValue("abcdef"),
                1,
                longValue(0xFFFFFFFFFFFFFFL),
                2,
                stringValue("aaabbbcccddd"),
                3,
                stringValue("qwertyuiop"));
        var relationships = new HashSet<RelationshipData>();

        // when
        var tx = createAndApplyTransaction((((target, context, storeCursors) -> {
            nodeId.setValue(createNode(target, context, labels, properties));
            relationships.add(
                    createRelationship(target, context, nodeId.longValue(), 2, nodeId.longValue(), properties));
        })));

        // then
        assertContentsOfNode(nodeId.longValue(), labels, properties, relationships);
        var nodeCommand = StreamSupport.stream(tx.commandBatch().spliterator(), false)
                .filter(c -> c instanceof NodeCommand)
                .map(c -> (NodeCommand) c)
                .findFirst()
                .orElseThrow();
        assertThat(nodeCommand.xd()).isNotNull();
    }

    @Test
    void canReserveRelationshipIdOnLastNodeOnPageWithTombstones() throws Exception {
        SharedStore store = storageEngine.stores().x1Store;
        MutableLong lastNodeOnPage = new MutableLong();
        MutableObject<RelationshipData> rel = new MutableObject<>();
        // Create a node with a relationship, last on the page
        createAndApplyTransaction((((target, context, storeCursors) -> {
            long prevPage;
            long page = 0;
            long prevNode;
            long nodeId = -1;
            do {
                prevNode = nodeId;
                prevPage = page;
                nodeId = createNode(target, context, IntSets.immutable.empty(), List.of());
                page = store.idPage(nodeId);

            } while (page == prevPage);
            lastNodeOnPage.setValue(prevNode);
            rel.setValue(createRelationship(target, context, prevNode, 2, prevNode, List.of()));
        })));
        // Delete the relationship (leaving an ID tombstone)
        createAndApplyTransaction((((target, context, storeCursors) -> deleteRelationship(target, rel.get()))));
        // Allocating a new relationship should work
        createAndApplyTransaction((((target, context, storeCursors) -> createRelationship(
                target, context, lastNodeOnPage.longValue(), 2, lastNodeOnPage.longValue(), List.of()))));
    }
}
