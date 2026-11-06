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

import static java.util.Arrays.stream;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.neo4j.internal.blockformat.BlockLimitations.MAX_LABEL_TOKEN_ID;
import static org.neo4j.internal.blockformat.BlockLimitations.MAX_PROPERTY_KEY_TOKEN_ID;
import static org.neo4j.internal.blockformat.BlockLimitations.MAX_RELATIONSHIP_TYPE_TOKEN_ID;
import static org.neo4j.io.pagecache.context.CursorContext.NULL_CONTEXT;
import static org.neo4j.memory.EmptyMemoryTracker.INSTANCE;
import static org.neo4j.storageengine.api.PropertySelection.ALL_PROPERTIES;
import static org.neo4j.storageengine.api.RelationshipSelection.ALL_RELATIONSHIPS;
import static org.neo4j.values.storable.Values.intValue;

import java.util.HashSet;
import java.util.Set;
import org.eclipse.collections.api.map.primitive.MutableIntObjectMap;
import org.eclipse.collections.impl.factory.primitive.IntObjectMaps;
import org.junit.jupiter.api.Test;
import org.neo4j.kernel.impl.api.FlatRelationshipModifications.RelationshipData;
import org.neo4j.storageengine.api.StorageNodeCursor;
import org.neo4j.storageengine.api.StoragePropertyCursor;
import org.neo4j.storageengine.api.StorageRelationshipTraversalCursor;
import org.neo4j.values.storable.Value;

class BlockLimitationsTest extends CursorsTest {
    @Test
    void shouldAllowLabelTokenIdsUpToMaxLimit() {
        testLabelTokenIds(MAX_LABEL_TOKEN_ID);
    }

    @Test
    void shouldDisallowNegativeLabelTokenIds() {
        assertThatThrownBy(() -> testLabelTokenIds(-20))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Illegal label token ID");
    }

    private void testLabelTokenIds(int maxId) {
        // given (1) has high label token IDs, (2) has high difference in label token IDs
        Node smallNode1 = node();
        Node smallNode2 = node();
        Node largeNode1 = node();
        Node largeNode2 = node();
        MutableIntObjectMap<Value> properties = IntObjectMaps.mutable.empty();
        for (int i = 0; i < 30; i++) {
            properties.put(i, random.nextAlphaNumericTextValue(10, 50));
        }
        largeNode1.properties(properties);
        largeNode2.properties(properties);
        Node[] layout1 = {smallNode1, largeNode1};
        Node[] layout2 = {smallNode2, largeNode2};

        // when
        stream(layout1).forEach(node -> node.labels(new int[] {maxId - 10, maxId}));
        stream(layout2).forEach(node -> node.labels(new int[] {0, maxId - 10, maxId}));
        store();

        // then
        try (StorageNodeCursor nodeCursor = cursorFactory.allocateNodeCursor(NULL_CONTEXT, storeCursors, INSTANCE)) {
            for (Node node : layout1) {
                nodeCursor.single(node.id());
                nodeCursor.next();
                assertThat(nodeCursor.labels()).isEqualTo(new int[] {maxId - 10, maxId});
            }
            for (Node node : layout2) {
                nodeCursor.single(node.id());
                nodeCursor.next();
                assertThat(nodeCursor.labels()).isEqualTo(new int[] {0, maxId - 10, maxId});
            }
        }
    }

    @Test
    void shouldAllowNodePropertyKeyTokenIdsUpToMaxLimit() {
        testPropertyKeyTokenIds(MAX_PROPERTY_KEY_TOKEN_ID);
    }

    @Test
    void shouldDisallowNodePropertyKeyTokenBeyondMaxLimit() {
        assertThatThrownBy(() -> testPropertyKeyTokenIds(MAX_PROPERTY_KEY_TOKEN_ID + 1))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private void testPropertyKeyTokenIds(int maxId) {
        // given (1) has high property key token IDs, (2) has high difference in property key token IDs
        Node smallNode1 = node();
        Node smallNode2 = node();
        Node largeNode1 = node();
        Node largeNode2 = node();
        int[] largeNode1Labels = new int[30];
        MutableIntObjectMap<Value> smallNode2Properties = IntObjectMaps.mutable.empty();
        MutableIntObjectMap<Value> largeNode2Properties = IntObjectMaps.mutable.empty();
        for (int i = 0; i < 30; i++) {
            largeNode2Properties.put(i, random.nextAlphaNumericTextValue(10, 50));
            largeNode1Labels[i] = i * 17_000_000;
        }
        largeNode1.labels(largeNode1Labels);
        largeNode2Properties.put(maxId, intValue(20));
        smallNode2Properties.put(0, intValue(10));
        smallNode2Properties.put(maxId, intValue(20));

        // when
        smallNode1.property(maxId, intValue(10));
        smallNode2.properties(smallNode2Properties);
        largeNode1.property(maxId, intValue(10));
        largeNode2.properties(largeNode2Properties);
        store();

        // then
        try (StorageNodeCursor nodeCursor = cursorFactory.allocateNodeCursor(NULL_CONTEXT, storeCursors, INSTANCE);
                StoragePropertyCursor propertyCursor =
                        cursorFactory.allocatePropertyCursor(NULL_CONTEXT, storeCursors, INSTANCE)) {
            assertThat(readProperties(smallNode1.id(), nodeCursor, propertyCursor, ALL_PROPERTIES)
                            .toImmutable())
                    .isEqualTo(IntObjectMaps.immutable.of(maxId, intValue(10)));
            assertThat(readProperties(largeNode1.id(), nodeCursor, propertyCursor, ALL_PROPERTIES)
                            .toImmutable())
                    .isEqualTo(IntObjectMaps.immutable.of(maxId, intValue(10)));
            assertThat(readProperties(smallNode2.id(), nodeCursor, propertyCursor, ALL_PROPERTIES))
                    .isEqualTo(smallNode2Properties);
            assertThat(readProperties(largeNode2.id(), nodeCursor, propertyCursor, ALL_PROPERTIES))
                    .isEqualTo(largeNode2Properties);
        }
    }

    @Test
    void shouldAllowRelationshipTypeTokenIdsUpToMaxLimit() {
        testRelationshipTypeTokenIds(MAX_RELATIONSHIP_TYPE_TOKEN_ID);
    }

    @Test
    void shouldDisallowRelationshipTypeBeyondMaxLimit() {
        assertThatThrownBy(() -> testRelationshipTypeTokenIds(MAX_RELATIONSHIP_TYPE_TOKEN_ID + 1))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private void testRelationshipTypeTokenIds(int maxId) {
        // given (1) has high relationship type token IDs, (2) has high difference in relationship type token IDs
        Node smallNode1 = node();
        Node smallNode2 = node();
        Node largeNode1 = node();
        Node largeNode2 = node();
        MutableIntObjectMap<Value> paddingProperties = IntObjectMaps.mutable.empty();
        for (int i = 0; i < 30; i++) {
            paddingProperties.put(i, random.nextAlphaNumericTextValue(10, 50));
        }
        largeNode1.properties(paddingProperties);
        largeNode2.properties(paddingProperties);

        // when
        Set<RelationshipData> smallNode1Relationships = Set.of(smallNode1.relationshipAndReturn(maxId, node()));
        Set<RelationshipData> smallNode2Relationships = new HashSet<>();
        smallNode2Relationships.add(smallNode2.relationshipAndReturn(0, node()));
        smallNode2Relationships.add(smallNode2.relationshipAndReturn(maxId, node()));
        Set<RelationshipData> largeNode1Relationships = Set.of(largeNode1.relationshipAndReturn(maxId, node()));
        Set<RelationshipData> largeNode2Relationships = new HashSet<>();
        largeNode2Relationships.add(largeNode2.relationshipAndReturn(0, node()));
        largeNode2Relationships.add(largeNode2.relationshipAndReturn(maxId, node()));
        store();

        // then
        try (StorageNodeCursor nodeCursor = cursorFactory.allocateNodeCursor(NULL_CONTEXT, storeCursors, INSTANCE);
                StorageRelationshipTraversalCursor relationshipCursor =
                        cursorFactory.allocateRelationshipTraversalCursor(NULL_CONTEXT, storeCursors, INSTANCE)) {
            assertThat(readRelationships(smallNode1.id(), nodeCursor, relationshipCursor, null, ALL_RELATIONSHIPS))
                    .isEqualTo(smallNode1Relationships);
            Set<RelationshipData> actual =
                    readRelationships(smallNode2.id(), nodeCursor, relationshipCursor, null, ALL_RELATIONSHIPS);
            assertThat(actual).isEqualTo(smallNode2Relationships);
            assertThat(readRelationships(largeNode1.id(), nodeCursor, relationshipCursor, null, ALL_RELATIONSHIPS))
                    .isEqualTo(largeNode1Relationships);
            assertThat(readRelationships(largeNode2.id(), nodeCursor, relationshipCursor, null, ALL_RELATIONSHIPS))
                    .isEqualTo(largeNode2Relationships);
        }
    }
}
