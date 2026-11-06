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
import static org.neo4j.io.pagecache.context.CursorContext.NULL_CONTEXT;
import static org.neo4j.storageengine.api.PropertySelection.ALL_PROPERTIES;
import static org.neo4j.storageengine.api.RelationshipSelection.ALL_RELATIONSHIPS;
import static org.neo4j.values.storable.Values.intValue;

import org.eclipse.collections.api.map.primitive.MutableIntObjectMap;
import org.eclipse.collections.impl.factory.primitive.IntObjectMaps;
import org.junit.jupiter.api.Test;
import org.neo4j.memory.EmptyMemoryTracker;
import org.neo4j.storageengine.api.StoragePropertyCursor;
import org.neo4j.values.storable.IntValue;
import org.neo4j.values.storable.Value;

class CursorSharingTest extends CursorsTest {
    @Test
    void shouldHandleIteratingPropertiesInterleavedWithLabels() {
        // given
        IntValue value1 = intValue(10);
        IntValue value2 = intValue(20);
        var node = node();
        node.labels(new int[] {1, 2, 5, 6});
        MutableIntObjectMap<Value> properties = IntObjectMaps.mutable.empty();
        properties.put(1, value1);
        properties.put(2, value2);
        node.properties(properties);
        store();
        try (var nodeCursor = node.placeNodeCursorAt();
                var propertyCursor =
                        cursorFactory.allocatePropertyCursor(NULL_CONTEXT, storeCursors, EmptyMemoryTracker.INSTANCE)) {
            nodeCursor.properties(propertyCursor, ALL_PROPERTIES);

            // when
            assertNextProperty(propertyCursor, 1, value1);
            assertThat(nodeCursor.labels()).isEqualTo(new int[] {1, 2, 5, 6});

            // then
            assertNextProperty(propertyCursor, 2, value2);
        }
    }

    @Test
    void shouldHandleIteratingPropertyValueInterleavedWithLabels() {
        // given
        IntValue value1 = intValue(10);
        IntValue value2 = intValue(20);
        var node = node();
        node.labels(new int[] {1, 2, 5, 6});
        MutableIntObjectMap<Value> properties = IntObjectMaps.mutable.empty();
        properties.put(1, value1);
        properties.put(2, value2);
        node.properties(properties);
        store();
        try (var nodeCursor = node.placeNodeCursorAt();
                var propertyCursor =
                        cursorFactory.allocatePropertyCursor(NULL_CONTEXT, storeCursors, EmptyMemoryTracker.INSTANCE)) {
            nodeCursor.properties(propertyCursor, ALL_PROPERTIES);

            // when
            assertThat(propertyCursor.next()).isTrue();
            assertThat(propertyCursor.propertyKey()).isEqualTo(1);
            assertThat(nodeCursor.labels()).isEqualTo(new int[] {1, 2, 5, 6});
            assertThat(propertyCursor.propertyValue()).isEqualTo(value1);

            // then
            assertNextProperty(propertyCursor, 2, value2);
        }
    }

    @Test
    void shouldHandleIteratingPropertiesInterleavedWithRelationships() {
        // given
        IntValue value1 = intValue(10);
        IntValue value2 = intValue(20);
        var node1 = node();
        var node2 = node();
        var node3 = node();
        MutableIntObjectMap<Value> properties = IntObjectMaps.mutable.empty();
        properties.put(1, value1);
        properties.put(2, value2);
        node3.properties(properties);
        node3.relationship(1, node1).relationship(2, node2);
        store();
        try (var nodeCursor = node3.placeNodeCursorAt();
                var propertyCursor =
                        cursorFactory.allocatePropertyCursor(NULL_CONTEXT, storeCursors, EmptyMemoryTracker.INSTANCE);
                var relationshipCursor = cursorFactory.allocateRelationshipTraversalCursor(
                        NULL_CONTEXT, storeCursors, EmptyMemoryTracker.INSTANCE)) {
            nodeCursor.properties(propertyCursor, ALL_PROPERTIES);

            // when
            assertThat(propertyCursor.next()).isTrue();
            assertThat(propertyCursor.propertyKey()).isEqualTo(1);
            nodeCursor.relationships(relationshipCursor, ALL_RELATIONSHIPS);
            assertThat(propertyCursor.propertyValue()).isEqualTo(value1);
            assertNextRelationship(relationshipCursor, 1, node1.id());

            // then
            assertNextProperty(propertyCursor, 2, value2);
            assertNextRelationship(relationshipCursor, 2, node2.id());
        }
    }

    @Test
    void shouldHandleIteratingRelationshipsInterleavedWithTheirProperties() {
        // given
        IntValue value1 = intValue(10);
        IntValue value2 = intValue(20);
        MutableIntObjectMap<Value> properties = IntObjectMaps.mutable.empty();
        properties.put(1, value1);
        properties.put(2, value2);
        var node1 = node();
        var node2 = node();
        var node3 = node();
        node3.properties(properties);
        node3.relationship(1, node1, properties);
        node3.relationship(2, node2, properties);
        store();
        try (var nodeCursor = node3.placeNodeCursorAt();
                var propertyCursor =
                        cursorFactory.allocatePropertyCursor(NULL_CONTEXT, storeCursors, EmptyMemoryTracker.INSTANCE);
                var relationshipCursor = cursorFactory.allocateRelationshipTraversalCursor(
                        NULL_CONTEXT, storeCursors, EmptyMemoryTracker.INSTANCE)) {
            nodeCursor.relationships(relationshipCursor, ALL_RELATIONSHIPS);

            // when
            assertThat(relationshipCursor.next()).isTrue();
            assertThat(relationshipCursor.type()).isEqualTo(1);
            relationshipCursor.properties(propertyCursor, ALL_PROPERTIES);
            assertThat(propertyCursor.next()).isTrue();
            assertThat(propertyCursor.propertyValue()).isEqualTo(value1);
            assertThat(relationshipCursor.next()).isTrue();
            assertThat(relationshipCursor.type()).isEqualTo(2);

            // then
            assertThat(propertyCursor.next()).isTrue();
            assertThat(propertyCursor.propertyValue()).isEqualTo(value2);
        }
    }

    private void assertNextProperty(StoragePropertyCursor propertyCursor, int key, Value value) {
        assertThat(propertyCursor.next()).isTrue();
        assertThat(propertyCursor.propertyKey()).isEqualTo(key);
        assertThat(propertyCursor.propertyValue()).isEqualTo(value);
    }

    private void assertNextRelationship(
            BlockRelationshipTraversalCursor relationshipCursor, int type, long otherNodeId) {
        assertThat(relationshipCursor.next()).isTrue();
        assertThat(relationshipCursor.type()).isEqualTo(type);
        assertThat(relationshipCursor.neighbourNodeReference()).isEqualTo(otherNodeId);
    }
}
