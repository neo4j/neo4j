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

import org.junit.jupiter.api.Test;
import org.neo4j.memory.EmptyMemoryTracker;
import org.neo4j.storageengine.api.StorageCursor;

class CursorInitializationTest extends CursorsTest {
    @Test
    void nodeCursorShouldReturnFalseOnNextAfterReset() {
        assertNextOnUninitializedCursor(
                cursorFactory.allocateNodeCursor(NULL_CONTEXT, storeCursors, EmptyMemoryTracker.INSTANCE));
    }

    @Test
    void nodeCursorShouldContinueToReturnFalseAfterFinalNext() {
        // given
        var node = node();
        store();

        // when
        var cursor = cursorFactory.allocateNodeCursor(NULL_CONTEXT, storeCursors, EmptyMemoryTracker.INSTANCE);
        cursor.single(node.id());
        assertThat(cursor.next()).isTrue();
        assertThat(cursor.next()).isFalse();

        // then
        assertThat(cursor.next()).isFalse();
    }

    @Test
    void propertyCursorShouldReturnFalseOnNextAfterReset() {
        assertNextOnUninitializedCursor(
                cursorFactory.allocatePropertyCursor(NULL_CONTEXT, storeCursors, EmptyMemoryTracker.INSTANCE));
    }

    @Test
    void propertyCursorShouldContinueToReturnFalseAfterFinalNext() {
        // given
        var node = node().property(0, intValue(10));
        store();
        var nodeCursor = node.placeNodeCursorAt();
        var cursor = cursorFactory.allocatePropertyCursor(NULL_CONTEXT, storeCursors, EmptyMemoryTracker.INSTANCE);
        nodeCursor.properties(cursor, ALL_PROPERTIES);

        // when
        assertThat(cursor.next()).isTrue();
        assertThat(cursor.propertyValue()).isEqualTo(intValue(10));
        assertThat(cursor.next()).isFalse();

        // then
        assertThat(cursor.next()).isFalse();
    }

    @Test
    void relationshipScanCursorShouldReturnFalseOnNextAfterReset() {
        assertNextOnUninitializedCursor(
                cursorFactory.allocateRelationshipScanCursor(NULL_CONTEXT, storeCursors, EmptyMemoryTracker.INSTANCE));
    }

    @Test
    void relationshipScanCursorShouldContinueToReturnFalseAfterFinalNext() {
        // given
        Node node1 = node();
        Node node2 = node();
        long relationshipId = node1.relationshipAndReturn(0, node2).id();
        store();
        var cursor =
                cursorFactory.allocateRelationshipScanCursor(NULL_CONTEXT, storeCursors, EmptyMemoryTracker.INSTANCE);
        cursor.single(relationshipId);

        // when
        assertThat(cursor.next()).isTrue();
        assertThat(cursor.next()).isFalse();

        // then
        assertThat(cursor.next()).isFalse();
    }

    @Test
    void relationshipTraversalCursorShouldReturnFalseOnNextAfterReset() {
        assertNextOnUninitializedCursor(cursorFactory.allocateRelationshipTraversalCursor(
                NULL_CONTEXT, storeCursors, EmptyMemoryTracker.INSTANCE));
    }

    @Test
    void relationshipTraversalCursorShouldContinueToReturnFalseAfterFinalNext() {
        // given
        Node node1 = node();
        Node node2 = node();
        node1.relationshipAndReturn(0, node2);
        store();
        BlockNodeCursor nodeCursor = node1.placeNodeCursorAt();
        var cursor = cursorFactory.allocateRelationshipTraversalCursor(
                NULL_CONTEXT, storeCursors, EmptyMemoryTracker.INSTANCE);
        nodeCursor.relationships(cursor, ALL_RELATIONSHIPS);

        // when
        assertThat(cursor.next()).isTrue();
        assertThat(cursor.next()).isFalse();

        // then
        assertThat(cursor.next()).isFalse();
    }

    private void assertNextOnUninitializedCursor(StorageCursor cursor) {
        assertThat(cursor.next()).isFalse();
        cursor.reset();
        assertThat(cursor.next()).isFalse();
    }
}
