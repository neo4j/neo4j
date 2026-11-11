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
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.neo4j.internal.blockformat.BlockConstants.NULL;
import static org.neo4j.io.pagecache.context.CursorContext.NULL_CONTEXT;
import static org.neo4j.memory.EmptyMemoryTracker.INSTANCE;
import static org.neo4j.storageengine.api.PropertySelection.ALL_PROPERTIES;
import static org.neo4j.storageengine.api.RelationshipSelection.ALL_RELATIONSHIPS;
import static org.neo4j.token.api.TokenConstants.NO_TOKEN;
import static org.neo4j.values.storable.Values.intValue;

import java.util.ArrayList;
import java.util.List;
import org.eclipse.collections.impl.factory.primitive.IntObjectMaps;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.neo4j.kernel.impl.api.FlatRelationshipModifications.RelationshipData;
import org.neo4j.storageengine.api.AllRelationshipsScan;
import org.neo4j.storageengine.api.LongReference;
import org.neo4j.values.storable.IntValue;
import org.neo4j.values.storable.Values;

class BlockRelationshipCursorTest extends CursorsTest {
    @Test
    void shouldNotCrashOnUninitializedCursor() {
        // Given
        Node node = node();
        Node otherNode = node();
        RelationshipData rel = node.relationshipAndReturn(1, otherNode);
        store();

        try (BlockNodeCursor nodeCursor = cursorFactory.allocateNodeCursor(NULL_CONTEXT, storeCursors, INSTANCE);
                BlockRelationshipTraversalCursor relCursor =
                        cursorFactory.allocateRelationshipTraversalCursor(NULL_CONTEXT, storeCursors, INSTANCE)) {
            // then
            assertThat(relCursor.entityReference()).isEqualTo(NULL);
            assertThat(relCursor.relationshipReference()).isEqualTo(LongReference.NULL_REFERENCE);
            // when
            relCursor.init(node.id(), rel.id(), ALL_RELATIONSHIPS);
            // then
            assertThat(relCursor.entityReference()).isEqualTo(NULL);
            assertThat(relCursor.type()).isEqualTo(NO_TOKEN);
            assertThat(relCursor.relationshipReference()).isEqualTo(LongReference.NULL_REFERENCE);
            // when
            relCursor.init(node.id(), ALL_RELATIONSHIPS, otherNode.id(), rel.id(), false);
            // then
            assertThat(relCursor.entityReference()).isEqualTo(NULL);
            assertThat(relCursor.type()).isEqualTo(NO_TOKEN);
            assertThat(relCursor.relationshipReference()).isEqualTo(LongReference.NULL_REFERENCE);
            // when
            nodeCursor.single(node.id());
            assertThat(relCursor.type()).isEqualTo(NO_TOKEN);

            nodeCursor.next();
            relCursor.init(nodeCursor.entityReference(), nodeCursor.relationshipsReference(), ALL_RELATIONSHIPS);
            // then
            assertThat(relCursor.entityReference()).isEqualTo(NULL);
            assertThat(relCursor.type()).isEqualTo(NO_TOKEN);
            assertThat(relCursor.relationshipReference()).isEqualTo(LongReference.NULL_REFERENCE);
        }
    }

    @Test
    void shouldNotFindUnexpectedDataInAllRelScanOnReuseCursor() {
        // given
        Node node = node();
        Node otherNode = node();
        RelationshipData rel1 = node.relationshipAndReturn(1, otherNode);
        RelationshipData rel2 = node.relationshipAndReturn(1, otherNode);
        store();

        // When
        var cursor = cursorFactory.allocateRelationshipScanCursor(NULL_CONTEXT, storeCursors, INSTANCE);
        cursor.single(rel1.id());
        // Then
        assertThat(cursor.type()).isEqualTo(NO_TOKEN);
        assertThat(cursor.next()).isTrue();
        assertThat(cursor.entityReference()).isEqualTo(rel1.id());
        assertThat(cursor.type()).isOne();
        // When
        cursor.scan();
        List<Long> rels = new ArrayList<>();
        while (cursor.next()) {
            rels.add(cursor.entityReference());
            assertThat(cursor.type()).isOne();
        }
        // Then
        assertThat(rels).containsExactlyInAnyOrder(rel1.id(), rel2.id());
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void shouldNotLoadActualRelationshipIfMappedUntilNecessary(boolean useHintInit) {
        Node node = node();
        Node otherNode = node();
        int type = 1;
        for (int i = 0; i < 300; i++) {
            node.relationshipAndReturn(type, otherNode);
        }
        store();
        int key = 1;
        IntValue value = intValue(5);
        var mappedRel = node.relationshipAndReturn(type, otherNode, IntObjectMaps.mutable.of(key, value));

        store();
        assertThat(RelationshipId.isMapped(mappedRel.id())).isTrue();

        long x1LoadsBefore =
                accessPatternSum(CursorAccessPatternTracer.TracingThreadAccess::getRelationshipsRecordX1Loads);

        try (var cursor = cursorFactory.allocateRelationshipScanCursor(NULL_CONTEXT, storeCursors, INSTANCE);
                var propertyCursor = cursorFactory.allocatePropertyCursor(NULL_CONTEXT, storeCursors, INSTANCE)) {
            if (useHintInit) {
                cursor.single(mappedRel.id(), node.id(), type, otherNode.id());
            } else {
                cursor.single(mappedRel.id());
            }

            assertThat(cursor.type()).isEqualTo(useHintInit ? type : NO_TOKEN);
            assertThat(cursor.next()).isTrue();
            assertThat(cursor.type()).isEqualTo(type);
            assertThat(cursor.sourceNodeReference()).isEqualTo(node.id());
            assertThat(cursor.targetNodeReference()).isEqualTo(otherNode.id());

            // Verify no loads
            assertThat(accessPatternSum(CursorAccessPatternTracer.TracingThreadAccess::getRelationshipsRecordX1Loads))
                    .isEqualTo(x1LoadsBefore);

            assertThat(cursor.hasProperties()).isTrue();
            cursor.properties(propertyCursor, ALL_PROPERTIES);
            assertThat(propertyCursor.next()).isTrue();
            assertThat(propertyCursor.propertyKey()).isEqualTo(key);
            assertThat(propertyCursor.propertyValue()).isEqualTo(value);
            assertThat(accessPatternSum(CursorAccessPatternTracer.TracingThreadAccess::getRelationshipsRecordX1Loads))
                    .isEqualTo(x1LoadsBefore + 1);
        }
    }

    @Test
    void shouldHandleSwitchFromScanBatchSizeOneToSingleAndBack() {
        // Store two relationships
        Node node = node();
        node.relationship(1, node);
        Node otherNode = node();
        otherNode.relationship(1, otherNode);
        store();
        BlockRelationshipScanCursor cursor =
                cursorFactory.allocateRelationshipScanCursor(NULL_CONTEXT, storeCursors, INSTANCE);
        AllRelationshipsScan scan = new BlockRelationshipScanCursor.BatchScanState(1);

        // Read one in batch
        cursor.scanBatch(scan, 1);
        assertThat(cursor.next()).isTrue();

        // Then in single mode
        long id = cursor.entityReference();
        cursor.single(id);
        assertThat(cursor.next()).isTrue();

        // Then read the next one in batch
        cursor.scanBatch(scan, 1);
        assertThat(cursor.next()).isTrue();

        // And no more relationships
        cursor.scanBatch(scan, 1);
        assertThat(cursor.next()).isFalse();
    }

    @Test
    void shouldHandleSwitchFromScanBatchToSingleAndBack() {
        // Store 8 relationships (between 9 nodes)
        final long NODES = 9;
        Node prevNode = null;
        for (int i = 0; i < NODES; i++) {
            Node node = node();
            if (prevNode != null) {
                prevNode.relationship(1, node);
            }
            prevNode = node;
        }
        store();
        var cursor = cursorFactory.allocateRelationshipScanCursor(NULL_CONTEXT, storeCursors, INSTANCE);
        var scan = new BlockRelationshipScanCursor.BatchScanState(1);
        final long BATCH_SIZE = 5;

        // Read five in batch
        cursor.scanBatch(scan, BATCH_SIZE);
        assertThat(cursor.next()).isTrue();

        // Then in single mode
        long id = cursor.entityReference();
        cursor.single(id);
        assertThat(cursor.next()).isTrue();

        // Then read the next nodes in batch
        cursor.scanBatch(scan, BATCH_SIZE);
        assertThat(cursor.next()).isTrue();
        assertThat(cursor.next()).isTrue();
        assertThat(cursor.next()).isTrue();
        assertThat(cursor.next()).isFalse();
    }

    @Test
    void shouldHandleSwitchFromScanBatchToScanAndBack() {
        // Store 8 relationships (between 9 nodes)
        final long NODES = 9;
        Node prevNode = null;
        for (int i = 0; i < NODES; i++) {
            Node node = node();
            if (prevNode != null) {
                prevNode.relationship(1, node);
            }
            prevNode = node;
        }
        store();
        var cursor = cursorFactory.allocateRelationshipScanCursor(NULL_CONTEXT, storeCursors, INSTANCE);
        var scan = new BlockRelationshipScanCursor.BatchScanState(1);
        final long BATCH_SIZE = 5;

        // Read one in batch
        cursor.scanBatch(scan, BATCH_SIZE);
        assertThat(cursor.next()).isTrue();

        // Then full scan
        long id = cursor.entityReference();
        cursor.scan();
        assertThat(cursor.next()).isTrue();
        assertThat(cursor.entityReference()).isEqualTo(id);

        // Then read the next node in batch
        cursor.scanBatch(scan, BATCH_SIZE);
        assertThat(cursor.next()).isTrue();
        assertThat(cursor.next()).isTrue();
        assertThat(cursor.next()).isTrue();
        assertThat(cursor.next()).isFalse();
    }

    @Test
    void shouldThrowOnAccessingDenseRelationshipPropertiesWhenSelectionExcludesProperties() {
        // given
        var node = node();
        for (int i = 0; i < 1_000; i++) {
            node.relationship(0, node, IntObjectMaps.immutable.of(0, Values.intValue(10)));
        }
        store();

        // when
        try (var cursor = cursorFactory.allocateRelationshipTraversalCursor(NULL_CONTEXT, storeCursors, INSTANCE);
                var propertyCursor = cursorFactory.allocatePropertyCursor(NULL_CONTEXT, storeCursors, INSTANCE)) {
            cursor.init(node.id(), ALL_RELATIONSHIPS.excludeProperties(), NULL, NULL, false);

            // then
            assertThat(cursor.next()).isTrue();
            assertThatThrownBy(() -> cursor.properties(propertyCursor, ALL_PROPERTIES))
                    .isInstanceOf(IllegalStateException.class);
        }
    }
}
