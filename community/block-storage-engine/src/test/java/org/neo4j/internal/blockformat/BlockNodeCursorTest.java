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
import static java.lang.String.format;
import static java.util.Arrays.asList;
import static java.util.stream.Collectors.toSet;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.params.provider.Arguments.arguments;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.neo4j.internal.blockformat.BlockConstants.NULL;
import static org.neo4j.io.pagecache.context.CursorContext.NULL_CONTEXT;
import static org.neo4j.memory.EmptyMemoryTracker.INSTANCE;
import static org.neo4j.storageengine.api.PropertySelection.ALL_PROPERTIES;
import static org.neo4j.storageengine.api.RelationshipDirection.INCOMING;
import static org.neo4j.storageengine.api.RelationshipDirection.LOOP;
import static org.neo4j.storageengine.api.RelationshipDirection.OUTGOING;
import static org.neo4j.storageengine.api.RelationshipDirection.directionOfStrict;
import static org.neo4j.storageengine.api.RelationshipSelection.ALL_RELATIONSHIPS;
import static org.neo4j.storageengine.api.RelationshipSelection.selection;
import static org.neo4j.test.Race.throwing;
import static org.neo4j.values.storable.Values.NO_VALUE;
import static org.neo4j.values.storable.Values.intValue;
import static org.neo4j.values.storable.Values.longValue;
import static org.neo4j.values.storable.Values.stringValue;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.LongStream;
import java.util.stream.Stream;
import org.apache.commons.lang3.mutable.MutableInt;
import org.eclipse.collections.api.map.primitive.MutableIntObjectMap;
import org.eclipse.collections.api.multimap.MutableMultimap;
import org.eclipse.collections.api.set.primitive.MutableIntSet;
import org.eclipse.collections.api.set.primitive.MutableLongSet;
import org.eclipse.collections.impl.factory.Multimaps;
import org.eclipse.collections.impl.factory.primitive.IntObjectMaps;
import org.eclipse.collections.impl.factory.primitive.IntSets;
import org.eclipse.collections.impl.factory.primitive.LongObjectMaps;
import org.eclipse.collections.impl.factory.primitive.LongSets;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestFactory;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.neo4j.graphdb.Direction;
import org.neo4j.internal.blockformat.id.BlockTransactionIdSequenceProvider;
import org.neo4j.io.pagecache.PageCursor;
import org.neo4j.kernel.impl.api.FlatRelationshipModifications.RelationshipData;
import org.neo4j.storageengine.api.AllNodeScan;
import org.neo4j.storageengine.api.PropertyKeyValue;
import org.neo4j.storageengine.api.PropertySelection;
import org.neo4j.storageengine.api.RelationshipDirection;
import org.neo4j.storageengine.api.RelationshipSelection;
import org.neo4j.storageengine.api.StorageNodeCursor;
import org.neo4j.storageengine.api.StorageProperty;
import org.neo4j.storageengine.api.StoragePropertyCursor;
import org.neo4j.storageengine.api.cursor.StoreCursors;
import org.neo4j.test.Race;
import org.neo4j.token.api.TokenConstants;
import org.neo4j.values.storable.TextValue;
import org.neo4j.values.storable.Value;
import org.neo4j.values.storable.Values;

class BlockNodeCursorTest extends CursorsTest {
    // **** LABELS ****

    @Test
    void shouldNotSeeUnusedNode() {
        // given
        Node node = node();
        stores.x1Store.idGenerator().nextId(NULL_CONTEXT);
        BlockNodeCursor cursor = cursorFactory.allocateNodeCursor(NULL_CONTEXT, storeCursors, INSTANCE);

        // when
        cursor.single(node.id());
        boolean hasNext = cursor.next();

        // then
        assertThat(hasNext).isFalse();
    }

    @Test
    void shouldNotSeeNegativeNode() {
        // given
        node();
        store();
        BlockNodeCursor cursor = cursorFactory.allocateNodeCursor(NULL_CONTEXT, storeCursors, INSTANCE);

        // when
        cursor.single(-2);

        // then
        assertThat(cursor.next()).isFalse();
    }

    @Test
    void shouldDetectAndResetCursorOnRequestingNegativeId() {
        // given
        var node = node();
        store();
        try (var nodeCursor = cursorFactory.allocateNodeCursor(NULL_CONTEXT, storeCursors, INSTANCE)) {
            nodeCursor.single(node.id());
            assertThat(nodeCursor.next()).isTrue();

            // when
            nodeCursor.single(-99);

            // then
            assertThat(nodeCursor.next()).isFalse();
            assertThat(nodeCursor.entityReference()).isEqualTo(NULL);
        }
    }

    @Test
    void shouldBeAbleToReadPropertiesFromNodesInterleavedSharingStoreCursors() {
        // Given
        Node n1 = node().labels(new int[] {1}).properties(IntObjectMaps.immutable.of(1, stringValue("foo")));
        Node n2 = node().labels(new int[] {2}).properties(IntObjectMaps.immutable.of(2, stringValue("bar")));
        store();

        BlockNodeCursor c1 = cursorFactory.allocateNodeCursor(NULL_CONTEXT, storeCursors, INSTANCE);
        BlockNodeCursor c2 = cursorFactory.allocateNodeCursor(NULL_CONTEXT, storeCursors, INSTANCE);
        var propertyCursor = cursorFactory.allocatePropertyCursor(NULL_CONTEXT, storeCursors, INSTANCE);

        // Then
        c1.single(n1.id());
        assertThat(c1.next()).isTrue();

        c2.single(n2.id());
        assertThat(c2.next()).isTrue();

        // When (Reading n1 after we read n2 into c2)
        propertyCursor.initNodeProperties(c1, ALL_PROPERTIES);
        // Then
        assertThat(c1.labels()).containsExactly(1);
        assertThat(propertyCursor.next()).isTrue();
        assertThat(propertyCursor.propertyKey()).isEqualTo(1);
        assertThat(propertyCursor.propertyValue()).isEqualTo(stringValue("foo"));
        assertThat(propertyCursor.next()).isFalse();

        // When
        propertyCursor.initNodeProperties(c2, ALL_PROPERTIES);
        // Then
        assertThat(c2.labels()).containsExactly(2);
        assertThat(propertyCursor.next()).isTrue();
        assertThat(propertyCursor.propertyKey()).isEqualTo(2);
        assertThat(propertyCursor.propertyValue()).isEqualTo(stringValue("bar"));
        assertThat(propertyCursor.next()).isFalse();
    }

    @Test
    void shouldSeeEmptyLabelSet() {
        // given
        var n = node();
        store();
        BlockNodeCursor cursor = n.placeNodeCursorAt();

        // then
        assertThat(cursor.labels()).isEmpty();
    }

    @Test
    void shouldSeeSingleLabel() {
        // given
        var n = node();
        n.labels(new int[] {4});
        store();
        BlockNodeCursor cursor = n.placeNodeCursorAt();

        // then
        assertThat(cursor.labels()).isEqualTo(new int[] {4});
    }

    @Test
    void shouldSeeMultipleLabels() {
        // given
        int[] labelIds = {2, 4, 100, 145, 678};
        var n = node();
        n.labels(labelIds);
        store();
        BlockNodeCursor cursor = n.placeNodeCursorAt();

        // then
        assertThat(cursor.labels()).isEqualTo(labelIds);
    }

    @Test
    void shouldSeeMultipleUnsortedLabelsAsSorted() {
        // given
        int[] unsortedLabelIds = {45, 5, 3, 999, 389};
        var n = node();
        n.labels(unsortedLabelIds);
        store();
        BlockNodeCursor cursor = n.placeNodeCursorAt();

        // then
        Arrays.sort(unsortedLabelIds);
        assertThat(cursor.labels()).isEqualTo(unsortedLabelIds);
    }

    @Test
    void shouldHandleHasLabel() {
        // given
        int[] labelIds = {2, 4, 100};
        var nodeWithLabels = node();
        nodeWithLabels.labels(labelIds);
        var nodeWithoutLabels = node();
        store();

        // then
        BlockNodeCursor cursor = nodeWithLabels.placeNodeCursorAt();
        assertThat(cursor.hasLabel()).isTrue();
        assertThat(cursor.hasLabel(2)).isTrue();
        assertThat(cursor.hasLabel(4)).isTrue();
        assertThat(cursor.hasLabel(100)).isTrue();
        assertThat(cursor.hasLabel(1337)).isFalse();

        cursor = nodeWithoutLabels.placeNodeCursorAt();
        assertThat(cursor.hasLabel()).isFalse();
        assertThat(cursor.hasLabel(2)).isFalse();
        assertThat(cursor.hasLabel(4)).isFalse();
        assertThat(cursor.hasLabel(100)).isFalse();
        assertThat(cursor.hasLabel(1337)).isFalse();
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void shouldOnlyReadX1OnceWhenReadingLabelsInCompactFormat(boolean compact) {
        var node = node();
        node.labels(compact ? new int[] {2, 4, 100} : new int[] {2, 4, 100, 542, 2033, 15432});
        store();

        // when
        PageCursor x1Cursor = spy(storeCursors.readCursor(BlockCursorTypes.X1_CURSOR));
        StoreCursors cursors = mock(StoreCursors.class);
        doReturn(x1Cursor).when(cursors).readCursor(BlockCursorTypes.X1_CURSOR, true);
        try (var cursor = cursorFactory.allocateNodeCursor(NULL_CONTEXT, cursors, INSTANCE)) {
            cursor.single(node.id());
            cursor.next();
            cursor.labels();
        }
        verify(x1Cursor, times(compact ? 1 : 2)).mark(); // This is the best we can do to assert number of reads
    }

    @Test
    void shouldSeeAllNodesInNodeScan() {
        // given
        var createdNodeIds = LongSets.mutable.empty();
        for (var i = 0; i < 20; i++) {
            createdNodeIds.add(node().id());
        }
        store();

        // when
        var cursor = cursorFactory.allocateNodeCursor(NULL_CONTEXT, storeCursors, INSTANCE);
        cursor.scan();
        var scannedNodeIds = LongSets.mutable.empty();
        while (cursor.next()) {
            scannedNodeIds.add(cursor.entityReference());
        }

        // then
        assertThat(scannedNodeIds).isEqualTo(createdNodeIds);
        assertThat(cursor.entityReference()).isEqualTo(NULL);
    }

    @Test
    void shouldReadPropertiesFromNodesOfAllNodesScan() {
        // given
        var expectedProperties = LongObjectMaps.mutable.empty();
        for (int i = 0; i < 20; i++) {
            MutableIntObjectMap<Value> properties = IntObjectMaps.mutable.empty();
            properties.put(0, intValue(i));
            properties.put(1, stringValue("name_" + i));
            var node = node().properties(properties).id();
            expectedProperties.put(node, properties);
        }
        store();

        // when
        var cursor = cursorFactory.allocateNodeCursor(NULL_CONTEXT, storeCursors, INSTANCE);
        var propertyCursor = cursorFactory.allocatePropertyCursor(NULL_CONTEXT, storeCursors, INSTANCE);
        cursor.scan();
        while (cursor.next()) {
            cursor.properties(propertyCursor, ALL_PROPERTIES);
            var readProperties = readProperties(propertyCursor);

            // then
            assertThat(readProperties).isEqualTo(expectedProperties.get(cursor.entityReference()));
        }
    }

    @Test
    void shouldReadRelationshipsFromNodesOfAllNodesScan() {
        // given
        Node previousNode = null;
        for (int i = 0; i < 20; i++) {
            Node node = node();
            if (previousNode != null) {
                node.relationship(0, previousNode);
            }
            previousNode = node;
        }
        store();

        // when
        var cursor = cursorFactory.allocateNodeCursor(NULL_CONTEXT, storeCursors, INSTANCE);
        var relationshipCursor =
                cursorFactory.allocateRelationshipTraversalCursor(NULL_CONTEXT, storeCursors, INSTANCE);
        cursor.scan();
        long previousNodeReference = -1;
        while (cursor.next()) {
            if (previousNodeReference != -1) {
                cursor.relationships(relationshipCursor, selection(Direction.OUTGOING));

                // then
                assertThat(relationshipCursor.next()).isTrue();
                assertThat(relationshipCursor.neighbourNodeReference()).isEqualTo(previousNodeReference);
            }
            previousNodeReference = cursor.entityReference();
        }
    }

    @Test
    void shouldSeeAllNodesInBatchNodeScan() {
        // given
        var createdNodeIdsBatch0 = LongSets.mutable.empty();
        var createdNodeIdsBatch1 = LongSets.mutable.empty();
        var createdNodeIdsBatch2 = LongSets.mutable.empty();
        for (var i = 0; i < 7; i++) {
            createdNodeIdsBatch0.add(node().id());
        }
        for (var i = 7; i < 14; i++) {
            createdNodeIdsBatch1.add(node().id());
        }
        for (var i = 14; i < 20; i++) {
            createdNodeIdsBatch2.add(node().id());
        }
        store();

        // when
        var cursor = cursorFactory.allocateNodeCursor(NULL_CONTEXT, storeCursors, INSTANCE);
        var scan = new BlockNodeCursor.BatchScanState();
        var scannedNodeIdBatches = new ArrayList<MutableLongSet>();
        while (scan.scanBatch(7, cursor)) {
            var scannedNodeIds = LongSets.mutable.empty();
            scannedNodeIdBatches.add(scannedNodeIds);
            while (cursor.next()) {
                scannedNodeIds.add(cursor.entityReference());
            }
        }

        // then
        assertThat(scannedNodeIdBatches).hasSize(3);
        assertThat(scannedNodeIdBatches.get(0)).isEqualTo(createdNodeIdsBatch0);
        assertThat(scannedNodeIdBatches.get(1)).isEqualTo(createdNodeIdsBatch1);
        assertThat(scannedNodeIdBatches.get(2)).isEqualTo(createdNodeIdsBatch2);
    }

    @Test
    void shouldExhaustNodesWithBatches() {
        final var ids =
                LongSets.mutable.ofAll(LongStream.generate(() -> node().id()).limit(random.nextInt(23, 42)));
        store();

        try (var nodes = cursorFactory.allocateNodeCursor(NULL_CONTEXT, storeCursors, INSTANCE)) {
            final var scan = new BlockNodeCursor.BatchScanState();
            final var found = LongSets.mutable.withInitialCapacity(ids.size());

            // scan a quarter of the nodes
            assertThat(nodes.scanBatch(scan, ceilDiv(ids.size(), 4))).isTrue();
            while (nodes.next()) {
                assertThat(found.add(nodes.entityReference())).isTrue();
            }
            assertThat(ids.containsAll(found)).isTrue();

            // scan the rest of the nodes
            assertThat(nodes.scanBatch(scan, Long.MAX_VALUE)).isTrue();
            while (nodes.next()) {
                assertThat(found.add(nodes.entityReference())).isTrue();
            }
            assertThat(found).isEqualTo(ids);

            // attempt to scan anything more a few times
            for (int i = 0, n = random.nextInt(2, 10); i < n; i++) {
                assertThat(nodes.scanBatch(scan, Long.MAX_VALUE)).isFalse();
            }
        }
    }

    @Test
    void shouldNotScanOutOfRange() {
        // given
        long id = node().id();
        store();
        BlockNodeCursor cursor = cursorFactory.allocateNodeCursor(NULL_CONTEXT, storeCursors, INSTANCE);

        // then
        assertThat(cursor.scanRange(id + 1, id + 2)).isFalse(); // start out of bounds
        assertThat(cursor.scanRange(id, id - 1)).isTrue(); // start > stop
        assertThat(cursor.next()).isFalse();
        assertThat(cursor.scanRange(0, 0 /*stop*/)).isTrue(); // empty range (since stop is exclusive)
        assertThat(cursor.next()).isFalse();
    }

    @Test
    void shouldHandleSwitchFromScanBatchSizeOneToSingleAndBack() {
        // Store two nodes
        node();
        node();
        store();
        BlockNodeCursor cursor = cursorFactory.allocateNodeCursor(NULL_CONTEXT, storeCursors, INSTANCE);
        AllNodeScan scan = new BlockNodeCursor.BatchScanState();

        // Read one in batch
        cursor.scanBatch(scan, 1);
        assertThat(cursor.next()).isTrue();

        // Then in single mode
        long id = cursor.entityReference();
        cursor.single(id);
        assertThat(cursor.next()).isTrue();

        // Then read the next node in batch
        cursor.scanBatch(scan, 1);
        assertThat(cursor.next()).isTrue();

        // And no more nodes
        cursor.scanBatch(scan, 1);
        assertThat(cursor.next()).isFalse();
    }

    @Test
    void shouldReturnCorrectRelationshipTypesWhenSwitchFromScanBatchSizeOneToSingleAndBack() {
        // Store two nodes
        var node1 = node();
        var node2 = node();
        var node3 = node();
        int relationshipType = 1;
        node1.relationship(relationshipType, node2);
        store();
        BlockNodeCursor cursor = cursorFactory.allocateNodeCursor(NULL_CONTEXT, storeCursors, INSTANCE);
        AllNodeScan scan = new BlockNodeCursor.BatchScanState();

        // Read one in batch
        cursor.scanBatch(scan, 1);
        assertThat(cursor.next()).isTrue();
        assertThat(cursor.entityReference()).isEqualTo(node1.id());
        assertThat(cursor.relationshipTypes()).isEqualTo(new int[] {relationshipType});

        // Then in single mode read another node with other relationship types (none in this case)
        cursor.single(node3.id());
        assertThat(cursor.next()).isTrue();
        assertThat(cursor.relationshipTypes()).isEqualTo(new int[] {});

        // Then read the next node in batch
        cursor.scanBatch(scan, 2);
        assertThat(cursor.next()).isTrue();
        assertThat(cursor.entityReference()).isEqualTo(node2.id());
        assertThat(cursor.relationshipTypes()).isEqualTo(new int[] {relationshipType});
        assertThat(cursor.next()).isTrue();
        assertThat(cursor.entityReference()).isEqualTo(node3.id());
        assertThat(cursor.relationshipTypes()).isEqualTo(new int[] {});

        // And no more nodes
        cursor.scanBatch(scan, 1);
        assertThat(cursor.next()).isFalse();
    }

    @Test
    void shouldHandleSwitchFromScanBatchToSingleAndBack() {
        // Store 8 nodes
        final long NODES = 8;
        for (int i = 0; i < NODES; i++) {
            node();
        }
        store();
        BlockNodeCursor cursor = cursorFactory.allocateNodeCursor(NULL_CONTEXT, storeCursors, INSTANCE);
        AllNodeScan scan = new BlockNodeCursor.BatchScanState();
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
        // Store 8 nodes
        final long NODES = 8;
        for (int i = 0; i < NODES; i++) {
            node();
        }
        store();
        BlockNodeCursor cursor = cursorFactory.allocateNodeCursor(NULL_CONTEXT, storeCursors, INSTANCE);
        AllNodeScan scan = new BlockNodeCursor.BatchScanState();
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

    // **** PROPERTIES ****

    @ParameterizedTest
    @EnumSource(EntityAndPropertyConnector.class)
    void shouldSeeEmptyPropertySet(EntityAndPropertyConnector connector) {
        // given
        var n = node();
        store();
        BlockNodeCursor cursor = n.placeNodeCursorAt();
        assertThat(cursor.hasProperties()).isFalse();

        // when
        StoragePropertyCursor propertyCursor =
                cursorFactory.allocatePropertyCursor(NULL_CONTEXT, storeCursors, INSTANCE);
        connector.connect(cursor, propertyCursor, PropertySelection.ALL_PROPERTIES);

        // then
        assertThat(propertyCursor.next()).isFalse();
    }

    @Test
    void shouldNotFindPropertiesFromReuseOnKeyThatDoesNotExist() {
        // given
        var n1 = node();
        var n2 = node();
        MutableIntObjectMap<Value> p1 = IntObjectMaps.mutable.empty();
        p1.put(1, intValue(1));
        p1.put(2, intValue(2));
        n1.properties(p1);
        n2.properties(IntObjectMaps.immutable.of(1, intValue(3)));
        store();

        // when
        BlockNodeCursor cursor = n1.placeNodeCursorAt();
        StoragePropertyCursor propertyCursor =
                cursorFactory.allocatePropertyCursor(NULL_CONTEXT, storeCursors, INSTANCE);
        cursor.properties(propertyCursor, PropertySelection.selection(1, 2));

        // then
        assertThat(propertyCursor.next()).isTrue();
        assertThat(propertyCursor.next()).isTrue();
        assertThat(propertyCursor.next()).isFalse();

        // when
        cursor = n2.placeNodeCursorAt();
        cursor.properties(propertyCursor, PropertySelection.selection(1, 3));

        // then
        assertThat(propertyCursor.next()).isTrue();
        assertThat(propertyCursor.next()).isFalse();
    }

    @Test
    void shouldFindCorrectPropertiesOnNegativeKeys() {
        // given
        var node = node();
        int k1 = 1;
        int k2 = 2;
        Value v1 = intValue(1);
        Value v2 = intValue(2);
        MutableIntObjectMap<Value> properties = IntObjectMaps.mutable.empty();
        properties.put(k1, v1);
        properties.put(k2, v2);
        node.properties(properties);
        store();

        // when
        BlockNodeCursor cursor = node.placeNodeCursorAt();
        StoragePropertyCursor propertyCursor =
                cursorFactory.allocatePropertyCursor(NULL_CONTEXT, storeCursors, INSTANCE);
        cursor.properties(propertyCursor, PropertySelection.selection(-1, k1, -1, k2));

        // then
        assertThat(propertyCursor.next()).isTrue();
        assertThat(propertyCursor.propertyKey()).isEqualTo(k1);
        assertThat(propertyCursor.propertyValue()).isEqualTo(v1);
        assertThat(propertyCursor.next()).isTrue();
        assertThat(propertyCursor.propertyKey()).isEqualTo(k2);
        assertThat(propertyCursor.propertyValue()).isEqualTo(v2);
        assertThat(propertyCursor.next()).isFalse();
    }

    @Test
    void shouldFindCorrectPropertyKeys() {
        // given
        var node = node();
        var otherNode = node();
        int k1 = 1;
        int k2 = 2;
        int k3 = 3;
        Value v1 = intValue(1);
        Value v2 = intValue(2);
        Value v3 = intValue(3);
        MutableIntObjectMap<Value> properties = IntObjectMaps.mutable.empty();
        properties.put(k1, v1);
        properties.put(k3, v3);
        MutableIntObjectMap<Value> otherProperties = IntObjectMaps.mutable.empty();
        otherProperties.put(k2, v2);
        node.properties(properties);
        otherNode.properties(otherProperties);
        store();

        // when
        BlockNodeCursor cursor = node.placeNodeCursorAt();
        StoragePropertyCursor propertyCursor =
                cursorFactory.allocatePropertyCursor(NULL_CONTEXT, storeCursors, INSTANCE);
        cursor.properties(propertyCursor, PropertySelection.selection(k1, k2, k3)); // Note: node does not contain k2

        // then
        assertThat(propertyCursor.next()).isTrue();
        assertThat(propertyCursor.propertyKey()).isEqualTo(k1);
        assertThat(propertyCursor.propertyValue()).isEqualTo(v1);
        assertThat(propertyCursor.next()).isTrue();
        assertThat(propertyCursor.propertyKey()).isEqualTo(k3);
        assertThat(propertyCursor.propertyValue()).isEqualTo(v3);
        assertThat(propertyCursor.next()).isFalse();
    }

    @Test
    void doesNotCrashOnFetchingValuesFromUninitializedPropertyCursor() {
        // Given
        StoragePropertyCursor propertyCursor =
                cursorFactory.allocatePropertyCursor(NULL_CONTEXT, storeCursors, INSTANCE);
        // then
        assertThat(propertyCursor.propertyKey()).isEqualTo(TokenConstants.NO_TOKEN);
        assertThat(propertyCursor.propertyValue()).isEqualTo(NO_VALUE);
    }

    @ParameterizedTest
    @EnumSource(EntityAndPropertyConnector.class)
    void shouldSeeSingleProperty(EntityAndPropertyConnector connector) {
        // given
        int propertyKeyId = 67;
        Value value = intValue(999123);
        var n = node();
        n.property(propertyKeyId, value);
        store();
        BlockNodeCursor cursor = n.placeNodeCursorAt();
        assertThat(cursor.hasProperties()).isTrue();
        StoragePropertyCursor propertyCursor =
                cursorFactory.allocatePropertyCursor(NULL_CONTEXT, storeCursors, INSTANCE);
        connector.connect(cursor, propertyCursor, PropertySelection.ALL_PROPERTIES);

        // when/then
        assertThat(propertyCursor.next()).isTrue();
        assertThat(propertyCursor.propertyKey()).isEqualTo(propertyKeyId);
        assertThat(propertyCursor.propertyValue()).isEqualTo(value);
        assertThat(propertyCursor.next()).isFalse();
    }

    @ParameterizedTest
    @EnumSource(EntityAndPropertyConnector.class)
    void shouldSeeMultipleProperties(EntityAndPropertyConnector connector) {
        // given
        MutableIntObjectMap<Value> properties = IntObjectMaps.mutable.empty();
        properties.put(23, intValue(-200));
        properties.put(678, longValue(98765L));
        properties.put(3, stringValue("abc"));
        var n = node();
        n.properties(properties);
        store();
        BlockNodeCursor cursor = n.placeNodeCursorAt();
        assertThat(cursor.hasProperties()).isTrue();
        StoragePropertyCursor propertyCursor =
                cursorFactory.allocatePropertyCursor(NULL_CONTEXT, storeCursors, INSTANCE);
        connector.connect(cursor, propertyCursor, PropertySelection.ALL_PROPERTIES);

        // when
        MutableIntObjectMap<Value> readProperties = readProperties(propertyCursor);

        // then
        assertThat(readProperties).isEqualTo(properties);
    }

    @ParameterizedTest
    @EnumSource(EntityAndPropertyConnector.class)
    void shouldSeeMultiplePropertiesWithLargePropertyKeyTokenIds(EntityAndPropertyConnector connector) {
        // given
        MutableIntObjectMap<Value> properties = IntObjectMaps.mutable.empty();
        properties.put(28991, intValue(-200));
        properties.put(8939201, longValue(98765L));
        properties.put(3892, stringValue("abc"));
        var n = node();
        n.properties(properties);
        store();
        BlockNodeCursor cursor = n.placeNodeCursorAt();
        assertThat(cursor.hasProperties()).isTrue();
        StoragePropertyCursor propertyCursor =
                cursorFactory.allocatePropertyCursor(NULL_CONTEXT, storeCursors, INSTANCE);
        connector.connect(cursor, propertyCursor, PropertySelection.ALL_PROPERTIES);

        // when
        MutableIntObjectMap<Value> readProperties = readProperties(propertyCursor);

        // then
        assertThat(readProperties).isEqualTo(properties);
    }

    @ParameterizedTest
    @EnumSource(EntityAndPropertyConnector.class)
    void shouldSeeMultipleSelectedProperties(EntityAndPropertyConnector connector) {
        // given
        MutableIntObjectMap<Value> properties = IntObjectMaps.mutable.empty();
        properties.put(23, intValue(-200));
        properties.put(678, longValue(98765L));
        properties.put(3, stringValue("abc"));
        var n = node();
        n.properties(properties);
        store();
        BlockNodeCursor cursor = n.placeNodeCursorAt();
        assertThat(cursor.hasProperties()).isTrue();
        StoragePropertyCursor propertyCursor =
                cursorFactory.allocatePropertyCursor(NULL_CONTEXT, storeCursors, INSTANCE);
        PropertySelection selection = PropertySelection.selection(23, 3);
        connector.connect(cursor, propertyCursor, selection);

        // when
        MutableIntObjectMap<Value> readProperties = readProperties(propertyCursor);

        // then
        assertThat(readProperties).isEqualTo(select(properties, selection));
    }

    @ParameterizedTest
    @MethodSource("shortStringLengths")
    void shouldStoreStringPropertyValuesOfAllInlinedSizes(int stringLength) {
        // given
        MutableIntObjectMap<Value> properties = IntObjectMaps.mutable.empty();
        properties.put(0, random.nextAlphaNumericTextValue(stringLength, stringLength));
        var n = node();
        n.properties(properties);
        store();
        BlockNodeCursor cursor = n.placeNodeCursorAt();

        // when
        StoragePropertyCursor propertyCursor =
                cursorFactory.allocatePropertyCursor(NULL_CONTEXT, storeCursors, INSTANCE);
        cursor.properties(propertyCursor, ALL_PROPERTIES);
        MutableIntObjectMap<Value> readProperties = readProperties(propertyCursor);

        // then
        assertThat(readProperties).isEqualTo(properties);
    }

    @ParameterizedTest
    @EnumSource(EntityAndPropertyConnector.class)
    void shouldSeeMultiplePropertyKeysWithoutReadingValues(EntityAndPropertyConnector connector) {
        // given
        MutableIntObjectMap<Value> properties = IntObjectMaps.mutable.empty();
        properties.put(23, intValue(12345));
        properties.put(678, longValue(98765L));
        properties.put(3, stringValue("abc"));
        var n = node();
        n.properties(properties);
        store();
        BlockNodeCursor cursor = n.placeNodeCursorAt();
        assertThat(cursor.hasProperties()).isTrue();
        StoragePropertyCursor propertyCursor =
                cursorFactory.allocatePropertyCursor(NULL_CONTEXT, storeCursors, INSTANCE);
        connector.connect(cursor, propertyCursor, PropertySelection.ALL_PROPERTIES);

        // when
        MutableIntSet readPropertyKeys = IntSets.mutable.empty();
        int lastPropertyKey = -1;
        Value lastPropertyValue = null;
        for (int i = 0; propertyCursor.next(); i++) {
            readPropertyKeys.add(propertyCursor.propertyKey());
            if (i == properties.size() - 1) {
                lastPropertyKey = propertyCursor.propertyKey();
                lastPropertyValue = propertyCursor.propertyValue();
            }
        }

        // then
        assertThat(readPropertyKeys).isEqualTo(properties.keySet());
        assertThat(lastPropertyValue).isEqualTo(properties.get(lastPropertyKey));
    }

    @Test
    void shouldSetAndReadRandomProperties() {
        // given
        Node node = node();
        MutableIntObjectMap<Value> properties = IntObjectMaps.mutable.empty();
        for (int i = 0; i < 10; i++) {
            properties.put(i, random.nextValue());
        }
        node.properties(properties);
        store();

        // when
        BlockNodeCursor nodeCursor = cursorFactory.allocateNodeCursor(NULL_CONTEXT, storeCursors, INSTANCE);
        BlockPropertyCursor propertyCursor = cursorFactory.allocatePropertyCursor(NULL_CONTEXT, storeCursors, INSTANCE);
        MutableIntObjectMap<Value> readProperties =
                readProperties(node.id(), nodeCursor, propertyCursor, ALL_PROPERTIES);

        // then
        assertThat(readProperties).isEqualTo(properties);
    }

    @Test
    void shouldInlineLongNumericalString() {
        // given
        Node node = node();
        char[] chars = new char[58];
        Arrays.fill(chars, '1');
        node.property(0, Values.stringValue(String.valueOf(chars)));

        // when
        store();

        // then
        assertThat(stores.bigPropertyValueStore.getHighId()).isZero();
    }

    // **** RELATIONSHIPS ****

    @Test
    void shouldSeeEmptyRelationshipSet() {
        // given
        var n = node();
        store();
        BlockNodeCursor cursor = n.placeNodeCursorAt();

        // when
        try (BlockRelationshipTraversalCursor relationshipCursor =
                cursorFactory.allocateRelationshipTraversalCursor(NULL_CONTEXT, storeCursors, INSTANCE)) {
            relationshipCursor.init(cursor.entityReference(), cursor.relationshipsReference(), ALL_RELATIONSHIPS);

            // then
            assertThat(relationshipCursor.next()).isFalse();
        }
    }

    @Test
    void shouldSeeSingleRelationship() {
        // given
        int type = 99;
        Node otherNode = node();
        Node node = node();
        node.relationship(type, otherNode);
        store();
        BlockNodeCursor cursor = node.placeNodeCursorAt();
        var otherNodeId = otherNode.id();

        // when
        try (BlockRelationshipTraversalCursor relationshipCursor =
                cursorFactory.allocateRelationshipTraversalCursor(NULL_CONTEXT, storeCursors, INSTANCE)) {
            relationshipCursor.init(cursor.entityReference(), cursor.relationshipsReference(), ALL_RELATIONSHIPS);

            // then
            assertThat(relationshipCursor.next()).isTrue();
            assertThat(relationshipCursor.type()).isEqualTo(type);
            assertThat(relationshipCursor.sourceNodeReference()).isEqualTo(cursor.entityReference());
            assertThat(relationshipCursor.targetNodeReference()).isEqualTo(otherNodeId);
            assertThat(relationshipCursor.next()).isFalse();
        }
    }

    @Test
    void shouldSeeMultipleRelationshipOfSingleType() {
        // given
        int type = 44;
        Node node1 = node();
        Node node2 = node();
        Node node3 = node();
        node1.relationship(type, node2);
        node3.relationship(type, node1);
        store();
        BlockNodeCursor cursor = node1.placeNodeCursorAt();

        // when
        MutableLongSet otherNodes;
        try (BlockRelationshipTraversalCursor relationshipCursor =
                cursorFactory.allocateRelationshipTraversalCursor(NULL_CONTEXT, storeCursors, INSTANCE)) {
            relationshipCursor.init(cursor.entityReference(), cursor.relationshipsReference(), ALL_RELATIONSHIPS);

            // then
            otherNodes = LongSets.mutable.empty();
            while (relationshipCursor.next()) {
                assertThat(relationshipCursor.type()).isEqualTo(type);
                assertThat(relationshipCursor.originNodeReference()).isEqualTo(cursor.entityReference());
                otherNodes.add(relationshipCursor.neighbourNodeReference());
            }
        }
        assertThat(otherNodes).isEqualTo(LongSets.mutable.of(node2.id(), node3.id()));
    }

    @Test
    void shouldSeeSingleRelationshipOfMultipleTypes() {
        // given
        int type1 = 11;
        int type2 = 22;
        Node node1 = node();
        Node node2 = node();
        Node node3 = node();
        node1.relationship(type1, node2);
        node1.relationship(type2, node3);
        store();
        BlockNodeCursor cursor = node1.placeNodeCursorAt();

        // when
        try (BlockRelationshipTraversalCursor relationshipCursor =
                cursorFactory.allocateRelationshipTraversalCursor(NULL_CONTEXT, storeCursors, INSTANCE)) {
            relationshipCursor.init(cursor.entityReference(), cursor.relationshipsReference(), ALL_RELATIONSHIPS);

            // then
            assertThat(relationshipCursor.next()).isTrue();
            assertThat(relationshipCursor.type()).isEqualTo(type1);
            assertThat(relationshipCursor.neighbourNodeReference()).isEqualTo(node2.id());

            assertThat(relationshipCursor.next()).isTrue();
            assertThat(relationshipCursor.type()).isEqualTo(type2);
            assertThat(relationshipCursor.neighbourNodeReference()).isEqualTo(node3.id());

            assertThat(relationshipCursor.next()).isFalse();
        }
    }

    @Test
    void shouldSeeMultipleRelationshipOfMultipleTypes() {
        // given
        int type1 = 11;
        int type2 = 22;
        Node node1 = node();
        Node node2 = node();
        Node node3 = node();
        Node node4 = node();
        Node node5 = node();
        node1.relationship(type1, node2);
        node3.relationship(type1, node1);
        node1.relationship(type2, node4);
        node5.relationship(type2, node1);
        store();
        BlockNodeCursor cursor = node1.placeNodeCursorAt();

        // when
        MutableIntObjectMap<MutableLongSet> otherNodes;
        try (BlockRelationshipTraversalCursor relationshipCursor =
                cursorFactory.allocateRelationshipTraversalCursor(NULL_CONTEXT, storeCursors, INSTANCE)) {
            relationshipCursor.init(cursor.entityReference(), cursor.relationshipsReference(), ALL_RELATIONSHIPS);

            // then
            otherNodes = IntObjectMaps.mutable.empty();
            while (relationshipCursor.next()) {
                otherNodes
                        .getIfAbsentPut(relationshipCursor.type(), LongSets.mutable::empty)
                        .add(relationshipCursor.neighbourNodeReference());
            }
        }
        MutableIntObjectMap<MutableLongSet> expectedOtherNodes = IntObjectMaps.mutable.empty();
        expectedOtherNodes.put(type1, LongSets.mutable.of(node2.id(), node3.id()));
        expectedOtherNodes.put(type2, LongSets.mutable.of(node4.id(), node5.id()));
        assertThat(otherNodes).isEqualTo(expectedOtherNodes);
    }

    @ParameterizedTest
    @MethodSource("allPropertyConnector")
    void shouldSeeSingleRelationshipWithSingleProperty(EntityAndPropertyConnector propertyConnector) {
        // given
        int type = 99;
        MutableIntObjectMap<Value> properties = IntObjectMaps.mutable.empty();
        properties.put(987, intValue(12345));
        Node otherNode = node();
        Node node = node();
        node.relationship(type, otherNode, properties);
        store();
        BlockNodeCursor cursor = node.placeNodeCursorAt();

        // when
        try (BlockRelationshipTraversalCursor relationshipCursor =
                cursorFactory.allocateRelationshipTraversalCursor(NULL_CONTEXT, storeCursors, INSTANCE)) {
            relationshipCursor.init(cursor.entityReference(), cursor.relationshipsReference(), ALL_RELATIONSHIPS);
            assertThat(relationshipCursor.next()).isTrue();

            // then
            StoragePropertyCursor propertyCursor =
                    cursorFactory.allocatePropertyCursor(NULL_CONTEXT, storeCursors, INSTANCE);
            propertyConnector.connect(relationshipCursor, propertyCursor, PropertySelection.ALL_PROPERTIES);
            assertThat(readProperties(propertyCursor)).isEqualTo(properties);

            assertThat(relationshipCursor.next()).isFalse();
        }
    }

    @ParameterizedTest
    @MethodSource("allPropertyConnector")
    void shouldSeeSingleRelationshipWithMultipleProperties(EntityAndPropertyConnector propertyConnector) {
        // given
        int type = 99;
        MutableIntObjectMap<Value> properties = IntObjectMaps.mutable.empty();
        properties.put(111, longValue(43879348578L));
        properties.put(222, stringValue("a-to-z"));
        Node otherNode = node();
        Node node = node();
        node.relationship(type, otherNode, properties);
        store();
        BlockNodeCursor cursor = node.placeNodeCursorAt();

        // when
        try (BlockRelationshipTraversalCursor relationshipCursor =
                cursorFactory.allocateRelationshipTraversalCursor(NULL_CONTEXT, storeCursors, INSTANCE)) {
            relationshipCursor.init(cursor.entityReference(), cursor.relationshipsReference(), ALL_RELATIONSHIPS);
            assertThat(relationshipCursor.next()).isTrue();

            // then
            StoragePropertyCursor propertyCursor =
                    cursorFactory.allocatePropertyCursor(NULL_CONTEXT, storeCursors, INSTANCE);
            propertyConnector.connect(relationshipCursor, propertyCursor, PropertySelection.ALL_PROPERTIES);
            assertThat(readProperties(propertyCursor)).isEqualTo(properties);

            assertThat(relationshipCursor.next()).isFalse();
        }
    }

    @ParameterizedTest
    @MethodSource("allPropertyConnector")
    void shouldSeeMultipleRelationshipAllWithProperties(EntityAndPropertyConnector propertyConnector) {
        // given
        int type = 99;
        MutableIntObjectMap<Value> properties = IntObjectMaps.mutable.empty();
        properties.put(111, intValue(5));
        properties.put(222, stringValue("OMG"));
        Node otherNode = node();
        Node thirdNode = node();
        Node node = node();
        node.relationship(type, otherNode, properties);
        node.relationship(type, thirdNode, properties);
        store();
        BlockNodeCursor cursor = node.placeNodeCursorAt();
        int numRelationships;
        try (BlockRelationshipTraversalCursor relationshipCursor =
                cursorFactory.allocateRelationshipTraversalCursor(NULL_CONTEXT, storeCursors, INSTANCE)) {
            relationshipCursor.init(cursor.entityReference(), cursor.relationshipsReference(), ALL_RELATIONSHIPS);

            // when/then
            StoragePropertyCursor propertyCursor =
                    cursorFactory.allocatePropertyCursor(NULL_CONTEXT, storeCursors, INSTANCE);
            numRelationships = 0;
            while (relationshipCursor.next()) {
                propertyConnector.connect(relationshipCursor, propertyCursor, PropertySelection.ALL_PROPERTIES);
                assertThat(readProperties(propertyCursor)).isEqualTo(properties);
                numRelationships++;
            }
        }
        assertThat(numRelationships).isEqualTo(2);
    }

    @ParameterizedTest
    @MethodSource("allPropertyConnector")
    void shouldSeeMultipleRelationshipsSomeWithProperties(EntityAndPropertyConnector propertyConnector) {
        // given
        int type = 99;
        MutableIntObjectMap<Value> properties = IntObjectMaps.mutable.empty();
        properties.put(111, intValue(5));
        properties.put(222, stringValue("OMG"));
        Node otherNode = node();
        Node thirdNode = node();
        Node node = node();
        node.relationship(type, otherNode, properties);
        node.relationship(type, thirdNode);
        store();
        BlockNodeCursor cursor = node.placeNodeCursorAt();
        int numRelationships;
        try (BlockRelationshipTraversalCursor relationshipCursor =
                cursorFactory.allocateRelationshipTraversalCursor(NULL_CONTEXT, storeCursors, INSTANCE)) {
            relationshipCursor.init(cursor.entityReference(), cursor.relationshipsReference(), ALL_RELATIONSHIPS);

            // when/then
            StoragePropertyCursor propertyCursor =
                    cursorFactory.allocatePropertyCursor(NULL_CONTEXT, storeCursors, INSTANCE);
            numRelationships = 0;
            while (relationshipCursor.next()) {
                propertyConnector.connect(relationshipCursor, propertyCursor, PropertySelection.ALL_PROPERTIES);
                assertThat(readProperties(propertyCursor))
                        .isEqualTo(
                                relationshipCursor.neighbourNodeReference() == otherNode.id()
                                        ? properties
                                        : IntObjectMaps.mutable.empty());
                numRelationships++;
            }
        }
        assertThat(numRelationships).isEqualTo(2);
    }

    @Test
    void shouldSeeRelationshipsInDifferentDirections() {
        // given
        int type = 99;
        Node node = node();
        Node otherNode = node();
        node.relationship(type, otherNode); // OUTGOING
        otherNode.relationship(type, node); // INCOMING
        node.relationship(type, node); // LOOP
        store();
        BlockNodeCursor cursor = node.placeNodeCursorAt();
        Set<RelationshipDirection> expectedDirections;
        try (BlockRelationshipTraversalCursor relationshipCursor =
                cursorFactory.allocateRelationshipTraversalCursor(NULL_CONTEXT, storeCursors, INSTANCE)) {
            relationshipCursor.init(cursor.entityReference(), cursor.relationshipsReference(), ALL_RELATIONSHIPS);

            // when/then
            expectedDirections = new HashSet<>(asList(OUTGOING, INCOMING, LOOP));
            while (relationshipCursor.next()) {
                assertThat(expectedDirections.remove(relationshipCursor.currentDirection()))
                        .isTrue();
            }
        }
        assertThat(expectedDirections.isEmpty()).isTrue();
    }

    @Test
    void shouldFindAllRelationshipsInScan() {
        // given
        int type = 99;
        node();
        node();
        Node node = node();
        Node dude = node();
        node();
        Node otherNode = node();
        node.relationship(type, otherNode); // OUTGOING
        otherNode.relationship(type, node); // INCOMING
        otherNode.relationship(type, dude); // INCOMING
        node.relationship(type, node); // LOOP
        store();
        node.placeNodeCursorAt();

        MutableMultimap<Long, Long> createdRels = Multimaps.mutable.set.empty();
        createdRels.put(node.id(), node.id());
        createdRels.put(node.id(), otherNode.id());
        createdRels.put(otherNode.id(), node.id());
        createdRels.put(otherNode.id(), dude.id());

        MutableMultimap<Long, Long> actualRels = Multimaps.mutable.set.empty();
        try (BlockRelationshipScanCursor relationshipCursor =
                cursorFactory.allocateRelationshipScanCursor(NULL_CONTEXT, storeCursors, INSTANCE)) {
            relationshipCursor.scan();
            while (relationshipCursor.next()) {
                actualRels.put(relationshipCursor.sourceNodeReference(), relationshipCursor.targetNodeReference());
            }
        }

        assertThat(actualRels).isEqualTo(createdRels);
    }

    @Test
    void shouldExhaustRelationshipsWithBatches() {
        final var ids = LongSets.mutable.ofAll(
                LongStream.generate(() -> relationship(1).id()).limit(random.nextInt(23, 42)));
        store();

        try (var rels = cursorFactory.allocateRelationshipScanCursor(NULL_CONTEXT, storeCursors, INSTANCE)) {
            final var scan = new BlockRelationshipScanCursor.BatchScanState(3);
            final var found = LongSets.mutable.withInitialCapacity(ids.size());

            // scan some relationships
            assertThat(rels.scanBatch(scan, ceilDiv(ids.size(), 4))).isTrue();
            while (rels.next()) {
                assertThat(found.add(rels.entityReference())).isTrue();
            }
            assertThat(ids.containsAll(found)).isTrue();

            // scan the rest of the relationships
            assertThat(rels.scanBatch(scan, Long.MAX_VALUE)).isTrue();
            while (rels.next()) {
                assertThat(found.add(rels.entityReference())).isTrue();
            }
            assertThat(found).isEqualTo(ids);

            // attempt to scan anything more a few times
            for (int i = 0, n = random.nextInt(2, 10); i < n; i++) {
                assertThat(rels.scanBatch(scan, Long.MAX_VALUE)).isFalse();
            }
        }
    }

    @Test
    void shouldFindAllRelationshipsInScanWithManyNodesAndRelationships() {
        // Given
        List<Node> nodes = new ArrayList<>();
        Map<Node, MutableInt> degrees = new HashMap<>();
        for (int i = 0; i < 10000; i++) {
            Node node = node();
            nodes.add(node);
            degrees.put(node, new MutableInt());
        }

        int[] relTypes = new int[3];
        int[] numRelsCases = new int[] {0, 10, 100};
        for (Node node : nodes) {
            int numRels = numRelsCases[random.nextInt(numRelsCases.length)];
            for (int i = 0; i < numRels; i++) {
                int type = random.nextInt(relTypes.length);
                Node otherNode;
                do {
                    otherNode = nodes.get(random.nextInt(nodes.size()));
                } while (degrees.get(otherNode).intValue() > 150);
                degrees.get(node).increment();
                if (node != otherNode) {
                    degrees.get(otherNode).increment();
                }
                node.relationship(type, otherNode);
                relTypes[type]++;
            }
        }
        store();

        // when
        int[] foundRelTypes = new int[3];

        try (BlockRelationshipScanCursor relationshipCursor =
                cursorFactory.allocateRelationshipScanCursor(NULL_CONTEXT, storeCursors, INSTANCE)) {
            relationshipCursor.scan();
            while (relationshipCursor.next()) {
                foundRelTypes[relationshipCursor.type()]++;
            }
        }

        // then
        assertThat(foundRelTypes).isEqualTo(relTypes);
    }

    @Test
    void shouldFindAllRelationshipTypesWhenSplitDegrees() {
        Node node = node();
        int[] types = intArray(0, 2000);
        for (int type : types) {
            node.relationship(type, node);
        }
        store();
        var cursor = node.placeNodeCursorAt();
        assertThat(cursor.relationshipTypes()).isEqualTo(types);
    }

    @Test
    void shouldFindNoRelationshipsInScan() {
        // given
        for (int i = 0; i < 20; i++) {
            node();
        }
        store();

        try (BlockRelationshipScanCursor relationshipCursor =
                cursorFactory.allocateRelationshipScanCursor(NULL_CONTEXT, storeCursors, INSTANCE)) {
            relationshipCursor.scan();
            assertThat(relationshipCursor.next()).isFalse();
        }
    }

    @Test
    void shouldFindAllRelationshipsOfTypeInScan() {
        // given
        int type1 = 3;
        int type2 = 4;
        int type3 = 4;
        Node node = node();
        Node otherNode = node();
        node.relationship(type1, otherNode); // OUTGOING
        otherNode.relationship(type2, node); // INCOMING
        node.relationship(type2, node); // LOOP
        node.relationship(type3, node); // LOOP
        store();
        node.placeNodeCursorAt();

        MutableMultimap<Long, Long> createdRels = Multimaps.mutable.set.empty();
        createdRels.put(node.id(), node.id());
        createdRels.put(otherNode.id(), node.id());

        MutableMultimap<Long, Long> actualRels = Multimaps.mutable.set.empty();
        try (BlockRelationshipScanCursor relationshipCursor =
                cursorFactory.allocateRelationshipScanCursor(NULL_CONTEXT, storeCursors, INSTANCE)) {
            relationshipCursor.scan(type2, true);
            while (relationshipCursor.next()) {
                actualRels.put(relationshipCursor.sourceNodeReference(), relationshipCursor.targetNodeReference());
            }
        }

        assertThat(actualRels).isEqualTo(createdRels);
    }

    @Test
    void shouldFindSingleRelationship() {
        createSomeNodesAndRelationships();
        Node node = node();
        Node otherNode = node();
        int type1 = 1;
        int type2 = 2;
        for (int i = 0; i < 3; i++) {
            otherNode.relationship(type1, node);
            node.relationship(type1, otherNode);
        }
        long relId = node.relationshipAndReturn(type2, otherNode).id();
        store();

        try (BlockRelationshipScanCursor relationshipCursor =
                cursorFactory.allocateRelationshipScanCursor(NULL_CONTEXT, storeCursors, INSTANCE)) {
            relationshipCursor.single(relId);
            assertThat(relationshipCursor.next()).isTrue();
            assertThat(relationshipCursor.sourceNodeReference()).isEqualTo(node.id());
            assertThat(relationshipCursor.targetNodeReference()).isEqualTo(otherNode.id());
            assertThat(relationshipCursor.type()).isEqualTo(type2);
        }
    }

    @Test
    void shouldNotFindSingleRelationship() {
        createSomeNodesAndRelationships();
        Node node = node();
        Node otherNode = node();
        int type = 1;
        long relId = node.relationshipAndReturn(type, otherNode).id();
        // dont store the nodes (so relationship doesnt exist)

        try (BlockRelationshipScanCursor relationshipCursor =
                cursorFactory.allocateRelationshipScanCursor(NULL_CONTEXT, storeCursors, INSTANCE)) {
            relationshipCursor.single(relId);
            assertThat(relationshipCursor.next()).isFalse();
        }
    }

    @Test
    void shouldSelectRelationships() {
        // given
        Set<RelationshipData> relationships = new HashSet<>();
        int numRelationshipTypes = 4;
        BlockNodeCursor node = createNodeWithRandomRelationships(numRelationshipTypes, 1, 5, relationships);

        // when
        try (BlockRelationshipTraversalCursor relationshipCursor =
                cursorFactory.allocateRelationshipTraversalCursor(NULL_CONTEXT, storeCursors, INSTANCE)) {
            for (int type = 0; type < numRelationshipTypes; type++) {
                for (RelationshipSelection selection : somePermutationsOfRelationshipSelection(type)) {
                    // then
                    assertRelationshipSelection(node, relationshipCursor, relationships, selection);
                }
            }
        }
    }

    @Test
    void shouldSelectRelationshipsToSpecificNeighbour() {
        Set<RelationshipData> relationships = new HashSet<>();
        int numRelationshipTypes = 4;
        BlockNodeCursor node = createNodeWithRandomRelationships(numRelationshipTypes, 1, 5, relationships);

        // when
        try (BlockRelationshipTraversalCursor relationshipCursor =
                cursorFactory.allocateRelationshipTraversalCursor(NULL_CONTEXT, storeCursors, INSTANCE)) {
            long otherNodeId = random.nextLong(node.entityReference() + 1, x1Store.getHighId());
            for (int type = 0; type < numRelationshipTypes; type++) {
                for (RelationshipSelection selection : somePermutationsOfRelationshipSelection(type)) {
                    // then
                    assertRelationshipSelection(node, relationshipCursor, relationships, selection, otherNodeId);
                }
            }
        }
    }

    @Test
    void shouldReuseRecordsWhenRewritingASingleXL() {
        // given
        MutableIntObjectMap<Value> properties = IntObjectMaps.mutable.empty();
        int nextKey = 0;
        long startingLargeXHighId = stores.dynamicNodeStore.getHighId();
        for (int i = 0; i < 40; i++) {
            properties.put(nextKey++, stringValue("Some string " + i));
        }
        long nodeId = node().properties(properties).id();
        store();
        long largeXHighIdAfterInitialWrite = stores.dynamicNodeStore.getHighId();
        assertThat(largeXHighIdAfterInitialWrite).isGreaterThan(startingLargeXHighId);

        // when
        existingNode(nodeId).property(nextKey, intValue(101010));
        store();
        assertThat(stores.dynamicNodeStore.getHighId()).isEqualTo(largeXHighIdAfterInitialWrite);
    }

    @Test
    void shouldRetrieveOnlySelectedNodeProperties() {
        // given
        Node node = node();
        int numValues = 10;
        MutableIntObjectMap<Value> values = IntObjectMaps.mutable.empty();
        for (int key = 0; key < numValues; key++) {
            Value value = random.nextValue();
            values.put(key, value);
        }
        node.properties(values);
        store();
        BlockNodeCursor nodeCursor = node.placeNodeCursorAt();

        // when/then
        try (StoragePropertyCursor propertyCursor =
                cursorFactory.allocatePropertyCursor(NULL_CONTEXT, storeCursors, INSTANCE)) {
            // all
            nodeCursor.properties(propertyCursor, ALL_PROPERTIES);
            assertThat(readProperties(propertyCursor)).isEqualTo(values);

            // single
            int singleKey = random.nextInt(numValues);
            nodeCursor.properties(propertyCursor, PropertySelection.selection(singleKey));
            assertThat(readProperties(propertyCursor).toImmutable())
                    .isEqualTo(IntObjectMaps.immutable.of(singleKey, values.get(singleKey)));

            // some
            int[] someKeys = new int[random.nextInt(2, 4)];
            MutableIntObjectMap<Value> someValues = IntObjectMaps.mutable.empty();
            for (int i = 0; i < someKeys.length; i++) {
                int key = random.nextInt(numValues);
                if (someValues.containsKey(key)) {
                    i--;
                    continue;
                }
                someKeys[i] = key;
                someValues.put(key, values.get(key));
            }
            nodeCursor.properties(propertyCursor, PropertySelection.selection(someKeys));
            assertThat(readProperties(propertyCursor)).isEqualTo(someValues);
        }
    }

    @Test
    void shouldFindCorrectPropertiesInCacheWhenDataIsReused() {
        Node node = node();
        Node anotherNode = node();
        MutableIntObjectMap<Value> values = IntObjectMaps.mutable.empty();
        for (int key = 0; key < 3; key++) {
            Value value = random.nextValue();
            values.put(key, value);
        }
        node.properties(values);
        Value anotherProperty = random.nextValue();
        anotherNode.property(0, anotherProperty);
        store();
        try (BlockNodeCursor nodeCursor = cursorFactory.allocateNodeCursor(NULL_CONTEXT, storeCursors, INSTANCE);
                StoragePropertyCursor propertyCursor =
                        cursorFactory.allocatePropertyCursor(NULL_CONTEXT, storeCursors, INSTANCE);
                StoragePropertyCursor anotherPropertyCursor =
                        cursorFactory.allocatePropertyCursor(NULL_CONTEXT, storeCursors, INSTANCE)) {
            // Load first node
            nodeCursor.single(node.id());
            assertThat(nodeCursor.next()).isTrue();
            // then read one property
            nodeCursor.properties(propertyCursor, PropertySelection.selection(0));
            assertThat(propertyCursor.next()).isTrue();
            assertThat(propertyCursor.propertyKey()).isEqualTo(0);
            assertThat(propertyCursor.propertyValue()).isEqualTo(values.get(0));
            assertThat(propertyCursor.next()).isFalse();
            // load another node and initiate property cursor (will take ownership of data)
            nodeCursor.single(anotherNode.id());
            assertThat(nodeCursor.next()).isTrue();
            nodeCursor.properties(anotherPropertyCursor, PropertySelection.selection(0));
            // then read the first one again, for the last two properties
            nodeCursor.single(node.id());
            assertThat(nodeCursor.next()).isTrue();
            nodeCursor.properties(propertyCursor, PropertySelection.selection(1, 2));
            assertThat(propertyCursor.next()).isTrue();
            assertThat(propertyCursor.propertyValue()).isEqualTo(values.get(propertyCursor.propertyKey()));
            assertThat(propertyCursor.next()).isTrue();
            assertThat(propertyCursor.propertyValue()).isEqualTo(values.get(propertyCursor.propertyKey()));
            assertThat(propertyCursor.next()).isFalse();
        }
    }

    @Test
    void shouldFindCorrectPropertiesInCacheWhenDataIsReusedAfterPropertiesWereUpdated() {
        Node node = node();
        Node anotherNode = node();
        MutableIntObjectMap<Value> values = IntObjectMaps.mutable.empty();
        for (int key = 0; key < 3; key++) {
            Value value = random.nextValue();
            values.put(key, value);
        }
        node.properties(values);
        Value anotherProperty = random.nextValue();
        anotherNode.property(0, anotherProperty);
        store();

        try (BlockNodeCursor nodeCursor = cursorFactory.allocateNodeCursor(NULL_CONTEXT, storeCursors, INSTANCE);
                StoragePropertyCursor propertyCursor =
                        cursorFactory.allocatePropertyCursor(NULL_CONTEXT, storeCursors, INSTANCE)) {
            // Load first node
            nodeCursor.single(node.id());
            assertThat(nodeCursor.next()).isTrue();
            // then read one property
            nodeCursor.properties(propertyCursor, PropertySelection.selection(0));
            assertThat(propertyCursor.next()).isTrue();
            assertThat(propertyCursor.propertyKey()).isEqualTo(0);
            assertThat(propertyCursor.propertyValue()).isEqualTo(values.get(0));
            assertThat(propertyCursor.next()).isFalse();
            // load another node and initiate property cursor (will take ownership of data)
            nodeCursor.single(anotherNode.id());
            assertThat(nodeCursor.next()).isTrue();
            Value newValue1 = random.nextValue();
            Node nodeUpdate = existingNode(node.id());
            MutableIntObjectMap<Value> propertiesToAdd = IntObjectMaps.mutable.empty();
            propertiesToAdd.put(99, random.nextValue());
            propertiesToAdd.put(0, random.nextValue());
            propertiesToAdd.put(1, newValue1);
            nodeUpdate.properties(propertiesToAdd);
            store();
            // then read the first one again, for the last two properties
            nodeCursor.single(node.id());
            assertThat(nodeCursor.next()).isTrue();
            nodeCursor.properties(propertyCursor, PropertySelection.selection(1));
            assertThat(propertyCursor.next()).isTrue();
            assertThat(propertyCursor.propertyValue()).isEqualTo(newValue1);
            assertThat(propertyCursor.next()).isFalse();
        }
    }

    @Test
    void shouldReadNodeDataThroughWrite_X1_To_X1XD() {
        shouldReadNodeDataThroughWrite(2, 18);
    }

    @Test
    void shouldReadNodeDataThroughWrite_X1XD_To_X1() {
        shouldReadNodeDataThroughWrite(20, -18);
    }

    @Test
    void shouldReadNodeDataThroughWrite_X1XDA_To_X1XDB() {
        shouldReadNodeDataThroughWrite(20, 10);
    }

    private void shouldReadNodeDataThroughWrite(int preStateNumProperties, int numPropertiesAddedOrRemoved) {
        // given
        Node node = node();
        TextValue value = stringValue("abcdefghijklmnop");
        MutableIntObjectMap<Value> properties = IntObjectMaps.mutable.empty();
        for (int i = 0; i < preStateNumProperties; i++) {
            // a string property of moderate size to reduce the property set a bit
            properties.put(i, value);
        }
        node.properties(properties);
        store();

        // when
        Race race = new Race().withRandomStartDelays().withEndCondition(() -> false);
        race.addContestant(
                throwing(() -> {
                    try (BlockCachedStoreCursors storeCursors = new BlockCachedStoreCursors(stores, NULL_CONTEXT)) {
                        var buffers = new CommitSerializationBuffers(stores);
                        var updates = BlockCommandReaderFactory.INSTANCE
                                .get(logMetadataProvider.kernelVersion())
                                .instantiateGraphUpdates(
                                        stores,
                                        buffers,
                                        tombstones,
                                        INSTANCE,
                                        NULL_CONTEXT,
                                        storeCursors,
                                        new BlockTransactionIdSequenceProvider(stores.idGeneratorSupplier),
                                        false);
                        List<StorageProperty> added = new ArrayList<>();
                        MutableIntSet removed = IntSets.mutable.empty();
                        if (numPropertiesAddedOrRemoved < 0) {
                            // remove some properties
                            for (int i = 0; i < -numPropertiesAddedOrRemoved; i++) {
                                removed.add(i);
                            }
                        } else {
                            // add some properties
                            for (int i = 0; i < numPropertiesAddedOrRemoved; i++) {
                                added.add(new PropertyKeyValue(preStateNumProperties + i, value));
                            }
                        }
                        updates.updateNodeProperties(node.id, added, removed);
                        try (MinimalTestBlockTransactionApplier applier = new MinimalTestBlockTransactionApplier(
                                stores,
                                MinimalTestBlockTransactionApplier.NO_MONITOR,
                                storeCursors,
                                logMetadataProvider)) {
                            updates.extractUpdates(applier);
                        }
                    }
                }),
                1);
        race.addContestants(
                4,
                () -> {
                    try (BlockCachedStoreCursors storeCursors = new BlockCachedStoreCursors(stores, NULL_CONTEXT);
                            BlockNodeCursor nodeCursor =
                                    cursorFactory.allocateNodeCursor(NULL_CONTEXT, storeCursors, INSTANCE);
                            StoragePropertyCursor propertyCursor =
                                    cursorFactory.allocatePropertyCursor(NULL_CONTEXT, storeCursors, INSTANCE)) {
                        nodeCursor.single(node.id);
                        nodeCursor.next();
                        nodeCursor.properties(propertyCursor, ALL_PROPERTIES);
                        int readValues = 0;
                        while (propertyCursor.next()) {
                            if (propertyCursor.propertyValue() != null) {
                                readValues++;
                            }
                        }
                        assertThat(readValues)
                                .satisfiesAnyOf(
                                        v -> assertThat(v).isEqualTo(preStateNumProperties),
                                        v -> assertThat(v)
                                                .isEqualTo(preStateNumProperties + numPropertiesAddedOrRemoved));
                    }
                },
                1_000);
        race.goUnchecked();
    }

    @Test
    void shouldHandleRequestsForNonExistentProperties() {
        // given
        Node node = node();
        int numProperties = random.nextInt(5, 30);
        MutableIntObjectMap<Value> properties = IntObjectMaps.mutable.empty();
        for (int i = 0; i < numProperties; i++) {
            properties.put(i, random.nextValue());
        }
        node.properties(properties);
        store();

        // when
        try (StorageNodeCursor nodeCursor = cursorFactory.allocateNodeCursor(NULL_CONTEXT, storeCursors, INSTANCE);
                StoragePropertyCursor propertyCursor =
                        cursorFactory.allocatePropertyCursor(NULL_CONTEXT, storeCursors, INSTANCE)) {
            nodeCursor.single(node.id());
            assertThat(nodeCursor.next()).isTrue();
            for (int i = 0; i < 10; i++) {
                int requestedNonExistentKey = numProperties + random.nextInt(100);
                nodeCursor.properties(propertyCursor, PropertySelection.selection(requestedNonExistentKey));
                assertThat(propertyCursor.next()).isFalse();
            }
        }
    }

    @Test
    void shouldCreateNewRelationshipsGroupsInRandomOrder() {
        // given
        var node = node();
        store();
        var createdGroups = IntSets.mutable.empty();
        MutableIntObjectMap<Set<RelationshipData>> expectedRelationships = IntObjectMaps.mutable.empty();

        for (int i = 0; i < 10; i++) {
            // when
            int type;
            do {
                type = random.nextInt(30);
            } while (!createdGroups.add(type));

            node = existingNode(node.id());
            int numRelationships = random.nextInt(1, 5);
            for (int r = 0; r < numRelationships; r++) {
                RelationshipData relationship = node.relationshipAndReturn(type, node);
                expectedRelationships.getIfAbsentPut(type, HashSet::new).add(relationship);
            }
            store();

            // then
            try (var nodeCursor = cursorFactory.allocateNodeCursor(NULL_CONTEXT, storeCursors, INSTANCE);
                    var relationshipCursor =
                            cursorFactory.allocateRelationshipTraversalCursor(NULL_CONTEXT, storeCursors, INSTANCE)) {
                nodeCursor.single(node.id());
                nodeCursor.next();
                expectedRelationships.forEachKeyValue((t, relationships) -> assertRelationshipSelection(
                        nodeCursor,
                        relationshipCursor,
                        relationships,
                        RelationshipSelection.selection(t, Direction.BOTH)));
            }
        }
    }

    @Test
    void shouldReturnEmptyResultsOnDeletedNode() {
        // given
        var node = node();
        var otherNode = node();
        node.property(0, intValue(100));
        var relationship = node.relationshipAndReturn(0, otherNode);
        store();

        // when
        try (var nodeCursor = cursorFactory.allocateNodeCursor(NULL_CONTEXT, storeCursors, INSTANCE);
                var propertyCursor = cursorFactory.allocatePropertyCursor(NULL_CONTEXT, storeCursors, INSTANCE);
                var relationshipCursor =
                        cursorFactory.allocateRelationshipTraversalCursor(NULL_CONTEXT, storeCursors, INSTANCE)) {
            nodeCursor.single(node.id());
            assertThat(nodeCursor.next()).isTrue();

            // now delete the node
            var nodeToDelete = existingNode(node.id());
            nodeToDelete.deleteRelationship(relationship);
            nodeToDelete.delete();
            store();

            // then accessing data from this cursor, which has loaded this node
            assertThat(nodeCursor.labels()).isEmpty();
            nodeCursor.properties(propertyCursor, ALL_PROPERTIES);
            assertThat(propertyCursor.next()).isFalse();
            nodeCursor.relationships(relationshipCursor, ALL_RELATIONSHIPS);
            assertThat(relationshipCursor.next()).isFalse();
        }
    }

    private Iterable<RelationshipSelection> somePermutationsOfRelationshipSelection(int type) {
        return Arrays.asList(
                selection(type, Direction.BOTH),
                selection(type, Direction.OUTGOING),
                selection(type, Direction.INCOMING),
                selection(typesUpTo(type), Direction.BOTH),
                selection(typesUpTo(type), Direction.OUTGOING),
                selection(typesUpTo(type), Direction.INCOMING),
                selection(Direction.BOTH),
                selection(Direction.OUTGOING),
                selection(Direction.INCOMING));
    }

    private static int[] typesUpTo(int type) {
        int[] types = new int[type + 1];
        for (int i = 0; i <= type; i++) {
            types[i] = i;
        }
        return types;
    }

    private void assertRelationshipSelection(
            BlockNodeCursor node,
            BlockRelationshipTraversalCursor relationshipCursor,
            Set<RelationshipData> relationships,
            RelationshipSelection selection) {
        Set<RelationshipData> expectedRelationships = relationships.stream()
                .filter(r ->
                        selection.test(r.type(), directionOfStrict(node.entityReference(), r.startNode(), r.endNode())))
                .collect(toSet());
        node.relationships(relationshipCursor, selection);
        assertRelationships(relationshipCursor, expectedRelationships);
    }

    private void assertRelationshipSelection(
            BlockNodeCursor node,
            BlockRelationshipTraversalCursor relationshipCursor,
            Set<RelationshipData> relationships,
            RelationshipSelection selection,
            long neighbourNodeId) {
        Set<RelationshipData> expectedRelationships = relationships.stream()
                .filter(r -> {
                    RelationshipDirection direction =
                            directionOfStrict(node.entityReference(), r.startNode(), r.endNode());
                    return selection.test(r.type(), direction)
                            && (direction == INCOMING ? r.startNode() : r.endNode()) == neighbourNodeId;
                })
                .collect(toSet());
        node.relationshipsTo(relationshipCursor, selection, neighbourNodeId);
        assertRelationships(relationshipCursor, expectedRelationships);
    }

    private void assertRelationships(
            BlockRelationshipTraversalCursor relationshipCursor, Set<RelationshipData> expectedRelationships) {
        while (relationshipCursor.next()) {
            RelationshipData foundRelationship = new RelationshipData(
                    relationshipCursor.entityReference(),
                    relationshipCursor.type(),
                    relationshipCursor.sourceNodeReference(),
                    relationshipCursor.targetNodeReference());
            assertThat(expectedRelationships.remove(foundRelationship)).isTrue();
        }
        assertThat(expectedRelationships).isEmpty();
    }

    private BlockNodeCursor createNodeWithRandomRelationships(
            int numRelationshipTypes,
            int minNumRelationshipsPerType,
            int maxNumRelationshipsPerType,
            Set<RelationshipData> relationships) {
        Node node = node();
        for (int type = 0; type < numRelationshipTypes; type++) {
            int numRelationshipsOfThisType = random.nextInt(minNumRelationshipsPerType, maxNumRelationshipsPerType);
            for (int i = 0; i < numRelationshipsOfThisType; i++) {
                Node otherNode = node();
                boolean outgoing = random.nextBoolean();
                Node startNode = outgoing ? node : otherNode;
                Node endNode = outgoing ? otherNode : node;
                relationships.add(startNode.relationshipAndReturn(type, endNode));
            }
        }
        store();
        return node.placeNodeCursorAt();
    }

    // by types - sparse/dense
    // by type and direction - sparse/dense
    // by direction - sparse/dense
    // by types and direction - sparse/dense

    void createSomeNodesAndRelationships() {
        Node[] nodes = new Node[random.nextInt(20) + 20];
        for (int i = 0; i < nodes.length; i++) {
            nodes[i] = node();
        }

        for (Node node : nodes) {
            int numRels = random.nextInt(3);
            for (int i = 0; i < numRels; i++) {
                int type = random.nextInt(3) + 1;
                node.relationship(type, nodes[random.nextInt(nodes.length)]);
            }
        }
        store();
    }

    @TestFactory
    Collection<DynamicTest> shouldSeeAllLabelPropertiesRelationshipPermutations() {
        List<DynamicTest> tests = new ArrayList<>();
        for (int numLabels = 0; numLabels < 3; numLabels++) {
            for (int numProperties = 0; numProperties < 3; numProperties++) {
                for (int numRelationsType1 = 0; numRelationsType1 < 3; numRelationsType1++) {
                    for (int numRelsType1WithProps = 0;
                            numRelsType1WithProps <= numRelationsType1;
                            numRelsType1WithProps++) {
                        for (int numRelsType2 = 0; numRelsType2 < 3; numRelsType2++) {
                            for (int numRelsType2WithProps = 0;
                                    numRelsType2WithProps <= numRelsType2;
                                    numRelsType2WithProps++) {
                                Executable test = createPermutationTest(
                                        numLabels,
                                        numProperties,
                                        numRelationsType1,
                                        numRelsType1WithProps,
                                        numRelsType2,
                                        numRelsType2WithProps);
                                tests.add(DynamicTest.dynamicTest(test.toString(), test));
                            }
                        }
                    }
                }
            }
        }
        return tests;
    }

    private Executable createPermutationTest(
            int numLabels,
            int numProperties,
            int numRelationsType1,
            int numRelationsType1WithProperties,
            int numRelationsType2,
            int numRelationsType2WithProperties) {
        return new Executable() {
            @Override
            public String toString() {
                return format(
                        "Test Node with %d labels, %d properties, %d relationships(type1)(withProps:%s), %d relationships(type2)(withProps:%s)",
                        numLabels,
                        numProperties,
                        numRelationsType1,
                        numRelationsType1WithProperties,
                        numRelationsType2,
                        numRelationsType2WithProperties);
            }

            private static final int REL_TYPE_1 = 2;
            private static final int REL_TYPE_2 = 3;

            private Node node;
            private int[] labels;
            private MutableIntObjectMap<Value> properties;
            private MutableLongSet relationships;
            private MutableIntObjectMap<MutableIntObjectMap<Value>> relationshipProperties;

            private void init() {
                node = node();
                labels = new int[numLabels];
                relationships = LongSets.mutable.empty();
                properties = IntObjectMaps.mutable.empty();
                relationshipProperties = IntObjectMaps.mutable.empty();
            }

            @Override
            public void execute() {
                init();

                // Create stuff
                createLabels();
                createNodeProperties();
                createRelationships(REL_TYPE_1, numRelationsType1, numRelationsType1WithProperties, true);
                createRelationships(REL_TYPE_2, numRelationsType2, numRelationsType2WithProperties, false);

                // Store it
                store();
                BlockNodeCursor cursor = node.placeNodeCursorAt();

                // Check it
                checkLabels(cursor);
                checkProperties(cursor);
                checkRelationships(cursor);
            }

            private void createLabels() {
                for (int i = 0; i < numLabels; i++) {
                    labels[i] = i;
                }
                node.labels(labels);
            }

            private void checkLabels(BlockNodeCursor cursor) {
                assertThat(cursor.labels()).isEqualTo(labels);
            }

            private void createNodeProperties() {
                for (int i = 0; i < numProperties; i++) {
                    properties.put(i + 10, intValue(i + 100));
                }
                node.properties(properties);
            }

            private void checkProperties(BlockNodeCursor cursor) {
                StoragePropertyCursor propertyCursor =
                        cursorFactory.allocatePropertyCursor(NULL_CONTEXT, storeCursors, INSTANCE);
                EntityAndPropertyConnector.DIRECT.connect(cursor, propertyCursor, PropertySelection.ALL_PROPERTIES);
                MutableIntObjectMap<Value> readProperties = IntObjectMaps.mutable.empty();
                while (propertyCursor.next()) {
                    readProperties.put(propertyCursor.propertyKey(), propertyCursor.propertyValue());
                }

                assertThat(readProperties).hasSize(numProperties);
                assertThat(readProperties).isEqualTo(properties);
            }

            private void createRelationships(int type, int num, int numWithProps, boolean outgoing) {
                for (int i = 0; i < num; i++) {
                    Node otherNode = node();
                    Node sourceNode = outgoing ? node : otherNode;
                    Node targetNode = outgoing ? otherNode : node;

                    MutableIntObjectMap<Value> relProps = IntObjectMaps.mutable.empty();
                    if (i < numWithProps) {
                        for (int j = 0; j < numWithProps; j++) {
                            relProps.put(i + type * 10, intValue(i + type * 10));
                        }
                        relationshipProperties.put(makeupRelId(sourceNode.id(), targetNode.id()), relProps);
                    }

                    sourceNode.relationship(type, targetNode, relProps);
                    relationships.add(otherNode.id());
                }
            }

            private void checkRelationships(BlockNodeCursor cursor) {
                checkRelationships(cursor, REL_TYPE_1, numRelationsType1, numRelationsType1WithProperties, true);
                checkRelationships(cursor, REL_TYPE_2, numRelationsType2, numRelationsType2WithProperties, false);

                assertThat(relationships.size()).isEqualTo(0);
                assertThat(relationshipProperties).isEmpty();
            }

            private void checkRelationships(
                    BlockNodeCursor cursor,
                    int typeToCheck,
                    int expectedNum,
                    int expectedNumWithProps,
                    boolean expectedOutgoing) {
                BlockRelationshipTraversalCursor relationshipCursor =
                        cursorFactory.allocateRelationshipTraversalCursor(NULL_CONTEXT, storeCursors, INSTANCE);
                relationshipCursor.init(cursor.entityReference(), cursor.relationshipsReference(), ALL_RELATIONSHIPS);
                StoragePropertyCursor propertyCursor =
                        cursorFactory.allocatePropertyCursor(NULL_CONTEXT, storeCursors, INSTANCE);

                int numRelationsRead = 0;
                int numRelationsWithPropsRead = 0;
                while (relationshipCursor.next()) {
                    int type = relationshipCursor.type();
                    if (type == typeToCheck) {
                        numRelationsRead++;
                        assertThat(relationshipCursor.sourceNodeReference() == node.id())
                                .isEqualTo(expectedOutgoing);
                        if (relationshipCursor.hasProperties()) {
                            EntityAndPropertyConnector.DIRECT.connect(
                                    relationshipCursor, propertyCursor, PropertySelection.ALL_PROPERTIES);
                            numRelationsWithPropsRead++;

                            MutableIntObjectMap<Value> readRelProps = IntObjectMaps.mutable.empty();
                            while (propertyCursor.next()) {
                                readRelProps.put(propertyCursor.propertyKey(), propertyCursor.propertyValue());
                            }

                            int makeupId = makeupRelId(
                                    relationshipCursor.sourceNodeReference(), relationshipCursor.targetNodeReference());
                            MutableIntObjectMap<Value> relProps = relationshipProperties.remove(makeupId);
                            assertThat(relProps).isNotNull();
                            assertThat(readRelProps).isEqualTo(relProps);
                        }
                        assertThat(relationships.remove(relationshipCursor.neighbourNodeReference()))
                                .isTrue();
                    }
                }

                assertThat(numRelationsRead).isEqualTo(expectedNum);
                assertThat(numRelationsWithPropsRead).isEqualTo(expectedNumWithProps);
            }

            private int makeupRelId(long from, long to) {
                return (int) (from << 16 | to);
            }
        };
    }

    // TODO other randomized testing

    static Iterable<Arguments> allPropertyConnector() {
        Collection<Arguments> permutations = new ArrayList<>();
        for (EntityAndPropertyConnector propertyConnector : EntityAndPropertyConnector.values()) {
            permutations.add(arguments(propertyConnector));
        }
        return permutations;
    }

    private MutableIntObjectMap<Value> select(MutableIntObjectMap<Value> properties, PropertySelection selection) {
        MutableIntObjectMap<Value> result = IntObjectMaps.mutable.empty();
        properties.forEachKeyValue((key, value) -> {
            if (selection.test(key)) {
                result.put(key, value);
            }
        });
        return result;
    }

    private static Stream<Arguments> shortStringLengths() {
        List<Arguments> args = new ArrayList<>();
        for (int i = 0; i < 60; i++) {
            args.add(arguments(i));
        }
        return args.stream();
    }
}
