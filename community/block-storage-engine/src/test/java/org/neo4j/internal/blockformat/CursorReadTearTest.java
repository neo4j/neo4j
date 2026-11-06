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

import static org.apache.commons.lang3.ArrayUtils.EMPTY_INT_ARRAY;
import static org.assertj.core.api.Assertions.assertThat;
import static org.neo4j.internal.blockformat.BlockAnalysis.layout;
import static org.neo4j.io.pagecache.context.CursorContext.NULL_CONTEXT;
import static org.neo4j.memory.EmptyMemoryTracker.INSTANCE;
import static org.neo4j.storageengine.api.PropertySelection.ALL_PROPERTIES;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.stream.IntStream;
import org.apache.commons.lang3.ArrayUtils;
import org.eclipse.collections.api.map.primitive.MutableIntObjectMap;
import org.eclipse.collections.api.set.primitive.MutableIntSet;
import org.eclipse.collections.impl.factory.primitive.IntObjectMaps;
import org.eclipse.collections.impl.factory.primitive.IntSets;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestFactory;
import org.junit.jupiter.api.function.Executable;
import org.neo4j.internal.blockformat.BlockAnalysis.RecordType;
import org.neo4j.storageengine.api.RelationshipSelection;
import org.neo4j.storageengine.api.StoragePropertyCursor;
import org.neo4j.values.storable.Value;
import org.neo4j.values.storable.Values;

public class CursorReadTearTest extends CursorsTest {
    @Test
    void shouldSeeLabelsMovingRight() {
        // given
        var n = node().labels(intArray(0, 5));
        store();
        BlockNodeCursor nodeCursorAtV1 = n.placeNodeCursorAt();
        reset();

        // when
        existingNode(nodeCursorAtV1.entityReference()).labels(intArray(5, stores.recordSizes.x1NodeDataSizeWithoutXd));
        store();

        // then
        int[] readLabelsAfterWritingV2 = nodeCursorAtV1.labels();
        for (int i = 0; i < 5; i++) {
            long expectedId = i;
            assertThat(IntStream.of(readLabelsAfterWritingV2)
                            .filter(id -> id == expectedId)
                            .count())
                    .isEqualTo(1);
        }
    }

    @Test
    void shouldSeeLabelsMovingLeft() {
        // given
        var n = node().labels(intArray(0, stores.recordSizes.x1NodeDataSizeWithoutXd));
        store();
        BlockNodeCursor nodeCursorAtV1 = n.placeNodeCursorAt();
        reset();

        // when
        existingNode(nodeCursorAtV1.entityReference())
                .labels(null, intArray(5, stores.recordSizes.x1NodeDataSizeWithoutXd));
        store();

        // then
        int[] readLabelsAfterWritingV2 = nodeCursorAtV1.labels();
        for (int i = 0; i < 5; i++) {
            long expectedId = i;
            assertThat(IntStream.of(readLabelsAfterWritingV2)
                            .filter(id -> id == expectedId)
                            .count())
                    .isEqualTo(1);
        }
    }

    @Disabled("Doesn't work when the relationship cursor keeps loaded data between consecutive uses for same node")
    @Test
    void shouldSeeAllDataWhenMovingMultipleParts() {
        // given
        int[] labels = new int[256];
        for (int i = 0; i < labels.length; i++) {
            labels[i] = i;
        }

        Node node = node();
        Node otherNode = node();
        node.labels(labels);
        for (int i = 0; i < 10; i++) {
            node.relationship(i % 3, node);
        }
        store();
        BlockNodeCursor nodeCursorAtV1 = node.placeNodeCursorAt();
        try (BlockRelationshipTraversalCursor relationshipCursor =
                cursorFactory.allocateRelationshipTraversalCursor(NULL_CONTEXT, storeCursors, INSTANCE)) {
            nodeCursorAtV1.relationships(relationshipCursor, RelationshipSelection.ALL_RELATIONSHIPS);
            relationshipCursor.next();
            node = existingNode(node.id());
            node.labels(null, labels);
            store(); // delete labels  XL -> deleted
            for (int i = 0; i < 1000; i++) {
                node.relationship(i % 3, otherNode);
            }
            store();

            nodeCursorAtV1 = node.placeNodeCursorAt();

            assertThat(nodeCursorAtV1.labels()).isEmpty();
            // Here we should only see the first 10
            for (int i = 0; i < 9; i++) {
                assertThat(relationshipCursor.next()).isTrue();
            }
            assertThat(relationshipCursor.next()).isFalse();

            // And here we see them all
            nodeCursorAtV1.relationships(relationshipCursor, RelationshipSelection.ALL_RELATIONSHIPS);
            for (int i = 0; i < 1010; i++) {
                assertThat(relationshipCursor.next()).isTrue();
            }
            assertThat(relationshipCursor.next()).isFalse();
        }
    }

    @Test
    void shouldFindDataWhenRemovedDataAndRecord() {
        // Given
        Node node = node();

        int[] labels = new int[200];
        for (int i = 0; i < labels.length; i++) {
            labels[i] = i;
        }
        node.labels(labels);
        store();

        BlockNodeCursor nodeCursorAtV1 = node.placeNodeCursorAt();

        // when
        node = existingNode(node.id());
        node.labels(null, labels);
        store();
        BlockNodeCursor nodeCursorAtV2 = node.placeNodeCursorAt();

        // then
        assertThat(nodeCursorAtV1.labels()).isEmpty();
        assertThat(nodeCursorAtV2.labels()).isEmpty();
    }

    @Test
    void shouldFindLabelsWhenMovedToNewRecord() {
        // Given
        Node node = node();

        int[] labels = new int[200];
        int[] moreLabels = new int[200];

        for (int i = 0; i < labels.length; i++) {
            labels[i] = i;
            moreLabels[i] = labels.length + i;
            node.relationship(0, node);
        }
        node.labels(labels);
        store();

        BlockNodeCursor nodeCursorAtV1 = node.placeNodeCursorAt();

        // when
        node = existingNode(node.id());
        node.labels(moreLabels);
        store();
        BlockNodeCursor nodeCursorAtV2 = node.placeNodeCursorAt();

        // then

        assertThat(nodeCursorAtV1.labels()).hasSize(400);
        assertThat(nodeCursorAtV2.labels()).hasSize(400);
    }

    @Test
    void shouldFindPropertiesWhenMovedToNewRecord() {
        // Create a new node with a small set of initial properties
        Node node = node();
        int key = 0;
        Value prop = Values.byteArray(new byte[] {0, 1, 2, 3, 4, 5, 6});
        MutableIntObjectMap<Value> properties = IntObjectMaps.mutable.empty();
        for (; key < 10; key++) {
            properties.put(key, prop);
        }
        node.properties(properties);
        store();

        // Add a bunch of more properties, causing the node to grow to something bigger
        MutableIntObjectMap<Value> propertiesToAdd = IntObjectMaps.mutable.empty();
        for (; key < 180; key++) {
            propertiesToAdd.put(key, prop);
            properties.put(key, prop);
        }
        node.properties(propertiesToAdd);
        store();

        // Read the final set of properties and make sure they match
        BlockNodeCursor nodeCursor = node.placeNodeCursorAt();
        StoragePropertyCursor propertyCursor =
                cursorFactory.allocatePropertyCursor(NULL_CONTEXT, storeCursors, INSTANCE);
        nodeCursor.properties(propertyCursor, ALL_PROPERTIES);
        MutableIntObjectMap<Value> foundProperties = IntObjectMaps.mutable.empty();
        while (propertyCursor.next()) {
            foundProperties.put(propertyCursor.propertyKey(), propertyCursor.propertyValue());
        }
        assertThat(foundProperties).isEqualTo(properties);
    }

    @TestFactory
    Collection<DynamicTest> permutationTestShouldReadConsistentDataWhenMovingParts() {
        List<DynamicTest> tests = new ArrayList<>();
        List<RecordType> dataLocations = List.of(RecordType.NONE, RecordType.X1, RecordType.XD);
        for (boolean forceFirstLoad : List.of(true, false)) {
            for (var labelsBefore : dataLocations) {
                for (var labelsAfter : dataLocations) {
                    for (var propertiesBefore : dataLocations) {
                        for (var propertiesAfter : dataLocations) {
                            if (labelsBefore != labelsAfter || propertiesBefore != propertiesAfter) {
                                tests.add(createPermutation(
                                        labelsBefore, labelsAfter, propertiesBefore, propertiesAfter, forceFirstLoad));
                            }
                        }
                    }
                }
            }
        }
        return tests;
    }

    private DynamicTest createPermutation(
            RecordType labelsBefore,
            RecordType labelsAfter,
            RecordType propertiesBefore,
            RecordType propertiesAfter,
            boolean forceFirstLoad) {
        Executable test = new Executable() {
            private final int[] NO_LABELS = EMPTY_INT_ARRAY;

            @Override
            public void execute() {
                int[] actualLabelsBefore = intArray(0, numData(labelsBefore));
                int[] actualLabelsAfter = numData(labelsAfter) > numData(labelsBefore)
                        ? intArray(numData(labelsBefore), numData(labelsAfter))
                        : NO_LABELS;
                int[] labelsAfterRemove = numData(labelsAfter) < numData(labelsBefore)
                        ? numData(labelsAfter) == 0
                                ? actualLabelsBefore
                                : intArray(0, numData(labelsBefore) - numData(labelsAfter))
                        : NO_LABELS;

                MutableIntObjectMap<Value> actualPropertiesBefore = IntObjectMaps.mutable.empty();
                MutableIntObjectMap<Value> actualPropertiesAfter = IntObjectMaps.mutable.empty();
                MutableIntSet propertiesAfterRemove = IntSets.mutable.empty();
                Value prop = Values.byteArray(
                        new byte[] {0, 1, 2, 3, 4, 5, 6}); // this will generate 10B data (header + length + data + key)
                int nextPropKey = 0;
                for (int i = 0; i < numData(propertiesBefore); i++) {
                    actualPropertiesBefore.put(nextPropKey++, prop);
                }
                if (numData(propertiesAfter) > numData(propertiesBefore)) {
                    for (int i = 0; i < numData(propertiesAfter) - numData(propertiesBefore); i++) {
                        actualPropertiesAfter.put(nextPropKey++, prop);
                    }
                } else if (numData(propertiesAfter) < numData(propertiesBefore)) {
                    if (numData(propertiesAfter) == 0) {
                        propertiesAfterRemove = actualPropertiesBefore.keySet();
                    } else {
                        propertiesAfterRemove.addAll(intArray(0, numData(propertiesBefore) - numData(propertiesAfter)));
                    }
                }

                StoragePropertyCursor propertyCursorAtV1 = null;
                StoragePropertyCursor propertyCursorAtV2 = null;

                try {
                    Node node = node();
                    node.labels(actualLabelsBefore);
                    node.properties(actualPropertiesBefore);
                    if (forceFirstLoad) {
                        for (int i = 0; i < 50; i++) {
                            node.relationship(i, node);
                        }
                    }
                    store();

                    assertLayoutMatches(node.id(), labelsBefore, propertiesBefore);
                    BlockNodeCursor nodeCursorAtV1 = node.placeNodeCursorAt();
                    if (forceFirstLoad) {
                        try (BlockRelationshipTraversalCursor relationshipCursor =
                                cursorFactory.allocateRelationshipTraversalCursor(
                                        NULL_CONTEXT, storeCursors, INSTANCE)) {
                            nodeCursorAtV1.relationships(relationshipCursor, RelationshipSelection.ALL_RELATIONSHIPS);
                        }
                    }

                    node = existingNode(node.id());
                    node.labels(actualLabelsAfter, labelsAfterRemove);
                    if (!actualPropertiesAfter.isEmpty()) {
                        node.properties(actualPropertiesAfter);
                    }
                    if (!propertiesAfterRemove.isEmpty()) {
                        node.removeProperties(propertiesAfterRemove);
                    }
                    store();
                    BlockNodeCursor nodeCursorAtV2 = node.placeNodeCursorAt();

                    propertyCursorAtV1 = cursorFactory.allocatePropertyCursor(NULL_CONTEXT, storeCursors, INSTANCE);
                    propertyCursorAtV2 = cursorFactory.allocatePropertyCursor(NULL_CONTEXT, storeCursors, INSTANCE);
                    nodeCursorAtV1.properties(propertyCursorAtV1, ALL_PROPERTIES);
                    nodeCursorAtV2.properties(propertyCursorAtV2, ALL_PROPERTIES);

                    int[] expectedLabels = ArrayUtils.removeAll(
                            ArrayUtils.addAll(actualLabelsBefore, actualLabelsAfter), labelsAfterRemove);

                    int[] v1Labels = nodeCursorAtV1.labels();
                    assertThat(v1Labels).isSorted();
                    assertThat(v1Labels).doesNotHaveDuplicates();
                    assertThat(v1Labels)
                            .satisfiesAnyOf(
                                    l -> assertThat(l).containsExactly(expectedLabels),
                                    l -> assertThat(l)
                                            .containsExactly(
                                                    actualLabelsBefore)); // either before or after state is acceptable

                    int[] v2Labels = nodeCursorAtV2.labels();
                    assertThat(v2Labels).isSorted();
                    assertThat(v2Labels).doesNotHaveDuplicates();
                    assertThat(v2Labels).containsExactly(expectedLabels);

                    MutableIntSet v1Keys = IntSets.mutable.empty();
                    while (propertyCursorAtV1.next()) {
                        assertThat(v1Keys.add(propertyCursorAtV1.propertyKey())).isTrue();
                    }
                    MutableIntSet v2Keys = IntSets.mutable.empty();
                    while (propertyCursorAtV2.next()) {
                        assertThat(v2Keys.add(propertyCursorAtV2.propertyKey())).isTrue();
                    }

                    MutableIntSet expectedKeys = IntSets.mutable.empty();
                    expectedKeys.addAll(actualPropertiesBefore.keySet());
                    expectedKeys.addAll(actualPropertiesAfter.keySet());
                    expectedKeys.removeAll(propertiesAfterRemove);
                    assertThat(v2Keys).isEqualTo(expectedKeys);
                    assertThat(v1Keys)
                            .satisfiesAnyOf(
                                    s -> assertThat(s).isEqualTo(expectedKeys),
                                    s -> assertThat(s)
                                            .isEqualTo(
                                                    actualPropertiesBefore
                                                            .keySet())); // either before or after state is acceptable

                    assertLayoutMatches(node.id(), labelsAfter, propertiesAfter);
                } finally {
                    if (propertyCursorAtV1 != null) {
                        propertyCursorAtV1.close();
                    }
                    if (propertyCursorAtV2 != null) {
                        propertyCursorAtV2.close();
                    }
                }
            }

            private void assertLayoutMatches(long id, RecordType labels, RecordType properties) {
                BlockAnalysis.PhysicalLayout layout = layout().ignore(BlockAnalysis.PartType.RELATIONSHIPS)
                        .add(BlockAnalysis.PartType.LABELS, labels)
                        .add(BlockAnalysis.PartType.PROPERTIES, properties);
                BlockAnalysis.PhysicalLayout actualLayout = analysis.capturePhysicalLayout(id);
                assertThat(actualLayout).isEqualTo(layout);
            }

            @Override
            public String toString() {
                return String.format(
                        "Labels %s->%s : Properties %s->%s",
                        labelsBefore, labelsAfter, propertiesBefore, propertiesAfter);
            }
        };
        return DynamicTest.dynamicTest(test.toString(), test);
    }

    private static int numData(RecordType type) {
        return switch (type) {
            case NONE -> 0;
            case X1 -> 3;
            case XD -> 300;
            case DENSE -> 3000;
            case HUGE -> throw new IllegalArgumentException("Unexpected type: " + type);
        };
    }
}
