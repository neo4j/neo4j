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

import static java.lang.Integer.min;
import static java.util.Arrays.asList;
import static java.util.Collections.emptyList;
import static java.util.Collections.emptySet;
import static java.util.Collections.singleton;
import static java.util.Collections.singletonList;
import static java.util.stream.Collectors.toMap;
import static org.apache.commons.lang3.ArrayUtils.EMPTY_INT_ARRAY;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.eclipse.collections.impl.tuple.primitive.PrimitiveTuples.pair;
import static org.junit.jupiter.params.provider.Arguments.arguments;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.atMostOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.neo4j.common.EntityType.NODE;
import static org.neo4j.common.EntityType.RELATIONSHIP;
import static org.neo4j.internal.blockformat.BlockLimitations.MAX_COLOCATED_RELATIONSHIP_PROPERTIES_DATA_BYTE_SIZE;
import static org.neo4j.internal.blockformat.BlockStorageEngineForTest.TransactionContext;
import static org.neo4j.internal.blockformat.BlockStorageEngineForTest.createAndApplyTransactions;
import static org.neo4j.internal.blockformat.BlockStorageEngineForTest.createTransaction;
import static org.neo4j.internal.blockformat.BlockStorageEngineForTest.withStoreCursors;
import static org.neo4j.internal.helpers.collection.Iterators.asSet;
import static org.neo4j.internal.schema.IndexPrototype.forSchema;
import static org.neo4j.internal.schema.SchemaDescriptors.ANY_TOKEN_NODE_SCHEMA_DESCRIPTOR;
import static org.neo4j.internal.schema.SchemaDescriptors.ANY_TOKEN_RELATIONSHIP_SCHEMA_DESCRIPTOR;
import static org.neo4j.io.pagecache.context.CursorContext.NULL_CONTEXT;
import static org.neo4j.kernel.impl.api.FlatRelationshipModifications.creations;
import static org.neo4j.kernel.impl.api.FlatRelationshipModifications.deletions;
import static org.neo4j.kernel.impl.api.FlatRelationshipModifications.singleCreate;
import static org.neo4j.kernel.impl.api.FlatRelationshipModifications.singleDelete;
import static org.neo4j.memory.EmptyMemoryTracker.INSTANCE;
import static org.neo4j.storageengine.api.PropertySelection.ALL_PROPERTIES;
import static org.neo4j.storageengine.api.RelationshipSelection.ALL_RELATIONSHIPS;
import static org.neo4j.storageengine.api.RelationshipSelection.selection;
import static org.neo4j.test.Race.throwing;
import static org.neo4j.token.api.TokenConstants.ANY_RELATIONSHIP_TYPE;
import static org.neo4j.values.storable.Values.NO_VALUE;
import static org.neo4j.values.storable.Values.byteArray;
import static org.neo4j.values.storable.Values.doubleValue;
import static org.neo4j.values.storable.Values.intValue;
import static org.neo4j.values.storable.Values.longValue;
import static org.neo4j.values.storable.Values.stringValue;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Function;
import java.util.function.LongPredicate;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.apache.commons.lang3.ArrayUtils;
import org.apache.commons.lang3.mutable.MutableBoolean;
import org.apache.commons.lang3.mutable.MutableInt;
import org.apache.commons.lang3.mutable.MutableLong;
import org.apache.commons.lang3.mutable.MutableObject;
import org.apache.commons.lang3.tuple.Pair;
import org.eclipse.collections.api.list.primitive.MutableLongList;
import org.eclipse.collections.api.map.primitive.IntObjectMap;
import org.eclipse.collections.api.map.primitive.MutableIntObjectMap;
import org.eclipse.collections.api.map.primitive.MutableLongBooleanMap;
import org.eclipse.collections.api.map.primitive.MutableLongObjectMap;
import org.eclipse.collections.api.set.primitive.ImmutableIntSet;
import org.eclipse.collections.api.set.primitive.IntSet;
import org.eclipse.collections.api.set.primitive.MutableIntSet;
import org.eclipse.collections.api.set.primitive.MutableLongSet;
import org.eclipse.collections.api.tuple.primitive.IntIntPair;
import org.eclipse.collections.impl.factory.primitive.IntLists;
import org.eclipse.collections.impl.factory.primitive.IntObjectMaps;
import org.eclipse.collections.impl.factory.primitive.IntSets;
import org.eclipse.collections.impl.factory.primitive.LongBooleanMaps;
import org.eclipse.collections.impl.factory.primitive.LongLists;
import org.eclipse.collections.impl.factory.primitive.LongObjectMaps;
import org.eclipse.collections.impl.factory.primitive.LongSets;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestFactory;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.neo4j.common.Subject;
import org.neo4j.graphdb.Direction;
import org.neo4j.graphdb.NotFoundException;
import org.neo4j.index.internal.gbptree.DataTreeNotFoundException;
import org.neo4j.internal.blockformat.BlockAnalysis.RecordType;
import org.neo4j.internal.blockformat.dense.DenseRelationshipCursor;
import org.neo4j.internal.helpers.collection.Iterables;
import org.neo4j.internal.helpers.collection.Iterators;
import org.neo4j.internal.schema.ConstraintDescriptor;
import org.neo4j.internal.schema.ConstraintType;
import org.neo4j.internal.schema.IndexDescriptor;
import org.neo4j.internal.schema.IndexPrototype;
import org.neo4j.internal.schema.IndexType;
import org.neo4j.internal.schema.SchemaDescriptor;
import org.neo4j.internal.schema.SchemaDescriptors;
import org.neo4j.internal.schema.SchemaRule;
import org.neo4j.internal.schema.constraints.ConstraintDescriptorFactory;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.kernel.KernelVersion;
import org.neo4j.kernel.impl.api.FlatRelationshipModifications;
import org.neo4j.kernel.impl.api.FlatRelationshipModifications.RelationshipData;
import org.neo4j.memory.EmptyMemoryTracker;
import org.neo4j.storageengine.api.DirectedTypes;
import org.neo4j.storageengine.api.IndexEntryUpdate;
import org.neo4j.storageengine.api.IndexUpdateListener;
import org.neo4j.storageengine.api.LazyValueIndexEntryUpdate;
import org.neo4j.storageengine.api.PropertyKeyValue;
import org.neo4j.storageengine.api.PropertySelection;
import org.neo4j.storageengine.api.RelationshipDirection;
import org.neo4j.storageengine.api.RelationshipSelection;
import org.neo4j.storageengine.api.StorageCommand;
import org.neo4j.storageengine.api.StorageEngineTransaction;
import org.neo4j.storageengine.api.StorageEntityCursor;
import org.neo4j.storageengine.api.StorageNodeCursor;
import org.neo4j.storageengine.api.StorageProperty;
import org.neo4j.storageengine.api.StoragePropertyCursor;
import org.neo4j.storageengine.api.StorageReader;
import org.neo4j.storageengine.api.StorageRelationshipTraversalCursor;
import org.neo4j.storageengine.api.TokenIndexEntryUpdate;
import org.neo4j.storageengine.api.TransactionApplicationMode;
import org.neo4j.storageengine.api.cursor.CursorType;
import org.neo4j.storageengine.api.cursor.StoreCursors;
import org.neo4j.storageengine.util.EagerDegrees;
import org.neo4j.storageengine.util.SingleDegree;
import org.neo4j.test.Race;
import org.neo4j.values.storable.ByteArray;
import org.neo4j.values.storable.IntValue;
import org.neo4j.values.storable.StringValue;
import org.neo4j.values.storable.Value;
import org.neo4j.values.storable.Values;

/**
 * Focus of this test is to verify that creating and applying commands via {@link BlockStorageEngine} surface works.
 */
class BlockStorageEngineGraphWritesIT extends AbstractBlockStorageEngineTest {
    private static final SchemaDescriptor NODE_INDEX_SCHEMA = SchemaDescriptors.forLabel(5, 10);
    private static final SchemaDescriptor RELATIONSHIP_INDEX_SCHEMA = SchemaDescriptors.forRelType(7, 11);
    private static final SchemaDescriptor RELATIONSHIP_INDEX_SCHEMA_NOT_USED_FOR_VALIDATING_UPDATES =
            SchemaDescriptors.forRelType(RELATIONSHIP_INDEX_SCHEMA.getRelTypeId(), 27);
    private static final SchemaDescriptor COMPOSITE_NODE_INDEX_SCHEMA =
            SchemaDescriptors.forLabel(NODE_INDEX_SCHEMA.getLabelId(), 27, 28);
    private static final SchemaDescriptor COMPOSITE_RELATIONSHIP_INDEX_SCHEMA =
            SchemaDescriptors.forRelType(RELATIONSHIP_INDEX_SCHEMA.getRelTypeId(), 27, 28);
    // Yes this is fulltext and we are testing with non-text values. That filtering of index updates
    // happens on a lower level so in this test it's fine
    private static final SchemaDescriptor COMPOSITE_PARTIAL_RELATIONSHIP_INDEX_SCHEMA =
            SchemaDescriptors.forSemanticSearch(
                    RELATIONSHIP, new int[] {RELATIONSHIP_INDEX_SCHEMA.getRelTypeId()}, new int[] {27, 28});

    @Test
    void shouldCreateNodeWithLabelsPropertiesAndRelationships() throws Exception {
        // given
        long nodeId1 = 1;
        long nodeId2 = 2;
        IntSet labelIds = IntSets.immutable.of(1, 3, 6);
        Set<StorageProperty> nodeProperties =
                asSet(new PropertyKeyValue(1, intValue(101)), new PropertyKeyValue(2, stringValue("abc")));
        Set<StorageProperty> relationshipProperties = asSet(new PropertyKeyValue(5, intValue(202)));
        Set<RelationshipData> relationships = new HashSet<>();

        // when
        createAndApplyTransaction((target, ctx, cursors) -> {
            target.visitCreatedNode(nodeId1);
            target.visitNodeLabelChanges(nodeId1, labelIds, IntSets.immutable.empty());
            target.visitCreatedNode(nodeId2);
            target.visitNodePropertyChanges(nodeId1, nodeProperties, IntSets.immutable.empty());
            relationships.add(relationship(99, nodeId1, nodeId2, relationshipProperties, ctx));
            relationships.forEach(r -> createRelationship(target, r));
        });

        // then
        assertContentsOfNode(nodeId1, labelIds, nodeProperties, relationships);
    }

    @Test
    void shouldAddDataToExistingNode() throws Exception {
        // given
        long nodeId1 = 1;
        long nodeId2 = 2;
        MutableIntSet labelIds = IntSets.mutable.of(1);
        Set<StorageProperty> nodeProperties = asSet(new PropertyKeyValue(1, intValue(101)));
        createAndApplyTransaction((target, ctx, cursors) -> {
            target.visitCreatedNode(nodeId1);
            target.visitCreatedNode(nodeId2);
            target.visitNodeLabelChanges(nodeId1, labelIds, IntSets.immutable.empty());
            target.visitNodePropertyChanges(nodeId1, nodeProperties, IntSets.immutable.empty());
        });
        assertContentsOfNode(nodeId1, labelIds, nodeProperties, emptySet());

        // when
        Set<StorageProperty> relationshipProperties = asSet(new PropertyKeyValue(5, intValue(202)));
        Set<RelationshipData> relationships = new HashSet<>();
        createAndApplyTransaction((target, ctx, cursors) -> {
            IntSet addedLabels = IntSets.immutable.of(3, 6);
            labelIds.addAll(addedLabels);
            target.visitNodeLabelChanges(nodeId1, addedLabels, IntSets.immutable.empty());
            Set<StorageProperty> addedNodeProperties = asSet(new PropertyKeyValue(2, longValue(202)));
            target.visitNodePropertyChanges(nodeId1, addedNodeProperties, IntSets.immutable.empty());
            nodeProperties.addAll(addedNodeProperties);
            relationships.add(relationship(99, nodeId1, nodeId2, relationshipProperties, ctx));
            relationships.forEach(r -> createRelationship(target, r));
        });

        // then
        assertContentsOfNode(nodeId1, labelIds, nodeProperties, relationships);
    }

    @Test
    void shouldOverflowIntoLargerRecord() throws Exception {
        // given
        long nodeId = 10;
        IntSet labelIds = IntSets.immutable.of(34, 563);
        Set<StorageProperty> nodeProperties = asSet(
                new PropertyKeyValue(1, intValue(101)),
                new PropertyKeyValue(2, longValue(101101)),
                new PropertyKeyValue(3, doubleValue(101.101)),
                new PropertyKeyValue(7, stringValue("abcdef")));
        Set<RelationshipData> relationships = new HashSet<>();

        // when
        createAndApplyTransaction((target, ctx, cursors) -> {
            target.visitCreatedNode(nodeId);
            target.visitNodeLabelChanges(nodeId, labelIds, IntSets.immutable.empty());
            target.visitNodePropertyChanges(nodeId, nodeProperties, IntSets.immutable.empty());
            for (int i = 0; i < 30; i++) {
                long otherNodeId = nodeId + i + 1;
                int type = i % 3;
                target.visitCreatedNode(otherNodeId);
                relationships.add(createRelationship(target, ctx, nodeId, type, otherNodeId, emptySet()));
            }
        });

        // then
        assertContentsOfNode(nodeId, labelIds, nodeProperties, relationships);
    }

    @Test
    void shouldWriteAndReadRelationships() throws Exception {
        long nodeId = 10;
        Set<RelationshipData> relationships = new HashSet<>();

        createAndApplyTransaction((target, ctx, cursors) -> {
            target.visitCreatedNode(nodeId);
            for (int i = 0; i < 30; i++) {
                long otherNodeId = nodeId + i + 1;
                int type = i % 3;
                target.visitCreatedNode(otherNodeId);
                relationships.add(createRelationship(target, ctx, nodeId, type, otherNodeId, emptySet()));
            }
        });
        assertContentsOfNode(nodeId, IntSets.immutable.empty(), Set.of(), relationships);
    }

    @Test
    void shouldUpdateOverflowedRecord() throws Exception {
        // given
        MutableLong nodeId = new MutableLong();
        IntSet labelIds = IntSets.immutable.of(34, 563);
        Set<StorageProperty> nodeProperties = asSet(
                new PropertyKeyValue(1, intValue(101)),
                new PropertyKeyValue(2, longValue(101101)),
                new PropertyKeyValue(3, doubleValue(101.101)),
                new PropertyKeyValue(7, stringValue("abcdef")));
        Set<RelationshipData> relationships = new HashSet<>();
        createAndApplyTransaction((target, ctx, cursors) -> {
            nodeId.setValue(ctx.reserveNode());
            target.visitCreatedNode(nodeId.longValue());
            target.visitNodeLabelChanges(nodeId.longValue(), labelIds, IntSets.immutable.empty());
            target.visitNodePropertyChanges(nodeId.longValue(), nodeProperties, IntSets.immutable.empty());
            for (int i = 0; i < 20; i++) {
                long otherNodeId = ctx.reserveNode();
                int type = i % 3;
                target.visitCreatedNode(otherNodeId);
                relationships.add(createRelationship(target, ctx, nodeId.longValue(), type, otherNodeId, emptySet()));
            }
        });

        // when
        createAndApplyTransaction((target, ctx, cursors) -> {
            for (int i = 0; i < 5; i++) {
                long otherNodeId = ctx.reserveNode();
                int type = i % 3;
                target.visitCreatedNode(otherNodeId);
                relationships.add(createRelationship(target, ctx, nodeId.longValue(), type, otherNodeId, emptySet()));
            }
        });

        // then
        assertContentsOfNode(nodeId.longValue(), labelIds, nodeProperties, relationships);
    }

    @Test
    void shouldOverflowIntoDenseRepresentation() throws Exception {
        // given
        MutableLong nodeId = new MutableLong();
        ImmutableIntSet labels = IntSets.immutable.of(1, 78, 95);
        Set<StorageProperty> relationshipProperties = asSet(new PropertyKeyValue(123, intValue(5)));
        Set<StorageProperty> nodeProperties = new HashSet<>();

        // when
        Set<RelationshipData> relationships = new HashSet<>();
        createAndApplyTransaction((target, ctx, cursors) -> {
            nodeId.setValue(ctx.reserveNode());
            target.visitCreatedNode(nodeId.longValue());
            target.visitNodeLabelChanges(nodeId.longValue(), labels, IntSets.immutable.empty());
            for (int i = 0; i < 20; i++) {
                nodeProperties.add(new PropertyKeyValue(i, longValue(1L << i)));
            }
            target.visitNodePropertyChanges(nodeId.longValue(), nodeProperties, IntSets.immutable.empty());
            for (int i = 0; i < 1_000; i++) {
                long otherNodeId = ctx.reserveNode();
                target.visitCreatedNode(otherNodeId);
                int type = i % 20;
                relationships.add(
                        createRelationship(target, ctx, nodeId.longValue(), type, otherNodeId, relationshipProperties));
            }
        });

        // then
        assertContentsOfNode(nodeId.longValue(), labels, nodeProperties, relationships);
    }

    @Test
    void shouldAllowLabelsInXL() throws Exception {
        MutableLong nodeId = new MutableLong();
        MutableIntSet labels = IntSets.mutable.empty();
        for (int i = 0; i < 200; i++) // should not fit in x1
        {
            labels.add(i * 5);
        }
        Set<StorageProperty> nodeProperties = new HashSet<>();
        Set<RelationshipData> relationships = new HashSet<>();
        createAndApplyTransaction((target, ctx, cursors) -> {
            nodeId.setValue(ctx.reserveNode());
            target.visitCreatedNode(nodeId.longValue());
            target.visitNodeLabelChanges(nodeId.longValue(), labels, IntSets.immutable.empty());
        });

        assertContentsOfNode(nodeId.longValue(), labels, nodeProperties, relationships);
    }

    @Test
    void shouldAllowPropertiesInXL() throws Exception {
        MutableLong nodeId = new MutableLong();
        Set<StorageProperty> properties = new HashSet<>();
        for (int i = 0; i < 100; i++) // should not fit in x1
        {
            properties.add(new PropertyKeyValue(i, random.nextAlphaNumericTextValue(3, 50)));
        }
        createAndApplyTransaction((target, ctx, cursors) -> {
            nodeId.setValue(ctx.reserveNode());
            target.visitCreatedNode(nodeId.longValue());
            target.visitNodePropertyChanges(nodeId.longValue(), properties, IntSets.immutable.empty());
        });

        assertContentsOfNode(nodeId.longValue(), IntSets.immutable.empty(), properties, emptySet());
    }

    @Test
    void shouldHaveIndexUpdatesWhenLabelsAreInXL() throws Exception {
        MutableLong nodeId = new MutableLong();
        MutableIntSet labels = IntSets.mutable.empty();
        for (int i = 0; i < 200; i++) // should not fit in x1
        {
            labels.add(i * 5);
        }
        labels.add(NODE_INDEX_SCHEMA.getLabelId());

        IntValue afterValue = Values.intValue(77);
        shouldGenerateNodeIndexUpdates(
                (target, ctx, cursors) -> {
                    nodeId.setValue(ctx.reserveNode());
                    target.visitCreatedNode(nodeId.longValue());
                    target.visitNodeLabelChanges(nodeId.longValue(), labels, IntSets.immutable.empty());
                },
                (target, ctx, cursors) -> target.visitNodePropertyChanges(
                        nodeId.longValue(),
                        singleton(new PropertyKeyValue(NODE_INDEX_SCHEMA.getPropertyId(), afterValue)),
                        IntSets.immutable.empty()),
                index -> asSet(lazyValueIndexEntryUpdatesAddFromConstants(nodeId.longValue(), index, afterValue)));
    }

    @Test
    void shouldOverflowIntoLargerLargerAndDense() throws Exception {
        // given
        MutableLong nodeId = new MutableLong();
        ImmutableIntSet labels = IntSets.immutable.of(1, 78, 95);
        Set<StorageProperty> nodeProperties = new HashSet<>();
        Set<RelationshipData> relationships = new HashSet<>();
        createAndApplyTransaction((target, ctx, cursors) -> {
            nodeId.setValue(ctx.reserveNode());
            target.visitCreatedNode(nodeId.longValue());
            target.visitNodeLabelChanges(nodeId.longValue(), labels, IntSets.immutable.empty());
        });

        // when
        MutableLong nextOtherNodeId = new MutableLong(nodeId.longValue() + 1);
        MutableInt nextPropertyKey = new MutableInt();
        for (int i = 0, relationshipsToAdd = 5; i < 5; i++, relationshipsToAdd *= 4) {
            int relationshipCount = relationshipsToAdd;
            createAndApplyTransaction((target, ctx, cursors) -> {
                for (int r = 0; r < relationshipCount; r++) {
                    long otherNodeId = nextOtherNodeId.getAndIncrement();
                    target.visitCreatedNode(otherNodeId);
                    relationships.add(createRelationship(target, ctx, nodeId.longValue(), 0, otherNodeId, emptySet()));
                }
                PropertyKeyValue property = new PropertyKeyValue(nextPropertyKey.getAndIncrement(), intValue(1010));
                target.visitNodePropertyChanges(nodeId.longValue(), singletonList(property), IntSets.immutable.empty());
                nodeProperties.add(property);
            });

            // then
            assertContentsOfNode(nodeId.longValue(), labels, nodeProperties, relationships);
        }
    }

    @Test
    void shouldOverwriteRecordMultipleTimes() throws Exception {
        // given
        long[] nodes = new long[10];
        createAndApplyTransaction((target, ctx, cursors) -> {
            for (int i = 0; i < nodes.length; i++) {
                target.visitCreatedNode(nodes[i] = ctx.reserveNode());
            }
        });

        // when
        MutableLongObjectMap<Set<RelationshipData>> expectedRelationships = LongObjectMaps.mutable.empty();
        for (int i = 0; i < 10; i++) {
            createAndApplyTransaction((target, ctx, cursors) -> {
                for (int j = 0; j < nodes.length || expectedRelationships.size() < nodes.length; j++) {
                    long startNode = nodes[random.nextInt(nodes.length)];
                    long endNode = nodes[random.nextInt(nodes.length)];
                    RelationshipData relationship =
                            createRelationship(target, ctx, startNode, random.nextInt(4), endNode, emptySet());
                    expectedRelationships
                            .getIfAbsentPut(startNode, HashSet::new)
                            .add(relationship);
                    expectedRelationships.getIfAbsentPut(endNode, HashSet::new).add(relationship);
                }
            });

            // then
            for (long node : nodes) {
                assertContentsOfNode(node, IntSets.immutable.empty(), emptySet(), expectedRelationships.get(node));
            }
        }
    }

    @Test
    void shouldDeleteRelationshipFromSparseNode() throws Exception {
        shouldDeleteRelationship(2, 20);
    }

    @Test
    void shouldDeleteRelationshipFromDenseNode() throws Exception {
        shouldDeleteRelationship(100, 200);
    }

    private void shouldDeleteRelationship(int atLeastNumRelationships, int atMostNumRelationships) throws Exception {
        // given
        MutableLong nodeId1 = new MutableLong();
        MutableLong nodeId2 = new MutableLong();
        List<RelationshipData> relationships = new ArrayList<>();
        createAndApplyTransaction((target, ctx, cursors) -> {
            nodeId1.setValue(ctx.reserveNode());
            nodeId2.setValue(ctx.reserveNode());
            target.visitCreatedNode(nodeId1.longValue());
            target.visitCreatedNode(nodeId2.longValue());
            int numberOfRelationships = random.nextInt(atLeastNumRelationships, atMostNumRelationships);
            for (int i = 0; i < numberOfRelationships; i++) {
                boolean outgoing = random.nextBoolean();
                relationships.add(createRelationship(
                        target,
                        ctx,
                        outgoing ? nodeId1.longValue() : nodeId2.longValue(),
                        random.nextInt(3),
                        outgoing ? nodeId2.longValue() : nodeId1.longValue(),
                        asSet(new PropertyKeyValue(0, intValue(i)))));
            }
        });

        // when
        createAndApplyTransaction((target, ctx, cursors) ->
                deleteRelationship(target, relationships.remove(random.nextInt(relationships.size()))));

        // then
        assertContentsOfNode(nodeId1.longValue(), IntSets.immutable.empty(), emptySet(), new HashSet<>(relationships));
    }

    @Test
    void shouldGenerateIndexUpdatesOnSmallCreatedNode() throws Exception {
        long nodeId = 123;
        Value value = intValue(98765);
        shouldGenerateNodeIndexUpdates(
                null,
                (target, ctx, cursors) -> {
                    target.visitCreatedNode(nodeId);
                    target.visitNodeLabelChanges(
                            nodeId, IntSets.immutable.of(NODE_INDEX_SCHEMA.getLabelId()), IntSets.immutable.empty());
                    target.visitNodePropertyChanges(
                            nodeId,
                            singleton(new PropertyKeyValue(NODE_INDEX_SCHEMA.getPropertyId(), value)),
                            IntSets.immutable.empty());
                },
                index -> asSet(lazyValueIndexEntryUpdatesAddFromConstants(nodeId, index, value)));
    }

    @Test
    void shouldGenerateIndexUpdatesOnCreatedRelationship() throws Exception {
        long nodeId1 = 1;
        long nodeId2 = 2;
        Value value = intValue(98765);
        MutableLong relId = new MutableLong();
        shouldGenerateRelationshipIndexUpdates(
                null,
                (target, ctx, cursors) -> {
                    target.visitCreatedNode(nodeId1);
                    target.visitCreatedNode(nodeId2);
                    relId.setValue(ctx.reserveRelationship(
                            nodeId1, nodeId2, RELATIONSHIP_INDEX_SCHEMA.getRelTypeId(), true, true));
                    target.visitRelationshipModifications(singleCreate(
                            relId.getValue(),
                            RELATIONSHIP_INDEX_SCHEMA.getRelTypeId(),
                            nodeId1,
                            nodeId2,
                            List.of(new PropertyKeyValue(RELATIONSHIP_INDEX_SCHEMA.getPropertyId(), value))));
                },
                index -> asSet(lazyValueIndexEntryUpdatesAddFromConstants(relId.getValue(), index, value)));
    }

    @Test
    void shouldGenerateRelationshipIndexUpdatesOnMissingRelationshipTypeLookupIndex() throws Exception {
        // given
        try (var reader = storageEngine.newReader()) {
            var relationshipTypeLookupIndexDescriptor =
                    reader.indexGetForSchemaAndType(ANY_TOKEN_RELATIONSHIP_SCHEMA_DESCRIPTOR, IndexType.LOOKUP);
            createAndApplyTransaction(
                    (target, context, storeCursors) -> target.visitRemovedIndex(relationshipTypeLookupIndexDescriptor));
        }
        var relationshipIndex = createIndex(RELATIONSHIP_INDEX_SCHEMA);

        // when/then
        var relationshipId = new MutableLong();
        shouldGenerateRelationshipIndexUpdates(
                null,
                (target, ctx, cursors) -> {
                    var nodeId = ctx.reserveNode();
                    target.visitCreatedNode(nodeId);
                    var properties = properties(RELATIONSHIP_INDEX_SCHEMA.getPropertyId(), stringValue("test"));
                    var relationship =
                            relationship(RELATIONSHIP_INDEX_SCHEMA.getRelTypeId(), nodeId, nodeId, properties, ctx);
                    target.visitRelationshipModifications(creations(relationship));
                    relationshipId.setValue(relationship.id());
                },
                index -> Set.of(lazyValueIndexEntryUpdatesAddFromConstants(
                        relationshipId.longValue(), relationshipIndex, stringValue("test"))));
    }

    private static Stream<Arguments> updateAndCreatedRelationshipIndexPermutations() {
        List<Arguments> permutations = new ArrayList<>();
        for (int numExistingRelationships : new int[] {10, 1_000}) {
            for (LongPredicate createdRelOtherNodeSelector :
                    new LongPredicate[] {named(diff -> diff > 0, "after"), named(diff -> diff < 0, "before")}) {
                permutations.add(Arguments.of(numExistingRelationships, createdRelOtherNodeSelector));
            }
        }
        return permutations.stream();
    }

    @ParameterizedTest
    @MethodSource("updateAndCreatedRelationshipIndexPermutations")
    void shouldGenerateRelationshipIndexUpdateForCreatedRelWithOtherUpdatedRelOfSameType(
            int numExistingRelationships, LongPredicate createdRelOtherNodeSelector) throws Exception {
        // given
        var relationshipIndex = createIndex(RELATIONSHIP_INDEX_SCHEMA);
        var indexTypeId = RELATIONSHIP_INDEX_SCHEMA.getRelTypeId();
        var indexKeyId = RELATIONSHIP_INDEX_SCHEMA.getPropertyId();
        var otherKeyId = indexKeyId + 1;
        var nodeId = new MutableLong();
        var otherNodeIds = LongLists.mutable.empty();
        var existingRelationships = new ArrayList<RelationshipData>();
        var nextValue = new MutableInt();
        var expectedIndexUpdates = new HashSet<IndexEntryUpdate>();

        // when/then
        shouldGenerateIndexUpdates(
                relationshipIndex,
                (target, ctx, cursors) -> {
                    nodeId.setValue(createNode(target, ctx));
                    for (int i = 0; i < 10; i++) {
                        otherNodeIds.add(createNode(target, ctx));
                    }
                    for (int i = 0; i < numExistingRelationships; i++) {
                        existingRelationships.add(createRelationship(
                                target,
                                ctx,
                                nodeId.longValue(),
                                indexTypeId,
                                otherNodeIds.get(i % otherNodeIds.size()),
                                properties(indexKeyId, intValue(nextValue.getAndIncrement()))));
                    }
                },
                (target, ctx, cursors) -> {
                    var lowestEndNodeOfExistingRelationships = existingRelationships.stream()
                            .mapToLong(RelationshipData::endNode)
                            .min()
                            .orElseThrow();
                    var updatedRelationship = existingRelationships.stream()
                            .filter(r -> r.endNode() > lowestEndNodeOfExistingRelationships)
                            .findFirst()
                            .orElseThrow();

                    updateRelationship(
                            target,
                            updatedRelationship,
                            properties(otherKeyId, stringValue("abc")),
                            IntSets.immutable.empty());

                    var createdRelationship = createRelationship(
                            target,
                            ctx,
                            nodeId.longValue(),
                            indexTypeId,
                            otherNodeIds
                                    .primitiveStream()
                                    .filter(id -> createdRelOtherNodeSelector.test(id - updatedRelationship.endNode()))
                                    .findFirst()
                                    .orElseThrow(),
                            properties(indexKeyId, intValue(nextValue.getAndIncrement())));
                    expectedIndexUpdates.add(lazyValueIndexEntryUpdatesAddFromConstants(
                            createdRelationship.id(),
                            relationshipIndex,
                            createdRelationship
                                    .addedProperties()
                                    .iterator()
                                    .next()
                                    .value()));
                },
                index -> expectedIndexUpdates);
    }

    @Test
    void shouldGenerateIndexUpdatesOnSmallUpdatedNode_Update() throws Exception {
        long nodeId = 123;
        Value beforeValue = intValue(98765);
        Value afterValue = intValue(56789);
        shouldGenerateNodeIndexUpdates(
                (target, ctx, cursors) -> {
                    target.visitCreatedNode(nodeId);
                    target.visitNodeLabelChanges(
                            nodeId, IntSets.immutable.of(NODE_INDEX_SCHEMA.getLabelId()), IntSets.immutable.empty());
                    target.visitNodePropertyChanges(
                            nodeId,
                            singleton(new PropertyKeyValue(NODE_INDEX_SCHEMA.getPropertyId(), beforeValue)),
                            IntSets.immutable.empty());
                },
                (target, ctx, cursors) -> target.visitNodePropertyChanges(
                        nodeId,
                        singleton(new PropertyKeyValue(NODE_INDEX_SCHEMA.getPropertyId(), afterValue)),
                        IntSets.immutable.empty()),
                index -> asSet(lazyValueIndexEntryUpdatesChangeFromConstants(
                        nodeId, index, new Value[] {beforeValue}, new Value[] {afterValue})));
    }

    @ParameterizedTest
    @CsvSource(value = {"false,false", "false,true", "true,false", "true,true"})
    void shouldNotGenerateIndexUpdatesOnIdenticalPropertyUpdate(boolean bigProperty, boolean huge) throws Exception {
        long nodeId = 123;
        Value value = bigProperty ? stringValue("A long string!".repeat(100)) : intValue(98765);
        var tx = shouldGenerateNodeIndexUpdates(
                (target, ctx, cursors) -> {
                    target.visitCreatedNode(nodeId);
                    target.visitNodeLabelChanges(
                            nodeId, IntSets.immutable.of(NODE_INDEX_SCHEMA.getLabelId()), IntSets.immutable.empty());
                    List<StorageProperty> properties = new ArrayList<>();
                    properties.add(new PropertyKeyValue(NODE_INDEX_SCHEMA.getPropertyId(), value));
                    if (huge) {
                        for (int i = 1; i < 10000; i++) {
                            properties.add(new PropertyKeyValue(NODE_INDEX_SCHEMA.getPropertyId() + i, intValue(0)));
                        }
                    }
                    target.visitNodePropertyChanges(nodeId, properties, IntSets.immutable.empty());
                },
                (target, ctx, cursors) -> target.visitNodePropertyChanges(
                        nodeId,
                        singleton(new PropertyKeyValue(NODE_INDEX_SCHEMA.getPropertyId(), value)),
                        IntSets.immutable.empty()),
                index -> Collections.emptySet());
        assertThat(tx.commandBatch().commandCount()).isEqualTo(1);
    }

    @ParameterizedTest
    @CsvSource(value = {"false,false", "false,true", "true,false", "true,true"})
    void shouldNotGenerateIndexUpdatesOnIdenticalPropertyUpdateOnRelationship(boolean bigProperty, boolean huge)
            throws Exception {
        long nodeId1 = 1;
        long nodeId2 = 2;
        Value value = bigProperty ? stringValue("A long string!".repeat(100)) : intValue(98765);
        MutableLong relId = new MutableLong();
        var tx = shouldGenerateRelationshipIndexUpdates(
                (target, ctx, cursors) -> {
                    target.visitCreatedNode(nodeId1);
                    target.visitCreatedNode(nodeId2);
                    relId.setValue(ctx.reserveRelationship(
                            nodeId1, nodeId2, RELATIONSHIP_INDEX_SCHEMA.getRelTypeId(), true, true));
                    List<StorageProperty> properties = new ArrayList<>();
                    properties.add(new PropertyKeyValue(RELATIONSHIP_INDEX_SCHEMA.getPropertyId(), value));
                    if (huge) {
                        for (int i = 1; i < 10000; i++) {
                            properties.add(
                                    new PropertyKeyValue(RELATIONSHIP_INDEX_SCHEMA.getPropertyId() + i, intValue(0)));
                        }
                    }
                    target.visitRelationshipModifications(singleCreate(
                            relId.getValue(), RELATIONSHIP_INDEX_SCHEMA.getRelTypeId(), nodeId1, nodeId2, properties));
                },
                (target, ctx, cursors) -> {
                    updateRelationship(
                            target,
                            relId.getValue(),
                            RELATIONSHIP_INDEX_SCHEMA.getRelTypeId(),
                            nodeId1,
                            nodeId2,
                            List.of(new PropertyKeyValue(RELATIONSHIP_INDEX_SCHEMA.getPropertyId(), value)),
                            IntSets.mutable.empty());
                },
                index -> Collections.emptySet());

        assertThat(tx.commandBatch().commandCount()).isEqualTo(2);
    }

    @Test
    void shouldNotGenerateX1XDUpdatesOnIdenticalPropertyUpdateForNode() throws Exception {
        long nodeId = 123;
        Value value = intValue(98765);
        createAndApplyTransaction((target, context, storeCursors) -> {
            target.visitCreatedNode(nodeId);
            List<StorageProperty> properties = new ArrayList<>();
            properties.add(new PropertyKeyValue(0, value));
            for (int i = 1; i < 60; i++) {
                properties.add(new PropertyKeyValue(i, intValue(0)));
            }
            target.visitNodePropertyChanges(nodeId, properties, IntSets.immutable.empty());
        });

        var tx = createAndApplyTransaction((target, context, storeCursors) -> {
            target.visitNodePropertyChanges(
                    nodeId, singleton(new PropertyKeyValue(0, value)), IntSets.immutable.empty());
        });

        List<StorageCommand> commands = Iterators.asList(tx.commandBatch().iterator());
        assertThat(commands).hasSize(1).hasOnlyElementsOfType(NodeCommand.class);
        assertThat(((NodeCommand) commands.get(0)).x1()).isNull();
        assertThat(((NodeCommand) commands.get(0)).xd()).isNull();
    }

    @Test
    void shouldNotGenerateX1XDUpdatesOnIdenticalPropertyUpdateForRel() throws Exception {
        long nodeId1 = 123;
        long nodeId2 = 124;
        Value value = intValue(98765);
        MutableLong relId = new MutableLong();

        createAndApplyTransaction((target, context, storeCursors) -> {
            target.visitCreatedNode(nodeId1);
            target.visitCreatedNode(nodeId2);
            relId.setValue(context.reserveRelationship(nodeId1, nodeId2, 0, true, true));
            List<StorageProperty> properties = new ArrayList<>();
            properties.add(new PropertyKeyValue(0, value));
            for (int i = 1; i < 60; i++) {
                properties.add(new PropertyKeyValue(i, intValue(0)));
            }
            target.visitRelationshipModifications(singleCreate(relId.getValue(), 0, nodeId1, nodeId2, properties));
        });

        var tx = createAndApplyTransaction((target, context, storeCursors) -> {
            updateRelationship(
                    target,
                    relId.getValue(),
                    0,
                    nodeId1,
                    nodeId2,
                    List.of(new PropertyKeyValue(0, value)),
                    IntSets.mutable.empty());
        });

        List<StorageCommand> commands = Iterators.asList(tx.commandBatch().iterator());
        assertThat(commands).hasSize(2).hasOnlyElementsOfType(RelationshipsCommand.class);
        assertThat(((RelationshipsCommand) commands.get(0)).x1()).isNull();
        assertThat(((RelationshipsCommand) commands.get(0)).xd()).isNull();
        assertThat(((RelationshipsCommand) commands.get(1)).x1()).isNull();
        assertThat(((RelationshipsCommand) commands.get(1)).xd()).isNull();
    }

    @Test
    void shouldNotGenerateDenseUpdatesOnIdenticalPropertyUpdateForRel() throws Exception {
        long nodeId1 = 123;
        long nodeId2 = 124;
        Value value = intValue(98765);
        MutableLong relId = new MutableLong();

        createAndApplyTransaction((target, context, storeCursors) -> {
            target.visitCreatedNode(nodeId1);
            target.visitCreatedNode(nodeId2);
            relId.setValue(context.reserveRelationship(nodeId1, nodeId2, 0, true, true));
            List<StorageProperty> properties = new ArrayList<>();
            properties.add(new PropertyKeyValue(0, value));
            for (int i = 1; i < 60; i++) {
                properties.add(new PropertyKeyValue(i, intValue(0)));
            }
            target.visitRelationshipModifications(singleCreate(relId.getValue(), 0, nodeId1, nodeId2, properties));
            for (int i = 0; i < 1000; i++) {
                target.visitRelationshipModifications(singleCreate(
                        context.reserveRelationship(nodeId1, nodeId2, 0, true, true), 0, nodeId1, nodeId2, properties));
            }
        });

        var tx = createAndApplyTransaction((target, context, storeCursors) -> {
            updateRelationship(
                    target,
                    relId.getValue(),
                    0,
                    nodeId1,
                    nodeId2,
                    List.of(new PropertyKeyValue(0, value)),
                    IntSets.mutable.empty());
        });

        List<StorageCommand> commands = Iterators.asList(tx.commandBatch().iterator());
        assertThat(commands).hasSize(2).hasOnlyElementsOfType(RelationshipsCommand.class);
        assertThat(((RelationshipsCommand) commands.get(0)).denseRelationships).isNullOrEmpty();
        assertThat(((RelationshipsCommand) commands.get(1)).denseRelationships).isNullOrEmpty();
    }

    @Test
    void shouldTreatIdenticalPropertyForNodeAsUpdateOnOldKernelVersion() throws Exception {
        long nodeId = 123;
        Value value = intValue(98765);

        createAndApplyTransaction(KernelVersion.V2025_11, (target, context, storeCursors) -> {
            target.visitCreatedNode(nodeId);
            target.visitNodePropertyChanges(
                    nodeId, singleton(new PropertyKeyValue(0, value)), IntSets.immutable.empty());
        });

        var tx = createAndApplyTransaction(KernelVersion.V2025_11, (target, context, storeCursors) -> {
            target.visitNodePropertyChanges(
                    nodeId, singleton(new PropertyKeyValue(0, value)), IntSets.immutable.empty());
        });

        List<StorageCommand> commands = Iterators.asList(tx.commandBatch().iterator());
        assertThat(commands).hasSize(1).hasOnlyElementsOfType(NodeCommand.class);
        assertThat(((NodeCommand) commands.get(0)).x1()).isNotNull();
    }

    @Test
    void shouldTreatIdenticalPropertyForRelationshipAsUpdateOnOldKernelVersion() throws Exception {
        long nodeId1 = 123;
        long nodeId2 = 124;
        Value value = intValue(98765);
        MutableLong relId = new MutableLong();

        createAndApplyTransaction(KernelVersion.V2025_11, (target, context, storeCursors) -> {
            target.visitCreatedNode(nodeId1);
            target.visitCreatedNode(nodeId2);
            relId.setValue(context.reserveRelationship(nodeId1, nodeId2, 0, true, true));
            target.visitRelationshipModifications(
                    singleCreate(relId.getValue(), 0, nodeId1, nodeId2, List.of(new PropertyKeyValue(0, value))));
        });

        var tx = createAndApplyTransaction(KernelVersion.V2025_11, (target, context, storeCursors) -> {
            updateRelationship(
                    target,
                    relId.getValue(),
                    0,
                    nodeId1,
                    nodeId2,
                    List.of(new PropertyKeyValue(0, value)),
                    IntSets.mutable.empty());
        });

        List<StorageCommand> commands = Iterators.asList(tx.commandBatch().iterator());
        assertThat(commands).hasSize(2).hasOnlyElementsOfType(RelationshipsCommand.class);
        assertThat(((RelationshipsCommand) commands.get(0)).x1()).isNotNull();
        assertThat(((RelationshipsCommand) commands.get(1)).x1()).isNotNull();
    }

    @Test
    void shouldGenerateIndexUpdatesOnUpdatedRelationship() throws Exception {
        long nodeId1 = 1;
        long nodeId2 = 2;
        Value beforeValue = intValue(98765);
        Value afterValue = intValue(56789);
        MutableLong relId = new MutableLong();
        shouldGenerateRelationshipIndexUpdates(
                (target, ctx, cursors) -> {
                    target.visitCreatedNode(nodeId1);
                    target.visitCreatedNode(nodeId2);
                    relId.setValue(ctx.reserveRelationship(
                            nodeId1, nodeId2, RELATIONSHIP_INDEX_SCHEMA.getRelTypeId(), true, true));
                    target.visitRelationshipModifications(singleCreate(
                            relId.getValue(),
                            RELATIONSHIP_INDEX_SCHEMA.getRelTypeId(),
                            nodeId1,
                            nodeId2,
                            List.of(new PropertyKeyValue(RELATIONSHIP_INDEX_SCHEMA.getPropertyId(), beforeValue))));
                },
                (target, ctx, cursors) -> {
                    updateRelationship(
                            target,
                            relId.getValue(),
                            RELATIONSHIP_INDEX_SCHEMA.getRelTypeId(),
                            nodeId1,
                            nodeId2,
                            List.of(new PropertyKeyValue(RELATIONSHIP_INDEX_SCHEMA.getPropertyId(), afterValue)),
                            IntSets.mutable.empty());
                },
                index -> asSet(lazyValueIndexEntryUpdatesChangeFromConstants(
                        relId.getValue(), index, new Value[] {beforeValue}, new Value[] {afterValue})));
    }

    @Test
    void shouldGenerateIndexUpdatesOnEveryNewRelationship() throws Exception {
        var nodeId = new MutableLong();
        var relId = new MutableLong();
        createAndApplyTransaction((target, ctx, cursors) -> {
            // Create the node of interest
            nodeId.setValue(ctx.reserveNode());
            target.visitCreatedNode(nodeId.longValue());
            // Create index
            createIndex(RELATIONSHIP_INDEX_SCHEMA);
        });
        // Check that index updates are generated when adding new relationships from the node from 0 relationships to a
        // bit dense
        for (int i = 0; i < MutableRelationships.MAX_SPARSE_RELS_PER_TYPE + 10; i++) {
            var propertyValue = intValue(i);
            shouldGenerateRelationshipIndexUpdates(
                    (target, ctx, cursors) -> {},
                    (target, ctx, cursors) -> {
                        // A new node
                        var otherNodeId = ctx.reserveNode();
                        target.visitCreatedNode(otherNodeId);
                        // A new relationship from the node of interest to the new node
                        relId.setValue(ctx.reserveRelationship(
                                nodeId.getValue(), otherNodeId, RELATIONSHIP_INDEX_SCHEMA.getRelTypeId(), false, true));
                        target.visitRelationshipModifications(singleCreate(
                                relId.getValue(),
                                RELATIONSHIP_INDEX_SCHEMA.getRelTypeId(),
                                nodeId.getValue(),
                                otherNodeId,
                                List.of(new PropertyKeyValue(
                                        RELATIONSHIP_INDEX_SCHEMA.getPropertyId(), propertyValue))));
                    },
                    index -> asSet(lazyValueIndexEntryUpdatesAddFromConstants(
                            relId.getValue(), index, new Value[] {propertyValue})));
        }
    }

    @Test
    void shouldGenerateIndexUpdatesOnSmallUpdatedNode_Remove() throws Exception {
        long nodeId = 123;
        Value value = intValue(98765);
        shouldGenerateNodeIndexUpdates(
                (target, ctx, cursors) -> {
                    target.visitCreatedNode(nodeId);
                    target.visitNodeLabelChanges(
                            nodeId, IntSets.immutable.of(NODE_INDEX_SCHEMA.getLabelId()), IntSets.immutable.empty());
                    target.visitNodePropertyChanges(
                            nodeId,
                            singleton(new PropertyKeyValue(NODE_INDEX_SCHEMA.getPropertyId(), value)),
                            IntSets.immutable.empty());
                },
                (target, ctx, cursors) -> {
                    target.visitNodePropertyChanges(
                            nodeId, emptyList(), IntSets.immutable.of(NODE_INDEX_SCHEMA.getPropertyId()));
                },
                index -> asSet(lazyValueIndexEntryUpdatesRemoveFromConstants(nodeId, index, value)));
    }

    @Test
    void shouldGenerateIndexUpdatesOnSmallNodeRemoved() throws Exception {
        long nodeId = 123;
        Value value = intValue(98765);
        shouldGenerateNodeIndexUpdates(
                (target, ctx, cursors) -> {
                    target.visitCreatedNode(nodeId);
                    target.visitNodeLabelChanges(
                            nodeId, IntSets.immutable.of(NODE_INDEX_SCHEMA.getLabelId()), IntSets.immutable.empty());
                    target.visitNodePropertyChanges(
                            nodeId,
                            singleton(new PropertyKeyValue(NODE_INDEX_SCHEMA.getPropertyId(), value)),
                            IntSets.immutable.empty());
                },
                (target, ctx, cursors) -> {
                    target.visitDeletedNode(nodeId);
                },
                index -> asSet(lazyValueIndexEntryUpdatesRemoveFromConstants(nodeId, index, value)));
    }

    @Test
    void shouldGenerateNodeIndexUpdatesOnChangePropertyAndRemoveLabel() throws Exception {
        var nodeId = 123L;
        var labelId = NODE_INDEX_SCHEMA.getLabelId();
        var keyId = NODE_INDEX_SCHEMA.getPropertyId();
        var otherKey1 = NODE_INDEX_SCHEMA.getPropertyId() - 1;
        var otherKey2 = NODE_INDEX_SCHEMA.getPropertyId() + 1;
        var otherValue = stringValue("def");
        var value1 = intValue(98765);
        var value2 = intValue(98766);
        createIndex(SchemaDescriptors.forLabel(labelId, otherKey2), "other1", 88);
        createIndex(SchemaDescriptors.forLabel(labelId, otherKey1, otherKey2), "other2", 99);
        shouldGenerateNodeIndexUpdates(
                (target, ctx, cursors) -> {
                    target.visitCreatedNode(nodeId);
                    target.visitNodeLabelChanges(nodeId, IntSets.immutable.of(labelId), IntSets.immutable.empty());
                    target.visitNodePropertyChanges(
                            nodeId,
                            List.of(new PropertyKeyValue(keyId, value1), new PropertyKeyValue(otherKey2, otherValue)),
                            IntSets.immutable.empty());
                },
                (target, ctx, cursors) -> {
                    target.visitNodeLabelChanges(nodeId, IntSets.immutable.empty(), IntSets.immutable.of(labelId));
                    target.visitNodePropertyChanges(
                            nodeId, List.of(new PropertyKeyValue(keyId, value2)), IntSets.immutable.empty());
                },
                index -> asSet(lazyValueIndexEntryUpdatesRemoveFromConstants(nodeId, index, value1)));
    }

    @Test
    void shouldGenerateIndexUpdatesOnDeletedRelationship() throws Exception {
        long nodeId1 = 1;
        long nodeId2 = 2;
        Value value = intValue(98765);
        MutableLong relId = new MutableLong();
        shouldGenerateRelationshipIndexUpdates(
                (target, ctx, cursors) -> {
                    target.visitCreatedNode(nodeId1);
                    target.visitCreatedNode(nodeId2);
                    relId.setValue(ctx.reserveRelationship(
                            nodeId1, nodeId2, RELATIONSHIP_INDEX_SCHEMA.getRelTypeId(), true, true));
                    target.visitRelationshipModifications(singleCreate(
                            relId.getValue(),
                            RELATIONSHIP_INDEX_SCHEMA.getRelTypeId(),
                            nodeId1,
                            nodeId2,
                            List.of(new PropertyKeyValue(RELATIONSHIP_INDEX_SCHEMA.getPropertyId(), value))));
                },
                (target, ctx, cursors) -> {
                    target.visitRelationshipModifications(
                            singleDelete(relId.getValue(), RELATIONSHIP_INDEX_SCHEMA.getRelTypeId(), nodeId1, nodeId2));
                },
                index -> asSet(lazyValueIndexEntryUpdatesRemoveFromConstants(relId.getValue(), index, value)));
    }

    @Test
    void shouldNotGenerateIndexUpdatesOnRelationshipCreationWithoutPropertyValueOnIndexedProperty() throws Exception {
        long nodeId1 = 1;
        long nodeId2 = 2;
        Value value = intValue(98765);
        shouldGenerateRelationshipIndexUpdates(
                (target, ctx, cursors) -> {
                    target.visitCreatedNode(nodeId1);
                    target.visitCreatedNode(nodeId2);
                },
                (target, ctx, cursors) -> {
                    target.visitRelationshipModifications(singleCreate(
                            ctx.reserveRelationship(
                                    nodeId1,
                                    nodeId2,
                                    RELATIONSHIP_INDEX_SCHEMA_NOT_USED_FOR_VALIDATING_UPDATES.getRelTypeId(),
                                    false,
                                    false),
                            RELATIONSHIP_INDEX_SCHEMA_NOT_USED_FOR_VALIDATING_UPDATES.getRelTypeId(),
                            nodeId1,
                            nodeId2,
                            List.of(new PropertyKeyValue(
                                    RELATIONSHIP_INDEX_SCHEMA_NOT_USED_FOR_VALIDATING_UPDATES.getPropertyId(),
                                    value))));
                },
                index -> asSet());
    }

    @Test
    void shouldNotGenerateIndexUpdatesOnRelationshipDeletionWithoutPropertyValueOnIndexedProperty() throws Exception {
        long nodeId1 = 1;
        long nodeId2 = 2;
        Value value = intValue(98765);
        MutableLong relId = new MutableLong();
        shouldGenerateRelationshipIndexUpdates(
                (target, ctx, cursors) -> {
                    target.visitCreatedNode(nodeId1);
                    target.visitCreatedNode(nodeId2);
                    relId.setValue(ctx.reserveRelationship(
                            nodeId1,
                            nodeId2,
                            RELATIONSHIP_INDEX_SCHEMA_NOT_USED_FOR_VALIDATING_UPDATES.getRelTypeId(),
                            true,
                            true));
                    target.visitRelationshipModifications(singleCreate(
                            relId.getValue(),
                            RELATIONSHIP_INDEX_SCHEMA_NOT_USED_FOR_VALIDATING_UPDATES.getRelTypeId(),
                            nodeId1,
                            nodeId2,
                            List.of(new PropertyKeyValue(
                                    RELATIONSHIP_INDEX_SCHEMA_NOT_USED_FOR_VALIDATING_UPDATES.getPropertyId(),
                                    value))));
                },
                (target, ctx, cursors) -> {
                    target.visitRelationshipModifications(singleDelete(
                            relId.getValue(),
                            RELATIONSHIP_INDEX_SCHEMA_NOT_USED_FOR_VALIDATING_UPDATES.getRelTypeId(),
                            nodeId1,
                            nodeId2));
                },
                index -> asSet());
    }

    @Test
    void shouldNotGenerateIndexUpdatesOnRelationshipUpdateWithoutPropertyValueOnIndexedProperty() throws Exception {
        long nodeId1 = 1;
        long nodeId2 = 2;
        Value value = intValue(98765);
        Value afterValue = intValue(4321);
        MutableLong relId = new MutableLong();
        shouldGenerateRelationshipIndexUpdates(
                (target, ctx, cursors) -> {
                    target.visitCreatedNode(nodeId1);
                    target.visitCreatedNode(nodeId2);
                    relId.setValue(ctx.reserveRelationship(
                            nodeId1,
                            nodeId2,
                            RELATIONSHIP_INDEX_SCHEMA_NOT_USED_FOR_VALIDATING_UPDATES.getRelTypeId(),
                            true,
                            true));
                    target.visitRelationshipModifications(singleCreate(
                            relId.getValue(),
                            RELATIONSHIP_INDEX_SCHEMA_NOT_USED_FOR_VALIDATING_UPDATES.getRelTypeId(),
                            nodeId1,
                            nodeId2,
                            List.of(new PropertyKeyValue(
                                    RELATIONSHIP_INDEX_SCHEMA_NOT_USED_FOR_VALIDATING_UPDATES.getPropertyId(),
                                    value))));
                },
                (target, ctx, cursors) -> {
                    updateRelationship(
                            target,
                            relId.getValue(),
                            RELATIONSHIP_INDEX_SCHEMA_NOT_USED_FOR_VALIDATING_UPDATES.getRelTypeId(),
                            nodeId1,
                            nodeId2,
                            List.of(new PropertyKeyValue(
                                    RELATIONSHIP_INDEX_SCHEMA_NOT_USED_FOR_VALIDATING_UPDATES.getPropertyId(),
                                    afterValue)),
                            IntSets.mutable.empty());
                },
                index -> asSet());
    }

    @Test
    void shouldNotGenerateIndexUpdatesOnRelationshipCreationWithoutAllPropertyValues() throws Exception {
        long nodeId1 = 1;
        long nodeId2 = 2;
        Value value = intValue(98765);
        shouldGenerateCompositeRelationshipIndexUpdates(
                (target, ctx, cursors) -> {
                    target.visitCreatedNode(nodeId1);
                    target.visitCreatedNode(nodeId2);
                },
                (target, ctx, cursors) -> {
                    target.visitRelationshipModifications(singleCreate(
                            ctx.reserveRelationship(
                                    nodeId1, nodeId2, COMPOSITE_RELATIONSHIP_INDEX_SCHEMA.getRelTypeId(), false, false),
                            COMPOSITE_RELATIONSHIP_INDEX_SCHEMA.getRelTypeId(),
                            nodeId1,
                            nodeId2,
                            List.of(new PropertyKeyValue(
                                    COMPOSITE_RELATIONSHIP_INDEX_SCHEMA.getPropertyIds()[0], value))));
                },
                index -> asSet());
    }

    @Test
    void shouldNotGenerateIndexUpdatesOnDeletedRelationshipWithoutAllPropertyValues() throws Exception {
        long nodeId1 = 1;
        long nodeId2 = 2;
        Value value = intValue(98765);
        MutableLong relId = new MutableLong();
        shouldGenerateCompositeRelationshipIndexUpdates(
                (target, ctx, cursors) -> {
                    target.visitCreatedNode(nodeId1);
                    target.visitCreatedNode(nodeId2);
                    relId.setValue(ctx.reserveRelationship(
                            nodeId1, nodeId2, COMPOSITE_RELATIONSHIP_INDEX_SCHEMA.getRelTypeId(), true, true));
                    target.visitRelationshipModifications(singleCreate(
                            relId.getValue(),
                            COMPOSITE_RELATIONSHIP_INDEX_SCHEMA.getRelTypeId(),
                            nodeId1,
                            nodeId2,
                            List.of(new PropertyKeyValue(
                                    COMPOSITE_RELATIONSHIP_INDEX_SCHEMA.getPropertyIds()[0], value))));
                },
                (target, ctx, cursors) -> {
                    target.visitRelationshipModifications(singleDelete(
                            relId.getValue(), COMPOSITE_RELATIONSHIP_INDEX_SCHEMA.getRelTypeId(), nodeId1, nodeId2));
                },
                index -> asSet());
    }

    @Test
    void shouldNotGenerateIndexUpdatesOnUpdatedRelationshipWithoutAllPropertyValues() throws Exception {
        long nodeId1 = 1;
        long nodeId2 = 2;
        Value value = intValue(98765);
        MutableLong relId = new MutableLong();
        shouldGenerateCompositeRelationshipIndexUpdates(
                (target, ctx, cursors) -> {
                    target.visitCreatedNode(nodeId1);
                    target.visitCreatedNode(nodeId2);
                    relId.setValue(ctx.reserveRelationship(
                            nodeId1, nodeId2, COMPOSITE_RELATIONSHIP_INDEX_SCHEMA.getRelTypeId(), true, true));
                    target.visitRelationshipModifications(singleCreate(
                            relId.getValue(),
                            COMPOSITE_RELATIONSHIP_INDEX_SCHEMA.getRelTypeId(),
                            nodeId1,
                            nodeId2,
                            List.of(new PropertyKeyValue(
                                    COMPOSITE_RELATIONSHIP_INDEX_SCHEMA.getPropertyIds()[0], value))));
                },
                (target, ctx, cursors) -> {
                    updateRelationship(
                            target,
                            relId.getValue(),
                            COMPOSITE_RELATIONSHIP_INDEX_SCHEMA.getRelTypeId(),
                            nodeId1,
                            nodeId2,
                            List.of(new PropertyKeyValue(
                                    COMPOSITE_RELATIONSHIP_INDEX_SCHEMA.getPropertyIds()[1], value)),
                            IntSets.mutable.of(
                                    COMPOSITE_RELATIONSHIP_INDEX_SCHEMA.getPropertyIds()[0]));
                },
                index -> asSet());
    }

    @Test
    void shouldGenerateIndexUpdatesOnUpdatedRelationshipThatGetsAllPropertyValues() throws Exception {
        long nodeId1 = 1;
        long nodeId2 = 2;
        Value value = intValue(98765);
        Value value2 = intValue(432);
        MutableLong relId = new MutableLong();
        shouldGenerateCompositeRelationshipIndexUpdates(
                (target, ctx, cursors) -> {
                    target.visitCreatedNode(nodeId1);
                    target.visitCreatedNode(nodeId2);
                    relId.setValue(ctx.reserveRelationship(
                            nodeId1, nodeId2, COMPOSITE_RELATIONSHIP_INDEX_SCHEMA.getRelTypeId(), true, true));
                    target.visitRelationshipModifications(singleCreate(
                            relId.getValue(),
                            COMPOSITE_RELATIONSHIP_INDEX_SCHEMA.getRelTypeId(),
                            nodeId1,
                            nodeId2,
                            List.of(new PropertyKeyValue(
                                    COMPOSITE_RELATIONSHIP_INDEX_SCHEMA.getPropertyIds()[0], value))));
                },
                (target, ctx, cursors) -> {
                    updateRelationship(
                            target,
                            relId.getValue(),
                            COMPOSITE_RELATIONSHIP_INDEX_SCHEMA.getRelTypeId(),
                            nodeId1,
                            nodeId2,
                            List.of(new PropertyKeyValue(
                                    COMPOSITE_RELATIONSHIP_INDEX_SCHEMA.getPropertyIds()[1], value2)),
                            IntSets.mutable.empty());
                },
                index -> asSet(lazyValueIndexEntryUpdatesAddFromConstants(relId.getValue(), index, value, value2)));
    }

    @Test
    void shouldGenerateIndexUpdatesOnUpdatedRelationshipWithoutAllPropertyValues() throws Exception {
        long nodeId1 = 1;
        long nodeId2 = 2;
        Value value = intValue(98765);
        MutableLong relId = new MutableLong();
        shouldGenerateCompositeRelationshipIndexUpdates(
                (target, ctx, cursors) -> {
                    target.visitCreatedNode(nodeId1);
                    target.visitCreatedNode(nodeId2);
                    relId.setValue(ctx.reserveRelationship(
                            nodeId1, nodeId2, COMPOSITE_RELATIONSHIP_INDEX_SCHEMA.getRelTypeId(), true, true));
                    target.visitRelationshipModifications(singleCreate(
                            relId.getValue(),
                            COMPOSITE_RELATIONSHIP_INDEX_SCHEMA.getRelTypeId(),
                            nodeId1,
                            nodeId2,
                            List.of(
                                    new PropertyKeyValue(
                                            COMPOSITE_RELATIONSHIP_INDEX_SCHEMA.getPropertyIds()[0], value),
                                    new PropertyKeyValue(
                                            COMPOSITE_RELATIONSHIP_INDEX_SCHEMA.getPropertyIds()[1], value))));
                },
                (target, ctx, cursors) -> {
                    updateRelationship(
                            target,
                            relId.getValue(),
                            COMPOSITE_RELATIONSHIP_INDEX_SCHEMA.getRelTypeId(),
                            nodeId1,
                            nodeId2,
                            List.of(),
                            IntSets.mutable.of(
                                    COMPOSITE_RELATIONSHIP_INDEX_SCHEMA.getPropertyIds()[1]));
                },
                index -> asSet(lazyValueIndexEntryUpdatesRemoveFromConstants(relId.getValue(), index, value, value)));
    }

    @Test
    void shouldGenerateIndexUpdatesOnRelationshipCreationWithoutAllPropertyValuesForPartialSchema() throws Exception {
        long nodeId1 = 1;
        long nodeId2 = 2;
        Value value = intValue(98765);
        MutableLong relId = new MutableLong();
        shouldGeneratePartialCompositeRelationshipIndexUpdates(
                null,
                (target, ctx, cursors) -> {
                    target.visitCreatedNode(nodeId1);
                    target.visitCreatedNode(nodeId2);
                    relId.setValue(ctx.reserveRelationship(
                            nodeId1, nodeId2, COMPOSITE_PARTIAL_RELATIONSHIP_INDEX_SCHEMA.getRelTypeId(), true, true));
                    target.visitRelationshipModifications(singleCreate(
                            relId.getValue(),
                            COMPOSITE_PARTIAL_RELATIONSHIP_INDEX_SCHEMA.getRelTypeId(),
                            nodeId1,
                            nodeId2,
                            List.of(new PropertyKeyValue(
                                    COMPOSITE_PARTIAL_RELATIONSHIP_INDEX_SCHEMA.getPropertyIds()[0], value))));
                },
                index -> asSet(lazyValueIndexEntryUpdatesAddFromConstants(relId.getValue(), index, value, null)));
    }

    @Test
    void shouldGenerateIndexUpdatesOnDeletedRelationshipWithoutAllPropertyValuesForPartialSchema() throws Exception {
        long nodeId1 = 1;
        long nodeId2 = 2;
        Value value = intValue(98765);
        MutableLong relId = new MutableLong();
        shouldGeneratePartialCompositeRelationshipIndexUpdates(
                (target, ctx, cursors) -> {
                    target.visitCreatedNode(nodeId1);
                    target.visitCreatedNode(nodeId2);
                    relId.setValue(ctx.reserveRelationship(
                            nodeId1, nodeId2, COMPOSITE_PARTIAL_RELATIONSHIP_INDEX_SCHEMA.getRelTypeId(), true, true));
                    target.visitRelationshipModifications(singleCreate(
                            relId.getValue(),
                            COMPOSITE_PARTIAL_RELATIONSHIP_INDEX_SCHEMA.getRelTypeId(),
                            nodeId1,
                            nodeId2,
                            List.of(new PropertyKeyValue(
                                    COMPOSITE_PARTIAL_RELATIONSHIP_INDEX_SCHEMA.getPropertyIds()[0], value))));
                },
                (target, ctx, cursors) -> {
                    target.visitRelationshipModifications(singleDelete(
                            relId.getValue(),
                            COMPOSITE_PARTIAL_RELATIONSHIP_INDEX_SCHEMA.getRelTypeId(),
                            nodeId1,
                            nodeId2));
                },
                index -> asSet(lazyValueIndexEntryUpdatesRemoveFromConstants(relId.getValue(), index, value, null)));
    }

    @Test
    void shouldGenerateIndexUpdatesOnUpdatedRelationshipWithoutAllPropertyValuesForPartialSchema() throws Exception {
        long nodeId1 = 1;
        long nodeId2 = 2;
        Value value = intValue(98765);
        MutableLong relId = new MutableLong();
        shouldGeneratePartialCompositeRelationshipIndexUpdates(
                (target, ctx, cursors) -> {
                    target.visitCreatedNode(nodeId1);
                    target.visitCreatedNode(nodeId2);
                    relId.setValue(ctx.reserveRelationship(
                            nodeId1, nodeId2, COMPOSITE_PARTIAL_RELATIONSHIP_INDEX_SCHEMA.getRelTypeId(), true, true));
                    target.visitRelationshipModifications(singleCreate(
                            relId.getValue(),
                            COMPOSITE_PARTIAL_RELATIONSHIP_INDEX_SCHEMA.getRelTypeId(),
                            nodeId1,
                            nodeId2,
                            List.of(new PropertyKeyValue(
                                    COMPOSITE_PARTIAL_RELATIONSHIP_INDEX_SCHEMA.getPropertyIds()[0], value))));
                },
                (target, ctx, cursors) -> {
                    updateRelationship(
                            target,
                            relId.getValue(),
                            COMPOSITE_PARTIAL_RELATIONSHIP_INDEX_SCHEMA.getRelTypeId(),
                            nodeId1,
                            nodeId2,
                            List.of(new PropertyKeyValue(
                                    COMPOSITE_PARTIAL_RELATIONSHIP_INDEX_SCHEMA.getPropertyIds()[1], value)),
                            IntSets.mutable.of(
                                    COMPOSITE_PARTIAL_RELATIONSHIP_INDEX_SCHEMA.getPropertyIds()[0]));
                },
                index -> asSet(lazyValueIndexEntryUpdatesChangeFromConstants(
                        relId.getValue(), index, new Value[] {value, null}, new Value[] {null, value})));
    }

    @Test
    void shouldGenerateIndexUpdatesOnSmallNodeOverflowingToLarge() throws Exception {
        long nodeId = 123;
        Value beforeValue = intValue(98765);
        Value afterValue = intValue(56789);
        shouldGenerateNodeIndexUpdates(
                (target, ctx, cursors) -> {
                    target.visitCreatedNode(nodeId);
                    target.visitNodeLabelChanges(
                            nodeId, IntSets.immutable.of(NODE_INDEX_SCHEMA.getLabelId()), IntSets.immutable.empty());
                    target.visitNodePropertyChanges(
                            nodeId,
                            singleton(new PropertyKeyValue(NODE_INDEX_SCHEMA.getPropertyId(), beforeValue)),
                            IntSets.immutable.empty());
                },
                (target, ctx, cursors) -> {
                    List<StorageProperty> addedProperties = new ArrayList<>();
                    for (int i = 0; i < 5; i++) {
                        addedProperties.add(new PropertyKeyValue(
                                NODE_INDEX_SCHEMA.getPropertyId() + 1 + i, stringValue("string-" + i)));
                    }
                    addedProperties.add(new PropertyKeyValue(NODE_INDEX_SCHEMA.getPropertyId(), afterValue));
                    target.visitNodePropertyChanges(nodeId, addedProperties, IntSets.immutable.empty());
                },
                index -> asSet(lazyValueIndexEntryUpdatesChangeFromConstants(
                        nodeId, index, new Value[] {beforeValue}, new Value[] {afterValue})));
    }

    @Test
    void shouldGenerateIndexUpdatesOnLargeNodeOverflowingToLarger() throws Exception {
        long nodeId = 123;
        Value beforeValue = intValue(98765);
        Value afterValue = intValue(56789);
        shouldGenerateNodeIndexUpdates(
                (target, ctx, cursors) -> {
                    target.visitCreatedNode(nodeId);
                    target.visitNodeLabelChanges(
                            nodeId, IntSets.immutable.of(NODE_INDEX_SCHEMA.getLabelId()), IntSets.immutable.empty());
                    List<StorageProperty> addedProperties = new ArrayList<>();
                    for (int i = 0; i < 5; i++) {
                        addedProperties.add(new PropertyKeyValue(
                                NODE_INDEX_SCHEMA.getPropertyId() + 1 + i, stringValue("string-" + i)));
                    }
                    addedProperties.add(new PropertyKeyValue(NODE_INDEX_SCHEMA.getPropertyId(), beforeValue));
                    target.visitNodePropertyChanges(nodeId, addedProperties, IntSets.immutable.empty());
                },
                (target, ctx, cursors) -> {
                    List<StorageProperty> addedProperties = new ArrayList<>();
                    for (int i = 0; i < 5; i++) {
                        addedProperties.add(new PropertyKeyValue(
                                NODE_INDEX_SCHEMA.getPropertyId() + 100 + i, stringValue("string-" + i)));
                    }
                    addedProperties.add(new PropertyKeyValue(NODE_INDEX_SCHEMA.getPropertyId(), afterValue));
                    target.visitNodePropertyChanges(nodeId, addedProperties, IntSets.immutable.empty());
                },
                index -> asSet(lazyValueIndexEntryUpdatesChangeFromConstants(
                        nodeId, index, new Value[] {beforeValue}, new Value[] {afterValue})));
    }

    @Test
    void shouldGenerateAddedIndexUpdateOnNodeOverflowingToDense() throws Exception {
        long nodeId = 123;
        Value value = intValue(98765);
        shouldGenerateNodeIndexUpdates(
                (target, ctx, cursors) -> {
                    target.visitCreatedNode(nodeId);
                    target.visitNodeLabelChanges(
                            nodeId, IntSets.immutable.of(NODE_INDEX_SCHEMA.getLabelId()), IntSets.immutable.empty());
                },
                (target, ctx, cursors) -> {
                    // Just make the node dense by adding lots of relationships to it
                    for (int i = 0; i < DENSE_THRESHOLD; i++) {
                        long otherNodeId = nodeId + i + 1;
                        target.visitCreatedNode(otherNodeId);
                        target.visitRelationshipModifications(singleCreate(
                                ctx.reserveRelationship(nodeId, otherNodeId, 0, false, true), 0, nodeId, otherNodeId));
                    }
                    target.visitNodePropertyChanges(
                            nodeId,
                            singletonList(new PropertyKeyValue(NODE_INDEX_SCHEMA.getPropertyId(), value)),
                            IntSets.immutable.empty());
                },
                index -> asSet(lazyValueIndexEntryUpdatesAddFromConstants(nodeId, index, value)));
    }

    @Test
    void shouldGenerateUpdatedIndexUpdateOnNodeOverflowingToDense() throws Exception {
        long nodeId = 123;
        Value beforeValue = intValue(98765);
        Value afterValue = intValue(56789);
        shouldGenerateNodeIndexUpdates(
                (target, ctx, cursors) -> {
                    target.visitCreatedNode(nodeId);
                    target.visitNodeLabelChanges(
                            nodeId, IntSets.immutable.of(NODE_INDEX_SCHEMA.getLabelId()), IntSets.immutable.empty());
                    target.visitNodePropertyChanges(
                            nodeId,
                            singletonList(new PropertyKeyValue(NODE_INDEX_SCHEMA.getPropertyId(), beforeValue)),
                            IntSets.immutable.empty());
                },
                (target, ctx, cursors) -> {
                    // Just make the node dense by adding lots of relationships to it
                    for (int i = 0; i < DENSE_THRESHOLD; i++) {
                        long otherNodeId = nodeId + i + 1;
                        target.visitCreatedNode(otherNodeId);
                        target.visitRelationshipModifications(singleCreate(
                                ctx.reserveRelationship(nodeId, otherNodeId, 0, false, true), 0, nodeId, otherNodeId));
                    }
                    target.visitNodePropertyChanges(
                            nodeId,
                            singletonList(new PropertyKeyValue(NODE_INDEX_SCHEMA.getPropertyId(), afterValue)),
                            IntSets.immutable.empty());
                },
                index -> asSet(lazyValueIndexEntryUpdatesChangeFromConstants(
                        nodeId, index, new Value[] {beforeValue}, new Value[] {afterValue})));
    }

    @Test
    void shouldGenerateAddedIndexUpdateOnAddingToAlreadyDenseNode() throws Exception {
        long nodeId = 123;
        Value value = intValue(98765);
        shouldGenerateNodeIndexUpdates(
                (target, ctx, cursors) -> {
                    target.visitCreatedNode(nodeId);
                    target.visitNodeLabelChanges(
                            nodeId, IntSets.immutable.of(NODE_INDEX_SCHEMA.getLabelId()), IntSets.immutable.empty());
                    // Just make the node dense by adding lots of relationships to it
                    for (int i = 0; i < DENSE_THRESHOLD; i++) {
                        long otherNodeId = nodeId + i + 1;
                        target.visitCreatedNode(otherNodeId);
                        target.visitRelationshipModifications(singleCreate(
                                ctx.reserveRelationship(nodeId, otherNodeId, 0, true, true), 0, nodeId, otherNodeId));
                    }
                },
                (target, ctx, cursors) -> {
                    target.visitNodePropertyChanges(
                            nodeId,
                            singletonList(new PropertyKeyValue(NODE_INDEX_SCHEMA.getPropertyId(), value)),
                            IntSets.immutable.empty());
                },
                index -> asSet(lazyValueIndexEntryUpdatesAddFromConstants(nodeId, index, value)));
    }

    @Test
    void shouldGenerateAddedIndexUpdateOnAddingRelationshipAlreadyDense() throws Exception {
        long nodeId = 123;
        long nodeId2 = 124;
        Value value = intValue(98765);
        MutableLong relId = new MutableLong();
        shouldGenerateRelationshipIndexUpdates(
                (target, ctx, cursors) -> {
                    target.visitCreatedNode(nodeId);
                    target.visitNodeLabelChanges(
                            nodeId, IntSets.immutable.of(NODE_INDEX_SCHEMA.getLabelId()), IntSets.immutable.empty());
                    // Just make the node dense by adding lots of relationships to it
                    for (int i = 0; i < DENSE_THRESHOLD; i++) {
                        long otherNodeId = nodeId + i + 1;
                        target.visitCreatedNode(otherNodeId);
                        target.visitRelationshipModifications(singleCreate(
                                ctx.reserveRelationship(
                                        nodeId, otherNodeId, RELATIONSHIP_INDEX_SCHEMA.getRelTypeId(), true, true),
                                RELATIONSHIP_INDEX_SCHEMA.getRelTypeId(),
                                nodeId,
                                otherNodeId));
                    }
                },
                (target, ctx, cursors) -> {
                    relId.setValue(ctx.reserveRelationship(
                            nodeId, nodeId2, RELATIONSHIP_INDEX_SCHEMA.getRelTypeId(), false, false));
                    target.visitRelationshipModifications(singleCreate(
                            relId.getValue(),
                            RELATIONSHIP_INDEX_SCHEMA.getRelTypeId(),
                            nodeId,
                            nodeId2,
                            singletonList(new PropertyKeyValue(RELATIONSHIP_INDEX_SCHEMA.getPropertyId(), value))));
                },
                index -> asSet(lazyValueIndexEntryUpdatesAddFromConstants(relId.getValue(), index, value)));
    }

    @Test
    void shouldGenerateRemovedIndexUpdateOnRemovingRelationshipAlreadyDense() throws Exception {
        long nodeId = 123;
        long nodeId2 = 124;
        Value value = intValue(98765);
        MutableLong relId = new MutableLong();
        shouldGenerateRelationshipIndexUpdates(
                (target, ctx, cursors) -> {
                    target.visitCreatedNode(nodeId);
                    target.visitNodeLabelChanges(
                            nodeId, IntSets.immutable.of(NODE_INDEX_SCHEMA.getLabelId()), IntSets.immutable.empty());
                    // Just make the node dense by adding lots of relationships to it
                    for (int i = 0; i < DENSE_THRESHOLD; i++) {
                        long otherNodeId = nodeId + i + 1;
                        target.visitCreatedNode(otherNodeId);
                        target.visitRelationshipModifications(singleCreate(
                                ctx.reserveRelationship(
                                        nodeId, otherNodeId, RELATIONSHIP_INDEX_SCHEMA.getRelTypeId(), true, true),
                                RELATIONSHIP_INDEX_SCHEMA.getRelTypeId(),
                                nodeId,
                                otherNodeId));
                    }
                    relId.setValue(ctx.reserveRelationship(
                            nodeId, nodeId2, RELATIONSHIP_INDEX_SCHEMA.getRelTypeId(), false, false));
                    target.visitRelationshipModifications(singleCreate(
                            relId.getValue(),
                            RELATIONSHIP_INDEX_SCHEMA.getRelTypeId(),
                            nodeId,
                            nodeId2,
                            singletonList(new PropertyKeyValue(RELATIONSHIP_INDEX_SCHEMA.getPropertyId(), value))));
                },
                (target, ctx, cursors) -> {
                    target.visitRelationshipModifications(
                            singleDelete(relId.getValue(), RELATIONSHIP_INDEX_SCHEMA.getRelTypeId(), nodeId, nodeId2));
                },
                index -> asSet(lazyValueIndexEntryUpdatesRemoveFromConstants(relId.getValue(), index, value)));
    }

    @Test
    void shouldGenerateChangedIndexUpdateOnUpdatingRelationshipAlreadyDense() throws Exception {
        long nodeId = 123;
        long nodeId2 = 124;
        Value value = intValue(98765);
        Value value2 = intValue(432);
        MutableLong relId = new MutableLong();
        shouldGenerateCompositeRelationshipIndexUpdates(
                (target, ctx, cursors) -> {
                    target.visitCreatedNode(nodeId);
                    target.visitNodeLabelChanges(
                            nodeId, IntSets.immutable.of(NODE_INDEX_SCHEMA.getLabelId()), IntSets.immutable.empty());
                    // Just make the node dense by adding lots of relationships to it
                    for (int i = 0; i < DENSE_THRESHOLD; i++) {
                        long otherNodeId = nodeId + i + 1;
                        target.visitCreatedNode(otherNodeId);
                        target.visitRelationshipModifications(singleCreate(
                                ctx.reserveRelationship(
                                        nodeId,
                                        otherNodeId,
                                        COMPOSITE_RELATIONSHIP_INDEX_SCHEMA.getRelTypeId(),
                                        true,
                                        true),
                                COMPOSITE_RELATIONSHIP_INDEX_SCHEMA.getRelTypeId(),
                                nodeId,
                                otherNodeId));
                    }
                    relId.setValue(ctx.reserveRelationship(
                            nodeId, nodeId2, COMPOSITE_RELATIONSHIP_INDEX_SCHEMA.getRelTypeId(), true, true));
                    target.visitRelationshipModifications(singleCreate(
                            relId.getValue(),
                            COMPOSITE_RELATIONSHIP_INDEX_SCHEMA.getRelTypeId(),
                            nodeId,
                            nodeId2,
                            singletonList(new PropertyKeyValue(
                                    COMPOSITE_PARTIAL_RELATIONSHIP_INDEX_SCHEMA.getPropertyIds()[1], value))));
                },
                (target, ctx, cursors) -> {
                    updateRelationship(
                            target,
                            relId.getValue(),
                            COMPOSITE_RELATIONSHIP_INDEX_SCHEMA.getRelTypeId(),
                            nodeId,
                            nodeId2,
                            singletonList(new PropertyKeyValue(
                                    COMPOSITE_RELATIONSHIP_INDEX_SCHEMA.getPropertyIds()[0], value2)),
                            IntSets.mutable.empty());
                },
                index -> asSet(lazyValueIndexEntryUpdatesAddFromConstants(relId.getValue(), index, value2, value)));
    }

    @ParameterizedTest
    @ValueSource(ints = {0, DENSE_THRESHOLD})
    void shouldNotGenerateIndexUpdateForUnchangedProperty(int numOtherRelationships) throws Exception {
        // given
        var index = createIndex(RELATIONSHIP_INDEX_SCHEMA);

        // now create another index on the same relationship type, but a different property so that when
        // later setting that other property the command will still get indexData on it and trigger
        // generating index updates.
        var otherSchema = SchemaDescriptors.forRelType(
                RELATIONSHIP_INDEX_SCHEMA.getRelTypeId(), RELATIONSHIP_INDEX_SCHEMA.getPropertyId() + 1);
        createIndex(otherSchema);
        var relationship = new MutableObject<RelationshipData>();
        shouldGenerateIndexUpdates(
                index,
                (target, context, storeCursors) -> {
                    long node1 = createNode(target, context);
                    long node2 = createNode(target, context);
                    for (int i = 0; i < numOtherRelationships; i++) {
                        createRelationship(
                                target, context, node1, RELATIONSHIP_INDEX_SCHEMA.getRelTypeId(), node2, emptyList());
                    }
                    relationship.setValue(createRelationship(
                            target,
                            context,
                            node1,
                            RELATIONSHIP_INDEX_SCHEMA.getRelTypeId(),
                            node2,
                            List.of(new PropertyKeyValue(
                                    RELATIONSHIP_INDEX_SCHEMA.getPropertyId(), Values.intValue(123)))));
                },
                (target, context, storeCursors) -> {
                    updateRelationship(
                            target,
                            relationship.getValue(),
                            List.of(new PropertyKeyValue(otherSchema.getPropertyId(), Values.intValue(456))),
                            IntLists.immutable.empty());
                },
                idx -> emptySet());
    }

    @Test
    void shouldGenerateRelationshipTypeIndexUpdatesOnCreate() throws Exception {
        long nodeId = 123;
        long otherNodeId = nodeId + 1;
        int relType = 1;
        MutableLong relId = new MutableLong();
        shouldGenerateIndexUpdates(
                relationshipTypeIndex,
                (target, ctx, cursors) -> {
                    target.visitCreatedNode(nodeId);
                    target.visitCreatedNode(otherNodeId);
                },
                (target, ctx, cursors) -> {
                    relId.setValue(ctx.reserveRelationship(nodeId, otherNodeId, relType, false, false));
                    target.visitRelationshipModifications(singleCreate(relId.getValue(), relType, nodeId, otherNodeId));
                },
                index -> asSet(TokenIndexEntryUpdate.tokenChange(nodeId, index, EMPTY_INT_ARRAY, new int[] {relType})));
    }

    @Test
    void shouldGenerateRelationshipTypeIndexUpdatesOnDelete() throws Exception {
        long nodeId = 123;
        long otherNodeId = nodeId + 1;
        int relType = 1;
        MutableLong relId = new MutableLong();

        shouldGenerateIndexUpdates(
                relationshipTypeIndex,
                (target, ctx, cursors) -> {
                    target.visitCreatedNode(nodeId);
                    target.visitCreatedNode(otherNodeId);
                    relId.setValue(ctx.reserveRelationship(nodeId, otherNodeId, relType, true, true));
                    target.visitRelationshipModifications(singleCreate(relId.getValue(), relType, nodeId, otherNodeId));
                },
                (target, ctx, cursors) -> {
                    target.visitRelationshipModifications(singleDelete(relId.getValue(), relType, nodeId, otherNodeId));
                },
                index -> asSet(TokenIndexEntryUpdate.tokenChange(nodeId, index, new int[] {relType}, EMPTY_INT_ARRAY)));
    }

    @Test
    void shouldNotGenerateRelationshipTypeIndexUpdatesOnUpdates() throws Exception {
        long nodeId = 123;
        long otherNodeId = nodeId + 1;
        int relType = 1;
        MutableLong relId = new MutableLong();

        shouldGenerateIndexUpdates(
                relationshipTypeIndex,
                (target, ctx, cursors) -> {
                    target.visitCreatedNode(nodeId);
                    target.visitCreatedNode(otherNodeId);
                    relId.setValue(ctx.reserveRelationship(nodeId, otherNodeId, relType, true, true));
                    target.visitRelationshipModifications(singleCreate(relId.getValue(), relType, nodeId, otherNodeId));
                },
                (target, ctx, cursors) -> {
                    updateRelationship(
                            target,
                            relId.getValue(),
                            relType,
                            nodeId,
                            otherNodeId,
                            List.of(new PropertyKeyValue(1, stringValue("abc"))),
                            IntSets.mutable.empty());
                },
                index -> asSet());
    }

    @Test
    void shouldGenerateCorrectRelationshipTypeIndexUpdatesForSparseGroups() throws Exception {
        // given
        var nodes = new long[5];
        createAndApplyTransaction((target, ctx, cursors) -> {
            for (int i = 0; i < nodes.length; i++) {
                nodes[i] = i;
                target.visitCreatedNode(nodes[i]);
            }
        });

        // when/then
        for (int i = 0; i < 10; i++) {
            Map<NodeAndType, MutableInt> outCounts = new HashMap<>();
            shouldGenerateIndexUpdates(
                    relationshipTypeIndex,
                    (target, ctx, cursors) -> {},
                    (target, ctx, cursors) -> {
                        int numOperations = random.nextInt(1, 5);
                        Set<RelationshipData> deletedRelationships = new HashSet<>();
                        for (int j = 0; j < numOperations; j++) {
                            long node = random.among(nodes);
                            int type = random.nextInt(3);
                            var existingRelationships = readRelationships(node, selection(type, Direction.OUTGOING));
                            existingRelationships.removeAll(deletedRelationships);
                            boolean delete = !existingRelationships.isEmpty() && random.nextFloat() < 0.3;
                            var count = outCounts.computeIfAbsent(new NodeAndType(node, type), k -> new MutableInt());
                            if (delete) {
                                var relationship = random.among(existingRelationships.toArray(RelationshipData[]::new));
                                target.visitRelationshipModifications(singleDelete(relationship));
                                count.decrement();
                                deletedRelationships.add(relationship);
                            } else {
                                createRelationship(target, ctx, node, type, random.among(nodes), emptySet());
                                count.increment();
                            }
                        }
                    },
                    index -> {
                        MutableLongObjectMap<Pair<MutableIntSet, MutableIntSet>> expectedUpdates =
                                LongObjectMaps.mutable.empty();
                        outCounts.forEach((nodeAndType, count) -> {
                            var existingRelationships = readRelationships(
                                    nodeAndType.nodeId, selection(nodeAndType.type, Direction.OUTGOING));
                            boolean shouldBeCreated = existingRelationships.size() == count.intValue();
                            boolean shouldBeDeleted = count.intValue() < 0 && existingRelationships.isEmpty();
                            if (shouldBeCreated || shouldBeDeleted) {
                                var expected = expectedUpdates.getIfAbsentPut(
                                        nodeAndType.nodeId,
                                        () -> Pair.of(IntSets.mutable.empty(), IntSets.mutable.empty()));
                                (shouldBeCreated ? expected.getRight() : expected.getLeft()).add(nodeAndType.type);
                            }
                        });

                        Set<IndexEntryUpdate> result = new HashSet<>();
                        expectedUpdates.forEachKeyValue(
                                (nodeId, changes) -> result.add(TokenIndexEntryUpdate.tokenChange(
                                        nodeId,
                                        index,
                                        changes.getLeft().toArray(),
                                        changes.getRight().toArray())));
                        return result;
                    });
        }

        // cross-check relationship type lookup index with expected data
        for (var node : nodes) {
            var expectedTypes = IntSets.mutable.empty();
            readRelationships(node, selection(Direction.OUTGOING)).forEach(r -> expectedTypes.add(r.type()));
            assertThat(indexUpdateListener
                            .nodeRelationshipTypes
                            .getOrDefault(node, IntSets.mutable.empty())
                            .toSortedArray())
                    .isEqualTo(expectedTypes.toSortedArray());
        }
    }

    @Test
    void shouldGenerateAddedRelationshipTypeIndexUpdateForCreatedDenseGroup() throws Exception {
        // given
        long node = 5;
        long otherNode = 9;

        // when
        shouldGenerateIndexUpdates(
                relationshipTypeIndex,
                (target, ctx, cursors) -> {
                    target.visitCreatedNode(node);
                    // Just a sparse group
                    target.visitRelationshipModifications(
                            singleCreate(ctx.reserveRelationship(node, node, 1, true, true), 1, node, node));
                },
                (target, ctx, cursors) -> {
                    List<RelationshipData> relationships = new ArrayList<>();
                    target.visitCreatedNode(otherNode);
                    for (int i = 0; i < 400; i++) {
                        relationships.add(new RelationshipData(
                                ctx.reserveRelationship(node, otherNode, 2, false, true), 2, node, otherNode));
                    }
                    target.visitRelationshipModifications(creations(relationships.toArray(RelationshipData[]::new)));
                },
                index -> {
                    // then
                    return Set.of(TokenIndexEntryUpdate.tokenChange(node, index, EMPTY_INT_ARRAY, new int[] {2}));
                });
    }

    @Test
    void shouldGenerateRemovedRelationshipTypeIndexUpdateForDeletedDenseGroup() throws Exception {
        // given
        long node = 5;
        long otherNode = 9;
        List<RelationshipData> relationships = new ArrayList<>();

        // when
        shouldGenerateIndexUpdates(
                relationshipTypeIndex,
                (target, ctx, cursors) -> {
                    target.visitCreatedNode(node);
                    target.visitCreatedNode(otherNode);
                    // Just a sparse group
                    target.visitRelationshipModifications(
                            singleCreate(ctx.reserveRelationship(node, node, 1, true, true), 1, node, node));
                    for (int i = 0; i < 400; i++) {
                        relationships.add(new RelationshipData(
                                ctx.reserveRelationship(node, otherNode, 2, true, true), 2, node, otherNode));
                    }
                    target.visitRelationshipModifications(creations(relationships.toArray(RelationshipData[]::new)));
                },
                (target, ctx, cursors) -> {
                    target.visitRelationshipModifications(deletions(relationships.toArray(RelationshipData[]::new)));
                },
                index -> {
                    // then
                    return Set.of(TokenIndexEntryUpdate.tokenChange(node, index, new int[] {2}, EMPTY_INT_ARRAY));
                });
    }

    @Test
    void shouldGenerateRemovedRelationshipTypeIndexUpdateForDeletingAllOutgingDenseRelationships() throws Exception {
        // given
        long node = 5;
        long otherNode = 9;
        List<RelationshipData> relationships = new ArrayList<>();

        // when
        shouldGenerateIndexUpdates(
                relationshipTypeIndex,
                (target, ctx, cursors) -> {
                    target.visitCreatedNode(node);
                    target.visitCreatedNode(otherNode);
                    // Just a sparse group
                    target.visitRelationshipModifications(
                            singleCreate(ctx.reserveRelationship(node, node, 1, true, true), 1, node, node));
                    for (int i = 0; i < 200; i++) {
                        relationships.add(new RelationshipData(
                                ctx.reserveRelationship(node, otherNode, 2, true, true), 2, node, otherNode));
                    }
                    for (int i = 0; i < 200; i++) {
                        relationships.add(new RelationshipData(
                                ctx.reserveRelationship(otherNode, node, 2, true, true), 2, otherNode, node));
                    }
                    target.visitRelationshipModifications(creations(relationships.toArray(RelationshipData[]::new)));
                },
                (target, ctx, cursors) -> {
                    // Delete only outgoing
                    target.visitRelationshipModifications(deletions(relationships.stream()
                            .filter(r -> r.startNode() == node)
                            .toArray(RelationshipData[]::new)));
                },
                index -> {
                    // then
                    return asSet(TokenIndexEntryUpdate.tokenChange(node, index, new int[] {2}, EMPTY_INT_ARRAY));
                });
    }

    @Test
    void shouldGenerateRemovedRelationshipTypeIndexUpdatesForDeletingNodeWithDenseGroups() throws Exception {
        // given
        long node = 5;
        long otherNode = 9;
        List<RelationshipData> relationships = new ArrayList<>();

        // when
        shouldGenerateIndexUpdates(
                relationshipTypeIndex,
                (target, ctx, cursors) -> {
                    target.visitCreatedNode(node);
                    for (int i = 0; i < DENSE_THRESHOLD; i++) {
                        relationships.add(new RelationshipData(
                                ctx.reserveRelationship(node, otherNode, 2, true, true), 2, node, otherNode));
                    }
                    target.visitCreatedNode(otherNode);
                    target.visitRelationshipModifications(creations(relationships.toArray(RelationshipData[]::new)));
                },
                (target, ctx, cursors) -> {
                    target.visitRelationshipModifications(deletions(relationships.toArray(RelationshipData[]::new)));
                    target.visitDeletedNode(node);
                },
                index -> {
                    // then
                    return Set.of(TokenIndexEntryUpdate.tokenChange(node, index, new int[] {2}, EMPTY_INT_ARRAY));
                });
    }

    @Test
    void shouldGenerateRelationshipIndexForSparseRelationshipNewType() throws Exception {
        // given
        var index = createIndex(SchemaDescriptors.forSemanticSearch(RELATIONSHIP, new int[] {0, 1}, new int[] {0, 1}));
        var nodeId1 = new MutableLong();
        var nodeId2 = new MutableLong();
        var relationship1Id = new MutableLong();
        var relationship1Values = new Value[] {stringValue("R1V1"), stringValue("R1V2")};
        createAndApplyTransaction((target, ctx, cursors) -> {
            nodeId1.setValue(ctx.reserveNode());
            nodeId2.setValue(ctx.reserveNode());
            target.visitCreatedNode(nodeId1.longValue());
            target.visitCreatedNode(nodeId2.longValue());
            var relationship = relationship(
                    0,
                    nodeId1.longValue(),
                    nodeId2.longValue(),
                    properties(0, relationship1Values[0], 1, relationship1Values[1]),
                    ctx);
            relationship1Id.setValue(relationship.id());
            target.visitRelationshipModifications(creations(relationship));
        });
        assertThat(Iterables.asSet(indexUpdateListener.valueUpdates.get(index)))
                .isEqualTo(Set.of(lazyValueIndexEntryUpdatesAddFromConstants(
                        relationship1Id.longValue(), index, relationship1Values)));
        indexUpdateListener.clear();

        // when
        var relationship2Id = new MutableLong();
        var relationship2Values = new Value[] {stringValue("R2V1"), stringValue("R2V2")};
        createAndApplyTransaction((target, ctx, cursors) -> {
            var relationship = relationship(
                    1,
                    nodeId1.longValue(),
                    nodeId2.longValue(),
                    properties(0, relationship2Values[0], 1, relationship2Values[1]),
                    ctx);
            relationship2Id.setValue(relationship.id());
            target.visitRelationshipModifications(creations(relationship));
        });

        // then
        assertThat(Iterables.asSet(indexUpdateListener.valueUpdates.get(index)))
                .isEqualTo(Set.of(lazyValueIndexEntryUpdatesAddFromConstants(
                        relationship2Id.longValue(), index, relationship2Values)));
    }

    @Test
    void shouldDeleteSparseNode() throws Exception {
        // given
        MutableLong nodeId = new MutableLong();
        createAndApplyTransaction((target, ctx, cursors) -> {
            nodeId.setValue(ctx.reserveNode());
            target.visitCreatedNode(nodeId.longValue());
            target.visitNodeLabelChanges(nodeId.longValue(), IntSets.immutable.of(1, 2, 3), IntSets.immutable.empty());
            target.visitNodePropertyChanges(
                    nodeId.longValue(),
                    asList(new PropertyKeyValue(0, intValue(10)), new PropertyKeyValue(1, stringValue("abc"))),
                    IntSets.immutable.empty());
        });

        // when
        createAndApplyTransaction((target, ctx, cursors) -> target.visitDeletedNode(nodeId.longValue()));

        // then
        try (StorageReader reader = storageEngine.newReader();
                StoreCursors storageCursors = storageEngine.createStorageCursors(NULL_CONTEXT);
                StorageNodeCursor nodeCursor = reader.allocateNodeCursor(NULL_CONTEXT, storageCursors, INSTANCE)) {
            nodeCursor.single(nodeId.longValue());
            assertThat(nodeCursor.next()).isFalse();
        }
    }

    @Test
    void shouldGenerateCorrectRelationshipLookupIndexUpdatesForConcurrentDenseRelationshipChanges() throws Exception {
        // given
        MutableLong nodeId = new MutableLong();
        MutableLong otherNodeId = new MutableLong();
        Set<RelationshipData> existingRelationships = ConcurrentHashMap.newKeySet();
        int[] relTypes = new int[] {0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10};
        createAndApplyTransaction((target, ctx, cursors) -> {
            nodeId.setValue(ctx.reserveNode());
            otherNodeId.setValue(ctx.reserveNode());
            target.visitCreatedNode(nodeId.longValue());
            target.visitCreatedNode(otherNodeId.longValue());
            for (int i = 0;
                    i < 1000;
                    i++) // We need to create make those types "dense" by creating and deleting a lot of relationships
            {
                for (int relType : relTypes) {
                    existingRelationships.add(createRelationship(
                            target, ctx, nodeId.longValue(), relType, otherNodeId.longValue(), emptySet()));
                }
            }
        });
        createAndApplyTransaction(
                (target, ctx, cursors) -> existingRelationships.forEach(rel -> deleteRelationship(target, rel)));
        existingRelationships.clear();

        // when
        AtomicInteger operations = new AtomicInteger();
        var race = new Race().withEndCondition(() -> operations.get() > 5000);
        ReentrantReadWriteLock checkLock = new ReentrantReadWriteLock();
        race.addContestants(10, throwing(() -> {
            checkLock.readLock().lock(); // Take a shared lock to hold during the transaction
            try {
                var createdRelationships = new ArrayList<RelationshipData>();
                createAndApplyTransaction((target, ctx, cursors) -> {
                    // Create some relationships
                    var numCreate = random.nextInt(10);
                    for (var i = 0; i < numCreate; i++) {
                        var direction = random.among(RelationshipDirection.values());
                        var startNode =
                                direction.matches(Direction.OUTGOING) ? nodeId.longValue() : otherNodeId.longValue();
                        var endNode = direction == RelationshipDirection.OUTGOING
                                ? otherNodeId.longValue()
                                : nodeId.longValue();
                        createdRelationships.add(createRelationship(
                                target, ctx, startNode, random.among(relTypes), endNode, emptySet()));
                    }
                    // Delete some relationships
                    var numDeleted = random.nextInt(30);
                    for (var i = 0; i < numDeleted; i++) {
                        RelationshipData[] cpy = existingRelationships.toArray(new RelationshipData[0]);
                        if (cpy.length > 0) {
                            var toRemove = random.among(cpy);
                            if (existingRelationships.remove(toRemove)) // ensure only one transaction deletes this one!
                            {
                                deleteRelationship(target, toRemove);
                            }
                        }
                    }
                });
                existingRelationships.addAll(
                        createdRelationships); // Make created relationships visible to other transactions for delete!
            } finally {
                checkLock.readLock().unlock();
            }

            if (operations.incrementAndGet() % 20 == 0) // Every X transaction we check the state
            {
                checkLock.writeLock().lock(); // Take this write lock, will drain any ongoing transactions
                try {
                    MutableLongBooleanMap relTypeIndexExists = LongBooleanMaps.mutable.empty();
                    indexUpdateListener.valueUpdates.get(relationshipTypeIndex).stream()
                            .filter(u -> u.getEntityId() == nodeId.longValue())
                            .map(TokenIndexEntryUpdate.class::cast)
                            .forEach(u -> {
                                boolean deleted = u.added().length == 0;
                                assertThat(deleted)
                                        .isEqualTo(u.removed().length != 0); // Either deleted or created, no updates!
                                for (long type : deleted ? u.removed() : u.added()) {
                                    relTypeIndexExists.put(type, !deleted);
                                }
                            });

                    for (int relType : relTypes) {
                        long actualNumRels = existingRelationships.stream()
                                .filter(relationshipData -> relationshipData.type() == relType)
                                .count();
                        var degree = new EagerDegrees();
                        storageEngine
                                .stores()
                                .relationshipDegreesStore
                                .degrees(
                                        nodeId.longValue(),
                                        degree,
                                        RelationshipSelection.selection(relType, Direction.BOTH),
                                        NULL_CONTEXT);
                        assertThat(degree.totalDegree(relType)).isEqualTo(actualNumRels);
                        assertThat(relTypeIndexExists.getIfAbsent(relType, false))
                                .isEqualTo(degree.outgoingDegree(relType) > 0);
                    }
                } finally {
                    checkLock.writeLock().unlock();
                }
            }
        }));
        race.goUnchecked();
    }

    @Test
    void shouldLetSchemaChangesSeeChangedHighNodeIdInBatchedTxApply() throws Exception {
        // given a removed node label lookup index
        try (var reader = storageEngine.newReader()) {
            var nodeLabelLookupIndex =
                    reader.indexGetForSchemaAndType(ANY_TOKEN_NODE_SCHEMA_DESCRIPTOR, IndexType.LOOKUP);
            createAndApplyTransaction(
                    (target, context, storeCursors) -> target.visitRemovedIndex(nodeLabelLookupIndex));
        }

        // when doing one batch of data, recreated the node label lookup index, then another node
        // the node IDs are intentionally set here w/o reserving them from the ID generators, mimic:ing
        // external tx apply
        var nodeA = 10L;
        var nodeB = 15L;
        var indexCreationChecked = new MutableBoolean();
        indexUpdateListener.setDelegate(new IndexUpdateListener.Adapter() {
            @Override
            public void createIndexes(Subject subject, CursorContext cursorContext, IndexDescriptor... indexes) {
                indexCreationChecked.setTrue();
                assertThat(indexes.length).isEqualTo(1);
                assertThat(indexes[0].isTokenIndex()).isTrue();
                // This is the critical check - that x1 high id has been updated when starting the index creation
                assertThat(storageEngine.stores().x1Store.getHighId()).isEqualTo(nodeA + 1);
            }
        });
        createAndApplyTransactions(
                storageEngine,
                TransactionApplicationMode.EXTERNAL,
                (target, context, storeCursors) -> {
                    // create node A
                    target.visitCreatedNode(nodeA);
                },
                (target, context, storeCursors) -> {
                    // create node lookup index
                    var index = forSchema(ANY_TOKEN_NODE_SCHEMA_DESCRIPTOR)
                            .withIndexType(IndexType.LOOKUP)
                            .withName("node label lookup")
                            .materialise(context.reserveSchema());
                    target.visitAddedIndex(index);
                },
                (target, context, storeCursors) -> {
                    // create node B
                    target.visitCreatedNode(nodeB);
                });

        // then the node label lookup index should be correct
        assertThat(indexCreationChecked.booleanValue()).isTrue();
    }

    @Test
    void shouldFlushPendingIndexUpdatesBeforeSchemaChangeInBatchedApply() throws Exception {
        // given a node index
        createAndApplyTransaction((target, context, storeCursors) -> target.visitAddedIndex(
                IndexPrototype.forSchema(NODE_INDEX_SCHEMA).withName("i1").materialise(context.reserveSchema())));

        // when applying data and then schema in a batch
        var hasSeenUpdates = new MutableBoolean();
        var hasSeenCreation = new MutableBoolean();
        var indexOrderVerifier = new IndexUpdateListener.Adapter() {
            @Override
            public void applyUpdates(
                    Iterator<IndexEntryUpdate> updates, CursorContext cursorContext, boolean parallel) {
                hasSeenUpdates.setTrue();
            }

            @Override
            public void createIndexes(Subject subject, CursorContext cursorContext, IndexDescriptor... indexes) {
                assertThat(hasSeenUpdates.booleanValue()).isTrue();
                hasSeenCreation.setTrue();
            }
        };
        indexUpdateListener.setDelegate(indexOrderVerifier);
        createAndApplyTransactions(
                storageEngine,
                TransactionApplicationMode.INTERNAL,
                (target, context, storeCursors) -> {
                    var nodeId = context.reserveNode();
                    target.visitCreatedNode(nodeId);
                    target.visitNodeLabelChanges(
                            nodeId, IntSets.immutable.of(NODE_INDEX_SCHEMA.getLabelId()), IntSets.immutable.empty());
                    target.visitNodePropertyChanges(
                            nodeId,
                            properties(NODE_INDEX_SCHEMA.getPropertyId(), Values.of("test")),
                            IntLists.immutable.empty());
                },
                (target, context, storeCursors) ->
                        target.visitAddedIndex(IndexPrototype.forSchema(SchemaDescriptors.forLabel(99, 99))
                                .withName("i2")
                                .materialise(context.reserveSchema())));

        // then assert that index updates from before the schema change are flushed before the schema change
        assertThat(hasSeenCreation.booleanValue()).isTrue();
    }

    @Test
    void shouldDeleteDenseNode() throws Exception {
        // given
        MutableLong nodeId = new MutableLong();
        Set<RelationshipData> relationships = new HashSet<>();
        createAndApplyTransaction((target, ctx, cursors) -> {
            nodeId.setValue(ctx.reserveNode());
            target.visitCreatedNode(nodeId.longValue());
            target.visitNodeLabelChanges(nodeId.longValue(), IntSets.immutable.of(1, 2, 3), IntSets.immutable.empty());
            target.visitNodePropertyChanges(
                    nodeId.longValue(),
                    asList(new PropertyKeyValue(0, intValue(10)), new PropertyKeyValue(1, stringValue("abc"))),
                    IntSets.immutable.empty());
            for (int i = 0; i < 100; i++) {
                long otherNode = ctx.reserveNode();
                target.visitCreatedNode(otherNode);
                Set<StorageProperty> properties = asSet(new PropertyKeyValue(0, intValue(i)));
                relationships.add(createRelationship(target, ctx, nodeId.longValue(), 0, otherNode, properties));
            }
        });

        // when
        createAndApplyTransaction((target, ctx, cursors) -> {
            target.visitRelationshipModifications(deletions(relationships.toArray(RelationshipData[]::new)));
            target.visitDeletedNode(nodeId.longValue());
        });

        // then
        try (StorageReader reader = storageEngine.newReader();
                StoreCursors storageCursors = storageEngine.createStorageCursors(NULL_CONTEXT);
                StorageNodeCursor nodeCursor = reader.allocateNodeCursor(NULL_CONTEXT, storageCursors, INSTANCE);
                DenseRelationshipCursor denseCursor =
                        storageEngine.stores().denseStore.allocateCursor(NULL_CONTEXT, INSTANCE)) {
            nodeCursor.single(nodeId.longValue());
            assertThat(nodeCursor.next()).isFalse();
            storageEngine
                    .stores()
                    .denseStore
                    .getRelationships(
                            denseCursor,
                            nodeId.longValue(),
                            ANY_RELATIONSHIP_TYPE,
                            Direction.BOTH,
                            BlockConstants.NULL,
                            false,
                            true);
            assertThat(denseCursor.next()).isFalse();
        }
    }

    @Test
    void shouldCreateRelationshipWithMaxInlinedPropertiesSize() throws Exception {
        // given
        MutableLong nodeId = new MutableLong();
        Set<StorageProperty> properties = new HashSet<>();
        createAndApplyTransaction((target, ctx, cursors) -> {
            nodeId.setValue(ctx.reserveNode());
            target.visitCreatedNode(nodeId.longValue());
            long otherNode = ctx.reserveNode();
            target.visitCreatedNode(otherNode);
            ByteArray prop = byteArray(new byte[5]); // 5 long bytearray seems to be 10B each + 1B extra at the start
            for (int j = 0; j < MAX_COLOCATED_RELATIONSHIP_PROPERTIES_DATA_BYTE_SIZE / 10; j++) {
                properties.add(new PropertyKeyValue(j, prop));
            }
            for (int i = 0; i < 10; i++) {
                createRelationship(target, ctx, nodeId.longValue(), 0, otherNode, properties);
            }
        });

        // then
        try (StorageReader reader = storageEngine.newReader();
                StoreCursors storageCursors = storageEngine.createStorageCursors(NULL_CONTEXT);
                StorageNodeCursor nodeCursor = reader.allocateNodeCursor(NULL_CONTEXT, storageCursors, INSTANCE);
                DenseRelationshipCursor denseCursor =
                        storageEngine.stores().denseStore.allocateCursor(NULL_CONTEXT, INSTANCE);
                StoragePropertyCursor propertyCursor =
                        reader.allocatePropertyCursor(NULL_CONTEXT, storageCursors, INSTANCE); ) {
            nodeCursor.single(nodeId.longValue());
            assertThat(nodeCursor.next()).isTrue();
            storageEngine
                    .stores()
                    .denseStore
                    .getRelationships(
                            denseCursor,
                            nodeId.longValue(),
                            ANY_RELATIONSHIP_TYPE,
                            Direction.BOTH,
                            BlockConstants.NULL,
                            false,
                            true);
            assertThat(denseCursor.next()).isTrue();
            denseCursor.properties(propertyCursor, ALL_PROPERTIES);

            // Check that we actually wrote to the limit!
            assertThat(denseCursor.getPropertiesBuffer().limit())
                    .isEqualTo(MAX_COLOCATED_RELATIONSHIP_PROPERTIES_DATA_BYTE_SIZE);

            Set<StorageProperty> readProperties = new HashSet<>();
            while (propertyCursor.next()) {
                readProperties.add(new PropertyKeyValue(propertyCursor.propertyKey(), propertyCursor.propertyValue()));
            }
            // And all properties were correct
            assertThat(readProperties).isEqualTo(properties);
        }
    }

    @Test
    void modifyingNodeShouldNotAccidentallyCreateNewBigValueRecordSparse() throws Exception {
        modifyingNodeShouldNotAccidentallyCreateNewBigValueRecord(0);
    }

    @Test
    void modifyingNodeShouldNotAccidentallyCreateNewBigValueRecordDense() throws Exception {
        modifyingNodeShouldNotAccidentallyCreateNewBigValueRecord(100);
    }

    private void modifyingNodeShouldNotAccidentallyCreateNewBigValueRecord(int numberOfRelationships) throws Exception {
        // given a node with a property that has a big value
        MutableLong nodeId = new MutableLong();
        long initializeBigValuePosition =
                storageEngine.stores().bigPropertyValueStore.getHighId();
        createAndApplyTransaction((target, ctx, cursors) -> {
            nodeId.setValue(ctx.reserveNode());
            target.visitCreatedNode(nodeId.longValue());
            target.visitNodePropertyChanges(
                    nodeId.longValue(),
                    singletonList(new PropertyKeyValue(0, stringValue(random.nextAlphaNumericString(100)))),
                    IntSets.immutable.empty());
            for (int i = 0; i < numberOfRelationships; i++) {
                target.visitRelationshipModifications(singleCreate(
                        ctx.reserveRelationship(nodeId.longValue(), nodeId.longValue(), 0, true, true),
                        0,
                        nodeId.longValue(),
                        nodeId.longValue()));
            }
        });
        long bigValuePosition = storageEngine.stores().bigPropertyValueStore.getHighId();
        assertThat(bigValuePosition).isGreaterThan(initializeBigValuePosition);

        // when
        createAndApplyTransaction((target, ctx, cursors) -> target.visitNodePropertyChanges(
                nodeId.longValue(), singletonList(new PropertyKeyValue(1, intValue(10))), IntSets.immutable.empty()));

        // then
        assertThat(storageEngine.stores().bigPropertyValueStore.getHighId()).isEqualTo(bigValuePosition);
    }

    @Test
    void modifyingNodeShouldNotAccidentallyCreateNewRelationshipBigValueRecordSparse() throws Exception {
        modifyingNodeShouldNotAccidentallyCreateNewRelationshipBigValueRecord(0);
    }

    @Test
    void modifyingNodeShouldNotAccidentallyCreateNewRelationshipBigValueRecordDense() throws Exception {
        modifyingNodeShouldNotAccidentallyCreateNewRelationshipBigValueRecord(100);
    }

    private void modifyingNodeShouldNotAccidentallyCreateNewRelationshipBigValueRecord(
            int numberOfAdditionalRelationships) throws Exception {
        // given a node with a property that has a big value
        MutableLong nodeId = new MutableLong();
        MutableLong otherNodeId = new MutableLong();
        long initializeBigValuePosition =
                storageEngine.stores().bigPropertyValueStore.getHighId();
        String value = random.nextAlphaNumericString(100);
        createAndApplyTransaction((target, ctx, cursors) -> {
            nodeId.setValue(ctx.reserveNode());
            otherNodeId.setValue(ctx.reserveNode());
            RelationshipData relationship = relationship(
                    0,
                    nodeId.longValue(),
                    otherNodeId.longValue(),
                    asSet(new PropertyKeyValue(0, stringValue(value))),
                    ctx);
            target.visitCreatedNode(nodeId.longValue());
            target.visitCreatedNode(otherNodeId.longValue());
            createRelationship(target, relationship);
            for (int i = 0; i < numberOfAdditionalRelationships; i++) {
                createRelationship(target, ctx, nodeId.longValue(), 0, nodeId.longValue(), emptySet());
            }
        });
        long bigValuePosition = storageEngine.stores().bigPropertyValueStore.getHighId();
        assertThat(bigValuePosition).isGreaterThan(initializeBigValuePosition);

        // when
        createAndApplyTransaction((target, ctx, cursors) -> {
            target.visitNodePropertyChanges(
                    nodeId.longValue(),
                    singletonList(new PropertyKeyValue(1, intValue(10))),
                    IntSets.immutable.empty());
            createRelationship(target, ctx, nodeId.longValue(), 0, nodeId.longValue(), emptySet());
        });

        // then
        assertThat(storageEngine.stores().bigPropertyValueStore.getHighId()).isEqualTo(bigValuePosition);
    }

    @ParameterizedTest
    @MethodSource("schemas")
    void shouldCreateUniquenessConstraint(SchemaDescriptor schema) throws Exception {
        // given
        long indexId = 1;
        long constraintId = 2;
        createAndApplyTransaction((target, ctx, cursors) -> target.visitAddedIndex(
                IndexPrototype.uniqueForSchema(schema).withName("My index").materialise(indexId)));

        // when
        createAndApplyTransaction((target, ctx, cursors) ->
                target.visitAddedConstraint(ConstraintDescriptorFactory.uniqueForSchema(schema)
                        .withName("Kid A")
                        .withId(constraintId)
                        .withOwnedIndexId(indexId)));

        // then
        Iterable<SchemaRule> schemaRules = storageEngine.stores().schemaStore.loadRules(false, NULL_CONTEXT);
        SchemaRule constraintRule = Iterators.filter(rule -> rule.getName().equals("Kid A"), schemaRules.iterator())
                .next();
        assertThat(constraintRule).isInstanceOf(ConstraintDescriptor.class);
        ConstraintDescriptor constraintDescriptor = (ConstraintDescriptor) constraintRule;
        assertThat(constraintDescriptor.type()).isEqualTo(ConstraintType.UNIQUE);
        assertThat(constraintDescriptor.schema()).isEqualTo(schema);
    }

    private static List<SchemaDescriptor> schemas() {
        return List.of(NODE_INDEX_SCHEMA, RELATIONSHIP_INDEX_SCHEMA);
    }

    @ParameterizedTest
    @MethodSource("schemas")
    void shouldCreateKeyConstraint(SchemaDescriptor schema) throws Exception {
        // given
        long indexId = 1;
        long constraintId = 2;
        createAndApplyTransaction((target, ctx, cursors) -> target.visitAddedIndex(
                IndexPrototype.uniqueForSchema(schema).withName("My index").materialise(indexId)));

        // when
        createAndApplyTransaction(
                (target, ctx, cursors) -> target.visitAddedConstraint(ConstraintDescriptorFactory.keyForSchema(schema)
                        .withName("Kid A")
                        .withId(constraintId)
                        .withOwnedIndexId(indexId)));

        // then
        Iterable<SchemaRule> schemaRules = storageEngine.stores().schemaStore.loadRules(false, NULL_CONTEXT);
        SchemaRule constraintRule = Iterators.filter(rule -> rule.getName().equals("Kid A"), schemaRules.iterator())
                .next();
        assertThat(constraintRule).isInstanceOf(ConstraintDescriptor.class);
        ConstraintDescriptor constraintDescriptor = (ConstraintDescriptor) constraintRule;
        assertThat(constraintDescriptor.type()).isEqualTo(ConstraintType.UNIQUE_EXISTS);
        assertThat(constraintDescriptor.schema()).isEqualTo(schema);
    }

    @ParameterizedTest
    @MethodSource("schemas")
    void shouldCreatePropertyExistenceConstraint(SchemaDescriptor schema) throws Exception {
        // given
        long constraintId = 2;
        createAndApplyTransaction((target, ctx, cursors) ->
                target.visitAddedConstraint(ConstraintDescriptorFactory.existsForSchema(schema, false)
                        .withName("Kid A")
                        .withId(constraintId)));

        // then
        Iterable<SchemaRule> schemaRules = storageEngine.stores().schemaStore.loadRules(false, NULL_CONTEXT);
        SchemaRule constraintRule = Iterators.filter(rule -> rule.getName().equals("Kid A"), schemaRules.iterator())
                .next();
        assertThat(constraintRule).isInstanceOf(ConstraintDescriptor.class);
        ConstraintDescriptor constraintDescriptor = (ConstraintDescriptor) constraintRule;
        assertThat(constraintDescriptor.type()).isEqualTo(ConstraintType.EXISTS);
    }

    @Test
    void shouldCreateAndDeleteRandomDataInMultipleTransactions() throws Exception {
        // given
        MutableLong nodeId = new MutableLong();
        List<Long> nodeIds = new ArrayList<>();
        createAndApplyTransaction((target, ctx, cursors) -> {
            nodeId.setValue(ctx.reserveNode());
            target.visitCreatedNode(nodeId.longValue());
            nodeIds.add(nodeId.longValue());
            for (int i = 0; i < 100; i++) {
                nodeIds.add(ctx.reserveNode());
            }
        });
        MutableLongObjectMap<Set<StorageProperty>> expectedOtherNodesProperties = LongObjectMaps.mutable.empty();
        MutableLongSet existenceOfNodeIds = LongSets.mutable.empty();
        existenceOfNodeIds.add(nodeId.longValue());

        // when
        MutableIntSet expectedLabels = IntSets.mutable.empty();
        Map<Integer, StorageProperty> expectedNodeProperties = new HashMap<>();
        Set<RelationshipData> expectedRelationships = new HashSet<>();
        int numRounds = 30;
        for (int r = 0; r < numRounds; r++) {
            int round = r;
            createAndApplyTransaction((target, ctx, cursors) -> {
                // === random label changes
                int numLabelChanges = random.nextInt(4);
                MutableIntSet addedLabels = IntSets.mutable.empty();
                MutableIntSet removedLabels = IntSets.mutable.empty();
                for (int i = 0; i < numLabelChanges; i++) {
                    int labelId = random.nextInt(10);
                    (expectedLabels.contains(labelId) ? removedLabels : addedLabels).add(labelId);
                }
                target.visitNodeLabelChanges(nodeId.longValue(), addedLabels, removedLabels);
                expectedLabels.addAll(addedLabels);
                expectedLabels.removeAll(removedLabels);

                // === random property changes
                int numPropertyChanges = random.nextInt(4);
                Set<StorageProperty> addedProperties = new HashSet<>();
                Set<Integer> propertiesInThisTx = new HashSet<>();
                MutableIntSet removedProperties = IntSets.mutable.empty();
                for (int i = 0; i < numPropertyChanges; i++) {
                    int propertyKeyId = random.nextInt(10);
                    // Only one operation per property in the same tx is allowed
                    if (propertiesInThisTx.contains(propertyKeyId)) {
                        continue;
                    }
                    propertiesInThisTx.add(propertyKeyId);
                    StorageProperty existing = expectedNodeProperties.get(propertyKeyId);
                    if (existing != null) {
                        if (random.nextBoolean()) {
                            removedProperties.add(propertyKeyId);
                        } else {
                            addedProperties.add(
                                    new PropertyKeyValue(propertyKeyId, randomUpdatedValue(existing.value())));
                        }
                    } else {
                        addedProperties.add(new PropertyKeyValue(propertyKeyId, random.nextValue()));
                    }
                }
                target.visitNodePropertyChanges(nodeId.longValue(), addedProperties, removedProperties);
                addedProperties.forEach(p -> expectedNodeProperties.put(p.propertyKeyId(), p));
                removedProperties.forEach(expectedNodeProperties::remove);

                // === random relationship changes
                Set<RelationshipData> createdRelationships = new HashSet<>();
                int relationshipCountCap = round < 10 ? 60 : Integer.MAX_VALUE;
                for (int i = 0;
                        i < numRounds - round
                                && (expectedRelationships.size() + createdRelationships.size()) < relationshipCountCap;
                        i++) {
                    long otherNodeId = random.among(nodeIds);
                    if (existenceOfNodeIds.add(otherNodeId)) {
                        target.visitCreatedNode(otherNodeId);
                        Set<StorageProperty> otherNodeProperties = randomProperties(random.nextInt(3));
                        target.visitNodePropertyChanges(otherNodeId, otherNodeProperties, IntSets.immutable.empty());
                        expectedOtherNodesProperties.put(otherNodeId, otherNodeProperties);
                    }
                    long startNode;
                    long endNode;
                    if (random.nextBoolean()) {
                        startNode = nodeId.longValue();
                        endNode = otherNodeId;
                    } else {
                        startNode = otherNodeId;
                        endNode = nodeId.longValue();
                    }
                    RelationshipData relationship = createRelationship(
                            target, ctx, startNode, random.nextInt(4), endNode, randomProperties(random.nextInt(3)));
                    createdRelationships.add(relationship);
                }
                for (int i = 0; i < round && !expectedRelationships.isEmpty(); i++) {
                    RelationshipData relationship = random.among(new ArrayList<>(expectedRelationships));
                    deleteRelationship(target, relationship);
                    expectedRelationships.remove(relationship);
                }
                expectedRelationships.addAll(createdRelationships);
            });

            // then
            try (StorageReader storageReader = storageEngine.newReader();
                    StoreCursors storageCursors = storageEngine.createStorageCursors(NULL_CONTEXT);
                    StorageNodeCursor nodeCursor =
                            storageReader.allocateNodeCursor(NULL_CONTEXT, storageCursors, INSTANCE);
                    StoragePropertyCursor propertyCursor =
                            storageReader.allocatePropertyCursor(NULL_CONTEXT, storageCursors, INSTANCE);
                    StorageRelationshipTraversalCursor relationshipCursor =
                            storageReader.allocateRelationshipTraversalCursor(NULL_CONTEXT, storageCursors, INSTANCE)) {
                List<Runnable> checks = new ArrayList<>();
                checks.add(() -> assertContentsOfNode(
                        nodeId.longValue(),
                        expectedLabels,
                        new HashSet<>(expectedNodeProperties.values()),
                        expectedRelationships,
                        nodeCursor,
                        propertyCursor,
                        relationshipCursor));
                checks.add(() -> expectedOtherNodesProperties.forEachKeyValue((otherNodeId, otherNodeProperties) -> {
                    Set<RelationshipData> otherNodeRelationships = expectedRelationships.stream()
                            .filter(rel -> rel.startNode() == otherNodeId || rel.endNode() == otherNodeId)
                            .collect(Collectors.toSet());
                    assertContentsOfNode(
                            otherNodeId,
                            IntSets.immutable.empty(),
                            otherNodeProperties,
                            otherNodeRelationships,
                            nodeCursor,
                            propertyCursor,
                            relationshipCursor);
                }));
                if (random.nextBoolean()) {
                    Collections.reverse(checks);
                }
                checks.forEach(Runnable::run);
            }
        }
    }

    @Test
    void shouldConcurrentlyCreateRelationshipsOnDenseNodes() throws Exception {
        // first make them dense
        long[] nodeIds = new long[4];
        Set<RelationshipData> relationships = new HashSet<>();
        createAndApplyTransaction((target, ctx, cursors) -> {
            for (int i = 0; i < nodeIds.length; i++) {
                nodeIds[i] = ctx.reserveNode();
                target.visitCreatedNode(nodeIds[i]);
            }
            for (int i = 0; i < 100 * nodeIds.length; i++) {
                long startNode = nodeIds[random.nextInt(nodeIds.length)];
                long endNode = nodeIds[random.nextInt(nodeIds.length)];
                relationships.add(createRelationship(target, ctx, startNode, 0, endNode, emptySet()));
            }
        });

        // when letting a couple of threads try to create or delete relationships for them
        ConcurrentLinkedQueue<RelationshipData> createdRelationships = new ConcurrentLinkedQueue<>();
        Race race = new Race().withEndCondition(() -> false);
        race.addContestants(
                nodeIds.length,
                id -> throwing(() -> {
                    long nodeId = nodeIds[id];
                    createAndApplyTransaction((target, ctx, cursors) -> {
                        long otherNodeId = ctx.reserveNode();
                        target.visitCreatedNode(otherNodeId);
                        createdRelationships.add(createRelationship(target, ctx, nodeId, 1, otherNodeId, emptySet()));
                    });
                }),
                1_000);
        race.goUnchecked();

        // then
        relationships.addAll(createdRelationships);
        for (long nodeId : nodeIds) {
            assertContentsOfNode(
                    nodeId,
                    IntSets.immutable.empty(),
                    emptySet(),
                    relationships.stream()
                            .filter(r -> r.startNode() == nodeId || r.endNode() == nodeId)
                            .collect(Collectors.toSet()));
        }
    }

    @Test
    void shouldSelectRelationshipsToSpecificNeighbourNode() throws Exception {
        // given
        MutableLong nodeId = new MutableLong();
        createAndApplyTransaction((target, ctx, cursors) -> {
            nodeId.setValue(ctx.reserveNode());
            target.visitCreatedNode(nodeId.longValue());
        });
        int numTypes = 4;

        // when
        Set<RelationshipData> relationships = new HashSet<>();
        List<Long> otherNodeIds = new ArrayList<>();
        for (int r = 0; r < 50; r++) {
            createAndApplyTransaction((target, ctx, cursors) -> {
                for (int i = 0; i < 10; i++) {
                    int type = random.nextInt(numTypes);
                    long otherNodeId;
                    if (otherNodeIds.isEmpty() || random.nextFloat() < 0.2) {
                        // Create a new other node
                        otherNodeId = ctx.reserveNode();
                        target.visitCreatedNode(otherNodeId);
                        otherNodeIds.add(otherNodeId);
                    } else {
                        // Reuse an existing other node
                        otherNodeId = random.among(otherNodeIds);
                    }
                    boolean outgoing = random.nextBoolean();
                    long startNode = outgoing ? nodeId.longValue() : otherNodeId;
                    long endNode = outgoing ? otherNodeId : nodeId.longValue();
                    relationships.add(createRelationship(target, ctx, startNode, type, endNode, emptySet()));
                }
            });

            // then assert relationshipsTo here for all neighbour nodes
            for (Long otherNodeId : otherNodeIds) {
                for (int type = 0; type < numTypes; type++) {
                    assertRelationshipsTo(
                            nodeId.longValue(), relationships, selection(type, Direction.BOTH), otherNodeId);
                    assertRelationshipsTo(
                            nodeId.longValue(), relationships, selection(type, Direction.OUTGOING), otherNodeId);
                    assertRelationshipsTo(
                            nodeId.longValue(), relationships, selection(type, Direction.INCOMING), otherNodeId);
                }
            }
        }
    }

    @Test
    void shouldFindAllDenseRelationshipsToSpecificDenseNeighbourNode() throws Exception {
        // given
        MutableLong nodeId = new MutableLong();
        Set<RelationshipData> relationships = new HashSet<>();
        List<Long> otherNodeIds = new ArrayList<>();

        int type = 0;
        createAndApplyTransaction((target, ctx, cursors) -> {
            nodeId.setValue(ctx.reserveNode());
            target.visitCreatedNode(nodeId.longValue());

            for (int j = 0; j < 2; j++) {
                long otherNode = ctx.reserveNode();
                target.visitCreatedNode(otherNode);
                otherNodeIds.add(otherNode);
                for (int i = 0; i < 300; i++) // enough to be dense type
                {
                    relationships.add(createRelationship(target, ctx, nodeId.getValue(), type, otherNode, emptySet()));
                }
            }
        });
        // we're deleting the relationships to make the test more manageable (but we want the types to be dense still)
        createAndApplyTransaction((target, ctx, cursors) -> relationships.forEach(r -> deleteRelationship(target, r)));
        relationships.clear();
        createAndApplyTransaction((target, ctx, cursors) -> {
            for (long otherNodeId : otherNodeIds) {
                relationships.add(createRelationship(target, ctx, nodeId.getValue(), type, otherNodeId, emptySet()));
                relationships.add(createRelationship(target, ctx, otherNodeId, type, nodeId.getValue(), emptySet()));
            }
            relationships.add(createRelationship(target, ctx, nodeId.getValue(), type, nodeId.getValue(), emptySet()));
        });

        // when/then
        for (long otherNodeId : otherNodeIds) {
            assertRelationshipsTo(nodeId.longValue(), relationships, selection(type, Direction.BOTH), otherNodeId);
            assertRelationshipsTo(otherNodeId, relationships, selection(type, Direction.BOTH), nodeId.longValue());
        }
    }

    @ParameterizedTest
    @MethodSource("dataForMostEfficientNodeForRelationshipsTo")
    void shouldPickMostEfficientNodeForRelationshipsTo(
            int selectedType,
            List<IntIntPair> sourceRelationshipCounts,
            List<IntIntPair> targetRelationshipCounts,
            Boolean mustSelectSource)
            throws Exception {
        // given the specified data
        var sourceNode = new MutableLong();
        var targetNode = new MutableLong();
        var otherNode = new MutableLong();
        var expectedRelationships = new HashSet<RelationshipData>();
        createAndApplyTransaction((target, context, storeCursors) -> {
            sourceNode.setValue(createNode(target, context));
            targetNode.setValue(createNode(target, context));
            otherNode.setValue(createNode(target, context));
            for (var entry : sourceRelationshipCounts) {
                var type = entry.getOne();
                var count = entry.getTwo();
                for (var i = 0; i < count; i++) {
                    var endNode = i == 0 ? targetNode.longValue() : otherNode.longValue();
                    var relationship = createRelationship(
                            target, context, sourceNode.longValue(), type, endNode, Collections.emptySet());
                    if (i == 0) {
                        expectedRelationships.add(relationship);
                    }
                }
            }
            for (var entry : targetRelationshipCounts) {
                var type = entry.getOne();
                var count = entry.getTwo();
                for (var i = 0; i < count; i++) {
                    createRelationship(
                            target,
                            context,
                            targetNode.longValue(),
                            type,
                            otherNode.longValue(),
                            Collections.emptySet());
                }
            }
        });

        assertRelationshipsTo(
                sourceNode.longValue(),
                expectedRelationships,
                selection(selectedType, Direction.OUTGOING),
                targetNode.longValue());
        assertThat(cursorAccessPatternTracer.allTracers.stream()
                        .findFirst()
                        .get()
                        .getLastNodeRelationshipsOriginNodeId())
                .isEqualTo(
                        mustSelectSource == null || mustSelectSource ? sourceNode.longValue() : targetNode.longValue());
        assertRelationshipsTo(
                targetNode.longValue(),
                expectedRelationships,
                selection(selectedType, Direction.INCOMING),
                sourceNode.longValue());
        assertThat(cursorAccessPatternTracer.allTracers.stream()
                        .findFirst()
                        .get()
                        .getLastNodeRelationshipsOriginNodeId())
                .isEqualTo(
                        mustSelectSource == null || !mustSelectSource
                                ? targetNode.longValue()
                                : sourceNode.longValue());
    }

    @ParameterizedTest
    @CsvSource(value = {"false,false", "false,true", "true,false", "true,true"})
    void shouldPickMostEfficientNodeForSingleRelationshipLoad(boolean sourceNodeDense, boolean denseNodeIsOwner)
            throws Exception {
        // given
        var mainNode = new MutableLong();
        var otherNode = new MutableLong();
        var relationship = new MutableObject<RelationshipData>();
        int relationshipsToCreate = RelationshipId.MAX_LOCAL_ID + 10;
        int whenToCreateRelationshipToOtherNode = denseNodeIsOwner ? 0 : relationshipsToCreate - 1;
        createAndApplyTransaction((target, context, storeCursors) -> {
            mainNode.setValue(createNode(target, context));
            otherNode.setValue(createNode(target, context));
            for (int i = 0; i < relationshipsToCreate; i++) {
                long otherNodeId =
                        i == whenToCreateRelationshipToOtherNode ? otherNode.longValue() : createNode(target, context);
                long sourceNodeId = sourceNodeDense ? mainNode.longValue() : otherNodeId;
                long targetNodeId = sourceNodeDense ? otherNodeId : mainNode.longValue();
                var rel = createRelationship(
                        target,
                        context,
                        sourceNodeId,
                        0,
                        targetNodeId,
                        List.of(new PropertyKeyValue(0, Values.intValue(i))));
                if (otherNodeId == otherNode.longValue()) {
                    relationship.setValue(rel);
                }
            }
        });

        // when
        try (var reader = storageEngine.newReader();
                var cursors = storageEngine.createStorageCursors(NULL_CONTEXT);
                var relationshipCursor = reader.allocateRelationshipScanCursor(NULL_CONTEXT, cursors, INSTANCE);
                var propertyCursor = reader.allocatePropertyCursor(NULL_CONTEXT, cursors, INSTANCE)) {
            var rel = relationship.getValue();
            relationshipCursor.single(rel.id(), rel.startNode(), rel.type(), rel.endNode());
            assertThat(relationshipCursor.next()).isTrue();
            relationshipCursor.properties(propertyCursor, ALL_PROPERTIES);
            assertThat(propertyCursor.next()).isTrue();
            assertThat(propertyCursor.propertyValue()).isEqualTo(Values.intValue(whenToCreateRelationshipToOtherNode));
            if (!sourceNodeDense) {
                assertThat(cursorAccessPatternTracer.allTracers.stream()
                                .anyMatch(tracer -> tracer.getDenseNodeSeeks() > 0))
                        .isFalse();
            }
        }
    }

    private static Stream<Arguments> dataForMostEfficientNodeForRelationshipsTo() {
        // Cases:
        // - sparse - sparse (we don't compare counts because that's probably just too much overhead
        // - sparse - dense of the specific type(s)
        // - sparse - dense of other types
        // - dense of the specific type(s) - dense of other types
        // - dense of other types - dense of other types
        // Generally dense of other type(s) effectively means sparse, but test for those cases because previously
        // the code didn't check whether the node was dense for the specific type(s)

        var selectedType = 0;
        var otherType = 1;
        var permutations = new ArrayList<Arguments>();
        permutations.add(arguments(selectedType, List.of(pair(selectedType, 1)), List.of(), null));
        permutations.add(arguments(
                selectedType, List.of(pair(selectedType, 1)), List.of(pair(selectedType, DENSE_THRESHOLD)), true));
        permutations.add(arguments(
                selectedType, List.of(pair(selectedType, 1)), List.of(pair(otherType, DENSE_THRESHOLD)), null));
        permutations.add(arguments(
                selectedType,
                List.of(pair(selectedType, DENSE_THRESHOLD)),
                List.of(pair(otherType, DENSE_THRESHOLD)),
                false));
        permutations.add(arguments(
                selectedType,
                List.of(pair(selectedType, 1), pair(otherType, DENSE_THRESHOLD)),
                List.of(pair(otherType, DENSE_THRESHOLD)),
                null));
        return permutations.stream();
    }

    @Test
    void shouldHandleComplexRelationshipSelection() throws Exception {
        // given
        var types = new int[] {0, 1, 2, 3, 4};
        var denseTypes = random.selection(types, 1, types.length, false);
        var nodeId = new MutableLong();
        var otherNodeIds = new long[10];
        createAndApplyTransaction((target, ctx, cursors) -> {
            nodeId.setValue(ctx.reserveNode());
            target.visitCreatedNode(nodeId.longValue());
            for (var i = 0; i < otherNodeIds.length; i++) {
                var otherNodeId = ctx.reserveNode();
                otherNodeIds[i] = otherNodeId;
                target.visitCreatedNode(otherNodeId);
            }
        });

        // when
        var relationships = new ArrayList<RelationshipData>();
        createAndApplyTransaction((target, ctx, cursors) -> {
            for (var type : types) {
                var typeIsDense = ArrayUtils.contains(denseTypes, type);
                var numRelationships = typeIsDense ? 1_000 : 10;
                for (var i = 0; i < numRelationships; i++) {
                    var direction = random.among(RelationshipDirection.values());
                    var startNodeId =
                            direction.matches(Direction.OUTGOING) ? nodeId.longValue() : random.among(otherNodeIds);
                    var endNodeId =
                            direction.matches(Direction.INCOMING) ? random.among(otherNodeIds) : nodeId.longValue();
                    var relationship = new RelationshipData(
                            ctx.reserveRelationship(startNodeId, endNodeId, type, false, false),
                            type,
                            startNodeId,
                            endNodeId,
                            new HashSet<>());
                    relationships.add(relationship);
                }
            }
            target.visitRelationshipModifications(creations(relationships.toArray(RelationshipData[]::new)));
        });

        // then
        for (var selectionRound = 0; selectionRound < 10; selectionRound++) {
            var selection = randomComplexRelationshipSelection(types);
            assertRelationships(nodeId.longValue(), relationships, selection);
        }
    }

    @Test
    void shouldReusePropertyCursorBetweenDenseRelationshipsAndNodes() throws Exception {
        // given
        MutableLong nodeId = new MutableLong();
        Set<StorageProperty> relationshipProperties =
                asSet(new PropertyKeyValue(1, stringValue("abc")), new PropertyKeyValue(2, longValue(123)));
        Set<StorageProperty> nodeProperties = asSet(new PropertyKeyValue(1, stringValue("rts")));
        createAndApplyTransaction((target, ctx, cursors) -> {
            nodeId.setValue(ctx.reserveNode());
            target.visitCreatedNode(nodeId.longValue());
            for (int i = 0; i < DENSE_THRESHOLD; i++) {
                long otherNodeId = ctx.reserveNode();
                target.visitCreatedNode(otherNodeId);
                target.visitRelationshipModifications(singleCreate(
                        ctx.reserveRelationship(nodeId.longValue(), otherNodeId, 0, true, true),
                        0,
                        nodeId.longValue(),
                        otherNodeId,
                        relationshipProperties));
            }
            target.visitNodePropertyChanges(nodeId.longValue(), nodeProperties, IntSets.immutable.empty());
        });

        // when
        try (var reader = storageEngine.newReader();
                var storageCursors = storageEngine.createStorageCursors(NULL_CONTEXT);
                var nodeCursor = reader.allocateNodeCursor(NULL_CONTEXT, storageCursors, INSTANCE);
                var relationshipCursor =
                        reader.allocateRelationshipTraversalCursor(NULL_CONTEXT, storageCursors, INSTANCE);
                var propertyCursor = reader.allocatePropertyCursor(NULL_CONTEXT, storageCursors, INSTANCE)) {
            nodeCursor.single(nodeId.longValue());
            nodeCursor.next();
            nodeCursor.relationships(relationshipCursor, ALL_RELATIONSHIPS);
            assertThat(relationshipCursor.next()).isTrue();

            // then
            relationshipCursor.properties(propertyCursor, ALL_PROPERTIES);
            assertProperties(relationshipProperties, propertyCursor);
            nodeCursor.properties(propertyCursor, ALL_PROPERTIES);
            assertProperties(nodeProperties, propertyCursor);
        }
    }

    @Test
    void shouldChangeRelationshipProperties() throws Exception {
        // given
        MutableLong nodeId = new MutableLong();
        createAndApplyTransaction((target, ctx, cursors) -> {
            nodeId.setValue(ctx.reserveNode());
            target.visitCreatedNode(nodeId.longValue());
        });

        // when
        Set<RelationshipData> expectedRelationships = new HashSet<>();
        for (int t = 0; t < 30; t++) {
            createAndApplyTransaction((target, ctx, cursors) -> {
                // Change some properties on existing relationships
                RelationshipData[] existingRelationships = expectedRelationships.toArray(new RelationshipData[0]);
                int numRelationshipsChanged = min(existingRelationships.length, random.nextInt(1, 10));
                MutableLongSet changedRelationships = LongSets.mutable.empty();
                for (int r = 0; r < numRelationshipsChanged; r++) {
                    RelationshipData relationship = random.among(existingRelationships);
                    if (!changedRelationships.add(relationship.id())) {
                        r--;
                        continue;
                    }

                    List<StorageProperty> added = new ArrayList<>();
                    MutableIntSet removed = IntSets.mutable.empty();
                    int numChanges = min(relationship.addedProperties().size(), random.nextInt(1, 3));
                    Map<Integer, Value> map = relationship.addedProperties().stream()
                            .collect(toMap(StorageProperty::propertyKeyId, StorageProperty::value));
                    MutableIntSet changedKeys = IntSets.mutable.empty();
                    for (int c = 0; c < numChanges; c++) {
                        int key = random.nextInt(10);
                        if (!changedKeys.add(key)) {
                            c--;
                            continue;
                        }
                        Value existingValue = map.get(key);
                        if (existingValue != null) {
                            if (random.nextBoolean()) {
                                Value newValue = randomUpdatedValue(existingValue);
                                added.add(new PropertyKeyValue(key, newValue));
                                map.put(key, newValue);
                            } else {
                                removed.add(key);
                                map.remove(key);
                            }
                        } else {
                            Value newValue = random.nextValue();
                            added.add(new PropertyKeyValue(key, newValue));
                            map.put(key, newValue);
                        }
                    }

                    updateRelationship(target, relationship, added, removed);
                    relationship.addedProperties().clear();
                    map.forEach((key, value) -> relationship.addedProperties().add(new PropertyKeyValue(key, value)));
                }

                // Create some more relationships
                for (int i = 0; i < 10; i++) {
                    expectedRelationships.add(createRelationship(
                            target,
                            ctx,
                            nodeId.longValue(),
                            0,
                            nodeId.longValue(),
                            randomProperties(random.nextInt(1, 5))));
                }
            });

            assertContentsOfNode(nodeId.longValue(), IntSets.immutable.empty(), emptySet(), expectedRelationships);
        }
    }

    @Test
    void shouldDeleteFromDegreesStoreOnNodeDelete() throws Exception {
        // given
        MutableLong nodeId = new MutableLong();
        List<RelationshipData> relationships = new ArrayList<>();
        createAndApplyTransaction((target, ctx, cursors) -> {
            nodeId.setValue(ctx.reserveNode());
            target.visitCreatedNode(nodeId.longValue());
            long otherNode = ctx.reserveNode();
            target.visitCreatedNode(otherNode);
            for (int i = 0; i < 1_000; i++) {
                relationships.add(createRelationship(target, ctx, nodeId.longValue(), 0, otherNode, emptySet()));
            }
        });
        assertThat(getDegree(nodeId.longValue(), 0)).isEqualTo(relationships.size());

        // when
        createAndApplyTransaction((target, ctx, cursors) -> {
            target.visitRelationshipModifications(deletions(relationships.toArray(RelationshipData[]::new)));
            target.visitDeletedNode(nodeId.longValue());
        });

        // then
        assertThat(getDegree(nodeId.longValue(), 0)).isEqualTo(0);
    }

    private long getDegree(long nodeId, int type) {
        SingleDegree singleDegree = new SingleDegree();
        storageEngine
                .stores()
                .relationshipDegreesStore
                .degrees(nodeId, singleDegree, RelationshipSelection.selection(type, Direction.OUTGOING), NULL_CONTEXT);
        long total = singleDegree.getTotal();
        return total;
    }

    @Test
    void shouldDeleteDenseNodeAfterAllItsRelationshipsWerePreviouslyDeleted() throws Exception {
        // given
        MutableLong nodeId = new MutableLong();
        List<RelationshipData> relationships = new ArrayList<>();
        createAndApplyTransaction((target, ctx, cursors) -> {
            nodeId.setValue(ctx.reserveNode());
            target.visitCreatedNode(nodeId.longValue());
            long otherNode = ctx.reserveNode();
            target.visitCreatedNode(otherNode);
            for (int i = 0; i < 1_000; i++) {
                relationships.add(createRelationship(target, ctx, nodeId.longValue(), 0, otherNode, emptySet()));
            }
        });
        createAndApplyTransaction((target, ctx, cursors) ->
                target.visitRelationshipModifications(deletions(relationships.toArray(RelationshipData[]::new))));

        // when
        createAndApplyTransaction((target, ctx, cursors) -> target.visitDeletedNode(nodeId.longValue()));

        // then
        try (DenseRelationshipCursor denseRelationshipCursor =
                storageEngine.stores().denseStore.allocateCursor(NULL_CONTEXT, INSTANCE)) {
            storageEngine
                    .stores()
                    .denseStore
                    .getRelationships(
                            denseRelationshipCursor,
                            nodeId.longValue(),
                            ANY_RELATIONSHIP_TYPE,
                            Direction.BOTH,
                            BlockConstants.NULL,
                            false,
                            true);
            denseRelationshipCursor.next();
        }
    }

    @Test
    void shouldReadConsistentNodePropertiesThroughConcurrentChanges() throws Exception {
        // given a node with two properties, one inlined and one big
        MutableLong nodeId = new MutableLong();
        int key1 = 1;
        int key2 = 2;
        createAndApplyTransaction((target, ctx, cursors) -> {
            nodeId.setValue(nodeId.longValue());
            target.visitCreatedNode(nodeId.longValue());
            List<StorageProperty> initialProperties = new ArrayList<>();
            initialProperties.add(
                    new PropertyKeyValue(key1, stringValue(String.valueOf('a').repeat(3))));
            initialProperties.add(
                    new PropertyKeyValue(key2, stringValue(String.valueOf('a').repeat(100))));
            target.visitNodePropertyChanges(nodeId.longValue(), initialProperties, IntSets.immutable.empty());
        });

        // when these two properties change in tandem atomically in a transaction (to the same string value although one
        // longer than the other)
        AtomicInteger numWrites = new AtomicInteger();
        Race race = new Race().withEndCondition(() -> numWrites.get() >= 100);
        // Writer
        race.addContestant(throwing(() -> createAndApplyTransaction((target, ctx, cursors) -> {
            char ch = (char) ('a' + numWrites.incrementAndGet());
            List<StorageProperty> properties = new ArrayList<>();
            properties.add(
                    new PropertyKeyValue(key1, stringValue(String.valueOf(ch).repeat(3))));
            properties.add(
                    new PropertyKeyValue(key2, stringValue(String.valueOf(ch).repeat(100))));
            target.visitNodePropertyChanges(nodeId.longValue(), properties, IntSets.immutable.empty());
            Thread.sleep(1);
        })));
        // Reader
        race.addContestant(() -> {
            try (var storageReader = storageEngine.newReader();
                    var storageCursors = storageEngine.createStorageCursors(NULL_CONTEXT);
                    var nodeCursor = storageReader.allocateNodeCursor(NULL_CONTEXT, storageCursors, INSTANCE);
                    var propertyCursor = storageReader.allocatePropertyCursor(NULL_CONTEXT, storageCursors, INSTANCE)) {
                nodeCursor.single(nodeId.longValue());
                nodeCursor.next();
                nodeCursor.properties(propertyCursor, ALL_PROPERTIES);
                var properties = readProperties(propertyCursor);
                var expectedChar = Character.MIN_VALUE;
                var seenKeys = IntSets.mutable.empty();
                for (StorageProperty property : properties) {
                    assertThat(property.value()).isInstanceOf(StringValue.class);
                    String string = ((StringValue) property.value()).stringValue();
                    char[] chars = string.toCharArray();
                    for (char ch : chars) {
                        if (expectedChar == Character.MIN_VALUE) {
                            expectedChar = ch;
                        }
                        assertThat(ch).isEqualTo(expectedChar);
                    }
                    assertThat(seenKeys.add(property.propertyKeyId())).isTrue();
                }
                assertThat(seenKeys).isEqualTo(IntSets.mutable.of(key1, key2));
            }
        });

        // then concurrent readers should observe these two properties having the same string value
        race.goUnchecked();
    }

    @Test
    void shouldReadConsistentBigPropertiesThroughConcurrentDenseChanges() throws Exception {
        // given a dense node with more and more big properties, all of the properties should
        // be properly expanded by the reader
        var nodeId = new MutableLong();
        var otherNodeId = new MutableLong();
        var relationshipId = new MutableLong();
        final int type = 1;
        createAndApplyTransaction((target, ctx, cursors) -> {
            nodeId.setValue(ctx.reserveNode());
            target.visitCreatedNode(nodeId.longValue());
            // Create the relationship that we are to read later on
            otherNodeId.setValue(ctx.reserveNode());
            target.visitCreatedNode(otherNodeId.longValue());
            relationshipId.setValue(ctx.reserveRelationship(nodeId.longValue(), nodeId.longValue(), type, true, true));
            target.visitRelationshipModifications(
                    singleCreate(relationshipId.longValue(), type, nodeId.longValue(), otherNodeId.longValue()));
            // Create all the other ones to make the first one dense
            for (int i = 0; i < DENSE_THRESHOLD; i++) {
                var tempOtherNodeId = ctx.reserveNode();
                target.visitCreatedNode(tempOtherNodeId);

                target.visitRelationshipModifications(singleCreate(
                        ctx.reserveRelationship(nodeId.longValue(), nodeId.longValue(), type, true, true),
                        type,
                        nodeId.longValue(),
                        tempOtherNodeId));
            }
        });

        var numWrites = new AtomicInteger();
        var race = new Race().withEndCondition(() -> numWrites.get() >= 50);
        final int N = Properties.MAX_INLINED_VALUE_SIZE * 2;
        // Writer
        race.addContestant(throwing(() -> createAndApplyTransaction((target, ctx, cursors) -> {
            int propertyKey = numWrites.incrementAndGet();
            var value = Values.of(random.nextAlphaNumericString(N, N * 2));
            updateRelationship(
                    target,
                    relationshipId.longValue(),
                    type,
                    nodeId.longValue(),
                    otherNodeId.longValue(),
                    List.of(new PropertyKeyValue(propertyKey, value)),
                    IntSets.mutable.empty());
            Thread.sleep(1);
        })));
        // Reader
        race.addContestant(() -> {
            try (var storageReader = storageEngine.newReader();
                    var storageCursors = storageEngine.createStorageCursors(NULL_CONTEXT);
                    var nodeCursor = storageReader.allocateNodeCursor(NULL_CONTEXT, storageCursors, INSTANCE);
                    var relationshipCursor =
                            storageReader.allocateRelationshipTraversalCursor(NULL_CONTEXT, storageCursors, INSTANCE);
                    var propertyCursor = storageReader.allocatePropertyCursor(NULL_CONTEXT, storageCursors, INSTANCE)) {
                nodeCursor.single(nodeId.longValue());
                nodeCursor.next();
                nodeCursor.relationshipsTo(
                        relationshipCursor, selection(type, Direction.OUTGOING), otherNodeId.longValue());
                relationshipCursor.next();
                relationshipCursor.properties(propertyCursor, ALL_PROPERTIES);
                // Verify that every found property really is a long string
                while (propertyCursor.next()) {
                    var value = propertyCursor.propertyValue().asObject();
                    assertThat(value).isInstanceOf(String.class);
                    assertThat(((String) value).length()).isGreaterThanOrEqualTo(N);
                }
            }
        });
        race.goUnchecked();
    }

    // TODO we need tests for this scenario:
    //  There's a sparse relationship R of type T in node N, and R gets deleted while at the same time
    //  (in the same transaction) T turns dense for that node. Deletion of that mapped relationship ID,
    //  if it was mapped didn't happen in this case.
    //  The thing is that it's super tricky to get a node into that state, i.e. exhausted local rel ID for a type
    //  while still keeping that type sparse, and then move that type to dense when deleting a mapped relationship.
    //  Potentially it needs to happen using a rel type bloom filter collision too?

    @Test
    void shouldDeleteSparseRelationshipFromIndexWhenTypeMovingToDense() throws Exception {
        // given
        var index = createIndex(RELATIONSHIP_INDEX_SCHEMA);
        var nodeId = new MutableLong();
        var otherNodeId = new MutableLong();
        var relationship = new MutableObject<RelationshipData>();
        var relationshipPropertyValue = stringValue("abc");

        // when
        shouldGenerateIndexUpdates(
                index,
                (target, ctx, cursors) -> {
                    // Create R
                    nodeId.setValue(ctx.reserveNode());
                    otherNodeId.setValue(ctx.reserveNode());
                    target.visitCreatedNode(nodeId.longValue());
                    target.visitCreatedNode(otherNodeId.longValue());
                    relationship.setValue(createRelationship(
                            target,
                            ctx,
                            nodeId.longValue(),
                            RELATIONSHIP_INDEX_SCHEMA.getRelTypeId(),
                            otherNodeId.longValue(),
                            Set.of(new PropertyKeyValue(
                                    RELATIONSHIP_INDEX_SCHEMA.getPropertyId(), relationshipPropertyValue))));
                    target.visitRelationshipModifications(creations(relationship.getValue()));
                },
                (target, ctx, cursors) -> {
                    // Create tons of other relationships of same type as R, such that the type goes dense, and delete R
                    var relationships = new RelationshipData[500];
                    for (var i = 0; i < relationships.length; i++) {
                        relationships[i] = createRelationship(
                                target,
                                ctx,
                                nodeId.longValue(),
                                RELATIONSHIP_INDEX_SCHEMA.getRelTypeId(),
                                otherNodeId.longValue(),
                                Set.of(new PropertyKeyValue(0, Values.stringValue("abc" + i))));
                    }
                    target.visitRelationshipModifications(new FlatRelationshipModifications(
                            relationships, new RelationshipData[] {relationship.getValue()}));
                },
                idx -> {
                    // Removal of R from the index
                    return Set.of(lazyValueIndexEntryUpdatesRemoveFromConstants(
                            relationship.getValue().id(), idx, relationshipPropertyValue));
                });
    }

    @Test
    void nodeIndexChangesWithBigValues() throws Exception {
        // given
        createIndex(NODE_INDEX_SCHEMA);
        var nodeId = new MutableLong();
        createAndApplyTransaction((target, context, storeCursors) -> {
            nodeId.setValue(context.reserveNode());
            target.visitCreatedNode(nodeId.longValue());
            target.visitNodeLabelChanges(
                    nodeId.longValue(),
                    IntSets.immutable.of(NODE_INDEX_SCHEMA.getLabelId()),
                    IntSets.immutable.empty());
            target.visitNodePropertyChanges(
                    nodeId.longValue(),
                    List.of(new PropertyKeyValue(
                            NODE_INDEX_SCHEMA.getPropertyId(), random.nextAlphaNumericTextValue(300, 400))),
                    IntLists.immutable.empty());
        });

        // when changing/deleting big values affecting indexes
        // then don't read those (which should be present in the node command index data) from the store

        // change big value
        try (var tx = createTransaction(
                storageEngine,
                (target, context, storeCursors) -> target.visitNodePropertyChanges(
                        nodeId.longValue(),
                        List.of(new PropertyKeyValue(
                                NODE_INDEX_SCHEMA.getPropertyId(), random.nextAlphaNumericTextValue(300, 400))),
                        IntLists.immutable.empty()))) {
            applyAndVerifyNoReadCursor(tx, BlockCursorTypes.BIG_PROPERTY_CURSOR);
        }

        // delete big value
        try (var tx = createTransaction(
                storageEngine,
                (target, context, storeCursors) -> target.visitNodePropertyChanges(
                        nodeId.longValue(),
                        Collections.emptyList(),
                        IntLists.immutable.of(NODE_INDEX_SCHEMA.getPropertyId())))) {
            applyAndVerifyNoReadCursor(tx, BlockCursorTypes.BIG_PROPERTY_CURSOR);
        }
    }

    @Test
    void shouldGenerateNodeIndexUpdatesForAddedLabelAndUnchangedPropertyInX1() throws Exception {
        // given
        var index = createIndex(NODE_INDEX_SCHEMA);
        var nodeId = new MutableLong();
        var value = random.nextAlphaNumericTextValue(15, 15);
        var indexedKey = NODE_INDEX_SCHEMA.getPropertyId();
        shouldGenerateIndexUpdates(
                index,
                (target, context, storeCursors) -> {
                    nodeId.setValue(context.reserveNode());
                    target.visitCreatedNode(nodeId.longValue());
                    target.visitNodeLabelChanges(
                            nodeId.longValue(), IntSets.immutable.of(6, 7, 8), IntSets.immutable.empty());
                    List<StorageProperty> properties = new ArrayList<>();
                    for (var key = indexedKey - 1; key < indexedKey + 1; key++) {
                        properties.add(new PropertyKeyValue(
                                key, key == indexedKey ? value : random.nextAlphaNumericTextValue(15, 15)));
                    }
                    target.visitNodePropertyChanges(nodeId.longValue(), properties, IntLists.immutable.empty());
                },
                (target, context, storeCursors) -> target.visitNodeLabelChanges(
                        nodeId.longValue(),
                        IntSets.immutable.of(NODE_INDEX_SCHEMA.getLabelId()),
                        IntSets.immutable.empty()),
                idx -> asSet(lazyValueIndexEntryUpdatesAddFromConstants(nodeId.longValue(), idx, value)));
    }

    @Test
    void shouldGenerateNodeIndexUpdatesForAddedLabelAndUnchangedPropertyInXD() throws Exception {
        // given
        var index = createIndex(NODE_INDEX_SCHEMA);
        var nodeId = new MutableLong();
        var value = random.nextAlphaNumericTextValue(15, 15);
        shouldGenerateIndexUpdates(
                index,
                (target, context, storeCursors) -> {
                    nodeId.setValue(context.reserveNode());
                    target.visitCreatedNode(nodeId.longValue());
                    target.visitNodeLabelChanges(
                            nodeId.longValue(), IntSets.immutable.of(6, 7, 8), IntSets.immutable.empty());
                    List<StorageProperty> properties = new ArrayList<>();
                    for (var key = 0; key < 50; key++) {
                        properties.add(new PropertyKeyValue(
                                key,
                                key == NODE_INDEX_SCHEMA.getPropertyId()
                                        ? value
                                        : random.nextAlphaNumericTextValue(15, 15)));
                    }
                    target.visitNodePropertyChanges(nodeId.longValue(), properties, IntLists.immutable.empty());
                },
                (target, context, storeCursors) -> target.visitNodeLabelChanges(
                        nodeId.longValue(),
                        IntSets.immutable.of(NODE_INDEX_SCHEMA.getLabelId()),
                        IntSets.immutable.empty()),
                idx -> asSet(lazyValueIndexEntryUpdatesAddFromConstants(nodeId.longValue(), idx, value)));
    }

    @TestFactory
    Collection<DynamicTest> shouldSeeAllLabelPropertiesPermutations() {
        List<DynamicTest> tests = new ArrayList<>();
        tests.add(createIndexPermutationTest(RecordType.NONE, RecordType.X1, false, false));
        tests.add(createIndexPermutationTest(RecordType.X1, RecordType.NONE, false, false));
        for (boolean labelsInXD : Set.of(true, false)) {
            for (boolean propsInXD : Set.of(true, false)) {
                if (labelsInXD || propsInXD) {
                    tests.add(createIndexPermutationTest(RecordType.XD, RecordType.NONE, labelsInXD, propsInXD));
                    tests.add(createIndexPermutationTest(RecordType.XD, RecordType.X1, labelsInXD, propsInXD));
                    tests.add(createIndexPermutationTest(RecordType.NONE, RecordType.XD, labelsInXD, propsInXD));
                    tests.add(createIndexPermutationTest(RecordType.X1, RecordType.XD, labelsInXD, propsInXD));
                }
            }
        }

        return tests;
    }

    private DynamicTest createIndexPermutationTest(
            RecordType before, RecordType after, boolean labelsInXD, boolean propsInXD) {
        final int DATA_SIZE = storageEngine.stores().recordSizes.x1NodeDataSizeWithoutXd;
        Executable test = new Executable() {
            @Override
            public void execute() throws Throwable {
                MutableIntSet labels = IntSets.mutable.empty();
                Set<StorageProperty> properties = new HashSet<>();

                IntValue value = Values.intValue(80);
                IntValue changedValue = Values.intValue(90);

                if (labelsInXD) {
                    for (int i = 0; i < 2 * DATA_SIZE; i++) {
                        labels.add(NODE_INDEX_SCHEMA.getLabelId() + i + 1);
                    }
                }
                if (propsInXD) {
                    Value prop = Values.byteArray(new byte[] {0, 1, 2, 3, 4, 5, 6
                    }); // this will generate 10B data (header + length + data + key)
                    int sizePerProp = 10;
                    for (int i = 0; i < 2 * DATA_SIZE / sizePerProp; i++) {
                        properties.add(new PropertyKeyValue(NODE_INDEX_SCHEMA.getPropertyId() + i + 1, prop));
                    }
                }

                MutableLong nodeId = new MutableLong();
                MutableLong otherNodeId = new MutableLong();
                shouldGenerateNodeIndexUpdates(
                        (target, ctx, cursors) -> {
                            // Setup (before state)
                            nodeId.setValue(ctx.reserveNode());
                            otherNodeId.setValue(ctx.reserveNode());
                            target.visitCreatedNode(otherNodeId.longValue());
                            if (before != RecordType.NONE) {
                                target.visitCreatedNode(nodeId.longValue());
                                Set<StorageProperty> addedProperties = new HashSet<>(
                                        Set.of(new PropertyKeyValue(NODE_INDEX_SCHEMA.getPropertyId(), value)));
                                MutableIntSet addedLabels = IntSets.mutable.of(NODE_INDEX_SCHEMA.getLabelId());
                                // padding to get correct before record size
                                if (before == RecordType.XD) {
                                    addedProperties.addAll(properties);
                                    addedLabels.addAll(labels);
                                }
                                target.visitNodeLabelChanges(
                                        nodeId.longValue(), addedLabels, IntSets.immutable.empty());
                                target.visitNodePropertyChanges(
                                        nodeId.longValue(), addedProperties, IntSets.immutable.empty());
                            }
                        },
                        (target, ctx, cursors) -> {
                            // Changes (after state)
                            if (after != RecordType.NONE) {
                                Set<StorageProperty> addedProperties = new HashSet<>();
                                MutableIntSet removedProperties = IntSets.mutable.empty();
                                MutableIntSet addedLabels = IntSets.mutable.empty();
                                MutableIntSet removedLabels = IntSets.mutable.empty();
                                if (before == RecordType.NONE) {
                                    target.visitCreatedNode(nodeId.longValue());
                                    addedProperties.add(new PropertyKeyValue(NODE_INDEX_SCHEMA.getPropertyId(), value));
                                    addedLabels.add(NODE_INDEX_SCHEMA.getLabelId());
                                } else {
                                    if (before == RecordType.XD && after != RecordType.XD) {
                                        properties.stream()
                                                .map(StorageProperty::propertyKeyId)
                                                .forEach(removedProperties::add);
                                        removedLabels.addAll(labels);
                                    }
                                    addedProperties.add(
                                            new PropertyKeyValue(NODE_INDEX_SCHEMA.getPropertyId(), changedValue));
                                }

                                // padding to get labels/props in correct record
                                if (before != RecordType.XD && after == RecordType.XD) {
                                    addedProperties.addAll(properties);
                                    addedLabels.addAll(labels);
                                }
                                target.visitNodeLabelChanges(nodeId.longValue(), addedLabels, removedLabels);
                                target.visitNodePropertyChanges(nodeId.longValue(), addedProperties, removedProperties);
                            } else {
                                target.visitDeletedNode(nodeId.longValue());
                            }
                        },
                        index -> {
                            // Expected index updates
                            Set<IndexEntryUpdate> updates = new HashSet<>();
                            if (after == RecordType.NONE) {
                                updates.add(lazyValueIndexEntryUpdatesRemoveFromConstants(
                                        nodeId.longValue(), index, value));
                            } else {
                                if (before == RecordType.NONE) {
                                    updates.add(lazyValueIndexEntryUpdatesAddFromConstants(
                                            nodeId.longValue(), index, value));
                                } else {
                                    updates.add(lazyValueIndexEntryUpdatesChangeFromConstants(
                                            nodeId.longValue(), index, value, changedValue));
                                }
                            }
                            return updates;
                        });
            }

            @Override
            public String toString() {
                return String.format(
                        "IndexUpdatesTest:%s %s %s to %s",
                        propsInXD ? " PropertiesInXD " : " ", labelsInXD ? " LabelsInXD " : " ", before, after);
            }
        };
        return DynamicTest.dynamicTest(test.toString(), test);
    }

    @Test
    void shouldCreateNodeWithLargeNumberOfProperties() throws Exception {
        // given/when
        var nodeId = new MutableLong();
        var properties = new HashMap<Integer, StorageProperty>();
        for (var i = 0; i < NUM_NODE_PROPERTIES_HUGE_THRESHOLD; i++) {
            properties.put(i, new PropertyKeyValue(i, random.nextValue()));
        }

        // when/then
        shouldGenerateNodeIndexUpdates(
                (target, context, storeCursors) -> {},
                (target, context, storeCursors) -> {
                    target.visitCreatedNode(nodeId.longValue());
                    target.visitNodeLabelChanges(
                            nodeId.longValue(),
                            IntSets.immutable.of(NODE_INDEX_SCHEMA.getLabelId()),
                            IntSets.immutable.empty());
                    target.visitNodePropertyChanges(nodeId.longValue(), properties.values(), IntSets.immutable.empty());
                },
                index -> asSet(lazyValueIndexEntryUpdatesAddFromConstants(
                        nodeId.longValue(),
                        index,
                        properties.get(index.schema().getPropertyId()).value())));
        assertNodeHasProperties(nodeId, asSet(properties.values().iterator()));
    }

    @Test
    void shouldUpdateNodeAddingLargeNumberOfProperties() throws Exception {
        // given
        var nodeId = new MutableLong();
        var initialProperties = new HashSet<StorageProperty>();
        for (int i = 0; i < 10; i++) {
            initialProperties.add(new PropertyKeyValue(i, random.nextValue()));
        }
        createAndApplyTransaction((target, ctx, cursors) -> {
            nodeId.setValue(ctx.reserveNode());
            target.visitCreatedNode(nodeId.longValue());
            target.visitNodePropertyChanges(nodeId.longValue(), initialProperties, IntSets.immutable.empty());
        });

        // when
        var addedProperties = new HashSet<StorageProperty>();
        for (var i = initialProperties.size(); i < NUM_NODE_PROPERTIES_HUGE_THRESHOLD; i++) {
            addedProperties.add(new PropertyKeyValue(i, random.nextValue()));
        }
        createAndApplyTransaction((target, ctx, cursors) ->
                target.visitNodePropertyChanges(nodeId.longValue(), addedProperties, IntSets.immutable.empty()));

        // then
        var allProperties = new HashSet<>(initialProperties);
        allProperties.addAll(addedProperties);
        assertNodeHasProperties(nodeId, allProperties);
    }

    @Test
    void shouldChangePropertiesOnNodeHavingLargeNumberOfProperties() throws Exception {
        // given
        var nodeId = new MutableLong();
        var initialProperties = new HashMap<Integer, StorageProperty>();
        for (var i = 0; i < NUM_NODE_PROPERTIES_HUGE_THRESHOLD; i++) {
            initialProperties.put(i, new PropertyKeyValue(i, random.nextValue()));
        }
        var changedProperty = new PropertyKeyValue(
                NODE_INDEX_SCHEMA.getPropertyId(),
                randomUpdatedValue(
                        initialProperties.get(NODE_INDEX_SCHEMA.getPropertyId()).value()));

        // when/then
        shouldGenerateNodeIndexUpdates(
                (target, ctx, cursors) -> {
                    nodeId.setValue(ctx.reserveNode());
                    target.visitCreatedNode(nodeId.longValue());
                    target.visitNodeLabelChanges(
                            nodeId.longValue(),
                            IntSets.immutable.of(NODE_INDEX_SCHEMA.getLabelId()),
                            IntSets.immutable.empty());
                    target.visitNodePropertyChanges(
                            nodeId.longValue(), initialProperties.values(), IntSets.immutable.empty());
                },
                (target, ctx, cursors) -> target.visitNodePropertyChanges(
                        nodeId.longValue(), Collections.singleton(changedProperty), IntSets.immutable.empty()),
                index -> {
                    var key = index.schema().getPropertyId();
                    return asSet(lazyValueIndexEntryUpdatesChangeFromConstants(
                            nodeId.longValue(),
                            index,
                            initialProperties.get(key).value(),
                            changedProperty.value()));
                });

        // then
        initialProperties.put(changedProperty.propertyKeyId(), changedProperty);
        assertNodeHasProperties(nodeId, asSet(initialProperties.values().iterator()));
    }

    @Test
    void shouldChangePropertyOnNodeWhileAddingLargeNumberOfProperties() throws Exception {
        // given
        var nodeId = new MutableLong();
        var initialProperties = new HashMap<Integer, StorageProperty>();
        for (var i = 0; i <= NODE_INDEX_SCHEMA.getPropertyId(); i++) {
            initialProperties.put(i, new PropertyKeyValue(i, random.nextValue()));
        }
        var laterProperties = new HashMap<Integer, StorageProperty>();
        var changedProperty = new PropertyKeyValue(
                NODE_INDEX_SCHEMA.getPropertyId(),
                randomUpdatedValue(
                        initialProperties.get(NODE_INDEX_SCHEMA.getPropertyId()).value()));
        laterProperties.put(changedProperty.propertyKeyId(), changedProperty);
        for (var i = changedProperty.propertyKeyId() + 1; i < NUM_NODE_PROPERTIES_HUGE_THRESHOLD; i++) {
            laterProperties.put(i, new PropertyKeyValue(i, random.nextValue()));
        }

        // when/then
        shouldGenerateNodeIndexUpdates(
                (target, ctx, cursors) -> {
                    nodeId.setValue(ctx.reserveNode());
                    target.visitCreatedNode(nodeId.longValue());
                    target.visitNodeLabelChanges(
                            nodeId.longValue(),
                            IntSets.immutable.of(NODE_INDEX_SCHEMA.getLabelId()),
                            IntSets.immutable.empty());
                    target.visitNodePropertyChanges(
                            nodeId.longValue(), initialProperties.values(), IntSets.immutable.empty());
                },
                (target, ctx, cursors) -> target.visitNodePropertyChanges(
                        nodeId.longValue(), laterProperties.values(), IntSets.immutable.empty()),
                index -> {
                    var key = index.schema().getPropertyId();
                    return asSet(lazyValueIndexEntryUpdatesChangeFromConstants(
                            nodeId.longValue(),
                            index,
                            initialProperties.get(key).value(),
                            changedProperty.value()));
                });

        // then
        initialProperties.putAll(laterProperties);
        assertNodeHasProperties(nodeId, asSet(initialProperties.values().iterator()));
    }

    @Test
    void shouldRemovePropertiesOnNodeHavingLargeNumberOfProperties() throws Exception {
        // given
        var nodeId = new MutableLong();
        var properties = new HashMap<Integer, StorageProperty>();
        for (var i = 0; i < NUM_NODE_PROPERTIES_HUGE_THRESHOLD; i++) {
            properties.put(i, new PropertyKeyValue(i, random.nextValue()));
        }

        // when/then
        shouldGenerateNodeIndexUpdates(
                (target, ctx, cursors) -> {
                    nodeId.setValue(ctx.reserveNode());
                    target.visitCreatedNode(nodeId.longValue());
                    target.visitNodeLabelChanges(
                            nodeId.longValue(),
                            IntSets.immutable.of(NODE_INDEX_SCHEMA.getLabelId()),
                            IntSets.immutable.empty());
                    target.visitNodePropertyChanges(nodeId.longValue(), properties.values(), IntSets.immutable.empty());
                },
                (target, ctx, cursors) -> target.visitNodePropertyChanges(
                        nodeId.longValue(),
                        Collections.emptyList(),
                        IntSets.immutable.of(NODE_INDEX_SCHEMA.getPropertyId())),
                index -> asSet(lazyValueIndexEntryUpdatesRemoveFromConstants(
                        nodeId.longValue(),
                        index,
                        properties.get(index.schema().getPropertyId()).value())));
        properties.remove(NODE_INDEX_SCHEMA.getPropertyId());
        assertNodeHasProperties(nodeId, asSet(properties.values().iterator()));
    }

    @Test
    void shouldDeleteNodeHavingLargeNumberOfProperties() throws Exception {
        // given
        var nodeId = new MutableLong();
        var properties = new HashMap<Integer, StorageProperty>();
        for (var i = 0; i < NUM_NODE_PROPERTIES_HUGE_THRESHOLD; i++) {
            properties.put(i, new PropertyKeyValue(i, random.nextValue()));
        }
        shouldGenerateNodeIndexUpdates(
                (target, ctx, cursors) -> {
                    nodeId.setValue(ctx.reserveNode());
                    target.visitCreatedNode(nodeId.longValue());
                    target.visitNodeLabelChanges(
                            nodeId.longValue(),
                            IntSets.immutable.of(NODE_INDEX_SCHEMA.getLabelId()),
                            IntSets.immutable.empty());
                    target.visitNodePropertyChanges(nodeId.longValue(), properties.values(), IntSets.immutable.empty());
                },
                (target, ctx, cursors) -> target.visitDeletedNode(nodeId.longValue()),
                index -> asSet(lazyValueIndexEntryUpdatesRemoveFromConstants(
                        nodeId.longValue(),
                        index,
                        properties.get(index.schema().getPropertyId()).value())));
        try (var reader = storageEngine.newReader();
                var cursors = storageEngine.createStorageCursors(NULL_CONTEXT);
                var nodeCursor = reader.allocateNodeCursor(NULL_CONTEXT, cursors, INSTANCE)) {
            nodeCursor.single(nodeId.longValue());
            assertThat(nodeCursor.next()).isFalse();
            assertThatThrownBy(() -> storageEngine
                            .stores()
                            .hugeEntityStore
                            .readProperties(
                                    nodeId.longValue(), NODE, ALL_PROPERTIES, cursors, NULL_CONTEXT, false, null))
                    .isInstanceOf(DataTreeNotFoundException.class);
        }
    }

    @Test
    void shouldDoPreciseDenseRelationshipSearchForSingleWithMoreInformation() throws Exception {
        // given
        var nodeId = new MutableLong();
        var otherNodeId = new MutableLong();
        var relationship = new MutableObject<RelationshipData>();
        createAndApplyTransaction((target, context, storeCursors) -> {
            nodeId.setValue(context.reserveNode());
            target.visitCreatedNode(nodeId.getValue());
            int numRelationships = 10_000;
            List<RelationshipData> relationships = new ArrayList<>();
            for (int i = 0; i < numRelationships - 1; i++) {
                var endNodeId = context.reserveNode();
                target.visitCreatedNode(endNodeId);
                relationships.add(new RelationshipData(
                        context.reserveRelationship(nodeId.longValue(), endNodeId, 0, true, true),
                        0,
                        nodeId.longValue(),
                        endNodeId));
            }
            otherNodeId.setValue(context.reserveNode());
            target.visitCreatedNode(otherNodeId.getValue());
            relationship.setValue(new RelationshipData(
                    context.reserveRelationship(nodeId.longValue(), otherNodeId.longValue(), 0, true, true),
                    0,
                    nodeId.longValue(),
                    otherNodeId.longValue()));
            relationships.add(relationship.getValue());
            var duhNode = context.reserveNode();
            target.visitCreatedNode(duhNode);
            for (var i = 0; i < numRelationships; i++) {
                relationships.add(new RelationshipData(
                        context.reserveRelationship(otherNodeId.longValue(), duhNode, 0, true, true),
                        0,
                        otherNodeId.longValue(),
                        duhNode));
            }
            target.visitRelationshipModifications(
                    FlatRelationshipModifications.creations(relationships.toArray(RelationshipData[]::new)));
        });

        // then
        try (var reader = storageEngine.newReader();
                var cursors = storageEngine.createStorageCursors(NULL_CONTEXT);
                var relationshipCursor = reader.allocateRelationshipScanCursor(NULL_CONTEXT, cursors, INSTANCE)) {
            relationshipCursor.single(
                    relationship.getValue().id(),
                    relationship.getValue().startNode(),
                    relationship.getValue().type(),
                    relationship.getValue().endNode());
            assertThat(relationshipCursor.next()).isTrue();
            assertThat(cursorAccessPatternTracer.allTracers.stream()
                            .mapToLong(
                                    CursorAccessPatternTracer.TracingThreadAccess
                                            ::getNumRelationshipsSkippedForSingleRelationshipIdLookup)
                            .sum())
                    .isEqualTo(0);
        }
    }

    @Test
    void shouldGenerateNodeIndexUpdateForAddedLabelAndChangedButActuallyUnchangedValue() throws Exception {
        // given
        var index = createIndex(NODE_INDEX_SCHEMA);
        var nodeId = new MutableLong();
        var value = Values.booleanValue(false);
        shouldGenerateIndexUpdates(
                index,
                (target, context, storeCursors) -> {
                    nodeId.setValue(context.reserveNode());
                    target.visitCreatedNode(nodeId.longValue());
                    target.visitNodePropertyChanges(
                            nodeId.longValue(),
                            List.of(new PropertyKeyValue(index.schema().getPropertyId(), value)),
                            IntLists.immutable.empty());
                },
                (target, context, storeCursors) -> {
                    target.visitNodeLabelChanges(
                            nodeId.longValue(),
                            IntSets.immutable.of(index.schema().getLabelId()),
                            IntSets.immutable.empty());
                    target.visitNodePropertyChanges(
                            nodeId.longValue(),
                            List.of(new PropertyKeyValue(index.schema().getPropertyId(), value)),
                            IntLists.immutable.empty());
                },
                i -> Set.of(lazyValueIndexEntryUpdatesAddFromConstants(nodeId.longValue(), i, value)));
    }

    @Test
    void shouldSeeHighIdChangesInRelationshipScan() throws Exception {
        // given
        var numRelationships = new MutableInt();
        createAndApplyTransaction((target, context, storeCursors) -> {
            for (int i = 0; i < 10; i++) {
                var startNode = createNode(target, context);
                var endNode = createNode(target, context);
                createRelationship(target, context, startNode, 1, endNode, Collections.emptySet());
                numRelationships.increment();
            }
        });

        // when starting a scan
        var stopAtIndex = random.nextInt(1, numRelationships.intValue() - 1);
        var numScannedRelationships = 0;
        try (var reader = storageEngine.newReader();
                var cursors = storageEngine.createStorageCursors(NULL_CONTEXT);
                var scan = reader.allocateRelationshipScanCursor(NULL_CONTEXT, cursors, INSTANCE)) {
            scan.scan();
            for (int i = 0; i < stopAtIndex; i++) {
                assertThat(scan.next()).isTrue();
                numScannedRelationships++;
            }

            // now create some more nodes with some more relationships
            createAndApplyTransaction((target, context, storeCursors) -> {
                for (int i = 0; i < 5; i++) {
                    var startNode = createNode(target, context);
                    var endNode = createNode(target, context);
                    createRelationship(target, context, startNode, 1, endNode, Collections.emptySet());
                    numRelationships.increment();
                }
            });

            while (scan.next()) {
                numScannedRelationships++;
            }
        }

        // then
        assertThat(numScannedRelationships).isEqualTo(numRelationships.intValue());
    }

    @Test
    void shouldHandleLargeAmountOfRelationshipProperties() throws Exception {
        var nodeId1 = new MutableLong();
        var nodeId2 = new MutableLong();
        var relationships = new HashSet<RelationshipData>();
        createAndApplyTransaction((target, context, storeCursors) -> {
            nodeId1.setValue(context.reserveNode());
            nodeId2.setValue(context.reserveNode());
            var n1 = nodeId1.longValue();
            var n2 = nodeId2.longValue();
            target.visitCreatedNode(n1);
            target.visitCreatedNode(n2);
            var properties = new HashSet<StorageProperty>();
            for (int i = 0; i < NUM_RELATIONSHIP_PROPERTIES_HUGE_THRESHOLD; i++) {
                properties.add(new PropertyKeyValue(i, Values.stringValue("abcdefghijklmn")));
            }
            var relationship =
                    new RelationshipData(context.reserveRelationship(n1, n2, 1, true, true), 1, n1, n2, properties);
            target.visitRelationshipModifications(creations(relationship));
            relationships.add(relationship);
        });
        createAndApplyTransaction((target, context, storeCursors) -> {
            var r = relationships.iterator().next();
            var addedProperty = new PropertyKeyValue(NUM_RELATIONSHIP_PROPERTIES_HUGE_THRESHOLD + 1, intValue(100));
            var changedProperty = new PropertyKeyValue(NUM_RELATIONSHIP_PROPERTIES_HUGE_THRESHOLD / 4, intValue(10));
            var removedProperty = NUM_RELATIONSHIP_PROPERTIES_HUGE_THRESHOLD / 2;
            updateRelationship(
                    target, r, List.of(addedProperty, changedProperty), IntLists.immutable.of(removedProperty));
            r.addedProperties().add(addedProperty);
            removeProperty(r.addedProperties(), changedProperty.propertyKeyId());
            r.addedProperties().add(changedProperty);
            removeProperty(r.addedProperties(), removedProperty);
        });

        assertContentsOfNode(nodeId1.longValue(), IntSets.immutable.empty(), emptySet(), relationships);
        assertContentsOfNode(nodeId2.longValue(), IntSets.immutable.empty(), emptySet(), relationships);
    }

    @Test
    void shouldHandleLargeAmountOfNodeProperties() throws Exception {
        var nodeId = new MutableLong();
        var properties = new HashSet<StorageProperty>();
        createAndApplyTransaction((target, context, storeCursors) -> {
            nodeId.setValue(context.reserveNode());
            target.visitCreatedNode(nodeId.longValue());
            for (int i = 0; i < NUM_NODE_PROPERTIES_HUGE_THRESHOLD; i++) {
                properties.add(new PropertyKeyValue(i, Values.stringValue("abcdefghijklmn")));
            }
            target.visitNodePropertyChanges(nodeId.longValue(), properties, IntLists.immutable.empty());
        });
        createAndApplyTransaction((target, context, storeCursors) -> {
            var addedProperty = new PropertyKeyValue(NUM_NODE_PROPERTIES_HUGE_THRESHOLD + 1, intValue(100));
            var changedProperty = new PropertyKeyValue(NUM_NODE_PROPERTIES_HUGE_THRESHOLD / 4, intValue(10));
            var removedProperty = NUM_NODE_PROPERTIES_HUGE_THRESHOLD / 2;
            target.visitNodePropertyChanges(
                    nodeId.longValue(),
                    List.of(addedProperty, changedProperty),
                    IntLists.immutable.of(removedProperty));
            properties.add(addedProperty);
            removeProperty(properties, changedProperty.propertyKeyId());
            properties.add(changedProperty);
            removeProperty(properties, removedProperty);
        });

        assertContentsOfNode(nodeId.longValue(), IntSets.immutable.empty(), properties, emptySet());
    }

    @Test
    void shouldDeleteRelationshipHavingLargeAmountOfProperties() throws Exception {
        // given
        var relationship = new MutableObject<RelationshipData>();
        createAndApplyTransaction((target, context, storeCursors) -> {
            var n1 = context.reserveNode();
            var n2 = context.reserveNode();
            target.visitCreatedNode(n1);
            target.visitCreatedNode(n2);
            var properties = new HashSet<StorageProperty>();
            for (var i = 0; i < NUM_RELATIONSHIP_PROPERTIES_HUGE_THRESHOLD; i++) {
                properties.add(new PropertyKeyValue(i, random.nextValue()));
            }
            relationship.setValue(createRelationship(target, context, n1, 0, n2, properties));
        });

        // when
        createAndApplyTransaction((target, context, storeCursors) ->
                target.visitRelationshipModifications(deletions(relationship.getValue())));

        // then
        assertThatThrownBy(() -> storageEngine
                        .stores()
                        .hugeEntityStore
                        .readProperties(
                                relationship.getValue().id(),
                                RELATIONSHIP,
                                ALL_PROPERTIES,
                                null,
                                NULL_CONTEXT,
                                false,
                                null))
                .isInstanceOf(DataTreeNotFoundException.class);
    }

    @Test
    void shouldThrowOnDeletingIdCollidingNonExistingRelationship() throws Exception {
        // given
        var relationship = new MutableObject<RelationshipData>();
        MutableLongList nodes = LongLists.mutable.empty();
        createAndApplyTransaction((target, context, storeCursors) -> {
            nodes.addAll(context.reserveNode(), context.reserveNode(), context.reserveNode(), context.reserveNode());
            nodes.sortThis();
            nodes.forEach(target::visitCreatedNode);
            relationship.setValue(createRelationship(target, context, nodes.get(0), 0, nodes.get(2), List.of()));
        });

        RelationshipData rel = relationship.getValue();
        RelationshipData nonExistingWithTargetOfLowerId =
                new RelationshipData(rel.id(), rel.type(), rel.startNode(), nodes.get(1));
        RelationshipData nonExistingWithTargetOfHigherId =
                new RelationshipData(rel.id(), rel.type(), rel.startNode(), nodes.get(3));

        // when
        assertThatThrownBy(() -> createAndApplyTransaction((target, context, storeCursors) ->
                        target.visitRelationshipModifications(deletions(nonExistingWithTargetOfLowerId))))
                .isInstanceOf(NotFoundException.class);

        assertThatThrownBy(() -> createAndApplyTransaction((target, context, storeCursors) ->
                        target.visitRelationshipModifications(deletions(nonExistingWithTargetOfHigherId))))
                .isInstanceOf(NotFoundException.class);
    }

    @Test
    void shouldSelectPropertyKeysOnlyForLargeAmountsOfProperties() throws Exception {
        // given
        var nodeIds = LongSets.mutable.empty();
        var nodeProperties = LongObjectMaps.mutable.<IntObjectMap<Value>>empty();
        createAndApplyTransaction((target, context, storeCursors) -> {
            for (var i = 0; i < 10; i++) {
                var nodeId = createNode(target, context);
                var properties = new ArrayList<StorageProperty>();
                var keyId = 0;
                for (var k = 0; k < 5; k++) {
                    properties.add(new PropertyKeyValue(keyId++, random.nextValue()));
                }
                if (random.nextBoolean()) {
                    for (var k = 0; k < NUM_NODE_PROPERTIES_HUGE_THRESHOLD; k++) {
                        properties.add(new PropertyKeyValue(keyId++, random.nextValue()));
                    }
                }
                target.visitNodePropertyChanges(nodeId, properties, IntLists.immutable.empty());
                nodeIds.add(nodeId);
                nodeProperties.put(nodeId, asMap(properties));
            }
        });

        // then
        try (var reader = storageEngine.newReader();
                var cursors = storageEngine.createStorageCursors(NULL_CONTEXT);
                var nodeCursor = reader.allocateNodeCursor(NULL_CONTEXT, cursors, INSTANCE);
                var propertyCursor = reader.allocatePropertyCursor(NULL_CONTEXT, cursors, INSTANCE)) {
            var nodeIdIterator = nodeIds.longIterator();
            while (nodeIdIterator.hasNext()) {
                var nodeId = nodeIdIterator.next();
                nodeCursor.single(nodeId);
                assertThat(nodeCursor.next()).isTrue();
                var allProperties = nodeProperties.get(nodeId);
                var allKeys = allProperties.keySet().toSortedArray();
                var selectedKeys = random.selection(allKeys, 1, allKeys.length, false);
                Arrays.sort(selectedKeys);
                var selection = random.nextBoolean()
                        ? PropertySelection.selection(selectedKeys)
                        : PropertySelection.onlyKeysSelection(selectedKeys);
                nodeCursor.properties(propertyCursor, selection);
                var readKeys = IntSets.mutable.empty();
                var readValues = new HashSet<Value>();
                while (propertyCursor.next()) {
                    readKeys.add(propertyCursor.propertyKey());
                    if (selection.includeValue(propertyCursor.propertyKey())) {
                        readValues.add(propertyCursor.propertyValue());
                    }
                }
                assertThat(readKeys.toSortedArray()).isEqualTo(selectedKeys);
                if (!readValues.isEmpty()) {
                    assertThat(readValues)
                            .isEqualTo(Arrays.stream(selectedKeys)
                                    .mapToObj(allProperties::get)
                                    .collect(Collectors.toSet()));
                }
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void shouldOnyReadSelectedKeysAndSpecificallySelectedValuesFromSelection(boolean propsInHugeEntityStore)
            throws Exception {
        // given
        var nodeId = new MutableLong();
        var relationshipId = new MutableLong();
        var properties = new ArrayList<StorageProperty>();
        int numProperties = propsInHugeEntityStore ? NUM_NODE_PROPERTIES_HUGE_THRESHOLD : 10;
        createAndApplyTransaction((target, context, storeCursors) -> {
            nodeId.setValue(createNode(target, context));
            for (var k = 0; k < numProperties; k++) {
                properties.add(new PropertyKeyValue(k, random.nextValue()));
            }
            target.visitNodePropertyChanges(nodeId.longValue(), properties, IntLists.immutable.empty());

            long otherNodeId = createNode(target, context);
            relationshipId.setValue(createRelationship(target, context, nodeId.longValue(), 0, otherNodeId, properties)
                    .id());
        });

        // when
        MutableIntObjectMap<Value> propertiesMap = IntObjectMaps.mutable.empty();
        properties.forEach(p -> propertiesMap.put(p.propertyKeyId(), p.value()));
        try (var reader = storageEngine.newReader();
                var cursors = storageEngine.createStorageCursors(NULL_CONTEXT);
                var nodeCursor = reader.allocateNodeCursor(NULL_CONTEXT, cursors, INSTANCE);
                var propertyCursor = reader.allocatePropertyCursor(NULL_CONTEXT, cursors, INSTANCE);
                var relationshipCursor = reader.allocateRelationshipScanCursor(NULL_CONTEXT, cursors, INSTANCE)) {
            // then
            nodeCursor.single(nodeId.longValue());
            nodeCursor.next();
            for (int i = 0; i < 10; i++) {
                validateRandomKeysAndValuesSelection(properties, nodeCursor, propertyCursor, propertiesMap);
            }

            relationshipCursor.single(relationshipId.longValue());
            relationshipCursor.next();
            for (int i = 0; i < 10; i++) {
                validateRandomKeysAndValuesSelection(properties, relationshipCursor, propertyCursor, propertiesMap);
            }
        }
    }

    private void validateRandomKeysAndValuesSelection(
            ArrayList<StorageProperty> properties,
            StorageEntityCursor entityCursor,
            BlockPropertyCursor propertyCursor,
            MutableIntObjectMap<Value> propertiesMap) {
        int[] allKeys =
                properties.stream().mapToInt(StorageProperty::propertyKeyId).toArray();
        int[] keys = random.selection(allKeys, 1, allKeys.length, false);
        var valueSelection = IntSets.immutable.of(random.selection(keys, 1, keys.length, false));
        var selection = PropertySelection.selection(valueSelection::contains, keys);
        entityCursor.properties(propertyCursor, selection);
        while (propertyCursor.next()) {
            int key = propertyCursor.propertyKey();
            if (!selection.includeValue(key)) {
                assertThatThrownBy(propertyCursor::propertyValue).hasMessageContaining("selection excluded");
            } else {
                assertThat(propertyCursor.propertyValue()).isEqualTo(propertiesMap.get(key));
            }
        }
    }

    @Test
    void shouldSupportLargeNumberOfNodeLabels() throws Exception {
        // given
        var nodeId = new MutableLong();
        createAndApplyTransaction((target, context, storeCursors) -> nodeId.setValue(createNode(target, context)));

        // when
        var expectedLabels = IntSets.mutable.empty();
        int flipRound = -1;
        for (int round = 0; flipRound == -1 || (round - flipRound < 10); round++) {
            createAndApplyTransaction((target, context, storeCursors) -> {
                var addedLabels = IntSets.mutable.empty();
                var removedLabels = IntSets.mutable.empty();
                for (int i = 0; i < 100; i++) {
                    int labelIdToAdd;
                    do {
                        labelIdToAdd = random.nextInt(10_000);
                    } while (expectedLabels.contains(labelIdToAdd));
                    addedLabels.add(labelIdToAdd);
                }
                if (!expectedLabels.isEmpty()) {
                    var existingLabels = expectedLabels.toArray();
                    for (int i = 0; i < 10 && i < existingLabels.length; i++) {
                        removedLabels.add(random.among(existingLabels));
                    }
                }
                target.visitNodeLabelChanges(nodeId.longValue(), addedLabels, removedLabels);
                expectedLabels.addAll(addedLabels);
                expectedLabels.removeAll(removedLabels);
            });

            // Note the flip timing, so that we can continue a couple of rounds after it
            if (flipRound == -1 && hasHugeNodeLabels(nodeId.longValue())) {
                flipRound = round;
            }

            // then
            assertContentsOfNode(nodeId.longValue(), expectedLabels, Collections.emptySet(), Collections.emptySet());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void shouldGenerateIndexUpdateForAddedHugeLabelOnUnchangedProperty(boolean valuesInXd) throws Exception {
        // given
        var index = createIndex(NODE_INDEX_SCHEMA);
        var nodeId = new MutableLong();
        var value = stringValue("abc");
        shouldGenerateIndexUpdates(
                index,
                (target, context, storeCursors) -> {
                    nodeId.setValue(createNode(target, context));
                    var labels = IntSets.mutable.ofAll(IntStream.range(0, 10_000));
                    labels.remove(NODE_INDEX_SCHEMA.getLabelId());
                    target.visitNodeLabelChanges(nodeId.longValue(), labels, IntSets.immutable.empty());
                    var properties = new ArrayList<StorageProperty>();
                    properties.add(new PropertyKeyValue(NODE_INDEX_SCHEMA.getPropertyId(), value));
                    if (valuesInXd) {
                        for (int i = 0; i < 20; i++) {
                            properties.add(new PropertyKeyValue(
                                    NODE_INDEX_SCHEMA.getPropertyId() + 1 + i, stringValue("padding")));
                        }
                    }
                    target.visitNodePropertyChanges(nodeId.longValue(), properties, IntLists.immutable.empty());
                },
                (target, context, storeCursors) -> {
                    assertThat(hasHugeNodeLabels(nodeId.longValue())).isTrue();
                    target.visitNodeLabelChanges(
                            nodeId.longValue(),
                            IntSets.immutable.of(NODE_INDEX_SCHEMA.getLabelId()),
                            IntSets.immutable.empty());
                },
                i -> asSet(lazyValueIndexEntryUpdatesAddFromConstants(nodeId.longValue(), index, value)));
    }

    @Test
    void shouldGenerateIndexUpdateForCompositeIndexWhenOnePropertyChangesOnNodeWithHugeProperties() throws Exception {
        // given
        var index = createIndex(COMPOSITE_NODE_INDEX_SCHEMA);
        var nodeId = new MutableLong();
        int firstKeyId = COMPOSITE_NODE_INDEX_SCHEMA.getPropertyIds()[0];
        int secondKeyId = COMPOSITE_NODE_INDEX_SCHEMA.getPropertyIds()[1];
        var initialProperties = randomPropertiesMap(NUM_NODE_PROPERTIES_HUGE_THRESHOLD);
        var firstInitialValue = initialProperties.get(firstKeyId);
        var firstUpdatedValue = randomUpdatedValue(firstInitialValue);
        var secondValue = initialProperties.get(secondKeyId);

        // when/then
        shouldGenerateIndexUpdates(
                index,
                (target, context, storeCursors) -> {
                    nodeId.setValue(createNode(target, context));
                    target.visitNodePropertyChanges(
                            nodeId.longValue(), asPropertiesSet(initialProperties), IntSets.immutable.empty());
                    target.visitNodeLabelChanges(
                            nodeId.longValue(),
                            IntSets.immutable.of(COMPOSITE_NODE_INDEX_SCHEMA.getLabelId()),
                            IntSets.immutable.empty());
                },
                (target, context, storeCursors) -> {
                    assertThat(hasHugeNodeProperties(nodeId.longValue())).isTrue();
                    target.visitNodePropertyChanges(
                            nodeId.longValue(),
                            List.of(new PropertyKeyValue(firstKeyId, firstUpdatedValue)),
                            IntSets.immutable.empty());
                },
                i -> asSet(lazyValueIndexEntryUpdatesChangeFromConstants(
                        nodeId.longValue(), index, new Value[] {firstInitialValue, secondValue}, new Value[] {
                            firstUpdatedValue, secondValue
                        })));
    }

    @Test
    void shouldGenerateIndexUpdateForCompositeIndexWhenOnePropertyIsRemovedOnNodeWithHugeProperties() throws Exception {
        // given
        var index = createIndex(COMPOSITE_NODE_INDEX_SCHEMA);
        var nodeId = new MutableLong();
        int firstKeyId = COMPOSITE_NODE_INDEX_SCHEMA.getPropertyIds()[0];
        int secondKeyId = COMPOSITE_NODE_INDEX_SCHEMA.getPropertyIds()[1];
        var initialProperties = randomPropertiesMap(NUM_NODE_PROPERTIES_HUGE_THRESHOLD);
        var firstValue = initialProperties.get(firstKeyId);
        var secondValue = initialProperties.get(secondKeyId);

        // when/then
        shouldGenerateIndexUpdates(
                index,
                (target, context, storeCursors) -> {
                    nodeId.setValue(createNode(target, context));
                    target.visitNodePropertyChanges(
                            nodeId.longValue(), asPropertiesSet(initialProperties), IntSets.immutable.empty());
                    target.visitNodeLabelChanges(
                            nodeId.longValue(),
                            IntSets.immutable.of(COMPOSITE_NODE_INDEX_SCHEMA.getLabelId()),
                            IntSets.immutable.empty());
                },
                (target, context, storeCursors) -> {
                    assertThat(hasHugeNodeProperties(nodeId.longValue())).isTrue();
                    target.visitNodePropertyChanges(nodeId.longValue(), emptyList(), IntSets.immutable.of(firstKeyId));
                },
                i -> asSet(lazyValueIndexEntryUpdatesRemoveFromConstants(
                        nodeId.longValue(), index, firstValue, secondValue)));
    }

    @Test
    void shouldGenerateIndexUpdateForCompositeIndexWhenOnePropertyChangesOnRelationshipWithHugeProperties()
            throws Exception {
        // given
        var index = createIndex(COMPOSITE_RELATIONSHIP_INDEX_SCHEMA);
        var relationship = new MutableObject<RelationshipData>();
        int type = COMPOSITE_RELATIONSHIP_INDEX_SCHEMA.getRelTypeId();
        int firstKeyId = COMPOSITE_RELATIONSHIP_INDEX_SCHEMA.getPropertyIds()[0];
        int secondKeyId = COMPOSITE_RELATIONSHIP_INDEX_SCHEMA.getPropertyIds()[1];
        var initialProperties = randomPropertiesMap(NUM_RELATIONSHIP_PROPERTIES_HUGE_THRESHOLD);
        var firstInitialValue = initialProperties.get(firstKeyId);
        var firstUpdatedValue = randomUpdatedValue(firstInitialValue);
        var secondValue = initialProperties.get(secondKeyId);

        // when/then
        shouldGenerateIndexUpdates(
                index,
                (target, context, storeCursors) -> {
                    var node1 = createNode(target, context);
                    var node2 = createNode(target, context);
                    relationship.setValue(createRelationship(
                            target, context, node1, type, node2, asPropertiesSet(initialProperties)));
                },
                (target, context, storeCursors) -> {
                    assertThat(analysis.relationshipHasPropertiesInHugeEntityStore(
                                    relationship.getValue().id()))
                            .isTrue();
                    updateRelationship(
                            target,
                            relationship.getValue(),
                            List.of(new PropertyKeyValue(firstKeyId, firstUpdatedValue)),
                            IntSets.immutable.empty());
                },
                i -> asSet(lazyValueIndexEntryUpdatesChangeFromConstants(
                        relationship.getValue().id(), index, new Value[] {firstInitialValue, secondValue}, new Value[] {
                            firstUpdatedValue, secondValue
                        })));
    }

    @Test
    void shouldGenerateIndexUpdateForCompositeIndexWhenOnePropertyIsRemovedOnRelationshipWithHugeProperties()
            throws Exception {
        // given
        var index = createIndex(COMPOSITE_RELATIONSHIP_INDEX_SCHEMA);
        var relationship = new MutableObject<RelationshipData>();
        int type = COMPOSITE_RELATIONSHIP_INDEX_SCHEMA.getRelTypeId();
        int firstKeyId = COMPOSITE_RELATIONSHIP_INDEX_SCHEMA.getPropertyIds()[0];
        int secondKeyId = COMPOSITE_RELATIONSHIP_INDEX_SCHEMA.getPropertyIds()[1];
        var initialProperties = randomPropertiesMap(NUM_RELATIONSHIP_PROPERTIES_HUGE_THRESHOLD);
        var firstValue = initialProperties.get(firstKeyId);
        var secondValue = initialProperties.get(secondKeyId);

        // when/then
        shouldGenerateIndexUpdates(
                index,
                (target, context, storeCursors) -> {
                    var node1 = createNode(target, context);
                    var node2 = createNode(target, context);
                    relationship.setValue(createRelationship(
                            target, context, node1, type, node2, asPropertiesSet(initialProperties)));
                },
                (target, context, storeCursors) -> {
                    assertThat(analysis.relationshipHasPropertiesInHugeEntityStore(
                                    relationship.getValue().id()))
                            .isTrue();
                    updateRelationship(target, relationship.getValue(), emptyList(), IntSets.immutable.of(firstKeyId));
                },
                i -> asSet(lazyValueIndexEntryUpdatesRemoveFromConstants(
                        relationship.getValue().id(), index, firstValue, secondValue)));
    }

    @Test
    void shouldSkipLoadingXDOnNoLabelsLookup() throws Exception {
        // given a node w/o labels, but with enough properties to extend to XD
        var nodeId = new MutableLong();
        var properties = randomProperties(40);
        createAndApplyTransaction((target, context, storeCursors) -> {
            nodeId.setValue(createNode(target, context));
            target.visitNodePropertyChanges(nodeId.longValue(), properties, IntLists.immutable.empty());
        });

        // when
        try (var storageReader = storageEngine.newReader();
                var storageCursors = spy(storageEngine.createStorageCursors(NULL_CONTEXT));
                var nodeCursor = storageReader.allocateNodeCursor(NULL_CONTEXT, storageCursors, INSTANCE);
                var propertyCursor = storageReader.allocatePropertyCursor(NULL_CONTEXT, storageCursors, INSTANCE)) {
            nodeCursor.single(nodeId.longValue());

            // then there should be no labels, and also the XD should not have been loaded, i.e. that load should be
            // skipped
            assertThat(nodeCursor.next()).isTrue();
            assertThat(nodeCursor.labels().length).isZero();

            verify(storageCursors, atMostOnce()).readCursor(BlockCursorTypes.X1_CURSOR);
            verify(storageCursors, never()).readCursor(BlockCursorTypes.XD_NODE_CURSOR);

            // but if we're looking for labels AND properties or only properties then it must look at XD of course
            assertThat(nodeCursor.labelsAndProperties(propertyCursor, ALL_PROPERTIES).length)
                    .isZero();
            assertProperties(properties, propertyCursor);
            nodeCursor.properties(propertyCursor, ALL_PROPERTIES);
            assertProperties(properties, propertyCursor);

            verify(storageCursors, atMostOnce()).readCursor(BlockCursorTypes.XD_NODE_CURSOR);
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1, 100, 10_000})
    void shouldHaveCorrectNoXLabelsHeaderState(int numInitialLabels) throws Exception {
        // given
        var nodeId = new MutableLong();
        var initialLabels = new int[numInitialLabels];
        for (int i = 0; i < initialLabels.length; i++) {
            initialLabels[i] = i * 0xFF;
        }
        createAndApplyTransaction((target, context, storeCursors) -> {
            nodeId.setValue(createNode(target, context));
            target.visitNodeLabelChanges(
                    nodeId.longValue(), IntSets.immutable.of(initialLabels), IntSets.immutable.empty());
        });
        assertNodeHasLabels(nodeId.longValue(), initialLabels);

        // when first deleting all labels
        createAndApplyTransaction((target, context, storeCursors) -> {
            target.visitNodeLabelChanges(
                    nodeId.longValue(), IntSets.immutable.empty(), IntSets.immutable.of(initialLabels));
        });
        assertNodeHasLabels(nodeId.longValue(), EMPTY_INT_ARRAY);

        // then adding the labels again
        createAndApplyTransaction((target, context, storeCursors) -> {
            nodeId.setValue(createNode(target, context));
            target.visitNodeLabelChanges(
                    nodeId.longValue(), IntSets.immutable.of(initialLabels), IntSets.immutable.empty());
        });
        assertNodeHasLabels(nodeId.longValue(), initialLabels);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void shouldGenerateNodeIndexUpdateForRemovedPropertyWhenMovingPropertiesToHuge(boolean valuesInXd)
            throws Exception {
        // given
        var index = createIndex(NODE_INDEX_SCHEMA);
        var nodeId = new MutableLong();
        var value = stringValue("abc");
        int mainPropertyId = NODE_INDEX_SCHEMA.getPropertyId();
        var nextPropertyKeyId = new MutableInt(mainPropertyId + 1);
        shouldGenerateIndexUpdates(
                index,
                (target, context, storeCursors) -> {
                    nodeId.setValue(createNode(target, context));
                    var labels = IntSets.mutable.of(NODE_INDEX_SCHEMA.getLabelId());
                    target.visitNodeLabelChanges(nodeId.longValue(), labels, IntSets.immutable.empty());
                    var properties = new ArrayList<StorageProperty>();
                    properties.add(new PropertyKeyValue(mainPropertyId, value));
                    if (valuesInXd) {
                        for (int i = 0; i < 20; i++) {
                            properties.add(
                                    new PropertyKeyValue(nextPropertyKeyId.getAndIncrement(), stringValue("padding")));
                        }
                    }
                    target.visitNodePropertyChanges(nodeId.longValue(), properties, IntLists.immutable.empty());
                },
                (target, context, storeCursors) -> {
                    var properties = new ArrayList<StorageProperty>();
                    for (int i = 0; i < NUM_NODE_PROPERTIES_HUGE_THRESHOLD; i++) {
                        properties.add(new PropertyKeyValue(nextPropertyKeyId.getAndIncrement(), random.nextValue()));
                    }
                    target.visitNodePropertyChanges(
                            nodeId.longValue(), properties, IntLists.immutable.of(mainPropertyId));
                },
                i -> asSet(lazyValueIndexEntryUpdatesRemoveFromConstants(nodeId.longValue(), index, value)));
        assertThat(hasHugeNodeProperties(nodeId.longValue())).isTrue();
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void shouldGenerateRelationshipIndexUpdateForRemovedPropertyWhenMovingPropertiesToHuge(boolean valuesInXd)
            throws Exception {
        // given
        var index = createIndex(RELATIONSHIP_INDEX_SCHEMA);
        var nodeId1 = new MutableLong();
        var nodeId2 = new MutableLong();
        var relationship = new MutableObject<RelationshipData>();
        var value = stringValue("abc");
        int mainPropertyId = RELATIONSHIP_INDEX_SCHEMA.getPropertyId();
        var nextPropertyKeyId = new MutableInt(mainPropertyId + 1);
        shouldGenerateIndexUpdates(
                index,
                (target, context, storeCursors) -> {
                    nodeId1.setValue(createNode(target, context));
                    nodeId2.setValue(createNode(target, context));
                    var properties = new ArrayList<StorageProperty>();
                    properties.add(new PropertyKeyValue(mainPropertyId, value));
                    if (valuesInXd) {
                        for (int i = 0; i < 20; i++) {
                            properties.add(
                                    new PropertyKeyValue(nextPropertyKeyId.getAndIncrement(), stringValue("padding")));
                        }
                    }
                    relationship.setValue(createRelationship(
                            target,
                            context,
                            nodeId1.longValue(),
                            RELATIONSHIP_INDEX_SCHEMA.getRelTypeId(),
                            nodeId2.longValue(),
                            properties));
                },
                (target, context, storeCursors) -> {
                    var properties = new ArrayList<StorageProperty>();
                    for (int i = 0; i < NUM_RELATIONSHIP_PROPERTIES_HUGE_THRESHOLD; i++) {
                        properties.add(new PropertyKeyValue(nextPropertyKeyId.getAndIncrement(), random.nextValue()));
                    }
                    var rel = relationship.getValue();
                    updateRelationship(target, rel, properties, IntLists.immutable.of(mainPropertyId));
                },
                i -> asSet(lazyValueIndexEntryUpdatesRemoveFromConstants(
                        relationship.getValue().id(), index, value)));
        assertThat(analysis.relationshipHasPropertiesInHugeEntityStore(
                        relationship.getValue().id()))
                .isTrue();
    }

    @Test
    void shouldTraverseSelectedRelationshipTypesOnNonZeroFirstType() throws Exception {
        // given
        var nodeId = new MutableLong();
        var relationships = new ArrayList<RelationshipData>();
        int lowType = 4;
        int highType = 9;
        createAndApplyTransaction((target, context, storeCursors) -> {
            nodeId.setValue(createNode(target, context));
            for (int t = lowType; t < highType; t++) {
                int numRelationships = t == 6 ? DENSE_THRESHOLD : 10;
                for (int i = 0; i < numRelationships; i++) {
                    boolean outgoing = random.nextBoolean();
                    long otherNode = createNode(target, context);
                    long startNodeId = outgoing ? nodeId.longValue() : otherNode;
                    long endNodeId = outgoing ? otherNode : nodeId.longValue();
                    var relationship = createRelationship(target, context, startNodeId, t, endNodeId, new HashSet<>());
                    relationships.add(relationship);
                }
            }
        });

        for (int t1 = lowType; t1 <= highType; t1++) {
            for (int t2 = lowType; t1 <= highType; t1++) {
                if (t1 != t2) {
                    for (var direction : Direction.values()) {
                        assertRelationships(
                                nodeId.longValue(), relationships, selection(new int[] {lowType, highType}, direction));
                    }
                }
            }
        }

        int[] types = IntStream.range(lowType, highType + 1).toArray();
        for (int i = 0; i < 50; i++) {
            var selection =
                    selection(random.selection(types, 2, types.length - 1, false), random.among(Direction.values()));
            assertRelationships(nodeId.longValue(), relationships, selection);
        }
    }

    @Test
    void shouldStateThatPropertiesAreColocated() {
        assertThat(storageEngine.characteristics().hasPropertyColocation()).isTrue();
    }

    @Test
    void shouldNotBeAbleToWriteNullValueOnEntities() {
        // given
        Set<StorageProperty> properties = Set.of(new PropertyKeyValue(1, NO_VALUE));

        // when/then
        assertThatThrownBy(() -> createAndApplyTransaction((target, context, storeCursors) -> {
                    var nodeId = createNode(target, context);
                    target.visitNodePropertyChanges(nodeId, properties, IntSets.immutable.empty());
                }))
                .hasMessageContaining("Null values not supported on entities");
        assertThatThrownBy(() -> createAndApplyTransaction((target, context, storeCursors) -> {
                    var nodeId = createNode(target, context);
                    createRelationship(target, context, nodeId, 1, nodeId, properties);
                }))
                .hasMessageContaining("Null values not supported on entities");
    }

    @Test
    void shouldThrowInformationalExceptionOnTraversalCursorNextDenseAfterClose() throws Exception {
        // given
        var nodeId = new MutableLong();
        createAndApplyTransaction((target, context, storeCursors) -> {
            nodeId.setValue(createNode(target, context));
            for (int i = 0; i < DENSE_THRESHOLD; i++) {
                createRelationship(target, context, nodeId.longValue(), 0, nodeId.longValue(), emptyList());
            }
        });

        // when
        try (var reader = storageEngine.newReader();
                var storeCursors = storageEngine.createStorageCursors(NULL_CONTEXT);
                var nodeCursor = reader.allocateNodeCursor(NULL_CONTEXT, storeCursors, INSTANCE);
                var relCursor = reader.allocateRelationshipTraversalCursor(NULL_CONTEXT, storeCursors, INSTANCE)) {
            nodeCursor.single(nodeId.longValue());
            assertThat(nodeCursor.next()).isTrue();
            nodeCursor.relationships(relCursor, ALL_RELATIONSHIPS);
            assertThat(relCursor.next()).isTrue();
            relCursor.close();

            // then
            assertThatThrownBy(relCursor::next)
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("closed:true");
        }
    }

    @Test
    void shouldHandleReadingX1XdLinkThroughConcurrentDeleteOfNode() throws Exception {
        // given
        var nodeId = new MutableLong();
        var labels = new int[] {1, 2};
        int propertyCount = 40;
        createAndApplyTransaction(((target, context, storeCursors) -> {
            nodeId.setValue(createNode(target, context));
            List<StorageProperty> properties = new ArrayList<>();
            for (int i = 0; i < propertyCount; i++) {
                properties.add(new PropertyKeyValue(i, random.nextValue()));
            }
            target.visitNodeLabelChanges(nodeId.longValue(), IntSets.immutable.of(labels), IntSets.immutable.empty());
            target.visitNodePropertyChanges(nodeId.longValue(), properties, IntSets.immutable.empty());
        }));

        // when
        Race race = new Race();
        var doneApply = new AtomicBoolean();
        race.addContestant(Race.throwing(() -> {
            createAndApplyTransaction(((target, context, storeCursors) -> {
                target.visitDeletedNode(nodeId.longValue());
            }));
            doneApply.set(true);
        }));
        race.addContestants(
                8,
                Race.throwing(() -> {
                    try (var reader = storageEngine.newReader();
                            var storeCursors = storageEngine.createStorageCursors(NULL_CONTEXT);
                            var nodeCursor = reader.allocateNodeCursor(NULL_CONTEXT, storeCursors, INSTANCE);
                            var propertyCursor = reader.allocatePropertyCursor(NULL_CONTEXT, storeCursors, INSTANCE)) {
                        while (!doneApply.get()) {
                            nodeCursor.single(nodeId.longValue());
                            if (nodeCursor.next()) {
                                // main assertion is that this reading doesn't throw an exception regarding X1->XD
                                // linkage
                                int[] readLabels = nodeCursor.labelsAndProperties(propertyCursor, ALL_PROPERTIES);
                                // two possible outcomes:
                                // - all data is read
                                // - no data is read
                                int count = 0;
                                while (propertyCursor.next()) {
                                    count++;
                                }
                                if (readLabels.length == 0) {
                                    assertThat(count).isZero();
                                } else {
                                    assertThat(readLabels).isEqualTo(labels);
                                    assertThat(count).isEqualTo(propertyCount);
                                }
                            }
                        }
                    }
                }),
                1);

        // then
        race.goUnchecked();
    }

    private boolean hasHugeNodeLabels(long nodeId) {
        return analysis.capturePhysicalLayout(nodeId).partHasRecordType(BlockAnalysis.PartType.LABELS, RecordType.HUGE);
    }

    private boolean hasHugeNodeProperties(long nodeId) {
        return analysis.capturePhysicalLayout(nodeId)
                .partHasRecordType(BlockAnalysis.PartType.PROPERTIES, RecordType.HUGE);
    }

    private static IntObjectMap<Value> asMap(ArrayList<StorageProperty> properties) {
        var map = IntObjectMaps.mutable.<Value>empty();
        properties.forEach(p -> map.put(p.propertyKeyId(), p.value()));
        return map;
    }

    private void removeProperty(Collection<StorageProperty> properties, int keyId) {
        properties.remove(properties.stream()
                .filter(p -> p.propertyKeyId() == keyId)
                .findFirst()
                .get());
    }

    private void assertNodeHasProperties(MutableLong nodeId, Set<StorageProperty> properties) {
        try (var reader = storageEngine.newReader();
                var cursors = storageEngine.createStorageCursors(NULL_CONTEXT);
                var nodeCursor = reader.allocateNodeCursor(NULL_CONTEXT, cursors, INSTANCE);
                var propertyCursor = reader.allocatePropertyCursor(NULL_CONTEXT, cursors, INSTANCE)) {
            nodeCursor.single(nodeId.longValue());
            assertThat(nodeCursor.next()).isTrue();
            for (var property : properties) {
                nodeCursor.properties(propertyCursor, PropertySelection.selection(property.propertyKeyId()));
                assertThat(propertyCursor.next()).isTrue();
                assertThat(propertyCursor.propertyValue()).isEqualTo(property.value());
            }
            nodeCursor.properties(propertyCursor, ALL_PROPERTIES);
            assertThat(readProperties(propertyCursor)).isEqualTo(properties);
        }
    }

    private void assertNodeHasLabels(long nodeId, int[] labels) {
        try (var reader = storageEngine.newReader();
                var cursors = storageEngine.createStorageCursors(NULL_CONTEXT);
                var nodeCursor = reader.allocateNodeCursor(NULL_CONTEXT, cursors, INSTANCE)) {
            nodeCursor.single(nodeId);
            assertThat(nodeCursor.next()).isTrue();
            assertThat(nodeCursor.labels()).isEqualTo(labels);
        }
    }

    private void assertRelationships(
            long nodeId, Collection<RelationshipData> relationships, RelationshipSelection selection) {
        var actual = readRelationships(nodeId, selection);
        var expected = selectRelationships(nodeId, selection, relationships);
        assertThat(actual).isEqualTo(expected);
    }

    private void assertRelationshipsTo(
            long nodeId, Set<RelationshipData> relationships, RelationshipSelection selection, long otherNodeId) {
        try (var storageReader = storageEngine.newReader();
                var storageCursors = storageEngine.createStorageCursors(NULL_CONTEXT);
                var nodeCursor = storageReader.allocateNodeCursor(NULL_CONTEXT, storageCursors, INSTANCE);
                var propertyCursor = storageReader.allocatePropertyCursor(NULL_CONTEXT, storageCursors, INSTANCE);
                var relationshipsCursor =
                        storageReader.allocateRelationshipTraversalCursor(NULL_CONTEXT, storageCursors, INSTANCE)) {
            nodeCursor.single(nodeId);
            assertThat(nodeCursor.next()).isTrue();
            nodeCursor.relationshipsTo(relationshipsCursor, selection, otherNodeId);
            Set<RelationshipData> readRelationships = readRelationships(propertyCursor, relationshipsCursor);
            Set<RelationshipData> expectedRelationships = relationships.stream()
                    .filter(r -> r.startNode() == nodeId || r.endNode() == nodeId)
                    .filter(r ->
                            selection.test(r.type(), r.direction(nodeId)) && r.neighbourNode(nodeId) == otherNodeId)
                    .collect(Collectors.toSet());
            assertThat(readRelationships).isEqualTo(expectedRelationships);
        }
    }

    private Set<RelationshipData> selectRelationships(
            long nodeId, RelationshipSelection selection, Collection<RelationshipData> relationships) {
        return relationships.stream()
                .filter(r -> r.startNode() == nodeId || r.endNode() == nodeId)
                .filter(r -> selection.test(r.type(), r.direction(nodeId)))
                .collect(Collectors.toSet());
    }

    private Set<StorageProperty> randomProperties(int numProperties) {
        return asPropertiesSet(randomPropertiesMap(numProperties));
    }

    private Set<StorageProperty> asPropertiesSet(IntObjectMap<Value> values) {
        Set<StorageProperty> properties = new HashSet<>();
        values.forEachKeyValue((key, value) -> properties.add(new PropertyKeyValue(key, value)));
        return properties;
    }

    private MutableIntObjectMap<Value> randomPropertiesMap(int numProperties) {
        MutableIntObjectMap<Value> properties = IntObjectMaps.mutable.withInitialCapacity(numProperties);
        for (int key = 0; key < numProperties; key++) {
            properties.put(key, random.nextValue());
        }
        return properties;
    }

    // TODO: 2020-03-06 addingBigValueRelationshipPropertyShouldOnlyCreateOneShared (sparse/dense)

    // TODO since we don't quite support removing and reusing big value record space then wait with these until we do
    // TODO: 2020-03-06 removingBigValueNodePropertyShouldAlsoRemoveItsBigValueRecord
    // TODO: 2020-03-06 changingBigValueNodePropertyShouldAlsoRemoveThePreviousBigValueRecord

    private StorageEngineTransaction shouldGenerateNodeIndexUpdates(
            TransactionContext beforeState,
            TransactionContext testState,
            Function<IndexDescriptor, Set<IndexEntryUpdate>> expectedUpdates)
            throws Exception {
        // given
        IndexDescriptor index = createIndex(NODE_INDEX_SCHEMA);
        return shouldGenerateIndexUpdates(index, beforeState, testState, expectedUpdates);
    }

    private StorageEngineTransaction shouldGenerateRelationshipIndexUpdates(
            TransactionContext beforeState,
            TransactionContext testState,
            Function<IndexDescriptor, Set<IndexEntryUpdate>> expectedUpdates)
            throws Exception {
        createIndex(RELATIONSHIP_INDEX_SCHEMA_NOT_USED_FOR_VALIDATING_UPDATES);
        return shouldGenerateIndexUpdates(
                createIndex(RELATIONSHIP_INDEX_SCHEMA), beforeState, testState, expectedUpdates);
    }

    private void shouldGenerateCompositeRelationshipIndexUpdates(
            TransactionContext beforeState,
            TransactionContext testState,
            Function<IndexDescriptor, Set<IndexEntryUpdate>> expectedUpdates)
            throws Exception {
        IndexDescriptor index = createIndex(COMPOSITE_RELATIONSHIP_INDEX_SCHEMA);
        shouldGenerateIndexUpdates(index, beforeState, testState, expectedUpdates);
    }

    private void shouldGeneratePartialCompositeRelationshipIndexUpdates(
            TransactionContext beforeState,
            TransactionContext testState,
            Function<IndexDescriptor, Set<IndexEntryUpdate>> expectedUpdates)
            throws Exception {
        IndexDescriptor index = createIndex(COMPOSITE_PARTIAL_RELATIONSHIP_INDEX_SCHEMA);
        shouldGenerateIndexUpdates(index, beforeState, testState, expectedUpdates);
    }

    private StorageEngineTransaction shouldGenerateIndexUpdates(
            IndexDescriptor index,
            TransactionContext beforeState,
            TransactionContext testState,
            Function<IndexDescriptor, Set<IndexEntryUpdate>> expectedUpdates)
            throws Exception {
        // given
        if (beforeState != null) {
            createAndApplyTransaction(beforeState);
        }
        indexUpdateListener.clear();

        // when
        StorageEngineTransaction tx = createAndApplyTransaction(testState);

        // then
        Set<IndexEntryUpdate> actual =
                Iterables.asSet(indexUpdateListener.valueUpdates.getOrDefault(index, new ConcurrentLinkedQueue<>()));
        Set<IndexEntryUpdate> expected = expectedUpdates.apply(index);
        assertThat(actual).isEqualTo(expected);
        return tx;
    }

    private void applyAndVerifyNoReadCursor(BlockStorageEngineForTest.SingleTxToApply tx, CursorType cursorType)
            throws Exception {
        var verifyingStoreCursors = mock(StoreCursors.class);
        when(verifyingStoreCursors.writeCursor(any()))
                .thenAnswer(invocation -> tx.storeCursors().writeCursor(invocation.getArgument(0)));
        when(verifyingStoreCursors.readCursor(any()))
                .thenAnswer(invocation -> tx.storeCursors().readCursor(invocation.getArgument(0)));
        var txWithCustomStoreCursors = withStoreCursors(tx, verifyingStoreCursors);
        storageEngine.apply(txWithCustomStoreCursors, TransactionApplicationMode.EXTERNAL, EmptyMemoryTracker.INSTANCE);
        verify(verifyingStoreCursors, never()).readCursor(cursorType);
    }

    private RelationshipSelection randomComplexRelationshipSelection(int[] types) {
        var selection = new DirectedTypes(INSTANCE);
        for (var type : random.selection(types, 1, types.length, false)) {
            selection.addTypes(new int[] {type}, random.among(Direction.values()));
        }
        if (random.nextBoolean()) {
            selection.addUntyped(random.among(Direction.values()));
        }
        return selection(selection);
    }

    private static LongPredicate named(LongPredicate predicate, String name) {
        return new LongPredicate() {
            @Override
            public boolean test(long value) {
                return predicate.test(value);
            }

            @Override
            public String toString() {
                return name;
            }
        };
    }

    record NodeAndType(long nodeId, int type) {}

    private static LazyValueIndexEntryUpdate lazyValueIndexEntryUpdatesAddFromConstants(
            long entityId, IndexDescriptor indexKey, Value... values) {
        LazyValueIndexEntryUpdate.ValueSupplier[] suppliers =
                new LazyValueIndexEntryUpdate.ValueSupplier[values.length];
        for (int i = 0; i < values.length; i++) {
            Value value = values[i];
            suppliers[i] = LazyValueIndexEntryUpdate.ValueSupplier.constant(value);
        }
        return LazyValueIndexEntryUpdate.add(entityId, indexKey, suppliers);
    }

    private static LazyValueIndexEntryUpdate lazyValueIndexEntryUpdatesRemoveFromConstants(
            long entityId, IndexDescriptor indexKey, Value... values) {
        LazyValueIndexEntryUpdate.ValueSupplier[] suppliers =
                new LazyValueIndexEntryUpdate.ValueSupplier[values.length];
        for (int i = 0; i < values.length; i++) {
            Value value = values[i];
            suppliers[i] = LazyValueIndexEntryUpdate.ValueSupplier.constant(value);
        }
        return LazyValueIndexEntryUpdate.remove(entityId, indexKey, suppliers);
    }

    private static LazyValueIndexEntryUpdate lazyValueIndexEntryUpdatesChangeFromConstants(
            long entityId, IndexDescriptor indexKey, Value before, Value after) {
        LazyValueIndexEntryUpdate.ValueSupplier beforeSupplier =
                LazyValueIndexEntryUpdate.ValueSupplier.constant(before);
        LazyValueIndexEntryUpdate.ValueSupplier afterSupplier = LazyValueIndexEntryUpdate.ValueSupplier.constant(after);
        return LazyValueIndexEntryUpdate.change(entityId, indexKey, beforeSupplier, afterSupplier);
    }

    private static LazyValueIndexEntryUpdate lazyValueIndexEntryUpdatesChangeFromConstants(
            long entityId, IndexDescriptor indexKey, Value[] beforeValues, Value[] afterValues) {
        LazyValueIndexEntryUpdate.ValueSupplier[] beforeSuppliers =
                new LazyValueIndexEntryUpdate.ValueSupplier[beforeValues.length];
        LazyValueIndexEntryUpdate.ValueSupplier[] afterSuppliers =
                new LazyValueIndexEntryUpdate.ValueSupplier[afterValues.length];
        for (int i = 0; i < beforeValues.length; i++) {
            Value beforeValue = beforeValues[i];
            beforeSuppliers[i] = LazyValueIndexEntryUpdate.ValueSupplier.constant(beforeValue);
        }
        for (int i = 0; i < afterValues.length; i++) {
            Value afterValue = afterValues[i];
            afterSuppliers[i] = LazyValueIndexEntryUpdate.ValueSupplier.constant(afterValue);
        }
        return LazyValueIndexEntryUpdate.change(entityId, indexKey, beforeSuppliers, afterSuppliers);
    }

    private Value randomUpdatedValue(Value initialValue) {
        Value value;
        do {
            value = random.nextValue();
        } while (initialValue.isSameValueTypeAs(value) && initialValue.equals(value));
        return value;
    }
}
