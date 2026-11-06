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
package org.neo4j.internal.blockformat.consistency;

import static org.apache.commons.lang3.ArrayUtils.EMPTY_INT_ARRAY;
import static org.neo4j.internal.blockformat.MutableRelationships.MAX_SPARSE_RELS_PER_TYPE;
import static org.neo4j.internal.helpers.collection.Iterators.single;
import static org.neo4j.io.pagecache.context.CursorContext.NULL_CONTEXT;

import java.io.IOException;
import java.util.Arrays;
import java.util.Map;
import java.util.function.IntFunction;
import java.util.function.IntPredicate;
import java.util.function.ObjIntConsumer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.neo4j.consistency.checking.ConsistencyFlags;
import org.neo4j.graphdb.Entity;
import org.neo4j.graphdb.Node;
import org.neo4j.graphdb.Relationship;
import org.neo4j.graphdb.RelationshipType;
import org.neo4j.graphdb.schema.IndexSetting;
import org.neo4j.graphdb.schema.IndexType;
import org.neo4j.internal.blockformat.BlockByteBuffer;
import org.neo4j.internal.blockformat.BlockFormatVersion;
import org.neo4j.internal.blockformat.LabelsFormat;
import org.neo4j.internal.blockformat.NodeFormat;
import org.neo4j.internal.blockformat.RelationshipId;
import org.neo4j.internal.blockformat.SharedStore;
import org.neo4j.internal.blockformat.consistency.BlockConsistencyChecker.EntityType;
import org.neo4j.internal.blockformat.consistency.BlockConsistencyChecker.InconsistencyType;
import org.neo4j.internal.blockformat.consistency.BlockConsistencyChecker.StoreType;
import org.neo4j.internal.schema.SchemaDescriptors;
import org.neo4j.kernel.api.vector.VectorSimilarityFunction;
import org.neo4j.kernel.impl.api.index.IndexUpdateMode;
import org.neo4j.kernel.impl.api.index.IndexingService;
import org.neo4j.logging.Level;
import org.neo4j.storageengine.api.EagerValueIndexEntryUpdate;
import org.neo4j.storageengine.api.PropertyKeyValue;
import org.neo4j.storageengine.api.StorageProperty;
import org.neo4j.storageengine.api.TokenIndexEntryUpdate;
import org.neo4j.test.LatestVersions;
import org.neo4j.values.storable.Values;

public class BlockIndexValuesConsistencyCheckerIT extends BlockConsistencyCheckerBaseIT {
    @BeforeEach
    protected void overrideFlags() {
        // The use of DirectDataCreator bypasses count stores; therefore, all non-transactional mutations in these
        // tests will cause additional 'expected' inconsistencies, purely due to the nature of this testing.
        flags = ConsistencyFlags.ALL.withoutCheckCounts();
    }

    @ConsistentDatabaseTest
    void onlyLookupIndexes() {
        final var label = labelSupplier.get();
        final var relType = relTypeSupplier.get();

        try (var context = new Context()) {
            final var count = random.nextInt(10, 42);
            createNodes(context, count, (node, ix) -> node.addLabel(label));
            createRelationships(context, count, (ix) -> relType, (ix, rel) -> {});
        }
    }

    @ConsistentDatabaseTest
    void highNumberOfLabelsInLookupIndex() {
        // ex. SeekCursor.DEFAULT_MAX_READ_AHEAD = 20
        final var labels = labelSupplier.get(random.nextInt(50, 100));
        try (var context = new Context()) {
            createNodes(context, 1, (node, ix) -> labels.forEach(node::addLabel));
        }
    }

    @ConsistentDatabaseTest
    void nodeRangeIndex() {
        final var label = labelSupplier.get();
        final var propertyKey = propKeySupplier.get();

        try (var context = new Context()) {
            createAndAwaitOnIndexes(
                    context, schema -> schema.indexFor(label).on(propertyKey).withIndexType(IndexType.RANGE));

            final var nodeCount = random.nextInt(21, 42);
            createNodes(context, nodeCount, (node, ix) -> {
                node.addLabel(label);
                setEntityProperty(node, propertyKey, ix, nodeCount, EntityValueType.NUMBER);
            });
        }
    }

    @ConsistentDatabaseTest
    void nodeFulltextIndex() {
        final var label = labelSupplier.get();
        final var propertyKey = propKeySupplier.get();

        try (var context = new Context()) {
            createAndAwaitOnIndexes(
                    context, schema -> schema.indexFor(label).on(propertyKey).withIndexType(IndexType.FULLTEXT));

            final var nodeCount = random.nextInt(21, 42);
            createNodes(context, nodeCount, (node, ix) -> {
                node.addLabel(label);
                setEntityProperty(node, propertyKey, ix, nodeCount, EntityValueType.TEXT);
            });
        }
    }

    @ConsistentDatabaseTest
    void nodeFulltextIndexWithArrayValues() {
        final var label = labelSupplier.get();
        final var propertyKey = propKeySupplier.get();

        try (var context = new Context()) {
            createAndAwaitOnIndexes(
                    context, schema -> schema.indexFor(label).on(propertyKey).withIndexType(IndexType.FULLTEXT));

            final var nodeCount = random.nextInt(21, 42);
            createNodes(context, nodeCount, (node, ix) -> {
                node.addLabel(label);
                setEntityProperty(node, propertyKey, ix, nodeCount, EntityValueType.TEXT_ARRAY);
            });
        }
    }

    @ConsistentDatabaseTest
    void nodeFulltextIndexWithMultipleProperties() {
        final var label = labelSupplier.get();
        final var textKey = propKeySupplier.get();
        final var numberKey = propKeySupplier.get();

        try (var context = new Context()) {
            createAndAwaitOnIndexes(
                    context,
                    schema -> schema.indexFor(label).on(textKey).on(numberKey).withIndexType(IndexType.FULLTEXT));

            final var nodeCount = random.nextInt(21, 42);
            createNodes(context, nodeCount, (node, ix) -> {
                node.addLabel(label);
                setEntityProperty(node, textKey, ix, nodeCount, EntityValueType.TEXT);
                setEntityProperty(node, numberKey, ix, nodeCount, EntityValueType.NUMBER);
            });
        }
    }

    @ConsistentDatabaseTest
    void nodePointIndex() {
        final var label = labelSupplier.get();
        final var propertyKey = propKeySupplier.get();

        try (var context = new Context()) {
            createAndAwaitOnIndexes(
                    context, schema -> schema.indexFor(label).on(propertyKey).withIndexType(IndexType.POINT));

            final var randomValues = random.randomValues();
            final var nodeCount = random.nextInt(10, 42);
            createNodes(context, nodeCount, (node, ix) -> {
                node.addLabel(label);
                node.setProperty(propertyKey, randomValues.nextPointValue());
            });
        }
    }

    @ConsistentDatabase
    @ParameterizedTest
    @MethodSource("vectorSimilarityFunctions")
    void nodeVectorIndex(VectorSimilarityFunction similarityFunction) {
        final var label = labelSupplier.get();
        final var propertyKey = propKeySupplier.get();
        final var dimensions = random.among(768, 1024, 1536);

        try (var context = new Context()) {
            createAndAwaitOnIndex(
                    context,
                    schema -> schema.indexFor(label)
                            .on(propertyKey)
                            .withIndexType(IndexType.VECTOR)
                            .withIndexConfiguration(Map.of(
                                    IndexSetting.vector_Dimensions(),
                                    dimensions,
                                    IndexSetting.vector_Similarity_Function(),
                                    similarityFunction.functionName())));

            // should be indexed
            createNodes(context, random.nextInt(5, 10), (node, ix) -> {
                node.addLabel(label);

                final var vector = randomVector(dimensions);
                node.setProperty(propertyKey, vector);
            });

            // should not be indexes due to non-finite values
            createNodes(context, random.nextInt(5, 10), (node, ix) -> {
                node.addLabel(label);

                final var vector = randomVector(dimensions);
                vector[random.nextInt(vector.length)] = Float.POSITIVE_INFINITY;
                node.setProperty(propertyKey, vector);
            });

            // should not be indexes due to wrong dimensions
            createNodes(context, random.nextInt(5, 10), (node, ix) -> {
                node.addLabel(label);

                final var vector = randomVector(dimensions / 2);
                node.setProperty(propertyKey, vector);
            });
        }
    }

    @ConsistentDatabaseTest
    void rangeAndFulltextPropertyIndexes() {
        final var numberLabel = labelSupplier.get();
        final var numberKey = propKeySupplier.get();

        final var textLabel = labelSupplier.get();
        final var textKey = propKeySupplier.get();

        final var otherKey = propKeySupplier.get();

        try (var context = new Context()) {
            createAndAwaitOnIndexes(
                    context,
                    schema -> schema.indexFor(numberLabel).on(numberKey).withIndexType(IndexType.RANGE),
                    schema -> schema.indexFor(textLabel).on(textKey).withIndexType(IndexType.FULLTEXT));

            final var nodeCount = random.nextInt(21, 42);
            createNodes(context, nodeCount, (node, ix) -> {
                final var useStringValue = ix % 2 == 0;
                node.addLabel(useStringValue ? textLabel : numberLabel);
                node.setProperty(otherKey, -ix);
                setEntityProperty(
                        node,
                        useStringValue ? textKey : numberKey,
                        ix,
                        nodeCount,
                        EntityValueType.select(useStringValue));
            });
        }
    }

    @ConsistentDatabaseTest
    void rangeAndTextNodePropertyIndexes() {
        final var numberLabel = labelSupplier.get();
        final var numberKey = propKeySupplier.get();

        final var textLabel = labelSupplier.get();
        final var textKey = propKeySupplier.get();

        final var otherKey = propKeySupplier.get();

        try (var context = new Context()) {
            createAndAwaitOnIndexes(
                    context,
                    schema -> schema.indexFor(numberLabel).on(numberKey).withIndexType(IndexType.RANGE),
                    schema -> schema.indexFor(textLabel).on(textKey).withIndexType(IndexType.TEXT));

            final var nodeCount = random.nextInt(21, 42);
            createNodes(context, nodeCount, (node, ix) -> {
                final var useStringValue = ix % 2 == 0;
                node.addLabel(useStringValue ? textLabel : numberLabel);
                node.setProperty(otherKey, -ix);
                setEntityProperty(
                        node,
                        useStringValue ? textKey : numberKey,
                        ix,
                        nodeCount,
                        EntityValueType.select(useStringValue));
            });
        }
    }

    @ConsistentDatabaseTest
    void rangeAndTextNodePropertyIndexesForSameNode() {
        final var numberLabel = labelSupplier.get();
        final var numberKey = propKeySupplier.get();

        final var textLabel = labelSupplier.get();
        final var textKey = propKeySupplier.get();

        final var otherKey = propKeySupplier.get();

        try (var context = new Context()) {
            createAndAwaitOnIndexes(
                    context,
                    schema -> schema.indexFor(numberLabel).on(numberKey).withIndexType(IndexType.RANGE),
                    schema -> schema.indexFor(textLabel).on(textKey).withIndexType(IndexType.TEXT));

            final var nodeCount = random.nextInt(21, 42);
            createNodes(context, nodeCount, (node, ix) -> {
                node.addLabel(textLabel);
                node.addLabel(numberLabel);
                setEntityProperty(node, textKey, ix, nodeCount, EntityValueType.TEXT);
                setEntityProperty(node, numberKey, ix, nodeCount, EntityValueType.NUMBER);
                node.setProperty(otherKey, -ix);
            });
        }
    }

    @ConsistentDatabaseTest
    final void relationshipRangeIndex() {
        final var relType = relTypeSupplier.get();
        final var propertyKey = propKeySupplier.get();

        try (var context = new Context()) {
            createAndAwaitOnIndex(
                    context, schema -> schema.indexFor(relType).on(propertyKey).withIndexType(IndexType.RANGE));

            final var relCount = random.nextInt(21, 42);
            createRelationships(
                    context,
                    relCount,
                    (ix) -> relType,
                    (relationship, ix) ->
                            setEntityProperty(relationship, propertyKey, ix, relCount, EntityValueType.TEXT));
        }
    }

    @ConsistentDatabaseTest
    final void relationshipRangeIndexInDenseStore() {
        final var numberOfRels = MAX_SPARSE_RELS_PER_TYPE + 1;
        final var relType = relTypeSupplier.get();
        final var propertyKey = propKeySupplier.get();

        try (var context = new Context()) {
            createAndAwaitOnIndex(
                    context, schema -> schema.indexFor(relType).on(propertyKey).withIndexType(IndexType.RANGE));

            try (var tx = context.beginTx()) {
                final var source = tx.createNode();
                for (int i = 0; i < numberOfRels; i++) {
                    final var relationship = source.createRelationshipTo(tx.createNode(), relType);
                    // ensure that there are relationships with the same property value
                    relationship.setProperty(propertyKey, String.valueOf(i % 41));
                }
                tx.commit();
            }
        }
    }

    @ConsistentDatabaseTest
    final void relationshipPointIndex() {
        final var relType = relTypeSupplier.get();
        final var propertyKey = propKeySupplier.get();

        try (var context = new Context()) {
            createAndAwaitOnIndex(
                    context, schema -> schema.indexFor(relType).on(propertyKey).withIndexType(IndexType.POINT));

            final var randomValues = random.randomValues();
            final var relCount = random.nextInt(21, 42);
            createRelationships(
                    context,
                    relCount,
                    (ix) -> relType,
                    (relationship, ix) -> relationship.setProperty(propertyKey, randomValues.nextPointValue()));
        }
    }

    @ConsistentDatabase
    @ParameterizedTest
    @MethodSource("vectorSimilarityFunctions")
    void relationshipVectorIndex(VectorSimilarityFunction similarityFunction) {
        final var relType = relTypeSupplier.get();
        final var propertyKey = propKeySupplier.get();
        final var dimensions = random.among(768, 1024, 1536);

        try (var context = new Context()) {
            createAndAwaitOnIndex(
                    context,
                    schema -> schema.indexFor(relType)
                            .on(propertyKey)
                            .withIndexType(IndexType.VECTOR)
                            .withIndexConfiguration(Map.of(
                                    IndexSetting.vector_Dimensions(),
                                    dimensions,
                                    IndexSetting.vector_Similarity_Function(),
                                    similarityFunction.functionName())));

            // should be indexed
            createRelationships(context, random.nextInt(5, 10), (ix) -> relType, (relationship, ix) -> {
                final var vector = randomVector(dimensions);
                relationship.setProperty(propertyKey, vector);
            });

            // should not be indexes due to non-finite values
            createRelationships(context, random.nextInt(5, 10), (ix) -> relType, (relationship, ix) -> {
                final var vector = randomVector(dimensions);
                vector[random.nextInt(vector.length)] = Float.POSITIVE_INFINITY;
                relationship.setProperty(propertyKey, vector);
            });

            // should not be indexes due to wrong dimensions
            createRelationships(context, random.nextInt(5, 10), (ix) -> relType, (relationship, ix) -> {
                final var vector = randomVector(dimensions / 2);
                relationship.setProperty(propertyKey, vector);
            });
        }
    }

    @ConsistentDatabaseTest
    final void relationshipFulltextIndex() {
        final var relType = relTypeSupplier.get();
        final var propertyKey = propKeySupplier.get();

        try (var context = new Context()) {
            createAndAwaitOnIndex(
                    context, schema -> schema.indexFor(relType).on(propertyKey).withIndexType(IndexType.FULLTEXT));

            final var relCount = random.nextInt(21, 42);
            createRelationships(
                    context,
                    relCount,
                    (ix) -> relType,
                    (relationship, ix) ->
                            setEntityProperty(relationship, propertyKey, ix, relCount, EntityValueType.NUMBER));
        }
    }

    @ConsistentDatabaseTest
    final void relationshipFulltextIndexWithArrayValues() {
        final var relType = relTypeSupplier.get();
        final var propertyKey = propKeySupplier.get();

        try (var context = new Context()) {
            createAndAwaitOnIndex(
                    context, schema -> schema.indexFor(relType).on(propertyKey).withIndexType(IndexType.FULLTEXT));

            final var relCount = random.nextInt(21, 42);
            createRelationships(
                    context,
                    relCount,
                    (ix) -> relType,
                    (relationship, ix) ->
                            setEntityProperty(relationship, propertyKey, ix, relCount, EntityValueType.TEXT_ARRAY));
        }
    }

    @ConsistentDatabaseTest
    final void rangeAndFulltextRelationshipIndexes() {
        final var numberType = relTypeSupplier.get();
        final var numberKey = propKeySupplier.get();

        final var textType = relTypeSupplier.get();
        final var textKey = propKeySupplier.get();

        final var otherKey = propKeySupplier.get();

        try (var context = new Context()) {
            createAndAwaitOnIndex(
                    context, schema -> schema.indexFor(numberType).on(numberKey).withIndexType(IndexType.RANGE));
            createAndAwaitOnIndex(
                    context, schema -> schema.indexFor(textType).on(textKey).withIndexType(IndexType.FULLTEXT));

            final var relCount = random.nextInt(21, 42);
            final IntPredicate useStringValue = ix -> ix % 2 == 0;
            createRelationships(
                    context, relCount, ix -> useStringValue.test(ix) ? textType : numberType, (relationship, ix) -> {
                        final var useText = useStringValue.test(ix);
                        relationship.setProperty(otherKey, -ix);
                        setEntityProperty(
                                relationship,
                                useText ? textKey : numberKey,
                                ix,
                                relCount,
                                EntityValueType.select(useText));
                    });
        }
    }

    @ConsistentDatabaseTest
    final void rangeAndTextRelationshipIndexes() {
        final var numberType = relTypeSupplier.get();
        final var numberKey = propKeySupplier.get();

        final var textType = relTypeSupplier.get();
        final var textKey = propKeySupplier.get();

        final var otherKey = propKeySupplier.get();

        try (var context = new Context()) {
            createAndAwaitOnIndex(
                    context, schema -> schema.indexFor(numberType).on(numberKey).withIndexType(IndexType.RANGE));
            createAndAwaitOnIndex(
                    context, schema -> schema.indexFor(textType).on(textKey).withIndexType(IndexType.TEXT));

            final var relCount = random.nextInt(21, 42);
            final IntFunction<Boolean> useStringValue = (ix) -> ix % 2 == 0;
            createRelationships(
                    context, relCount, ix -> useStringValue.apply(ix) ? textType : numberType, (relationship, ix) -> {
                        final var useText = useStringValue.apply(ix);
                        relationship.setProperty(otherKey, -ix);
                        setEntityProperty(
                                relationship,
                                useText ? textKey : numberKey,
                                ix,
                                relCount,
                                EntityValueType.select(useText));
                    });
        }
    }

    @ConsistentDatabaseTest
    final void multipleRelationshipOnSameNode() {
        final var numberType = relTypeSupplier.get();
        final var numberKey = propKeySupplier.get();

        try (var context = new Context()) {
            createAndAwaitOnIndex(
                    context, schema -> schema.indexFor(numberType).on(numberKey).withIndexType(IndexType.RANGE));

            final var relCount = random.nextInt(21, 42);
            createRelationships(context, relCount, index -> numberType, (relationship, ix) -> {
                relationship.setProperty(numberKey, ix);
                relationship.setProperty(numberKey, -ix);
            });
        }
    }

    @ConsistentDatabaseTest
    final void multipleRelationshipOnDifferentNodesAndSameIndex() {
        final var numberType = relTypeSupplier.get();
        final var numberKey = propKeySupplier.get();

        try (var context = new Context()) {
            createAndAwaitOnIndex(
                    context, schema -> schema.indexFor(numberType).on(numberKey).withIndexType(IndexType.RANGE));

            final var nodeCount = random.nextInt(21, 42);
            try (var tx = context.beginTx()) {
                for (int i = 0; i < nodeCount; i++) {
                    final var node = tx.createNode();
                    node.createRelationshipTo(tx.createNode(), numberType).setProperty(numberKey, i);
                    node.createRelationshipTo(tx.createNode(), numberType).setProperty(numberKey, -i);
                }
                tx.commit();
            }
        }
    }

    @InconsistentDatabaseTest
    final void nodeInStoreButNotInLookupIndex() throws Exception {
        final var labelCount = 13;
        final long x1Id;
        final int[] labels;
        try (var context = new Context()) {
            try (var tx = context.beginKtx()) {
                labels = createLabels(tx, labelCount);
                Arrays.sort(labels);
                tx.commit();
            }

            x1Id = writeNodeWith(context, labels);
        }

        try (var assertions = expectedInconsistencies()) {
            assertions
                    .assertInconsistency(InconsistencyType.LABEL_TOKEN_STORE, labelCount)
                    .assertLog(log -> log.as("log contains error")
                            .containsSubsequence(
                                    Level.ERROR.name(),
                                    "The NODE tokens",
                                    Arrays.toString(labels),
                                    "for",
                                    EntityType.NODE.x1WithId(x1Id),
                                    "were not found in the",
                                    StoreType.LABEL_INDEX.store()));
        }
    }

    @InconsistentDatabaseTest
    final void nodeNotInStoreButInLookupIndex() throws Exception {
        final long x1Id;
        try (var context = new Context()) {
            try (var tx = context.beginKtx()) {
                x1Id = tx.dataWrite().nodeCreateWithLabels(createLabels(tx, 1));
                tx.commit();
            }

            markEntityNotInUse(context.stores().x1Store, EntityType.NODE, x1Id);
        }

        try (var assertions = expectedInconsistencies()) {
            assertions
                    // extra error due to the node/relationship inUse mismatch
                    .assertInconsistency(InconsistencyType.NODE)
                    .assertInconsistency(InconsistencyType.LABEL_TOKEN_STORE)
                    .assertInconsistency(InconsistencyType.ID_GENERATOR)
                    .assertLog(log -> log.as("log contains error")
                            .containsSubsequence(
                                    Level.ERROR.name(),
                                    "NODE tokens for the entity",
                                    EntityType.NODE.x1WithId(x1Id),
                                    "were found in the",
                                    StoreType.LABEL_INDEX.store(),
                                    "but were not present in the",
                                    StoreType.NODE.store()));
        }
    }

    @InconsistentDatabaseTest
    final void nodeWithDifferentLabelsToThoseInLookupIndex() throws Exception {
        final long x1Id;
        final int[] tokenStoreLabels;
        final int[] nodeStoreLabels;
        try (var context = new Context()) {
            try (var tx = context.beginKtx()) {
                final var labels = createLabels(tx, 3);
                Arrays.sort(labels);
                tokenStoreLabels = Arrays.copyOfRange(labels, 0, 2);
                nodeStoreLabels = Arrays.copyOfRange(labels, 1, 3);
                x1Id = tx.dataWrite().nodeCreateWithLabels(new int[] {labels[0], labels[1]});
                tx.commit();
            }

            final var store = context.stores().x1Store;
            try (var writeCursor = store.openWriteCursor(NULL_CONTEXT)) {
                do {
                    store.node.positionCursor(writeCursor, x1Id);
                    final var offset = writeCursor.getOffset() + BlockFormatVersion.SIZE;

                    final var buffer = BlockByteBuffer.allocate(context.stores().recordSizes.x1NodeDataSizeWithoutXd
                            - NodeFormat.X1_NODE_DATA_HEADER_SIZE
                            - BlockFormatVersion.SIZE);
                    LabelsFormat.write(new int[] {(int) nodeStoreLabels[0], (int) nodeStoreLabels[1]}, buffer);

                    writeCursor.setOffset(offset + NodeFormat.X1_NODE_DATA_HEADER_SIZE);
                    writeCursor.putBytes(buffer.array());
                } while (writeCursor.shouldRetry());
                writeCursor.checkAndClearCursorException();
            }
        }

        try (var assertions = expectedInconsistencies()) {
            assertions
                    .assertInconsistency(InconsistencyType.LABEL_TOKEN_STORE)
                    .assertLog(log -> log.as("log contains error")
                            .containsSubsequence(
                                    Level.ERROR.name(),
                                    "The NODE indexed tokens for",
                                    EntityType.NODE.x1WithId(x1Id),
                                    "did not match those found in the",
                                    StoreType.NODE.store(),
                                    Arrays.toString(tokenStoreLabels),
                                    "vs.",
                                    Arrays.toString(nodeStoreLabels)));
        }
    }

    @InconsistentDatabaseTest
    final void relationshipInStoreButNotInLookupIndex() throws Exception {
        final int relType;
        final long id1;
        final long id2;
        final long relationshipId;
        try (var context = new Context()) {
            try (var tx = context.beginKtx()) {
                relType = createRelationshipType(tx);
                id1 = tx.dataWrite().nodeCreate();
                id2 = tx.dataWrite().nodeCreate();
                relationshipId = reserveRelationshipId(context, id1, id2, relType);
                tx.commit();
            }

            writeRelationshipWith(context, relationshipId, id1, id2, relType, true);
            writeRelationshipWith(context, relationshipId, id2, id1, relType, false);
        }

        try (var assertions = expectedInconsistencies()) {
            assertions
                    .assertInconsistency(InconsistencyType.RELATIONSHIP_TYPE_TOKEN_STORE)
                    .assertLog(log -> log.as("log contains error")
                            .containsSubsequence(
                                    Level.ERROR.name(),
                                    "The RELATIONSHIP tokens [",
                                    String.valueOf(relType),
                                    "] for",
                                    EntityType.NODE.x1WithId(id1),
                                    "were not found in the",
                                    StoreType.RELATIONSHIP_TYPE_INDEX.store()));
        }
    }

    @InconsistentDatabaseTest
    final void relationshipNotInStoreButInLookupIndex() throws Exception {
        final long id1;
        final long id2;
        try (var context = new Context()) {
            try (var tx = context.beginKtx()) {
                id1 = tx.dataWrite().nodeCreate();
                id2 = tx.dataWrite().nodeCreate();
                tx.dataWrite().relationshipCreate(id1, createRelationshipType(tx), id2);
                tx.commit();
            }

            final var store = context.stores().x1Store;
            markEntityNotInUse(store, EntityType.RELATIONSHIP, id1);
            markEntityNotInUse(store, EntityType.RELATIONSHIP, id2);
        }

        try (var assertions = expectedInconsistencies()) {
            assertions
                    // extra error due to the node/relationship inUse mismatch
                    .assertInconsistency(InconsistencyType.RELATIONSHIP, 2)
                    .assertInconsistency(InconsistencyType.RELATIONSHIP_TYPE_TOKEN_STORE)
                    .assertLog(log -> log.as("log contains error")
                            .containsSubsequence(
                                    Level.ERROR.name(),
                                    "RELATIONSHIP tokens for the entity",
                                    EntityType.NODE.x1WithId(id1),
                                    "were found in the",
                                    StoreType.RELATIONSHIP_TYPE_INDEX.store(),
                                    "but were not present in the",
                                    StoreType.RELATIONSHIP.store()));
        }
    }

    @InconsistentDatabaseTest
    final void relationshipWithDifferentTypeToThatInLookupIndex() throws Exception {
        final int indexType;
        final int storeOnlyType;
        final long id1;
        final long id2;
        final long relationshipId;
        try (var context = new Context()) {
            try (var tx = context.beginKtx()) {
                indexType = createRelationshipType(tx);
                storeOnlyType = createRelationshipType(tx);
                id1 = tx.dataWrite().nodeCreate();
                id2 = tx.dataWrite().nodeCreate();
                relationshipId = tx.dataWrite().relationshipCreate(id1, indexType, id2);
                tx.commit();
            }

            writeRelationshipWith(context, relationshipId, id1, id2, storeOnlyType, true);
            writeRelationshipWith(context, relationshipId, id2, id1, storeOnlyType, false);
        }

        try (var assertions = expectedInconsistencies()) {
            assertions
                    .assertInconsistency(InconsistencyType.RELATIONSHIP_TYPE_TOKEN_STORE)
                    .assertLog(log -> log.as("log contains error")
                            .containsSubsequence(
                                    Level.ERROR.name(),
                                    "The RELATIONSHIP indexed tokens for",
                                    EntityType.NODE.x1WithId(id1),
                                    "are not a superset of the outgoing relationship types found in the",
                                    StoreType.RELATIONSHIP.store(),
                                    String.valueOf(indexType),
                                    "vs",
                                    String.valueOf(storeOnlyType)));
        }
    }

    @ConsistentDatabaseTest
    final void relationshipWithIncomingTypesInLookupIndex() throws Exception {
        final var relationshipType = RelationshipType.withName("T");
        final int relationshipTypeId;
        final long id2;
        try (var context = new Context()) {
            try (var ktx = context.beginKtx()) {
                relationshipTypeId = ktx.tokenWrite().relationshipTypeGetOrCreateForName(relationshipType.name());
                long id1 = ktx.dataWrite().nodeCreate();
                id2 = ktx.dataWrite().nodeCreate();
                ktx.dataWrite().relationshipCreate(id1, relationshipTypeId, id2);
                ktx.commit();
            }

            try (var tx = context.beginKtx()) {
                var lookupIndex = single(context.stores()
                        .schemaCache
                        .indexesForSchema(SchemaDescriptors.ANY_TOKEN_RELATIONSHIP_SCHEMA_DESCRIPTOR));
                try (var updater = context.db()
                        .getDependencyResolver()
                        .resolveDependency(IndexingService.class)
                        .getIndexProxy(lookupIndex)
                        .newUpdater(IndexUpdateMode.ONLINE, NULL_CONTEXT, false)) {
                    updater.process(TokenIndexEntryUpdate.tokenChange(
                            id2, lookupIndex, EMPTY_INT_ARRAY, new int[] {relationshipTypeId}));
                }
            }
        }
    }

    @InconsistentDatabaseTest
    final void nodeMissingFromRangeIndex() throws Exception {
        final var indexName = "NodeRangeIndex";
        final long x1Id;
        final int labelId;
        try (var context = new Context()) {
            final var label = labelSupplier.get();
            final var propertyKey = propKeySupplier.get();
            createAndAwaitOnIndex(
                    context,
                    schema -> schema.indexFor(label)
                            .on(propertyKey)
                            .withName(indexName)
                            .withIndexType(IndexType.RANGE));

            final int propertyId;
            try (var tx = context.beginKtx()) {
                labelId = tx.tokenRead().nodeLabel(label.name());
                propertyId = tx.tokenRead().propertyKey(propertyKey);
                tx.commit();
            }

            x1Id = writeNodeWith(context, labelId, propertyId, Values.intValue(13));
        }

        try (var assertions = expectedInconsistencies()) {
            assertions
                    // extra error due to the node/relationship inUse mismatch
                    .assertInconsistency(InconsistencyType.RELATIONSHIP)
                    .assertInconsistency(InconsistencyType.INDEX)
                    .assertLog(log -> log.as("log contains error")
                            .containsSubsequence(
                                    Level.ERROR.name(),
                                    "No entry found in the index",
                                    indexName,
                                    "for",
                                    EntityType.NODE.x1WithId(x1Id)))
                    .assertInconsistency(InconsistencyType.LABEL_TOKEN_STORE)
                    .assertLog(log -> log.as("log contains error")
                            .containsSubsequence(
                                    Level.ERROR.name(),
                                    "The NODE tokens [",
                                    String.valueOf(labelId),
                                    "] for",
                                    EntityType.NODE.x1WithId(x1Id),
                                    "were not found in the",
                                    StoreType.LABEL_INDEX.store()));
        }
    }

    @InconsistentDatabaseTest
    final void nodeWithDifferentPropertyValueToRangeIndex() throws Exception {
        final var indexName = "NodeRangeIndex";
        final long x1Id;
        final int labelId;
        try (var context = new Context()) {
            final var label = labelSupplier.get();
            final var propertyKey = propKeySupplier.get();

            createAndAwaitOnIndex(
                    context,
                    schema -> schema.indexFor(label)
                            .on(propertyKey)
                            .withName(indexName)
                            .withIndexType(IndexType.RANGE));

            final int propertyId;
            try (var tx = context.beginKtx()) {
                labelId = tx.tokenRead().nodeLabel(label.name());
                propertyId = tx.tokenRead().propertyKey(propertyKey);

                x1Id = tx.dataWrite().nodeCreateWithLabels(new int[] {labelId});
                tx.dataWrite().nodeSetProperty(x1Id, propertyId, Values.of(propertyKey));
                tx.commit();
            }

            writeNodeWith(context, x1Id, labelId, propertyId, Values.of("boom"));
        }

        try (var assertions = expectedInconsistencies()) {
            assertions
                    .assertInconsistency(InconsistencyType.INDEX, 2)
                    .assertLog(log -> log.as("log contains error")
                            .containsSubsequence(
                                    Level.ERROR.name(),
                                    "No entry found in the index",
                                    indexName,
                                    EntityType.NODE.x1WithId(x1Id))
                            .containsSubsequence(
                                    Level.ERROR.name(),
                                    "Found index entry for",
                                    EntityType.NODE.x1WithId(x1Id),
                                    "in index",
                                    indexName,
                                    "but with mismatching store values"));
        }
    }

    @InconsistentDatabaseTest
    final void nodeMissingFromFulltextIndex() throws Exception {
        final var indexName = "NodeFullTextIndex";
        final long x1Id;
        final int labelId;
        try (var context = new Context()) {
            final var label = labelSupplier.get();
            final var propertyKey = propKeySupplier.get();
            createAndAwaitOnIndex(
                    context,
                    schema -> schema.indexFor(label)
                            .on(propertyKey)
                            .withName(indexName)
                            .withIndexType(IndexType.FULLTEXT));

            final int propertyId;
            try (var tx = context.beginKtx()) {
                labelId = tx.tokenRead().nodeLabel(label.name());
                propertyId = tx.tokenRead().propertyKey(propertyKey);
                tx.commit();
            }

            x1Id = writeNodeWith(context, labelId, propertyId, Values.of("duff"));
        }

        try (var assertions = expectedInconsistencies()) {
            assertions
                    .assertInconsistency(InconsistencyType.RELATIONSHIP) // as there is no rel record
                    .assertInconsistency(InconsistencyType.INDEX)
                    .assertLog(log -> log.as("log contains error")
                            .containsSubsequence(
                                    Level.ERROR.name(),
                                    "No entry found in the index",
                                    indexName,
                                    "for",
                                    EntityType.NODE.x1WithId(x1Id)))
                    .assertInconsistency(InconsistencyType.LABEL_TOKEN_STORE)
                    .assertLog(log -> log.as("log contains error")
                            .containsSubsequence(
                                    Level.ERROR.name(),
                                    "The NODE tokens [",
                                    String.valueOf(labelId),
                                    "] for",
                                    EntityType.NODE.x1WithId(x1Id),
                                    "were not found in the",
                                    StoreType.LABEL_INDEX.store()));
        }
    }

    @InconsistentDatabaseTest
    final void relationshipMissingFromRangeIndex() throws Exception {
        final var indexName = "RelationshipRangeIndex";
        final long id1;
        final long id2;
        final long relationshipId;
        final int relTypeId;
        try (var context = new Context()) {
            final var relType = relTypeSupplier.get();
            final var propertyKey = propKeySupplier.get();
            createAndAwaitOnIndex(
                    context,
                    schema -> schema.indexFor(relType)
                            .on(propertyKey)
                            .withName(indexName)
                            .withIndexType(IndexType.RANGE));

            final StorageProperty property;
            try (var tx = context.beginKtx()) {
                relTypeId = tx.tokenRead().relationshipType(relType.name());
                property = new PropertyKeyValue(tx.tokenRead().propertyKey(propertyKey), Values.of(13));

                id1 = tx.dataWrite().nodeCreate();
                id2 = tx.dataWrite().nodeCreate();

                relationshipId = reserveRelationshipId(context, id1, id2, relTypeId);
                tx.commit();
            }

            writeRelationshipWith(context, relationshipId, id1, id2, relTypeId, true, property);
            writeRelationshipWith(context, relationshipId, id2, id1, relTypeId, false, property);
        }

        try (var assertions = expectedInconsistencies()) {
            assertions
                    .assertInconsistency(InconsistencyType.INDEX)
                    .assertLog(log -> log.as("log contains error")
                            .containsSubsequence(
                                    Level.ERROR.name(),
                                    "No entry found in the index",
                                    indexName,
                                    "for",
                                    EntityType.RELATIONSHIP.withId(relationshipId)))
                    .assertInconsistency(InconsistencyType.RELATIONSHIP_TYPE_TOKEN_STORE)
                    .assertLog(log -> log.as("log contains error")
                            .containsSubsequence(
                                    Level.ERROR.name(),
                                    "The RELATIONSHIP tokens [",
                                    String.valueOf(relTypeId),
                                    "] for",
                                    "were not found in the",
                                    StoreType.RELATIONSHIP_TYPE_INDEX.store()));
        }
    }

    @InconsistentDatabaseTest
    final void relationshipWithDifferentPropertyValueToRangeIndex() throws Exception {
        final var indexName = "RelationshipRangeIndex";
        final long id1;
        final long id2;
        final long relationshipId;
        final int relTypeId;
        try (var context = new Context()) {
            final var relType = relTypeSupplier.get();
            final var propertyKey = propKeySupplier.get();
            createAndAwaitOnIndex(
                    context,
                    schema -> schema.indexFor(relType)
                            .on(propertyKey)
                            .withName(indexName)
                            .withIndexType(IndexType.RANGE));

            final StorageProperty property;
            try (var tx = context.beginKtx()) {
                relTypeId = tx.tokenRead().relationshipType(relType.name());
                property = new PropertyKeyValue(tx.tokenRead().propertyKey(propertyKey), Values.of("13"));

                id1 = tx.dataWrite().nodeCreate();
                id2 = tx.dataWrite().nodeCreate();

                relationshipId = tx.dataWrite().relationshipCreate(id1, relTypeId, id2);
                tx.dataWrite().relationshipSetProperty(relationshipId, property.propertyKeyId(), Values.of("1"));
                tx.commit();
            }

            writeRelationshipWith(context, relationshipId, id1, id2, relTypeId, true, property);
            writeRelationshipWith(context, relationshipId, id2, id1, relTypeId, false, property);
        }

        try (var assertions = expectedInconsistencies()) {
            assertions
                    .assertInconsistency(InconsistencyType.INDEX, 2)
                    .assertLog(log -> log.as("log contains error")
                            .containsSubsequence(
                                    Level.ERROR.name(),
                                    "No entry found in the index",
                                    indexName,
                                    EntityType.RELATIONSHIP.withId(relationshipId))
                            .containsSubsequence(
                                    Level.ERROR.name(),
                                    "Found index entry for",
                                    EntityType.RELATIONSHIP.x1WithId(relationshipId),
                                    "in index",
                                    indexName,
                                    "but with mismatching store values"));
        }
    }

    @InconsistentDatabaseTest
    final void relationshipMissingFromFulltextIndex() throws Exception {
        final var indexName = "RelationshipFullTextIndex";
        final long id1;
        final long id2;
        final long relationshipId;
        final int relTypeId;
        try (var context = new Context()) {
            final var relType = relTypeSupplier.get();
            final var propertyKey = propKeySupplier.get();
            createAndAwaitOnIndex(
                    context,
                    schema -> schema.indexFor(relType)
                            .on(propertyKey)
                            .withName(indexName)
                            .withIndexType(IndexType.FULLTEXT));

            final StorageProperty property;
            try (var tx = context.beginKtx()) {
                relTypeId = tx.tokenRead().relationshipType(relType.name());
                property = new PropertyKeyValue(tx.tokenRead().propertyKey(propertyKey), Values.of("duff"));

                id1 = tx.dataWrite().nodeCreate();
                id2 = tx.dataWrite().nodeCreate();

                relationshipId = reserveRelationshipId(context, id1, id2, relTypeId);
                tx.commit();
            }

            writeRelationshipWith(context, relationshipId, id1, id2, relTypeId, true, property);
            writeRelationshipWith(context, relationshipId, id2, id1, relTypeId, false, property);
        }

        try (var assertions = expectedInconsistencies()) {
            assertions
                    .assertInconsistency(InconsistencyType.INDEX)
                    .assertLog(log -> log.as("log contains error")
                            .containsSubsequence(
                                    Level.ERROR.name(),
                                    "No entry found in the index",
                                    indexName,
                                    "for",
                                    EntityType.RELATIONSHIP.withId(relationshipId)))
                    .assertInconsistency(InconsistencyType.RELATIONSHIP_TYPE_TOKEN_STORE)
                    .assertLog(log -> log.as("log contains error")
                            .containsSubsequence(
                                    Level.ERROR.name(),
                                    "The RELATIONSHIP tokens [",
                                    String.valueOf(relTypeId),
                                    "] for",
                                    EntityType.NODE.x1WithId(id1),
                                    "were not found in the",
                                    StoreType.RELATIONSHIP_TYPE_INDEX.store()));
        }
    }

    @InconsistentDatabaseTest
    final void nodeIndexEntryWithInvalidId() throws Exception {
        var indexName = "nodeIndexEntryWithInvalidId";
        var tooHigh = "too high";
        var tooLow = "too low";
        try (var context = new Context()) {
            var propertyKey = propKeySupplier.get();
            var label = labelSupplier.get();
            var index = createAndAwaitOnIndex(
                    context,
                    schema -> schema.indexFor(label)
                            .on(propertyKey)
                            .withName(indexName)
                            .withIndexType(IndexType.RANGE));

            try (var tx = context.beginTx()) {
                tx.createNode(label).setProperty(propertyKey, "abc");
                tx.commit();
            }

            var x1HighId = context.stores().x1Store.getHighId();
            try (var indexUpdater = context.db()
                    .getDependencyResolver()
                    .resolveDependency(IndexingService.class)
                    .getIndexProxy(index)
                    .newUpdater(IndexUpdateMode.ONLINE, NULL_CONTEXT, false)) {
                indexUpdater.process(EagerValueIndexEntryUpdate.add(x1HighId, index, Values.of(tooHigh)));
                indexUpdater.process(EagerValueIndexEntryUpdate.add(-3, index, Values.of(tooLow)));
            }
        }

        try (var assertions = expectedInconsistencies()) {
            assertions
                    .assertInconsistency(InconsistencyType.INDEX, 2)
                    .assertLog(log -> log.as("log contains error")
                            .containsSubsequence(
                                    Level.ERROR.name(), indexName, "has entry", tooHigh, "which is larger than high ID")
                            .containsSubsequence(
                                    Level.ERROR.name(), indexName, "has entry", tooLow, "which is negative"));
        }
    }

    @InconsistentDatabaseTest
    final void relationshipIndexEntryWithInvalidId() throws Exception {
        var indexName = "relationshipIndexEntryWithInvalidId";
        var tooHighNode = "too high node";
        var tooHighMapped = "too high mapped";
        var tooLowMapped = "too low mapped";
        var tooLowLocal = "too low local";
        var invalidType = "invalid type";
        int invalidRelTypeId = 99;
        long relationshipIdWithTooHighTypeId;
        try (var context = new Context()) {
            var propertyKey = propKeySupplier.get();
            var relationshipType = relTypeSupplier.get();
            var index = createAndAwaitOnIndex(
                    context,
                    schema -> schema.indexFor(relationshipType)
                            .on(propertyKey)
                            .withName(indexName)
                            .withIndexType(IndexType.RANGE));

            long nodeId;
            int relationshipTypeId;
            int propertyKeyId;
            try (var ktx = context.beginKtx()) {
                relationshipTypeId = ktx.tokenWrite().relationshipTypeGetOrCreateForName(relationshipType.name());
                propertyKeyId = ktx.tokenWrite().propertyKeyGetOrCreateForName(propertyKey);
                nodeId = ktx.dataWrite().nodeCreate();
                long relationshipId = ktx.dataWrite()
                        .relationshipCreate(
                                nodeId, relationshipTypeId, ktx.dataWrite().nodeCreate());
                ktx.dataWrite().relationshipSetProperty(relationshipId, propertyKeyId, Values.stringValue("abc"));
                ktx.commit();
            }

            int relType;
            try (var ktx = context.beginKtx()) {
                relType = ktx.tokenRead().relationshipType(relationshipType.name());
            }
            var x1HighId = context.stores().x1Store.getHighId();
            var mappedRelationshipsHighId =
                    context.stores().relationshipIdMapStore.getHighId();
            try (var indexUpdater = context.db()
                    .getDependencyResolver()
                    .resolveDependency(IndexingService.class)
                    .getIndexProxy(index)
                    .newUpdater(IndexUpdateMode.ONLINE, NULL_CONTEXT, false)) {
                // Relationship ID w/ too high node ID
                long relationshipIdWithTooHighNodeId =
                        RelationshipId.LocalScheme.get(x1HighId, relType, true).encode(x1HighId, relType, 1);
                indexUpdater.process(
                        EagerValueIndexEntryUpdate.add(relationshipIdWithTooHighNodeId, index, Values.of(tooHighNode)));

                // Relationship ID mapped with too high ID
                indexUpdater.process(
                        EagerValueIndexEntryUpdate.add(mappedRelationshipsHighId, index, Values.of(tooHighMapped)));

                // Relationship ID mapped with negative ID
                indexUpdater.process(EagerValueIndexEntryUpdate.add(-3, index, Values.of(tooLowMapped)));

                // Relationship ID with negative ID
                long saneAlthoughNonExistentRelationshipId =
                        RelationshipId.LocalScheme.get(nodeId, relType, true).encode(nodeId, relType, 4);
                long negativeNonExistentRelationshipId = saneAlthoughNonExistentRelationshipId | 0x80000000_00000000L;
                indexUpdater.process(EagerValueIndexEntryUpdate.add(
                        negativeNonExistentRelationshipId, index, Values.of(tooLowLocal)));

                // Relationship ID w/ invalid relationship type ID
                relationshipIdWithTooHighTypeId = RelationshipId.LocalScheme.get(nodeId, invalidRelTypeId, true)
                        .encode(nodeId, invalidRelTypeId, 1);
                indexUpdater.process(
                        EagerValueIndexEntryUpdate.add(relationshipIdWithTooHighTypeId, index, Values.of(invalidType)));
            }
        }

        try (var assertions = expectedInconsistencies()) {
            assertions
                    .assertInconsistency(InconsistencyType.INDEX, 5)
                    .assertLog(log -> log.as("log contains error")
                            .containsSubsequence(
                                    Level.ERROR.name(),
                                    indexName,
                                    "has entry",
                                    tooHighNode,
                                    "which is larger than high ID")
                            .containsSubsequence(
                                    Level.ERROR.name(),
                                    indexName,
                                    "has entry",
                                    tooHighMapped,
                                    "which is larger than high ID")
                            .containsSubsequence(
                                    Level.ERROR.name(), indexName, "has entry", tooLowMapped, "which is invalid")
                            .containsSubsequence(
                                    Level.ERROR.name(), indexName, "has entry", tooLowLocal, "which is invalid")
                            .containsSubsequence(
                                    Level.ERROR.name(),
                                    "Found index entry for",
                                    String.valueOf(relationshipIdWithTooHighTypeId),
                                    "in index",
                                    indexName))
                    .assertInconsistency(InconsistencyType.RELATIONSHIP_TYPE)
                    .assertLog(log -> log.as("log contains error")
                            .containsSubsequence(
                                    Level.ERROR.name(),
                                    BlockConsistencyChecker.TokenType.RELATIONSHIP_TYPE.withId(invalidRelTypeId),
                                    "found whilst reading",
                                    "indexed in",
                                    indexName,
                                    invalidType));
        }
    }

    private static void createNodes(Context context, int nodeCount, ObjIntConsumer<Node> nodeUpdater) {
        try (var tx = context.beginTx()) {
            for (int i = 0; i < nodeCount; i++) {
                nodeUpdater.accept(tx.createNode(), i);
            }

            tx.commit();
        }
    }

    private static void createRelationships(
            Context context,
            int relCount,
            IntFunction<RelationshipType> typeBuilder,
            ObjIntConsumer<Relationship> relUpdater) {
        try (var tx = context.beginTx()) {
            for (int i = 0; i < relCount; i++) {
                relUpdater.accept(tx.createNode().createRelationshipTo(tx.createNode(), typeBuilder.apply(i)), i);
            }

            tx.commit();
        }
    }

    private float[] randomVector(int dimensions) {
        final var vector = new float[dimensions];
        for (int i = 0; i < vector.length; i++) {
            vector[i] = random.nextFloat();
        }

        // ensure not at exact origin (all zeros)
        final var index = random.nextInt(dimensions);
        if (vector[index] == 0.f) {
            vector[index] = (random.nextBoolean()) ? Math.nextUp(vector[index]) : Math.nextDown(vector[index]);
        }

        return vector;
    }

    private static Iterable<VectorSimilarityFunction> vectorSimilarityFunctions() {
        return LatestVersions.LATEST_VECTOR_INDEX_VERSION.supportedSimilarityFunctions();
    }

    private enum EntityValueType {
        TEXT,
        TEXT_ARRAY,
        NUMBER;

        private static EntityValueType select(boolean forText) {
            return forText ? TEXT : NUMBER;
        }
    }

    private static void setEntityProperty(
            Entity entity, String propertyKey, int index, int highIndexMark, EntityValueType valueType) {
        if (index == 0) {
            // set a high value for the first entry - expect it to be the last entry in the index
            final var value = (valueType == EntityValueType.NUMBER) ? Values.MAX_NUMBER : Values.stringValue("MAX");
            entity.setProperty(propertyKey, value.asObject());
        } else if (index == highIndexMark - 1) {
            // set a low value for the last entry - expect it to be the first entry in the index
            final var value = (valueType == EntityValueType.NUMBER) ? Values.MIN_NUMBER : Values.MIN_STRING;
            entity.setProperty(propertyKey, value.asObject());
        } else {
            // ensure that there are nodes with the same property value to get duplicate refs in index
            final var value = index % (highIndexMark / 2);
            final var propValue =
                    switch (valueType) {
                        case TEXT -> String.valueOf(value);
                        case TEXT_ARRAY -> new String[] {String.valueOf(value), String.valueOf(value + 1)};
                        case NUMBER -> value;
                    };
            entity.setProperty(propertyKey, propValue);
        }
    }

    private static void markEntityNotInUse(SharedStore store, EntityType type, long entity) throws IOException {
        final var accessor = (type == EntityType.NODE) ? store.node : store.relationships;
        try (var writeCursor = store.openWriteCursor(NULL_CONTEXT)) {
            do {
                accessor.positionCursor(writeCursor, entity);
                final var offset = writeCursor.getOffset();
                writeCursor.putByte(offset, (byte) (writeCursor.getByte() & 0x7F));
            } while (writeCursor.shouldRetry());
            writeCursor.checkAndClearCursorException();
        }
    }
}
