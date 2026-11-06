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
import static org.neo4j.common.EntityType.NODE;
import static org.neo4j.common.EntityType.RELATIONSHIP;
import static org.neo4j.configuration.GraphDatabaseSettings.DEFAULT_DATABASE_NAME;
import static org.neo4j.internal.schema.IndexPrototype.forSchema;
import static org.neo4j.internal.schema.SchemaDescriptors.ANY_TOKEN_NODE_SCHEMA_DESCRIPTOR;
import static org.neo4j.internal.schema.SchemaDescriptors.ANY_TOKEN_RELATIONSHIP_SCHEMA_DESCRIPTOR;
import static org.neo4j.io.pagecache.context.CursorContext.NULL_CONTEXT;
import static org.neo4j.kernel.impl.api.FlatRelationshipModifications.singleCreate;
import static org.neo4j.kernel.impl.api.FlatRelationshipModifications.singleDelete;
import static org.neo4j.kernel.impl.api.FlatRelationshipModifications.singleUpdate;
import static org.neo4j.memory.EmptyMemoryTracker.INSTANCE;
import static org.neo4j.storageengine.api.PropertySelection.ALL_PROPERTIES;
import static org.neo4j.storageengine.api.RelationshipSelection.ALL_RELATIONSHIPS;

import java.io.IOException;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashSet;
import java.util.Iterator;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.stream.Collectors;
import org.eclipse.collections.api.IntIterable;
import org.eclipse.collections.api.set.primitive.IntSet;
import org.eclipse.collections.api.set.primitive.MutableIntSet;
import org.eclipse.collections.impl.factory.primitive.IntSets;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.neo4j.common.Subject;
import org.neo4j.exceptions.KernelException;
import org.neo4j.internal.helpers.collection.MapUtil;
import org.neo4j.internal.id.IdGeneratorFactory;
import org.neo4j.internal.kernel.api.exceptions.schema.ConstraintValidationException;
import org.neo4j.internal.schema.IndexDescriptor;
import org.neo4j.internal.schema.IndexProviderDescriptor;
import org.neo4j.internal.schema.IndexType;
import org.neo4j.internal.schema.SchemaDescriptor;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.layout.Neo4jLayout;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.kernel.KernelVersion;
import org.neo4j.kernel.impl.api.FlatRelationshipModifications.RelationshipData;
import org.neo4j.kernel.lifecycle.LifeSupport;
import org.neo4j.storageengine.api.CommandCreationContext;
import org.neo4j.storageengine.api.Degrees;
import org.neo4j.storageengine.api.IndexEntryUpdate;
import org.neo4j.storageengine.api.IndexUpdateListener;
import org.neo4j.storageengine.api.PropertyKeyValue;
import org.neo4j.storageengine.api.RelationshipSelection;
import org.neo4j.storageengine.api.StorageEngineTransaction;
import org.neo4j.storageengine.api.StorageNodeCursor;
import org.neo4j.storageengine.api.StorageProperty;
import org.neo4j.storageengine.api.StoragePropertyCursor;
import org.neo4j.storageengine.api.StorageReader;
import org.neo4j.storageengine.api.StorageRelationshipTraversalCursor;
import org.neo4j.storageengine.api.TokenIndexEntryUpdate;
import org.neo4j.storageengine.api.cursor.StoreCursors;
import org.neo4j.storageengine.api.txstate.RelationshipModifications;
import org.neo4j.storageengine.api.txstate.TxStateVisitor;
import org.neo4j.storageengine.util.EagerDegrees;
import org.neo4j.test.RandomSupport;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.pagecache.EphemeralPageCacheExtension;
import org.neo4j.test.utils.TestDirectory;
import org.neo4j.values.storable.RandomValuesUtils;
import org.neo4j.values.storable.Value;

@EphemeralPageCacheExtension
abstract class AbstractBlockStorageEngineTest {
    protected static final int DENSE_THRESHOLD = MutableRelationships.MAX_SPARSE_RELS_PER_TYPE + 10;

    @Inject
    protected FileSystemAbstraction fs;

    @Inject
    protected PageCache pageCache;

    @Inject
    protected TestDirectory directory;

    @Inject
    protected RandomSupport random;

    protected LifeSupport life;
    protected BlockStorageEngine storageEngine;
    protected RecordingIndexUpdatesListener indexUpdateListener;
    protected IndexDescriptor relationshipTypeIndex;
    protected IndexDescriptor nodeLabelIndex;
    protected CursorAccessPatternTracer.TracingCursorAccessPatternTracer cursorAccessPatternTracer;
    protected BlockAnalysis analysis;

    protected IdGeneratorFactory idGeneratorFactory;
    protected int NUM_NODE_PROPERTIES_HUGE_THRESHOLD;
    protected int NUM_RELATIONSHIP_PROPERTIES_HUGE_THRESHOLD;
    protected KernelVersion kernelVersion;

    @BeforeEach
    void start() throws Exception {
        var layout = BlockDatabaseLayout.of(Neo4jLayout.of(directory.homePath()), DEFAULT_DATABASE_NAME);
        cursorAccessPatternTracer = new CursorAccessPatternTracer.TracingCursorAccessPatternTracer(false);
        idGeneratorFactory = BlockStorageEngineForTest.makeDefaultIdFactory(fs);
        var builder = new BlockStorageEngineForTest.Builder(fs, layout, pageCache)
                .with(cursorAccessPatternTracer)
                .with(idGeneratorFactory);
        storageEngine = customizeStorageEngineBuilder(builder).build();
        indexUpdateListener = new RecordingIndexUpdatesListener();
        storageEngine.addIndexUpdateListener(indexUpdateListener);
        life = new LifeSupport();
        life.add(storageEngine);
        life.start();
        kernelVersion = storageEngine.stores().getLogMetadataProvider().kernelVersion();
        random.withConfiguration(RandomValuesUtils.selectStorageEngineDependentConfigurationBuilder(
                                new BlockStorageEngineFactory(), kernelVersion)
                        .build())
                .reset();
        createTokenIndexes();
        analysis = new BlockAnalysis(storageEngine.stores());

        // Some worst-case 2B per property, that's the /2 there
        NUM_NODE_PROPERTIES_HUGE_THRESHOLD = calculateHugeThreshold(storageEngine.stores().dynamicNodeStore);
        NUM_RELATIONSHIP_PROPERTIES_HUGE_THRESHOLD =
                calculateHugeThreshold(storageEngine.stores().dynamicRelationshipStore);
    }

    @AfterEach
    void stop() {
        life.shutdown();
    }

    private static int calculateHugeThreshold(DynamicStore dynamicStore) {
        return dynamicStore.slotSizes()[dynamicStore.slotSizes().length - 1] * dynamicStore.recordUnitSize / 2;
    }

    protected BlockStorageEngineForTest.Builder customizeStorageEngineBuilder(
            BlockStorageEngineForTest.Builder builder) {
        return builder;
    }

    private void createTokenIndexes() throws Exception {
        createAndApplyTransaction((tx, ctx, cursors) -> {
            nodeLabelIndex = forSchema(ANY_TOKEN_NODE_SCHEMA_DESCRIPTOR)
                    .withName("nodeLabelIndex")
                    .withIndexType(IndexType.LOOKUP)
                    .materialise(ctx.reserveSchema());
            relationshipTypeIndex = forSchema(ANY_TOKEN_RELATIONSHIP_SCHEMA_DESCRIPTOR)
                    .withName("relationshipTypeIndex")
                    .withIndexType(IndexType.LOOKUP)
                    .materialise(ctx.reserveSchema());
            tx.visitAddedIndex(nodeLabelIndex);
            tx.visitAddedIndex(relationshipTypeIndex);
        });
    }

    protected StorageEngineTransaction createAndApplyTransaction(
            BlockStorageEngineForTest.TransactionContext transaction) throws Exception {
        return createAndApplyTransaction(kernelVersion, transaction);
    }

    protected StorageEngineTransaction createAndApplyTransaction(
            KernelVersion kernelVersion, BlockStorageEngineForTest.TransactionContext transaction) throws Exception {
        return BlockStorageEngineForTest.createAndApplyTransaction(storageEngine, transaction, () -> kernelVersion);
    }

    protected long createNode(TxStateVisitor target, CommandCreationContext context) {
        var id = context.reserveNode();
        target.visitCreatedNode(id);
        return id;
    }

    protected long createNode(
            TxStateVisitor target,
            CommandCreationContext context,
            IntSet labels,
            Collection<StorageProperty> properties)
            throws ConstraintValidationException {
        long id = createNode(target, context);
        target.visitNodeLabelChanges(id, labels, IntSets.immutable.empty());
        target.visitNodePropertyChanges(id, properties, IntSets.immutable.empty());
        return id;
    }

    protected RelationshipData createRelationship(
            TxStateVisitor target,
            CommandCreationContext commandCreationContext,
            long startNodeId,
            int type,
            long otherNodeId,
            Collection<StorageProperty> properties) {
        return createRelationship(
                target, relationship(type, startNodeId, otherNodeId, properties, commandCreationContext));
    }

    protected RelationshipData createRelationship(TxStateVisitor target, RelationshipData relationship) {
        relationshipModifications(target, singleCreate(relationship));
        return relationship;
    }

    protected RelationshipData deleteRelationship(TxStateVisitor target, RelationshipData relationship) {
        relationshipModifications(target, singleDelete(relationship));
        return relationship;
    }

    protected void updateRelationship(
            TxStateVisitor target,
            RelationshipData relationshipData,
            Collection<StorageProperty> addedProperties,
            IntIterable removedProperties) {
        updateRelationship(
                target,
                relationshipData.id(),
                relationshipData.type(),
                relationshipData.startNode(),
                relationshipData.endNode(),
                addedProperties,
                removedProperties);
    }

    protected void updateRelationship(
            TxStateVisitor target,
            long id,
            int type,
            long startNodeId,
            long endNodeId,
            Collection<StorageProperty> addedProperties,
            IntIterable removedProperties) {
        relationshipModifications(
                target, singleUpdate(id, type, startNodeId, endNodeId, addedProperties, removedProperties));
    }

    protected void relationshipModifications(TxStateVisitor target, RelationshipModifications modifications) {
        try {
            target.visitRelationshipModifications(modifications);
        } catch (ConstraintValidationException e) {
            throw new RuntimeException(e);
        }
    }

    protected RelationshipData relationship(
            int type,
            long sourceNode,
            long targetNode,
            Collection<StorageProperty> properties,
            CommandCreationContext commandCreationContext) {
        return new RelationshipData(
                commandCreationContext.reserveRelationship(
                        sourceNode, targetNode, type, !nodeExists(sourceNode), !nodeExists(targetNode)),
                type,
                sourceNode,
                targetNode,
                properties);
    }

    protected boolean nodeExists(long id) {
        try (var cursors = storageEngine.createStorageCursors(NULL_CONTEXT)) {
            return storageEngine.stores().x1Store.exists(cursors, id);
        }
    }

    protected IndexDescriptor createIndex(SchemaDescriptor schemaDescriptor) throws Exception {
        return createIndex(schemaDescriptor, "the-index", 8);
    }

    protected IndexDescriptor createIndex(SchemaDescriptor schemaDescriptor, String name, long id) throws Exception {
        IndexProviderDescriptor providerDescriptor = new IndexProviderDescriptor("block", "1");
        IndexDescriptor indexDescriptor =
                forSchema(schemaDescriptor, providerDescriptor).withName(name).materialise(id);
        createAndApplyTransaction((target, ctx, cursors) -> target.visitAddedIndex(indexDescriptor));
        return indexDescriptor;
    }

    protected static class RecordingIndexUpdatesListener extends IndexUpdateListener.Adapter {
        protected final Map<IndexDescriptor, ConcurrentLinkedQueue<IndexEntryUpdate>> valueUpdates =
                new ConcurrentHashMap<>();
        protected final ConcurrentHashMap<Long, MutableIntSet> nodeLabels = new ConcurrentHashMap<>();
        protected final ConcurrentHashMap<Long, MutableIntSet> nodeRelationshipTypes = new ConcurrentHashMap<>();
        private IndexUpdateListener externalDelegate;
        private final IndexUpdateListener delegate = new IndexUpdateListener.Adapter() {
            @Override
            public void applyUpdates(Iterator<IndexEntryUpdate> updates, CursorContext cursorContext, boolean parallel)
                    throws IOException, KernelException {
                if (externalDelegate != null) {
                    externalDelegate.applyUpdates(updates, cursorContext, parallel);
                }
                // Exhaust the updates in case the delegate didn't
                while (updates.hasNext()) {
                    updates.next();
                }
            }

            @Override
            public void createIndexes(Subject subject, CursorContext cursorContext, IndexDescriptor... indexes) {
                if (externalDelegate != null) {
                    externalDelegate.createIndexes(subject, cursorContext, indexes);
                }
            }

            @Override
            public void activateIndex(IndexDescriptor index) throws KernelException {
                if (externalDelegate != null) {
                    externalDelegate.activateIndex(index);
                }
            }

            @Override
            public void dropIndex(IndexDescriptor index) {
                if (externalDelegate != null) {
                    externalDelegate.dropIndex(index);
                }
            }
        };

        // To allow some tests to be able to add more behaviour to this listener
        void setDelegate(IndexUpdateListener delegate) {
            this.externalDelegate = delegate;
        }

        @Override
        public void applyUpdates(Iterator<IndexEntryUpdate> updates, CursorContext cursorContext, boolean parallelApply)
                throws IOException, KernelException {
            var recordingUpdatesIterator = new Iterator<IndexEntryUpdate>() {
                @Override
                public boolean hasNext() {
                    return updates.hasNext();
                }

                @Override
                public IndexEntryUpdate next() {
                    var update = updates.next();
                    valueUpdates.putIfAbsent(update.indexKey(), new ConcurrentLinkedQueue<>());

                    if (update instanceof TokenIndexEntryUpdate tokenUpdate) {
                        if (tokenUpdate.indexKey().schema().entityType() == NODE) {
                            storeTokenUpdates(tokenUpdate, nodeLabels);
                        } else if (tokenUpdate.indexKey().schema().entityType() == RELATIONSHIP) {
                            storeTokenUpdates(tokenUpdate, nodeRelationshipTypes);
                        }
                    }
                    valueUpdates.get(update.indexKey()).add(update);
                    return update;
                }
            };
            delegate.applyUpdates(recordingUpdatesIterator, cursorContext, parallelApply);
        }

        private void storeTokenUpdates(
                TokenIndexEntryUpdate tokenUpdate, ConcurrentHashMap<Long, MutableIntSet> store) {
            var tokens = store.computeIfAbsent(tokenUpdate.getEntityId(), id -> IntSets.mutable.empty());
            Arrays.stream(tokenUpdate.removed()).forEach(tokens::remove);
            Arrays.stream(tokenUpdate.added()).forEach(tokens::add);
        }

        @Override
        public void createIndexes(Subject subject, CursorContext cursorContext, IndexDescriptor... indexes) {
            delegate.createIndexes(subject, cursorContext, indexes);
        }

        @Override
        public void activateIndex(IndexDescriptor index) throws KernelException {
            delegate.activateIndex(index);
        }

        @Override
        public void dropIndex(IndexDescriptor index) {
            delegate.dropIndex(index);
        }

        void assertNodeHasLabels(long nodeId, IntSet expectedLabels) {
            checkTokenUpdates(nodeId, expectedLabels, nodeLabels);
        }

        private void checkTokenUpdates(
                long nodeId, IntSet expectedLabels, ConcurrentHashMap<Long, MutableIntSet> tokens) {
            int[] storedLabels =
                    tokens.getOrDefault(nodeId, IntSets.mutable.empty()).toSortedArray();
            if (expectedLabels.isEmpty()) {
                if (storedLabels != null) {
                    assertThat(storedLabels).isEmpty();
                }
                // else it's fine we didn't get any such update, which is what we expected
            } else {
                assertThat(storedLabels).isNotNull();
                assertThat(IntSets.immutable.of(storedLabels)).isEqualTo(expectedLabels);
            }
        }

        void clear() {
            valueUpdates.clear();
        }
    }

    protected void assertContentsOfNode(
            long nodeId, IntSet labelIds, Set<StorageProperty> nodeProperties, Set<RelationshipData> relationships) {
        try (StorageReader storageReader = storageEngine.newReader();
                StoreCursors storageCursors = storageEngine.createStorageCursors(NULL_CONTEXT);
                StorageNodeCursor nodeCursor =
                        storageReader.allocateNodeCursor(NULL_CONTEXT, storageCursors, INSTANCE);
                StoragePropertyCursor propertyCursor =
                        storageReader.allocatePropertyCursor(NULL_CONTEXT, storageCursors, INSTANCE);
                StorageRelationshipTraversalCursor relationshipCursor =
                        storageReader.allocateRelationshipTraversalCursor(NULL_CONTEXT, storageCursors, INSTANCE)) {
            assertContentsOfNode(
                    nodeId, labelIds, nodeProperties, relationships, nodeCursor, propertyCursor, relationshipCursor);
        }
    }

    protected void assertContentsOfNode(
            long nodeId,
            IntSet labelIds,
            Set<StorageProperty> nodeProperties,
            Set<RelationshipData> relationships,
            StorageNodeCursor nodeCursor,
            StoragePropertyCursor propertyCursor,
            StorageRelationshipTraversalCursor relationshipCursor) {
        // labels
        nodeCursor.single(nodeId);
        assertThat(nodeCursor.next()).isTrue();
        assertThat(nodeCursor.labels()).isEqualTo(labelIds.toSortedArray());
        assertThat(nodeCursor.hasLabel()).isEqualTo(!labelIds.isEmpty());
        indexUpdateListener.assertNodeHasLabels(nodeId, labelIds);

        // properties
        nodeCursor.properties(propertyCursor, ALL_PROPERTIES);
        assertProperties(nodeProperties, propertyCursor);

        // labels+properties accessor
        assertThat(nodeCursor.labelsAndProperties(propertyCursor, ALL_PROPERTIES))
                .isEqualTo(labelIds.toSortedArray());
        assertProperties(nodeProperties, propertyCursor);

        // relationships
        nodeCursor.relationships(relationshipCursor, ALL_RELATIONSHIPS);
        Set<RelationshipData> readRelationships = readRelationships(propertyCursor, relationshipCursor);
        assertThat(readRelationships).isEqualTo(relationships);

        // degrees
        EagerDegrees degrees = new EagerDegrees();
        nodeCursor.degrees(ALL_RELATIONSHIPS, degrees);
        Degrees expectedDegrees = buildExpectedDegrees(nodeId, relationships);
        assertThat(IntSets.immutable.of(degrees.types())).isEqualTo(IntSets.immutable.of(expectedDegrees.types()));
        for (int type : degrees.types()) {
            assertThat(degrees.outgoingDegree(type)).isEqualTo(expectedDegrees.outgoingDegree(type));
            assertThat(degrees.incomingDegree(type)).isEqualTo(expectedDegrees.incomingDegree(type));
            assertThat(degrees.totalDegree(type)).isEqualTo(expectedDegrees.totalDegree(type));
        }

        // relationship types
        IntSet relationshipTypes = IntSets.immutable.of(nodeCursor.relationshipTypes());
        IntSet expectedRelationshipTypes = buildExpectedRelationshipTypes(relationships);
        assertThat(relationshipTypes).isEqualTo(expectedRelationshipTypes);
    }

    private static IntSet buildExpectedRelationshipTypes(Set<RelationshipData> relationships) {
        MutableIntSet set = IntSets.mutable.empty();
        relationships.forEach(rel -> set.add(rel.type()));
        return set;
    }

    protected Set<RelationshipData> readRelationships(
            StoragePropertyCursor propertyCursor, StorageRelationshipTraversalCursor relationshipCursor) {
        Set<RelationshipData> readRelationships = new HashSet<>();
        while (relationshipCursor.next()) {
            relationshipCursor.properties(propertyCursor, ALL_PROPERTIES);
            RelationshipData relationship = new RelationshipData(
                    relationshipCursor.entityReference(),
                    relationshipCursor.type(),
                    relationshipCursor.sourceNodeReference(),
                    relationshipCursor.targetNodeReference(),
                    readProperties(propertyCursor));
            readRelationships.add(relationship);
        }
        return readRelationships;
    }

    protected Set<RelationshipData> readRelationships(long nodeId, RelationshipSelection selection) {
        try (var reader = storageEngine.newReader();
                var cursors = storageEngine.createStorageCursors(NULL_CONTEXT);
                var propertyCursor = reader.allocatePropertyCursor(NULL_CONTEXT, cursors, INSTANCE);
                var nodeCursor = reader.allocateNodeCursor(NULL_CONTEXT, cursors, INSTANCE);
                var cursor = reader.allocateRelationshipTraversalCursor(NULL_CONTEXT, cursors, INSTANCE)) {
            nodeCursor.single(nodeId);
            assertThat(nodeCursor.next()).isTrue();
            nodeCursor.relationships(cursor, selection);
            return readRelationships(propertyCursor, cursor);
        }
    }

    private static Degrees buildExpectedDegrees(long nodeId, Set<RelationshipData> relationships) {
        EagerDegrees degrees = new EagerDegrees();
        relationships.forEach(relationship -> degrees.add(relationship.type(), relationship.direction(nodeId), 1));
        return degrees;
    }

    protected void assertProperties(Set<StorageProperty> expectedProperties, StoragePropertyCursor propertyCursor) {
        Set<StorageProperty> readNodeProperties = readProperties(propertyCursor);
        assertThat(readNodeProperties).isEqualTo(expectedProperties);
    }

    protected Set<StorageProperty> readProperties(StoragePropertyCursor propertyCursor) {
        Set<StorageProperty> readProperties = new HashSet<>();
        while (propertyCursor.next()) {
            assertThat(readProperties.add(
                            new PropertyKeyValue(propertyCursor.propertyKey(), propertyCursor.propertyValue())))
                    .isTrue();
        }
        return readProperties;
    }

    protected Set<StorageProperty> properties(Object... data) {
        return MapUtil.<Integer, Value>genericMap(data).entrySet().stream()
                .map(e -> new PropertyKeyValue(e.getKey(), e.getValue()))
                .collect(Collectors.toSet());
    }
}
