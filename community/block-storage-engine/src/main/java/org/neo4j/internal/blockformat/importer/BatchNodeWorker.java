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
package org.neo4j.internal.blockformat.importer;

import static java.lang.String.format;
import static java.util.Collections.emptyList;
import static org.neo4j.internal.batchimport.SchemaMonitor.EMPTY_UNIQUENESS_UPDATES_LISTENER;
import static org.neo4j.internal.blockformat.BlockNodeCursor.BlockCursorType.IMPORT;
import static org.neo4j.internal.blockformat.CursorAccessPatternTracer.NO_TRACING;
import static org.neo4j.io.IOUtils.closeAll;
import static org.neo4j.token.api.TokenConstants.ANY_LABEL;

import java.io.Closeable;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.function.Consumer;
import org.apache.commons.lang3.tuple.Pair;
import org.eclipse.collections.api.factory.primitive.IntLists;
import org.eclipse.collections.api.factory.primitive.IntObjectMaps;
import org.eclipse.collections.api.factory.primitive.IntSets;
import org.eclipse.collections.api.factory.primitive.LongLists;
import org.eclipse.collections.api.list.primitive.MutableIntList;
import org.eclipse.collections.api.list.primitive.MutableLongList;
import org.eclipse.collections.api.map.primitive.IntObjectMap;
import org.eclipse.collections.api.map.primitive.MutableIntObjectMap;
import org.eclipse.collections.api.set.primitive.IntSet;
import org.eclipse.collections.api.set.primitive.MutableIntSet;
import org.neo4j.batchimport.api.Configuration;
import org.neo4j.batchimport.api.DetailedProgressReportBase;
import org.neo4j.batchimport.api.IndexImporter;
import org.neo4j.batchimport.api.InputIterator;
import org.neo4j.batchimport.api.input.ApplicationMode;
import org.neo4j.batchimport.api.input.Collector;
import org.neo4j.batchimport.api.input.Group;
import org.neo4j.common.EntityType;
import org.neo4j.graphdb.Direction;
import org.neo4j.internal.batchimport.BatchingIdGetter;
import org.neo4j.internal.batchimport.SchemaMonitor;
import org.neo4j.internal.batchimport.SchemaMonitors;
import org.neo4j.internal.batchimport.cache.idmapping.IdMapper;
import org.neo4j.internal.batchimport.input.BatchedInputEntityVisitor;
import org.neo4j.internal.batchimport.input.InputEntity;
import org.neo4j.internal.blockformat.BlockCachedStoreCursors;
import org.neo4j.internal.blockformat.BlockCommand;
import org.neo4j.internal.blockformat.BlockCommandSerialization;
import org.neo4j.internal.blockformat.BlockConstants;
import org.neo4j.internal.blockformat.BlockFormatVersion;
import org.neo4j.internal.blockformat.BlockLayoutVersion_V1;
import org.neo4j.internal.blockformat.BlockNodeCursor;
import org.neo4j.internal.blockformat.BlockPropertyCursor;
import org.neo4j.internal.blockformat.BlockRelationshipTraversalCursor;
import org.neo4j.internal.blockformat.BlockStoreIdType;
import org.neo4j.internal.blockformat.BlockTransactionApplier;
import org.neo4j.internal.blockformat.CommitSerializationBuffers;
import org.neo4j.internal.blockformat.GraphUpdates;
import org.neo4j.internal.blockformat.MutableNode;
import org.neo4j.internal.blockformat.MutableRelationships;
import org.neo4j.internal.blockformat.NodeCommand;
import org.neo4j.internal.blockformat.RelationshipsCommand;
import org.neo4j.internal.blockformat.Stores;
import org.neo4j.internal.blockformat.Tombstones;
import org.neo4j.internal.blockformat.id.BlockTransactionIdSequenceProvider;
import org.neo4j.internal.blockformat.importer.BlockBatchImporterLogic.BatchingCounts;
import org.neo4j.internal.blockformat.importer.BlockBatchImporterLogic.BatchingTokens;
import org.neo4j.internal.helpers.progress.ProgressListener;
import org.neo4j.internal.id.IdGenerator;
import org.neo4j.internal.id.IdSequenceProvider;
import org.neo4j.internal.kernel.api.exceptions.ConstraintViolationTransactionFailureException;
import org.neo4j.internal.kernel.api.exceptions.DeletedNodeStillHasRelationshipsException;
import org.neo4j.internal.schema.constraints.TypeConstraintDescriptor;
import org.neo4j.io.IOUtils;
import org.neo4j.io.pagecache.PageCacheOpenOptions;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.io.pagecache.context.CursorContextFactory;
import org.neo4j.memory.EmptyMemoryTracker;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.storageengine.api.CountsDelta;
import org.neo4j.storageengine.api.PropertyKeyValue;
import org.neo4j.storageengine.api.PropertySelection;
import org.neo4j.storageengine.api.RelationshipSelection;
import org.neo4j.storageengine.api.StorageProperty;
import org.neo4j.storageengine.api.cursor.StoreCursors;
import org.neo4j.storageengine.util.EagerDegrees;
import org.neo4j.storageengine.util.IdGeneratorUpdatesWorkSync;
import org.neo4j.storageengine.util.IdUpdateListener;
import org.neo4j.values.storable.Value;

public class BatchNodeWorker implements Callable<Void> {
    private final IdMapper idMapper;
    private final BatchNodeInputs nodeIdInputs;
    private final BatchingTokens propertyTokensRepository;
    private final BatchingTokens labelTokensRepository;
    private final Stores stores;
    private final CursorContextFactory contextFactory;
    private final InputIterator nodesInput;
    private final Collector badCollector;
    private final ProgressListener importProgress;
    private final SchemaMonitors schemaMonitors;
    private final DetailedProgressReportBase detailedProgressReport;
    private final NodeDataApplierFactory dataApplierFactory;
    private final Configuration importConfiguration;
    private final int workerId;
    private final NodeContext context;

    BatchNodeWorker(
            int workerId,
            NodeContext context,
            IdMapper idMapper,
            BatchNodeInputs nodeIdInputs,
            BatchingTokens propertyTokensRepository,
            BatchingTokens labelTokensRepository,
            Stores stores,
            CursorContextFactory contextFactory,
            InputIterator nodesInput,
            Collector badCollector,
            ProgressListener importProgress,
            SchemaMonitors schemaMonitors,
            DetailedProgressReportBase detailedProgressReport,
            NodeDataApplierFactory dataApplierFactory,
            Configuration importConfiguration) {
        this.workerId = workerId;
        this.context = context;
        this.idMapper = idMapper;
        this.nodeIdInputs = nodeIdInputs;
        this.propertyTokensRepository = propertyTokensRepository;
        this.labelTokensRepository = labelTokensRepository;
        this.stores = stores;
        this.contextFactory = contextFactory;
        this.nodesInput = nodesInput;
        this.badCollector = badCollector;
        this.importProgress = importProgress;
        this.schemaMonitors = schemaMonitors;
        this.detailedProgressReport = detailedProgressReport;
        this.dataApplierFactory = dataApplierFactory;
        this.importConfiguration = importConfiguration;
    }

    @Override
    public Void call() throws IOException {
        try (var chunk = nodesInput.newChunk();
                var schemaMonitor = schemaMonitors.newMonitor(workerId);
                var nodeVisitor = new NodeEntityVisitor(
                        workerId,
                        idMapper,
                        nodeIdInputs,
                        propertyTokensRepository,
                        labelTokensRepository,
                        stores,
                        contextFactory,
                        schemaMonitor,
                        badCollector,
                        detailedProgressReport,
                        dataApplierFactory.newApplier(workerId, schemaMonitor),
                        importConfiguration);
                var progress = importProgress.threadLocalReporter()) {
            while (!context.hasErrors() && nodesInput.next(chunk)) {
                // The entity instance applies
                int numberOfNodes = 0;
                while (chunk.next(nodeVisitor)) {
                    numberOfNodes++;
                }
                // Collect chunk statistics
                progress.add(numberOfNodes);
            }
            nodeVisitor.flush();
            context.donePutting(nodeVisitor.hasExternallyChosenActualIds);
        } catch (Throwable t) {
            context.error.error(t);
            throw t;
        }
        return null;
    }

    private static IdUpdateListener ignoreX1NodeCreate(IdUpdateListener actual) {
        return new IdUpdateListener() {
            @Override
            public void markIdAsUsed(IdGenerator idGenerator, long id, int size, CursorContext cursorContext) {
                if (idGenerator.idType() != BlockStoreIdType.X1) {
                    actual.markIdAsUsed(idGenerator, id, size, cursorContext);
                }
            }

            @Override
            public void markIdAsUnused(IdGenerator idGenerator, long id, int size, CursorContext cursorContext) {
                actual.markIdAsUnused(idGenerator, id, size, cursorContext);
            }

            @Override
            public void close() throws Exception {
                actual.close();
            }
        };
    }

    public static class NodeContext {
        private final ImportError error;
        private volatile boolean hasExternallyChosenActualIds;

        NodeContext(ImportError error) {
            this.error = error;
        }

        boolean hasErrors() {
            return error.hasError();
        }

        public void donePutting(boolean hasExternallyChosenActualIds) {
            if (hasExternallyChosenActualIds) {
                this.hasExternallyChosenActualIds = true;
            }
        }

        boolean hasExternallyChosenActualIds() {
            return hasExternallyChosenActualIds;
        }
    }

    public interface NodeDataApplierFactory {
        NodeDataApplier newApplier(int workerId, SchemaMonitor schemaMonitor);
    }

    public interface NodeDataApplier extends SchemaMonitor.ExistingPropertyKeysLookup, Closeable {
        void apply(
                long nodeId,
                IntSet labels,
                IntSet removedLabels,
                List<StorageProperty> properties,
                IntSet removedProperties,
                ApplicationMode applicationMode)
                throws IOException;

        void delete(long nodeId) throws IOException;
    }

    static class DataApplier implements NodeDataApplier {
        private final BlockCommandSerialization serialization;
        private final BlockFormatVersion version;
        private final Stores stores;
        private final CommitSerializationBuffers commitSerializationBuffers;
        private final CursorContext cursorContext;
        private final MemoryTracker memoryTracker;
        private final BlockTransactionApplier applier;
        private final EmptyX1RecordCreator emptyRecords;
        private final CountsDelta counts = new CountsDelta();
        private final BatchingCounts countsUpdater;
        private final IdUpdates idUpdates;
        private final IndexImporterUpdateListener indexUpdateListener;
        private final IndexImporter.Writer labelLookupIndexWriter;
        private final IndexImporter.Writer relationshipTypeLookupIndexWriter;
        private final BlockCachedStoreCursors storeCursors;
        private final RelationshipsToImportLater.Writer relationshipsToDeleteLater;
        private final ProgressListener progress;
        private final BlockNodeCursor nodeCursor;
        private final BlockPropertyCursor propertyCursor;
        private final BlockRelationshipTraversalCursor relationshipsCursor;
        private final IdSequenceProvider idSequenceProvider;
        private final GraphUpdates.SerializationContext serializationContext;

        private int counter;
        private long highestNodeId = BlockConstants.NULL;

        DataApplier(
                BlockCommandSerialization serialization,
                BlockFormatVersion version,
                Stores stores,
                IndexImporter labelLookupIndexImporter,
                IndexImporter relationshipTypeLookupIndexImporter,
                CommandApplierFactory commandApplierFactory,
                RelationshipsToImportLater relationshipsToDeleteLater,
                BatchingCounts countsUpdater,
                IdGeneratorUpdatesWorkSync idGeneratorUpdatesWorkSync,
                boolean ignoreX1NodeCreate,
                SchemaMonitor schemaMonitor,
                CursorContextFactory contextFactory,
                MemoryTracker memoryTracker,
                ProgressListener progress) {
            this.serialization = serialization;
            this.version = version;
            this.stores = stores;
            boolean multiversion = stores.openOptions.contains(PageCacheOpenOptions.MULTI_VERSIONED);
            this.commitSerializationBuffers = new CommitSerializationBuffers(stores);
            this.countsUpdater = countsUpdater;
            this.cursorContext = contextFactory.create("NodeDataApplier");
            this.memoryTracker = memoryTracker;
            this.storeCursors = new BlockCachedStoreCursors(stores, cursorContext, !multiversion);
            this.relationshipsToDeleteLater =
                    relationshipsToDeleteLater != null ? relationshipsToDeleteLater.newWriter() : null;
            this.progress = progress;
            this.emptyRecords = new EmptyX1RecordCreator(
                    serialization, version, stores, commitSerializationBuffers, memoryTracker, cursorContext);
            this.labelLookupIndexWriter = labelLookupIndexImporter.writer(true);
            this.relationshipTypeLookupIndexWriter = relationshipTypeLookupIndexImporter.writer(true);
            this.indexUpdateListener = new IndexImporterUpdateListener(
                    labelLookupIndexWriter, relationshipTypeLookupIndexWriter, schemaMonitor);
            this.idUpdates = new IdUpdates(idGeneratorUpdatesWorkSync);
            this.applier = commandApplierFactory.newApplier(
                    ignoreX1NodeCreate ? ctx -> ignoreX1NodeCreate(idUpdates) : ctx -> idUpdates,
                    ctx -> indexUpdateListener,
                    cursorContext,
                    storeCursors,
                    memoryTracker);
            this.applier.forDirectApplication(false, true);
            this.nodeCursor = new BlockNodeCursor(
                    stores, NO_TRACING, cursorContext, storeCursors, EmptyMemoryTracker.INSTANCE, IMPORT);
            this.propertyCursor = new BlockPropertyCursor(
                    stores,
                    NO_TRACING,
                    cursorContext,
                    storeCursors,
                    memoryTracker,
                    BlockLayoutVersion_V1.INSTANCE.cursorSelector());
            this.relationshipsCursor = new BlockRelationshipTraversalCursor(
                    stores, NO_TRACING, cursorContext, storeCursors, EmptyMemoryTracker.INSTANCE);
            this.idSequenceProvider = new BlockTransactionIdSequenceProvider(stores.idGeneratorSupplier);
            this.serializationContext = GraphUpdates.serializationContext(
                    serialization,
                    version,
                    stores,
                    Tombstones.NONE,
                    commitSerializationBuffers,
                    storeCursors,
                    cursorContext,
                    memoryTracker,
                    idSequenceProvider,
                    multiversion);
        }

        @Override
        public void apply(
                long nodeId,
                IntSet labels,
                IntSet removedLabels,
                List<StorageProperty> properties,
                IntSet removedProperties,
                ApplicationMode applicationMode)
                throws IOException {
            highestNodeId = Math.max(highestNodeId, nodeId);
            // Make a command of the node
            var mutableNode =
                    buildNodeMutation(nodeId, applicationMode, labels, removedLabels, properties, removedProperties);
            var command = mutableNode.serialize(nodeId, serializationContext);

            var removedAndAddedLabels = command.removedAndAddedLabels();
            var relationshipDegrees = extractRelationshipDegreesIfNeeded(command, removedAndAddedLabels);

            applier.handle(command);
            // Write empty set of relationships to make sure that nodes without any relationships are valid
            // and also "simplifies" creation of relationships by allowing them to be updates.
            if (command.mode == BlockCommand.Mode.CREATE) {
                applier.handle(emptyRecords.createEmptyRelationships(nodeId));
            } else if (command.mode == BlockCommand.Mode.DELETE) {
                deleteRelationships(nodeId);
            }

            registerCounts(command, removedAndAddedLabels, relationshipDegrees);

            if (counter++ == 1_000) {
                flush();
                counter = 0;
            }
            progress.add(1);
        }

        private RelationshipsCommand deleteEmptyRelationshipsCommand(long nodeId) {
            try {
                return MutableRelationships.delete().delete(nodeId, serializationContext);
            } catch (DeletedNodeStillHasRelationshipsException e) {
                throw new IllegalStateException(e);
            }
        }

        @Override
        public void delete(long nodeId) throws IOException {
            var deletedNode = MutableNode.delete();
            var command = deletedNode.serialize(nodeId, serializationContext);
            applier.handle(command);
            applier.handle(deleteEmptyRelationshipsCommand(nodeId));

            // Adjust label counts and remove from label index. If the node had no labels there will be no index data.
            var removedLabels = command.removedAndAddedLabels().getLeft();
            for (int label : removedLabels) {
                counts.incrementNodeCount(label, -1);
            }
            counts.incrementNodeCount(ANY_LABEL, -1);
        }

        @Override
        public IntSet lookupPropertyKeys(long entityId, IntSet keysToLookup) {
            nodeCursor.single(entityId);
            if (!nodeCursor.next()) {
                throw new IllegalStateException("Node " + entityId + " does not exist");
            }
            nodeCursor.properties(propertyCursor, PropertySelection.onlyKeysSelection(keysToLookup.toSortedArray()));
            var foundKeys = IntSets.mutable.empty();
            while (propertyCursor.next()) {
                foundKeys.add(propertyCursor.propertyKey());
            }
            return foundKeys;
        }

        private void flush() throws IOException {
            countsUpdater.maybeFlush(counts);
            idUpdates.maybeFlush();
        }

        private void deleteRelationships(long nodeId) throws IOException {
            var relationshipDeletion = MutableRelationships.delete(true);
            relationshipsCursor.init(nodeId, nodeId, RelationshipSelection.ALL_RELATIONSHIPS);
            while (relationshipsCursor.next()) {
                boolean outgoing = relationshipsCursor.currentDirection().matches(Direction.OUTGOING);
                boolean loop = nodeId == relationshipsCursor.currentOtherNodeId();
                int type = relationshipsCursor.currentType();
                long relationshipId = relationshipsCursor.currentRelationshipId();
                relationshipDeletion.track(MutableRelationships.Relationship.delete(
                        relationshipId, nodeId, relationshipsCursor.currentOtherNodeId(), type, outgoing));
                // Here only change the relationship count. Counts for the removed labels as part of this node deletion
                // will be accounted for separately.
                BatchRelationshipsWorker.gatherCounts(counts, IntLists.immutable.empty(), outgoing, loop, type, -1);
                if (relationshipsToDeleteLater != null) {
                    relationshipsToDeleteLater.writeInitial(
                            ApplicationMode.DELETE,
                            relationshipsCursor.sourceNodeReference(),
                            relationshipsCursor.targetNodeReference(),
                            type,
                            relationshipId,
                            emptyList());
                }
            }

            try {
                var relationshipsCommand = relationshipDeletion.serialize(nodeId, serializationContext);
                applier.handle(relationshipsCommand);
            } catch (ConstraintViolationTransactionFailureException e) {
                throw new IOException(e);
            }
        }

        private void registerCounts(
                NodeCommand command, Pair<int[], int[]> removedAndAddedLabels, EagerDegrees relationshipDegrees) {
            if (command.mode == BlockCommand.Mode.CREATE) {
                counts.incrementNodeCount(ANY_LABEL, 1);
            } else if (command.mode == BlockCommand.Mode.DELETE) {
                counts.incrementNodeCount(ANY_LABEL, -1);
            }
            counts.incrementNodeCount(removedAndAddedLabels.getLeft(), -1);
            counts.incrementNodeCount(removedAndAddedLabels.getRight(), 1);
            if (relationshipDegrees != null) {
                for (int type : relationshipDegrees.types()) {
                    long out = relationshipDegrees.outgoingDegree(type);
                    long in = relationshipDegrees.incomingDegree(type);
                    for (int removedLabel : removedAndAddedLabels.getLeft()) {
                        counts.incrementRelationshipCountsForLabelChange(type, removedLabel, -out, -in);
                    }
                    for (int addedLabel : removedAndAddedLabels.getRight()) {
                        counts.incrementRelationshipCountsForLabelChange(type, addedLabel, out, in);
                    }
                }
            }
        }

        private EagerDegrees extractRelationshipDegreesIfNeeded(
                NodeCommand command, Pair<int[], int[]> removedAndAddedLabels) {
            EagerDegrees relationshipDegrees = null;
            if (command.mode != BlockCommand.Mode.CREATE
                    && (removedAndAddedLabels.getLeft().length > 0 || removedAndAddedLabels.getRight().length > 0)) {
                // This node will be either updated or deleted. We must update all label changes for the relationship
                // counts so therefor get the relationship degrees
                relationshipDegrees = new EagerDegrees();
                nodeCursor.single(command.nodeId());
                nodeCursor.next();
                nodeCursor.degrees(RelationshipSelection.ALL_RELATIONSHIPS, relationshipDegrees);
            }
            return relationshipDegrees;
        }

        private MutableNode buildNodeMutation(
                long nodeId,
                ApplicationMode applicationMode,
                IntSet labels,
                IntSet removedLabels,
                List<StorageProperty> properties,
                IntSet removedProperties)
                throws IOException {
            MutableNode mutableNode;
            if (applicationMode == ApplicationMode.CREATE) {
                mutableNode = MutableNode.create();
                mutableNode.updateLabels(labels, null);
                mutableNode.updateProperties(nodeId, properties, IntLists.immutable.empty());
            } else if (applicationMode == ApplicationMode.UPDATE) {
                mutableNode = MutableNode.update(true);
                mutableNode.updateLabels(labels, removedLabels);
                mutableNode.updateProperties(nodeId, properties, removedProperties);
            } else {
                mutableNode = MutableNode.delete();
            }

            return mutableNode;
        }

        @Override
        public void close() throws IOException {
            IOUtils.closeAll(
                    () -> stores.x1Store.idGenerator().setHighestPossibleIdInUse(highestNodeId),
                    applier,
                    idUpdates,
                    indexUpdateListener,
                    labelLookupIndexWriter,
                    relationshipTypeLookupIndexWriter,
                    relationshipsToDeleteLater,
                    nodeCursor,
                    propertyCursor,
                    relationshipsCursor,
                    serializationContext,
                    storeCursors,
                    () -> countsUpdater.flush(counts),
                    cursorContext);
        }
    }

    static IntSet propertyKeysToBeDefaulted(
            Stores stores,
            IntSet labels,
            List<StorageProperty> properties,
            Consumer<TypeConstraintDescriptor> conflictingDefaultValuesHandler) {
        IntSet relevantLabels = stores.schemaCache
                .typeConstraintsWithDefaultValueEntityTokens(EntityType.NODE)
                .select(labels::contains);
        if (relevantLabels.isEmpty()) {
            return IntSets.immutable.empty();
        }

        IntSet propertyKeys;
        if (properties.isEmpty()) {
            propertyKeys = IntSets.immutable.empty();
        } else {
            var keys = IntSets.mutable.empty();
            for (StorageProperty property : properties) {
                keys.add(property.propertyKeyId());
            }
            propertyKeys = keys;
        }

        MutableIntSet defaultedPropertyKeys = null;
        for (int labelId : relevantLabels.toArray()) {
            for (TypeConstraintDescriptor typeConstraint :
                    stores.schemaCache.typeConstraintsWithDefaultValue(labelId, EntityType.NODE)) {
                int propertyKeyId = typeConstraint.schema().getPropertyId();
                if (propertyKeys.contains(propertyKeyId)) {
                    continue;
                }
                if (defaultedPropertyKeys == null) {
                    defaultedPropertyKeys = IntSets.mutable.empty();
                }
                if (!defaultedPropertyKeys.add(propertyKeyId)) {
                    conflictingDefaultValuesHandler.accept(typeConstraint);
                }
            }
        }
        return defaultedPropertyKeys != null ? defaultedPropertyKeys : IntSets.immutable.empty();
    }

    static boolean generateDefaultPropertyValues(
            Stores stores,
            IntSet labels,
            List<StorageProperty> properties,
            Consumer<TypeConstraintDescriptor> conflictingDefaultValuesHandler) {
        IntSet relevantLabels = stores.schemaCache
                .typeConstraintsWithDefaultValueEntityTokens(EntityType.NODE)
                .select(labels::contains);
        if (!relevantLabels.isEmpty()) {
            MutableIntSet propertyKeySet = IntSets.mutable.empty();
            for (StorageProperty property : properties) {
                propertyKeySet.add(property.propertyKeyId());
            }
            MutableIntObjectMap<TypeConstraintDescriptor> generatedProperties = IntObjectMaps.mutable.empty();
            for (int labelId : relevantLabels.toArray()) {
                for (TypeConstraintDescriptor typeConstraint :
                        stores.schemaCache.typeConstraintsWithDefaultValue(labelId, EntityType.NODE)) {
                    int propertyKeyId = typeConstraint.schema().getPropertyId();
                    if (!propertyKeySet.contains(propertyKeyId)) {
                        var conflict = generatedProperties.put(propertyKeyId, typeConstraint);
                        if (conflict != null) {
                            conflictingDefaultValuesHandler.accept(typeConstraint);
                            return false;
                        }
                        properties.add(new PropertyKeyValue(
                                propertyKeyId,
                                typeConstraint.defaultValue().get().value()));
                    }
                }
            }
        }
        return true;
    }

    static class NodeEntityVisitor extends BatchedInputEntityVisitor {
        private final BatchingTokens.Client propertyTokens;
        private final BatchingTokens.Client labelTokens;
        private final SchemaMonitor schemaMonitor;
        private final Collector badCollector;
        private final IdMapper idMapper;
        private final IdMapper.Getter idMapperGetter;
        private final IdMapper.Setter idMapperSetter;
        private final BatchingIdGetter nodeIdSequence;
        private final BatchNodeInputs.Writer tempIdWriter;
        private final CursorContext cursorContext;
        private final Stores stores;
        private final DetailedProgressReportBase detailedProgressReport;
        private final NodeDataApplier dataApplier;
        private final StoreCursors storeCursors;
        private final BlockNodeCursor nodeCursor;
        private final BlockPropertyCursor propertyCursor;

        private boolean hasExternallyChosenActualIds;
        private final MutableLongList abandonedNodeIds = LongLists.mutable.empty();

        NodeEntityVisitor(
                int workerId,
                IdMapper idMapper,
                BatchNodeInputs nodeIdInputs,
                BatchingTokens propertyTokens,
                BatchingTokens labelTokens,
                Stores stores,
                CursorContextFactory contextFactory,
                SchemaMonitor schemaMonitor,
                Collector badCollector,
                DetailedProgressReportBase detailedProgressReport,
                NodeDataApplier dataApplier,
                Configuration importConfiguration)
                throws IOException {
            super(importConfiguration.entityBatchSize());
            this.stores = stores;
            this.detailedProgressReport = detailedProgressReport;
            this.dataApplier = dataApplier;
            this.idMapper = idMapper;
            this.idMapperGetter = idMapper.newGetter(workerId);
            this.idMapperSetter = idMapper.newSetter(workerId);
            this.nodeIdSequence =
                    new BatchingIdGetter(stores.x1Store.idGenerator(), stores.x1Store.recordUnitsPerPage());
            this.tempIdWriter = nodeIdInputs.newWriter();
            this.propertyTokens = propertyTokens.newClient();
            this.labelTokens = labelTokens.newClient();
            this.cursorContext = contextFactory.create("NodeEntity");
            this.schemaMonitor = schemaMonitor;
            this.badCollector = badCollector;
            boolean multiversion = stores.openOptions.contains(PageCacheOpenOptions.MULTI_VERSIONED);
            this.storeCursors = new BlockCachedStoreCursors(stores, cursorContext, !multiversion);
            this.nodeCursor = new BlockNodeCursor(
                    stores, NO_TRACING, cursorContext, storeCursors, EmptyMemoryTracker.INSTANCE, IMPORT);
            this.propertyCursor = new BlockPropertyCursor(
                    stores, NO_TRACING, cursorContext, storeCursors, EmptyMemoryTracker.INSTANCE, null);
        }

        private void writeNodeIdLookup(Object inputId, long nodeId) {
            try {
                if (inputId instanceof String stringInputId) {
                    tempIdWriter.write(stringInputId, nodeId);
                } else {
                    tempIdWriter.write(((Number) inputId).longValue(), nodeId);
                }
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }

        @Override
        protected void handle(InputEntity[] entities) throws IOException {
            detailedProgressReport.nodeStats().numProcessed().add(entities.length);
            resolveNodeIds(entities);
            var resolvedEntities = resolveTokens(entities);
            generateDefaults(resolvedEntities);
            var schemaMonitorResult = schemaMonitor.handle(
                    resolvedEntities,
                    dataApplier,
                    (entity, constraintDescription) -> badCollector.collectEntityViolatingConstraint(
                            entity.inputId,
                            entity.entityId,
                            namedProperties(entity.propertiesMap()),
                            constraintDescription,
                            EntityType.NODE,
                            entity.sourceDescription,
                            entity.lineNumber),
                    EMPTY_UNIQUENESS_UPDATES_LISTENER);
            updateIdMapper(entities, schemaMonitorResult);
            for (int i = 0; i < resolvedEntities.length; i++) {
                if (schemaMonitorResult[i]) {
                    var entity = resolvedEntities[i];
                    dataApplier.apply(
                            entity.entityId,
                            entity.entityTokens,
                            entity.removedEntityTokens,
                            entity.properties,
                            entity.removedProperties,
                            entity.mode);
                    detailedProgressReport.registerNodeStats(
                            entity.mode, entity.entityTokens, entity.removedEntityTokens);
                }
            }
        }

        private void generateDefaults(SchemaMonitor.Entity[] resolvedEntities) {
            for (int i = 0; i < resolvedEntities.length; i++) {
                var entity = resolvedEntities[i];
                if (entity != null
                        && !generateDefaultPropertyValues(
                                stores,
                                entity.entityTokens,
                                entity.properties,
                                conflictingTypeConstraint -> badCollector.collectEntityViolatingConstraint(
                                        entity.inputId,
                                        entity.entityId,
                                        namedProperties(entity.propertiesMap()),
                                        conflictingTypeConstraint.userDescription(stores.tokenNameLookup),
                                        EntityType.NODE,
                                        entity.sourceDescription,
                                        entity.lineNumber))) {
                    resolvedEntities[i] = null;
                }
            }
        }

        /**
         * Resolves actual node IDs for any {@link InputEntity} that hasn't had one resolved already.
         * For created nodes this means allocating new node ID and for updated/deleted nodes all unresolved
         * input IDs are gathered and made with one batch call to {@link IdMapper.Getter#get(Object[], Group[])}.
         * The {@link InputEntity} instances are updated in-place.
         * @param entities the entities in this batch.
         */
        private void resolveNodeIds(InputEntity[] entities) {
            List<Object> inputIds = null;
            List<Group> groups = null;
            for (var entity : entities) {
                if (!entity.hasLongId) {
                    if (entity.idSequence != null) {
                        assert entity.applicationMode() == ApplicationMode.CREATE;
                        entity.id(entity.idSequence.nextId(cursorContext));
                        hasExternallyChosenActualIds = true;
                    } else {
                        if (entity.applicationMode == ApplicationMode.UPDATE
                                || entity.applicationMode == ApplicationMode.DELETE) {
                            if (inputIds == null) {
                                inputIds = new ArrayList<>();
                                groups = new ArrayList<>();
                            }
                            inputIds.add(entity.objectId);
                            groups.add(entity.idGroup);
                        } else {
                            entity.id(
                                    !abandonedNodeIds.isEmpty()
                                            ? takeAbandonedNodeId()
                                            : nodeIdSequence.nextId(cursorContext));
                        }
                    }
                } else {
                    hasExternallyChosenActualIds = true;
                }
            }

            if (inputIds != null) {
                batchedIdMapperGet(entities, inputIds, groups, idMapperGetter, badCollector);
            }
        }

        /**
         * Looks up input ID -> node ID for the given entities, using one call to
         * {@link IdMapper.Getter#get(Object[], Group[])}. Nodes that aren't found are cleared from the
         * {@code entities} array (by setting to null) and reported to the {@link Collector}.
         *
         * @param entities complete array of {@link InputEntity} for the whole batch.
         * @param inputIds list of input ids (size of list matches {@code groups}), where each index corresponds
         * to the index in {@code entities} (condensed over those that don't have a resolved node ID).
         * @param groups list of groups (size of list matches {@code inputIds}), where each index corresponds
         * to the index in {@code entities} (condensed over those that don't have a resolved node ID).
         * @param idMapperGetter the {@link IdMapper.Getter} to use to perform lookup.
         * @param badCollector {@link Collector} for reporting nodes that weren't found.
         */
        static void batchedIdMapperGet(
                InputEntity[] entities,
                List<Object> inputIds,
                List<Group> groups,
                IdMapper.Getter idMapperGetter,
                Collector badCollector) {
            long[] foundIds = idMapperGetter.get(inputIds.toArray(), groups.toArray(new Group[0]));
            int index = 0;
            for (int i = 0, entitiesLength = entities.length; i < entitiesLength; i++) {
                var entity = entities[i];
                if (!entity.hasLongId && entity.applicationMode() != ApplicationMode.CREATE) {
                    if (foundIds[index] != BlockConstants.NULL) {
                        entity.id(foundIds[index]);
                    } else {
                        entities[i] = null;
                        badCollector.collectOtherNodeViolation(Collector.standardisedErrorMessage(
                                "Couldn't find node",
                                entity.sourceDescription,
                                entity.lineNumber,
                                format("Id:%s in group:%s", inputIds.get(index), groups.get(index))));
                    }
                    index++;
                }
            }
        }

        /**
         * Resolves all tokens, e.g. entity tokens and property tokens and returns a list of {@link org.neo4j.internal.batchimport.SchemaMonitor.Entity}
         * instances corresponding 1-to-1 with the {@code entities} array. Any entities that violate contracts
         * e.g. removing an identifier property will be reported to the {@link Collector} and have its
         * resulting {@link org.neo4j.internal.batchimport.SchemaMonitor.Entity} in the array set to {@code null}.
         * @param entities batch of {@link InputEntity} to resolve tokens for.
         * @return entities with resolved tokens, potentially containing {@code null} for entities
         * that violate some contract.
         */
        private SchemaMonitor.Entity[] resolveTokens(InputEntity[] entities) {
            var result = new SchemaMonitor.Entity[entities.length];
            for (int i = 0; i < entities.length; i++) {
                var entity = entities[i];
                if (entity == null) {
                    continue;
                }

                List<StorageProperty> properties = new ArrayList<>(entity.properties.size());
                List<StorageProperty> identifyingProperties = new ArrayList<>();
                extractProperties(entity, properties, identifyingProperties, propertyTokens);
                IntSet removedProperties = entity.removedPropertyIds(propertyTokens::get);
                IntSet labels = entity.labelIds(labelTokens::getOrCreateId);
                IntSet removedLabels = entity.removedLabelIds(labelTokens::get);
                IntSet existingEntityTokens = IntSets.immutable.empty();
                if (entity.applicationMode == ApplicationMode.UPDATE) {
                    if (removingAnyIdentifierProperty(removedProperties, identifyingProperties)) {
                        badCollector.collectOtherNodeViolation(Collector.standardisedErrorMessage(
                                "Removing an identifier property from a node isn't allowed",
                                entity.sourceDescription,
                                entity.lineNumber,
                                format("Identifiers:%s", namedProperties(identifyingProperties))));
                        continue;
                    }

                    nodeCursor.single(entity.longId);
                    nodeCursor.next();
                    existingEntityTokens = IntSets.immutable.of(nodeCursor.labels());
                }
                result[i] = new SchemaMonitor.Entity(
                        entity.objectId,
                        entity.longId,
                        properties,
                        identifyingProperties,
                        null,
                        false,
                        removedProperties,
                        existingEntityTokens,
                        labels,
                        removedLabels,
                        IntSets.immutable.empty(),
                        entity.applicationMode(),
                        entity.sourceDescription,
                        entity.lineNumber);
            }
            return result;
        }

        static void extractProperties(
                InputEntity entity,
                List<StorageProperty> properties,
                List<StorageProperty> identifyingProperties,
                BatchingTokens.Client propertyTokens) {
            for (var property : entity.properties) {
                int keyId = property.hasKeyId() ? property.keyId() : propertyTokens.getOrCreateId(property.keyName());
                var p = new PropertyKeyValue(keyId, property.asValue());
                if (property.identifier()) {
                    identifyingProperties.add(p);
                }
                if (!property.identifier() || entity.applicationMode() == ApplicationMode.CREATE) {
                    properties.add(p);
                }
            }
        }

        /**
         * Updates {@link IdMapper} with any new input ID -> node ID mappings using one batch call to
         * {@link IdMapper.Setter#put(Object[], long[], Group[])}.
         * @param entities entities containing input ID and resolved node ID.
         * @param schemaMonitorResult containing results from {@link SchemaMonitor#handle(SchemaMonitor.Entity[], SchemaMonitor.ExistingPropertyKeysLookup, SchemaMonitor.ViolationVisitor, SchemaMonitor.UniquenessIndexUpdatesListener)}.
         * Any entity that didn't pass the {@link SchemaMonitor} will have its node ID added to an "abandoned"
         * list for reuse.
         */
        private void updateIdMapper(InputEntity[] entities, boolean[] schemaMonitorResult) {
            MutableIntList indexes = IntLists.mutable.withInitialCapacity(entities.length);
            List<Object> inputIds = new ArrayList<>(entities.length);
            MutableLongList nodeIds = LongLists.mutable.withInitialCapacity(entities.length);
            List<Group> groups = new ArrayList<>(entities.length);
            List<Object> removedInputIds = new ArrayList<>();
            MutableLongList removedNodeIds = LongLists.mutable.empty();
            List<Group> removedGroups = new ArrayList<>();
            for (int i = 0; i < entities.length; i++) {
                var entity = entities[i];
                if (entity.objectId != null) {
                    var applicationMode = entity.applicationMode();
                    if (applicationMode == ApplicationMode.CREATE) {
                        if (!schemaMonitorResult[i]) {
                            abandonedNodeIds.add(entity.longId);
                            continue;
                        }
                        writeNodeIdLookup(entity.objectId, entity.longId);
                        inputIds.add(entity.objectId);
                        nodeIds.add(entity.longId);
                        groups.add(entity.idGroup);
                        indexes.add(i);
                    } else if (applicationMode == ApplicationMode.DELETE) {
                        removedInputIds.add(entity.objectId);
                        removedNodeIds.add(entity.longId);
                        removedGroups.add(entity.idGroup);
                    }
                }
            }
            if (!inputIds.isEmpty()) {
                var setResult = idMapperSetter.put(inputIds.toArray(), nodeIds.toArray(), groups.toArray(new Group[0]));
                for (int i = 0; i < setResult.length; i++) {
                    if (!setResult[i]) {
                        var index = indexes.get(i);
                        schemaMonitorResult[index] = false;
                        abandonedNodeIds.add(entities[index].longId);
                    }
                }
            }
            if (!removedInputIds.isEmpty()) {
                idMapper.remove(
                        removedInputIds.toArray(), removedNodeIds.toArray(), removedGroups.toArray(new Group[0]));
            }
        }

        private boolean removingAnyIdentifierProperty(
                IntSet removedProperties, List<StorageProperty> identifyingProperties) {
            if (removedProperties.isEmpty() || identifyingProperties.isEmpty()) {
                return false;
            }
            for (var identifyingProperty : identifyingProperties) {
                if (removedProperties.contains(identifyingProperty.propertyKeyId())) {
                    return true;
                }
            }
            return false;
        }

        private long takeAbandonedNodeId() {
            assert !abandonedNodeIds.isEmpty();
            return abandonedNodeIds.removeAtIndex(0);
        }

        protected Map<String, Object> namedProperties(IntObjectMap<Value> properties) {
            Map<String, Object> result = new HashMap<>();
            properties.forEachKeyValue(
                    (keyId, value) -> result.put(propertyTokens.getName(keyId), value.asObjectCopy()));
            return result;
        }

        private Map<String, Object> namedProperties(List<StorageProperty> properties) {
            Map<String, Object> result = new HashMap<>();
            properties.forEach(p -> result.put(
                    propertyTokens.getName(p.propertyKeyId()), p.value().asObjectCopy()));
            return result;
        }

        @Override
        public void close() throws IOException {
            Closeable deleteAbandonedId =
                    () -> abandonedNodeIds.forEach(id -> nodeIdSequence.markIdAsDeleted(id, cursorContext));
            Closeable deleteUnusedIds = () -> nodeIdSequence.markUnusedIdsAsDeleted(cursorContext);
            closeAll(
                    super::close,
                    tempIdWriter,
                    deleteUnusedIds,
                    deleteAbandonedId,
                    dataApplier,
                    nodeCursor,
                    propertyCursor,
                    storeCursors,
                    idMapperGetter,
                    idMapperSetter);
        }
    }
}
