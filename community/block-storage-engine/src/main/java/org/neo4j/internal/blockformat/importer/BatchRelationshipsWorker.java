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

import static java.util.Comparator.comparingInt;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.locks.LockSupport.parkNanos;
import static org.neo4j.internal.batchimport.SchemaMonitor.EMPTY_UNIQUENESS_UPDATES_LISTENER;
import static org.neo4j.internal.blockformat.BlockConstants.NULL;
import static org.neo4j.internal.blockformat.BlockNodeCursor.BlockCursorType.IMPORT;
import static org.neo4j.internal.blockformat.CursorAccessPatternTracer.NO_TRACING;
import static org.neo4j.internal.blockformat.MutableProperties.iterateProperties;
import static org.neo4j.internal.blockformat.importer.BatchNodeWorker.NodeEntityVisitor.extractProperties;
import static org.neo4j.io.IOUtils.closeAll;
import static org.neo4j.io.pagecache.PageCacheOpenOptions.MULTI_VERSIONED;
import static org.neo4j.token.api.TokenConstants.ANY_LABEL;
import static org.neo4j.token.api.TokenConstants.ANY_RELATIONSHIP_TYPE;
import static org.neo4j.token.api.TokenConstants.NO_TOKEN;

import java.io.IOException;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.function.Consumer;
import org.eclipse.collections.api.IntIterable;
import org.eclipse.collections.api.factory.primitive.IntLists;
import org.eclipse.collections.api.factory.primitive.IntObjectMaps;
import org.eclipse.collections.api.factory.primitive.IntSets;
import org.eclipse.collections.api.factory.primitive.LongLists;
import org.eclipse.collections.api.iterator.LongIterator;
import org.eclipse.collections.api.list.primitive.MutableIntList;
import org.eclipse.collections.api.map.primitive.IntObjectMap;
import org.eclipse.collections.api.map.primitive.MutableIntObjectMap;
import org.eclipse.collections.api.set.primitive.IntSet;
import org.eclipse.collections.api.set.primitive.MutableIntSet;
import org.eclipse.collections.impl.list.mutable.FastList;
import org.neo4j.batchimport.api.Configuration;
import org.neo4j.batchimport.api.DetailedProgressReportBase;
import org.neo4j.batchimport.api.IndexImporter;
import org.neo4j.batchimport.api.InputIterator;
import org.neo4j.batchimport.api.input.ApplicationMode;
import org.neo4j.batchimport.api.input.Collector;
import org.neo4j.batchimport.api.input.Group;
import org.neo4j.batchimport.api.input.InputChunk;
import org.neo4j.collection.PrimitiveLongCollections;
import org.neo4j.common.EntityType;
import org.neo4j.graphdb.Direction;
import org.neo4j.internal.batchimport.SchemaMonitor;
import org.neo4j.internal.batchimport.SchemaMonitors;
import org.neo4j.internal.batchimport.cache.idmapping.IdMapper;
import org.neo4j.internal.batchimport.input.BatchedInputEntityVisitor;
import org.neo4j.internal.batchimport.input.InputEntity;
import org.neo4j.internal.blockformat.BlockByteBuffer;
import org.neo4j.internal.blockformat.BlockCachedStoreCursors;
import org.neo4j.internal.blockformat.BlockCommandSerialization;
import org.neo4j.internal.blockformat.BlockConstants;
import org.neo4j.internal.blockformat.BlockFormatVersion;
import org.neo4j.internal.blockformat.BlockNodeCursor;
import org.neo4j.internal.blockformat.BlockPropertyCursor;
import org.neo4j.internal.blockformat.BlockRelationshipScanCursor;
import org.neo4j.internal.blockformat.BlockRelationshipTraversalCursor;
import org.neo4j.internal.blockformat.BlockTransactionApplier;
import org.neo4j.internal.blockformat.CommitSerializationBuffers;
import org.neo4j.internal.blockformat.GraphUpdates;
import org.neo4j.internal.blockformat.MutableProperties;
import org.neo4j.internal.blockformat.MutableProperties.PropertiesIterator;
import org.neo4j.internal.blockformat.MutableProperties.Property;
import org.neo4j.internal.blockformat.MutableRelationships;
import org.neo4j.internal.blockformat.MutableRelationships.Relationship;
import org.neo4j.internal.blockformat.NodeRelsFormat;
import org.neo4j.internal.blockformat.RelationshipId;
import org.neo4j.internal.blockformat.RelationshipTypeBloomFilter;
import org.neo4j.internal.blockformat.Stores;
import org.neo4j.internal.blockformat.Tombstones;
import org.neo4j.internal.blockformat.TrackedReusableBlockByteBuffer;
import org.neo4j.internal.blockformat.X1Record;
import org.neo4j.internal.blockformat.id.BlockTransactionIdSequenceProvider;
import org.neo4j.internal.blockformat.importer.BatchCollector.RelationshipBatch;
import org.neo4j.internal.blockformat.importer.BatchCollector.Sorter;
import org.neo4j.internal.blockformat.importer.BlockBatchImporterLogic.BatchingCounts;
import org.neo4j.internal.blockformat.importer.BlockBatchImporterLogic.BatchingTokens;
import org.neo4j.internal.blockformat.importer.BlockBatchImporterLogic.SingleIdAllocator;
import org.neo4j.internal.helpers.collection.PrefetchingIterator;
import org.neo4j.internal.helpers.progress.ProgressListener;
import org.neo4j.internal.id.IdSequenceProvider;
import org.neo4j.internal.schema.constraints.TypeConstraintDescriptor;
import org.neo4j.io.IOUtils;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.io.pagecache.context.CursorContextFactory;
import org.neo4j.kernel.api.exceptions.schema.ConflictingDefaultValuesException;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.storageengine.api.CountsDelta;
import org.neo4j.storageengine.api.PropertyKeyValue;
import org.neo4j.storageengine.api.PropertySelection;
import org.neo4j.storageengine.api.RelationshipSelection;
import org.neo4j.storageengine.api.StorageProperty;
import org.neo4j.storageengine.api.StorageRelationshipCursor;
import org.neo4j.storageengine.api.cursor.StoreCursors;
import org.neo4j.storageengine.util.IdGeneratorUpdatesWorkSync;
import org.neo4j.values.storable.Value;
import org.neo4j.values.storable.Values;

// One instance per worker thread.
class BatchRelationshipsWorker implements Callable<Void> {
    private static final String TAG = "relationshipsImporter";

    private final int workerId;
    private final IdMapper idMapper;
    private final SingleIdAllocator mappedRelationshipIdAllocator;
    private final BatchingTokens propertyTokensRepository;
    private final BatchingTokens typeTokensRepository;
    private final ProgressListener importProgress;
    private final MemoryTracker memoryTracker;
    private final Stores stores;
    private final BatchCollector collector;
    private final NodeIdRange.Range nodeIdRange;
    private final RelationshipsToImportLater relationshipsToImportLater;
    private final DetailedProgressReportBase detailedProgressReport;
    private final RelationshipDataApplierFactory dataApplierFactory;
    private final Configuration importConfiguration;
    private final SchemaMonitors schemaMonitors;
    private final Sorter sorter;
    private final InputIterator relationshipsInput;
    private final CursorContextFactory contextFactory;
    private final Collector badCollector;

    BatchRelationshipsWorker(
            int workerId,
            IdMapper idMapper,
            SingleIdAllocator mappedRelationshipIdAllocator,
            BatchCollector collector,
            BatchingTokens propertyTokensRepository,
            BatchingTokens typeTokensRepository,
            Stores stores,
            InputIterator relationshipsInput,
            CursorContextFactory contextFactory,
            Collector badCollector,
            ProgressListener importProgress,
            MemoryTracker memoryTracker,
            SchemaMonitors schemaMonitors,
            NodeIdRange.Range nodeIdRange,
            RelationshipsToImportLater relationshipsToImportLater,
            DetailedProgressReportBase detailedProgressReport,
            RelationshipDataApplierFactory dataApplierFactory,
            Configuration importConfiguration) {
        this.workerId = workerId;
        this.idMapper = idMapper;
        this.mappedRelationshipIdAllocator = mappedRelationshipIdAllocator;
        this.contextFactory = contextFactory;
        this.badCollector = badCollector;
        this.propertyTokensRepository = propertyTokensRepository;
        this.typeTokensRepository = typeTokensRepository;
        this.importProgress = importProgress;
        this.memoryTracker = memoryTracker;
        this.stores = stores;
        this.collector = collector;
        this.schemaMonitors = schemaMonitors;
        this.nodeIdRange = nodeIdRange;
        this.relationshipsToImportLater = relationshipsToImportLater;
        this.detailedProgressReport = detailedProgressReport;
        this.dataApplierFactory = dataApplierFactory;
        this.importConfiguration = importConfiguration;
        this.sorter = collector.newWorkerSorter();
        this.relationshipsInput = relationshipsInput;
    }

    private boolean next(
            InputChunk chunk,
            BatchCollector.RegisteredRelationshipBatch batch,
            RelationshipEntityVisitor relationshipVisitor,
            RelationshipDataApplier dataApplier,
            CursorContext context)
            throws Exception {
        var workload = collector.next(relationshipsInput, chunk, sorter, batch, dataApplier, importProgress, context);
        switch (workload) {
            case SORT:
                while (chunk.next(relationshipVisitor)) {
                    // endOfEntity will be called upon each parsed relationship
                }
                relationshipVisitor.flush();
                dataApplier.flush(false);
                return true;
            case APPLY:
                dataApplier.apply(batch);
                dataApplier.flush(false);
                return true;
            case WAIT:
                parkNanos(MILLISECONDS.toNanos(3));
                return true;
            case DONE:
                return false;
            default:
                throw new IllegalArgumentException();
        }
    }

    @Override
    public Void call() throws Exception {
        try (CursorContext context = contextFactory.create("BatchRelationshipsWorker");
                var chunk = relationshipsInput.newChunk();
                var progress = importProgress.threadLocalReporter();
                var schemaMonitor = schemaMonitors.newMonitor(workerId);
                var dataApplier = dataApplierFactory.newApplier(workerId, progress, schemaMonitor)) {
            try (var entity = new RelationshipEntityVisitor(
                    workerId,
                    stores,
                    contextFactory,
                    propertyTokensRepository,
                    typeTokensRepository,
                    relationshipsToImportLater,
                    memoryTracker,
                    mappedRelationshipIdAllocator,
                    idMapper,
                    progress,
                    sorter,
                    schemaMonitor,
                    nodeIdRange,
                    badCollector,
                    detailedProgressReport,
                    dataApplier,
                    importConfiguration)) {
                pullDataFromChunk(chunk, entity, dataApplier, context);
            }
        }
        return null;
    }

    private void pullDataFromChunk(
            InputChunk chunk,
            RelationshipEntityVisitor entity,
            RelationshipDataApplier dataApplier,
            CursorContext cursorContext)
            throws Exception {
        var applier = collector.newWorkerApplier();
        var moreWork = true;
        do {
            try {
                moreWork = next(chunk, applier, entity, dataApplier, cursorContext);
            } catch (Throwable e) {
                // Catch everything and report back so other threads can exit properly
                // NB pullNext will be cleared on next iteration as the state will now be ERROR
                collector.error(e, applier, sorter);
                throw e;
            }
        } while (moreWork);
    }

    public interface RelationshipDataApplierFactory {
        RelationshipDataApplier newApplier(
                int workerId, ProgressListener progressListener, SchemaMonitor schemaMonitor);
    }

    /**
     * Combined interface for all things that actually apply things to the store,
     * be it big/huge values during property encoding or relationships.
     */
    public interface RelationshipDataApplier extends BatchCollector.Sorter.Applier, PropertiesEncoder {
        void apply(RelationshipBatch batch) throws Exception;

        /**
         * Uses the applier to identify existing relationships during incremental import.
         * This is because the applier is customizable/injectable.
         */
        LongIterator identifyRelationships(
                long startId, int type, long endId, List<StorageProperty> identifyingProperties);

        /**
         * For updated/deleted relationship definitions (start node, end node, type and optionally
         * further identifying properties) find actual relationships and return.
         * @param relationships relationships to try to identify.
         * @return an array where each index corresponds to the {@code relationships} array and where each item
         * is an array of found relationship IDs, or {@code null} if none found for that definition.
         */
        default long[][] identifyRelationships(RelationshipToIdentify[] relationships) {
            long[][] identifiedRelationshipIds = new long[relationships.length][];
            for (int i = 0; i < relationships.length; i++) {
                var relationship = relationships[i];
                var idIterator = identifyRelationships(
                        relationship.startId,
                        relationship.type,
                        relationship.endId,
                        relationship.identifyingProperties);
                if (idIterator.hasNext()) {
                    var ids = LongLists.mutable.empty();
                    while (idIterator.hasNext()) {
                        ids.add(idIterator.next());
                    }
                    identifiedRelationshipIds[i] = ids.toArray();
                }
            }
            return identifiedRelationshipIds;
        }
    }

    public record RelationshipToIdentify(
            long startId, int type, long endId, List<StorageProperty> identifyingProperties) implements Serializable {
        RelationshipToIdentify withoutIdentifyingProperties() {
            return identifyingProperties.isEmpty()
                    ? this
                    : new RelationshipToIdentify(startId, type, endId, Collections.emptyList());
        }
    }

    public abstract static class AbstractRelationshipDataApplier implements RelationshipDataApplier {
        @Override
        public void apply(RelationshipBatch batch) throws Exception {
            startBatch(false);
            try {
                while (batch.nextNode()) {
                    applyRelationships(batch.relationships(), NodeApplyLocking.EMPTY, NodeApplyLocking.EMPTY_CHECKER);
                }
            } finally {
                endBatch();
            }
        }

        @Override
        public void applyBatch(BatchCollector.RelationshipIterator relationships, NodeApplyLocking nodeLocking)
                throws IOException {
            try {
                startBatch(true);
                try (var lockChecker = nodeLocking.checker(relationships.nodeId())) {
                    try {
                        applyRelationships(relationships, nodeLocking, lockChecker);
                    } finally {
                        // Critically, endBatch() which closes IdUpdates and applies all ID updates blocking
                        // must be called within the scope of the lock.
                        endBatch();
                    }
                }
            } catch (IOException e) {
                throw e;
            } catch (Exception e) {
                throw new IOException(e);
            }
        }

        protected abstract void startBatch(boolean blockingIdUpdates);

        protected abstract void applyRelationships(
                BatchCollector.RelationshipIterator relationships,
                NodeApplyLocking nodeLocking,
                NodeApplyLocking.LockChecker lockChecker)
                throws IOException;

        protected abstract void endBatch() throws Exception;
    }

    static class DataApplier extends AbstractRelationshipDataApplier {
        private final EmptyX1RecordCreator emptyX1;
        private final boolean lazilyCreateNodes;
        private final Stores stores;
        private final StoreCursors storeCursors;
        private final BlockFormatVersion version;
        private final IdUpdates idUpdates;
        private final MemoryTracker memoryTracker;
        private final CursorContext cursorContext;
        private final ProgressListener progress;
        private final X1Record x1NodeRecord;
        private final X1Record x1RelationshipRecord;
        private final CountsDelta counts = new CountsDelta();
        private final MutableIntList labels = IntLists.mutable.empty();
        private final BlockNodeCursor nodeCursor;
        private final CommandApplierFactory commandApplierFactory;
        private final IndexImporterUpdateListener tokenIndexUpdateListener;
        private final IndexImporter.Writer lookupIndexWriter;
        private final BatchingCounts countsUpdater;
        private final StoreCursors readStoreCursors;
        private final BlockNodeCursor nodeReadCursor;
        private final BlockRelationshipTraversalCursor relationshipReadCursor;
        private final BlockRelationshipScanCursor relationshipScanReadCursor;
        private final BlockPropertyCursor propertyReadCursor;
        private final IdSequenceProvider<?> idSequenceProvider;
        private final TrackedReusableBlockByteBuffer reusedBuffer;

        private final BlockByteBuffer propertiesBuffer;
        // Will contain both properties that are set, and also removed properties (their value being NO_VALUE)
        private final FastList<StorageProperty> properties = FastList.newList();
        private final GraphUpdates.SerializationContext serializationContext;
        private EncodedProperties encodedProperties;

        // State during apply of relationships
        private BlockTransactionApplier commandApplier;
        private MutableRelationships mutableRels;
        private long currentlyApplyingNodeId = NULL;

        DataApplier(
                Stores stores,
                BlockCommandSerialization serialization,
                BlockFormatVersion version,
                CommandApplierFactory commandApplierFactory,
                IdGeneratorUpdatesWorkSync idGeneratorUpdatesWorkSync,
                IndexImporter lookupIndex,
                BatchingCounts countsUpdater,
                MemoryTracker memoryTracker,
                SchemaMonitor schemaMonitor,
                CursorContextFactory contextFactory,
                boolean lazilyCreateNodes,
                ProgressListener progress) {
            this.stores = stores;
            this.cursorContext = contextFactory.create("RelationshipApplier");
            boolean multiversion = stores.openOptions.contains(MULTI_VERSIONED);
            this.storeCursors = new BlockCachedStoreCursors(stores, cursorContext, !multiversion);
            this.version = version;
            CommitSerializationBuffers commitSerializationBuffers = new CommitSerializationBuffers(stores);
            this.commandApplierFactory = commandApplierFactory;
            this.idUpdates = new IdUpdates(idGeneratorUpdatesWorkSync);
            this.countsUpdater = countsUpdater;
            this.memoryTracker = memoryTracker;
            this.progress = progress;
            this.emptyX1 = new EmptyX1RecordCreator(
                    serialization, version, stores, commitSerializationBuffers, memoryTracker, cursorContext);
            this.lazilyCreateNodes = lazilyCreateNodes;
            this.x1NodeRecord = stores.x1Store.node.newRecord();
            this.x1RelationshipRecord = stores.x1Store.relationships.newRecord();
            this.idSequenceProvider = new BlockTransactionIdSequenceProvider(stores.idGeneratorSupplier);
            this.reusedBuffer = new TrackedReusableBlockByteBuffer(memoryTracker);
            this.nodeCursor =
                    new BlockNodeCursor(stores, NO_TRACING, cursorContext, storeCursors, memoryTracker, IMPORT);
            this.lookupIndexWriter = lookupIndex.writer(true);
            this.tokenIndexUpdateListener = new IndexImporterUpdateListener(null, lookupIndexWriter, schemaMonitor);
            this.propertiesBuffer = BlockByteBuffer.allocate(
                    commitSerializationBuffers.propertiesBuffer().capacity());
            this.readStoreCursors = new BlockCachedStoreCursors(stores, cursorContext);
            this.nodeReadCursor =
                    new BlockNodeCursor(stores, NO_TRACING, cursorContext, readStoreCursors, memoryTracker, IMPORT);
            this.relationshipReadCursor = new BlockRelationshipTraversalCursor(
                    stores, NO_TRACING, cursorContext, readStoreCursors, memoryTracker);
            this.relationshipScanReadCursor = new BlockRelationshipScanCursor(
                    stores, NO_TRACING, cursorContext, readStoreCursors, memoryTracker, stores.cursorSelector());
            this.propertyReadCursor = new BlockPropertyCursor(
                    stores, NO_TRACING, cursorContext, readStoreCursors, memoryTracker, stores.cursorSelector());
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

        private BlockTransactionApplier commandApplier(boolean blockingIdUpdates) {
            return commandApplierFactory.newApplier(
                    ctx -> idUpdates.asApplierIdUpdateListener(blockingIdUpdates),
                    ctx -> tokenIndexUpdateListener,
                    cursorContext,
                    storeCursors,
                    memoryTracker);
        }

        @Override
        protected void startBatch(boolean blockingIdUpdates) {
            assert commandApplier == null;
            commandApplier = commandApplier(blockingIdUpdates);
            commandApplier.forDirectApplication(false, true);
        }

        @Override
        protected void endBatch() throws Exception {
            commandApplier.close();
            commandApplier = null;
            flush(false);
        }

        @Override
        protected void applyRelationships(
                BatchCollector.RelationshipIterator relationships,
                NodeApplyLocking nodeLocking,
                NodeApplyLocking.LockChecker lockChecker)
                throws IOException {
            long nodeId = relationships.nodeId();
            if (beginApplyRelationships(nodeId, nodeLocking)) {
                while (relationships.next()) {
                    lockChecker.maybeLock(relationships.type());
                    trackRelationship(
                            relationships.relationshipId(),
                            nodeId,
                            relationships.otherNodeId(),
                            relationships.type(),
                            relationships.outgoing(),
                            relationships.properties(),
                            relationships.propertiesOffloaded(),
                            relationships.addedProperties(),
                            relationships.removedProperties(),
                            relationships.mode());
                }
                var relationshipTypeBloomFilter = endApplyRelationships(lockChecker.wasLocked());
                if (relationshipTypeBloomFilter != null) {
                    nodeLocking.updateDenseTypeInformation(nodeId, relationshipTypeBloomFilter);
                }
            }
        }

        boolean beginApplyRelationships(long nodeId, NodeApplyLocking nodeLocking) throws IOException {
            currentlyApplyingNodeId = nodeId;

            boolean nodeExists = stores.x1Store.node.read(storeCursors, x1NodeRecord, nodeId) && x1NodeRecord.inUse();
            if (nodeExists) {
                readLabelsForNode(nodeId);
            } else {
                if (lazilyCreateNodes) {
                    nodeLocking.lockNode(nodeId);
                    try {
                        // if X1 doesn't exist yet then create it now
                        nodeExists =
                                stores.x1Store.node.read(storeCursors, x1NodeRecord, nodeId) && x1NodeRecord.inUse();
                        if (!nodeExists) {
                            commandApplier.handle(emptyX1.createEmptyNode(nodeId));
                            commandApplier.handle(emptyX1.createEmptyRelationships(nodeId));
                        }
                    } finally {
                        nodeLocking.unlockNode(nodeId);
                    }
                } else {
                    // This is the case in incremental import where the node (and all its rels on its side) got deleted.
                    // All those deleted relationships should still be deleted on the other side.
                    // Currently, the "other side" relationships are still registered for both sides
                    // (to not mess with BatchCollector#registerRelationship even more), however when we get to
                    // apply those relationships on the already deleted side then just don't do it.
                    return false;
                }
            }

            mutableRels = MutableRelationships.update(true, true);
            return true;
        }

        void trackRelationship(
                long relationshipId,
                long nodeId,
                long otherNodeId,
                int type,
                boolean outgoing,
                byte[] properties,
                boolean propertiesOffloaded,
                Iterable<StorageProperty> addedProperties,
                IntIterable removedProperties,
                ApplicationMode mode) {
            boolean hasEncodedProperties = properties != null;
            boolean hasRawProperties = addedProperties != null || removedProperties != null;
            assert (!hasEncodedProperties && !hasRawProperties) || hasEncodedProperties != hasRawProperties;
            boolean loop = nodeId == otherNodeId;
            var relationship =
                    switch (mode) {
                        case CREATE -> {
                            gatherCounts(counts, labels, outgoing, loop, type, 1);
                            var rel = Relationship.create(
                                    relationshipId,
                                    nodeId,
                                    otherNodeId,
                                    type,
                                    outgoing,
                                    properties,
                                    propertiesOffloaded);
                            if (properties == null) {
                                rel.updateProperties(addedProperties, removedProperties);
                            }
                            yield rel;
                        }
                        case UPDATE -> {
                            var r = Relationship.update(relationshipId, nodeId, otherNodeId, type, outgoing);
                            if (propertiesOffloaded) {
                                throw new UnsupportedOperationException(
                                        "Things become difficult adding/removing a 'huge' amount of property data, not supported yet");
                            }
                            if (properties != null) {
                                r.updateProperties(() -> new PropertyIterator(properties));
                            } else {
                                r.updateProperties(addedProperties, removedProperties);
                            }
                            yield r;
                        }
                        case DELETE -> {
                            gatherCounts(counts, labels, outgoing, loop, type, -1);
                            yield Relationship.delete(relationshipId, nodeId, otherNodeId, type, outgoing);
                        }
                    };

            mutableRels.track(relationship);
            progress.add(1);
        }

        private static class PropertyIterator extends PrefetchingIterator<Property> {
            final PropertiesIterator propertiesIterator;

            PropertyIterator(byte[] properties) {
                propertiesIterator = iterateProperties(BlockByteBuffer.wrap(properties));
            }

            @Override
            protected Property fetchNextOrNull() {
                return propertiesIterator.next() ? propertiesIterator.property() : null;
            }
        }

        RelationshipTypeBloomFilter endApplyRelationships(boolean fetchRelTypeFilter) throws IOException {
            assert currentlyApplyingNodeId != NULL;
            RelationshipTypeBloomFilter relationshipTypeBloomFilter = null;
            if (!mutableRels.isEmpty()) {
                var command = mutableRels.update(currentlyApplyingNodeId, serializationContext);
                commandApplier.handle(command);
                if (fetchRelTypeFilter && command.hasDenseChanges()) {
                    BlockByteBuffer x1Buffer;
                    if (command.x1() != null) {
                        // grab the relationship type filter it from the command
                        x1Buffer = BlockByteBuffer.wrap(command.x1());
                    } else {
                        // read it from the store
                        stores.x1Store.relationships.read(storeCursors, x1RelationshipRecord, currentlyApplyingNodeId);
                        x1Buffer = x1RelationshipRecord.data();
                    }
                    var header = x1Buffer.get(0);
                    x1Buffer.position(NodeRelsFormat.x1RelTypeFilterPosition(header));
                    relationshipTypeBloomFilter = RelationshipTypeBloomFilter.empty(
                                    stores.recordSizes.relationshipTypeBloomFilterNumLongs)
                            .deserialize(x1Buffer);
                }
            }
            mutableRels = null;
            return relationshipTypeBloomFilter;
        }

        private void readLabelsForNode(long nodeId) {
            labels.clear();
            nodeCursor.single(nodeId);
            if (!nodeCursor.next()) {
                throw new IllegalStateException("X1(" + nodeId + ") doesn't exist");
            }
            labels.addAll(nodeCursor.labels());
        }

        @Override
        public void flush(boolean forcedAndBlocking) throws IOException {
            if (forcedAndBlocking) {
                idUpdates.flush(true);
                countsUpdater.flush(counts);
            } else {
                idUpdates.maybeFlush();
                countsUpdater.maybeFlush(counts);
            }
        }

        @Override
        public void clear() {
            properties.clear();
            propertiesBuffer.clear();
            encodedProperties = null;
            labels.clear();
            currentlyApplyingNodeId = NULL;
        }

        @Override
        public void setEncodedProperties(EncodedProperties encodedProperties) {
            this.encodedProperties = encodedProperties;
        }

        @Override
        public void setProperty(StorageProperty property) {
            properties.add(property);
        }

        @Override
        public void setProperties(List<StorageProperty> properties) {
            this.properties.addAll(properties);
        }

        @Override
        public EncodedProperties encodeProperties(long startNodeId, long relationshipId) throws IOException {
            if (encodedProperties != null) {
                return encodedProperties;
            }

            var mutableProperties = MutableProperties.empty(relationshipId, EntityType.RELATIONSHIP);
            properties.forEach(mutableProperties::process);

            return BlockImportLogicHelpers.encodeProperties(
                    stores,
                    version,
                    serializationContext.serialization().versionCustomizations(),
                    idUpdates,
                    idSequenceProvider,
                    propertiesBuffer,
                    relationshipId,
                    mutableProperties,
                    memoryTracker,
                    cursorContext,
                    storeCursors,
                    reusedBuffer);
        }

        @Override
        public LongIterator identifyRelationships(
                long startId, int type, long endId, List<StorageProperty> identifyingProperties) {
            nodeReadCursor.single(startId);
            if (!nodeReadCursor.next()) {
                throw new IllegalStateException("Couldn't read node " + startId);
            }
            nodeReadCursor.relationshipsTo(
                    relationshipReadCursor, RelationshipSelection.selection(type, Direction.OUTGOING), endId);
            var propertySelection = propertiesSelection(identifyingProperties);
            return new PrimitiveLongCollections.AbstractPrimitiveLongBaseIterator() {
                @Override
                protected boolean fetchNext() {
                    while (relationshipReadCursor.next()) {
                        if (relationshipMatchesProperties(
                                relationshipReadCursor, propertySelection, identifyingProperties)) {
                            return next(relationshipReadCursor.entityReference());
                        }
                    }
                    return false;
                }
            };
        }

        public boolean relationshipMatchesProperties(long relationshipId, List<StorageProperty> identifyingProperties) {
            return relationshipMatchesProperties(
                    relationshipId, propertiesSelection(identifyingProperties), identifyingProperties);
        }

        static PropertySelection propertiesSelection(List<StorageProperty> identifyingProperties) {
            if (!identifyingProperties.isEmpty()) {
                identifyingProperties.sort(comparingInt(StorageProperty::propertyKeyId));
                return PropertySelection.selection(identifyingProperties.stream()
                        .mapToInt(StorageProperty::propertyKeyId)
                        .toArray());
            }
            return null;
        }

        protected boolean relationshipMatchesProperties(
                long relationshipId,
                PropertySelection identifierPropertySelection,
                List<StorageProperty> identifyingProperties) {
            relationshipScanReadCursor.single(relationshipId);
            if (!relationshipScanReadCursor.next()) {
                throw new IllegalStateException("Couldn't find relationship " + relationshipId);
            }
            return relationshipMatchesProperties(
                    relationshipScanReadCursor, identifierPropertySelection, identifyingProperties);
        }

        private boolean relationshipMatchesProperties(
                StorageRelationshipCursor relationshipCursor,
                PropertySelection identifierPropertySelection,
                List<StorageProperty> identifyingProperties) {
            if (identifyingProperties.isEmpty()) {
                return true;
            }
            relationshipCursor.properties(propertyReadCursor, identifierPropertySelection);
            for (var matchHint : identifyingProperties) {
                if (!propertyReadCursor.next()
                        || propertyReadCursor.propertyKey() != matchHint.propertyKeyId()
                        || !propertyReadCursor.propertyValue().equals(matchHint.value())) {
                    return false;
                }
            }
            return true;
        }

        @Override
        public void close() throws IOException {
            IOUtils.closeAll(
                    () -> countsUpdater.flush(counts),
                    serializationContext,
                    nodeCursor,
                    tokenIndexUpdateListener,
                    lookupIndexWriter,
                    idUpdates,
                    storeCursors,
                    cursorContext,
                    nodeReadCursor,
                    relationshipReadCursor,
                    relationshipScanReadCursor,
                    propertyReadCursor,
                    readStoreCursors);
        }
    }

    static void generateDefaultPropertyValues(
            Stores stores, long relationshipId, int type, List<StorageProperty> properties) throws IOException {
        Collection<TypeConstraintDescriptor> typeConstraints =
                stores.schemaCache.typeConstraintsWithDefaultValue(type, EntityType.RELATIONSHIP);
        if (!typeConstraints.isEmpty()) {
            MutableIntSet propertyKeySet = IntSets.mutable.empty();
            for (StorageProperty property : properties) {
                propertyKeySet.add(property.propertyKeyId());
            }
            MutableIntObjectMap<TypeConstraintDescriptor> generatedProperties = IntObjectMaps.mutable.empty();
            for (TypeConstraintDescriptor typeConstraint : typeConstraints) {
                int propertyKeyId = typeConstraint.schema().getPropertyId();
                if (!propertyKeySet.contains(propertyKeyId)) {
                    var conflict = generatedProperties.put(propertyKeyId, typeConstraint);
                    if (conflict != null) {
                        throw new IOException(ConflictingDefaultValuesException.conflictingDefaultValues(
                                typeConstraint, conflict, relationshipId, stores.tokenNameLookup));
                    }
                    properties.add(new PropertyKeyValue(
                            propertyKeyId, typeConstraint.defaultValue().get().value()));
                }
            }
        }
    }

    static class RelationshipEntityVisitor extends BatchedInputEntityVisitor {
        private final Stores stores;
        private final RelationshipsToImportLater.Writer relationshipToImportLaterWriter;
        private final SingleIdAllocator mappedRelationshipIdAllocator;
        private final BatchingTokens.Client propertyKeyTokens;
        private final BatchingTokens.Client relationshipTypeTokens;
        private final StoreCursors storeCursors;
        private final boolean updateAllMatchingRelationships;
        private final BlockPropertyCursor propertyCursor;
        private final CursorContext cursorContext;
        private final DetailedProgressReportBase detailedProgressReport;
        private final RelationshipDataApplier dataApplier;
        private final IdMapper.Getter idMapperGetter;
        private final ProgressListener progress;
        private final Sorter sorter;
        private final SchemaMonitor schemaMonitor;
        private final NodeIdRange.Range nodeIdRange;
        private final Collector badCollector;

        private long highestExternalMappedRelationshipId = -1;

        RelationshipEntityVisitor(
                int workerId,
                Stores stores,
                CursorContextFactory contextFactory,
                BatchingTokens propertyKeyTokens,
                BatchingTokens relationshipTypeTokens,
                RelationshipsToImportLater relationshipToImportLater,
                MemoryTracker memoryTracker,
                SingleIdAllocator mappedRelationshipIdAllocator,
                IdMapper idMapper,
                ProgressListener progress,
                Sorter sorter,
                SchemaMonitor schemaMonitor,
                NodeIdRange.Range nodeIdRange,
                Collector badCollector,
                DetailedProgressReportBase detailedProgressReport,
                RelationshipDataApplier dataApplier,
                Configuration importConfiguration) {
            super(importConfiguration.entityBatchSize());
            this.stores = stores;
            this.relationshipToImportLaterWriter =
                    relationshipToImportLater != null ? relationshipToImportLater.newWriter() : null;
            this.mappedRelationshipIdAllocator = mappedRelationshipIdAllocator;
            this.idMapperGetter = idMapper != null ? idMapper.newGetter(workerId) : null;
            this.progress = progress;
            this.sorter = sorter;
            this.schemaMonitor = schemaMonitor;
            this.nodeIdRange = nodeIdRange;
            this.badCollector = badCollector;
            this.propertyKeyTokens = propertyKeyTokens.newClient();
            this.relationshipTypeTokens = relationshipTypeTokens.newClient();
            this.cursorContext = contextFactory.create(TAG);
            this.detailedProgressReport = detailedProgressReport;
            this.dataApplier = dataApplier;
            this.storeCursors = new BlockCachedStoreCursors(stores, cursorContext);
            this.updateAllMatchingRelationships = importConfiguration.updateAllMatchingRelationships();
            this.propertyCursor = new BlockPropertyCursor(
                    stores, NO_TRACING, cursorContext, storeCursors, memoryTracker, stores.cursorSelector());
            reset();
        }

        @Override
        protected void handle(InputEntity[] entities) throws IOException {
            detailedProgressReport.relationshipStats().numProcessed().add(entities.length);
            resolveStartEndNodeIds(entities, idMapperGetter, this::reportBadRelationship);

            var relationships = resolveTokenIds(entities);
            relationships = resolveRelationshipIds(entities, relationships);
            for (var relationship : relationships) {
                if (relationship != null) {
                    generateDefaultPropertyValues(
                            stores, relationship.entityId, relationship.relationshipType(), relationship.properties);
                }
            }

            boolean[] schemaMonitorResult = checkSchemaForInitialPass(relationships);

            // register relationships
            registerRelationships(relationships, schemaMonitorResult);
        }

        /**
         * Runs the schema checks for the initial-pass relationships of the batch and returns a boolean array aligned
         * with {@code relationships}, where element {@code i} tells whether {@code relationships[i]} passed and may be
         * written. {@link #registerRelationships} skips the entries that are {@code false}. A null element, i.e. a
         * relationship that was already reported as bad, is {@code false}.
         * <p>
         * Only the initial-pass records are checked, i.e. the ones read from the raw input format. The final-pass
         * records are the deferred higher node ID side, read back from the intermediary (encoded) format, and the
         * final-pass records' entries are marked {@code true} without checking. Checking them would evaluate endpoint
         * label, property existence and property type constraints against an empty property list, and repeat the
         * uniqueness/range index work already done for the initial pass.
         */
        private boolean[] checkSchemaForInitialPass(SchemaMonitor.Relationship[] relationships) {
            boolean[] result = new boolean[relationships.length];
            ArrayList<SchemaMonitor.Relationship> toCheck = new ArrayList<>(relationships.length);
            int[] toCheckIndexes = new int[relationships.length];
            int toCheckCount = 0;
            for (int i = 0; i < relationships.length; i++) {
                SchemaMonitor.Relationship relationship = relationships[i];
                if (relationship == null) {
                    // Endpoint or type was already reported as bad; don't write it.
                    result[i] = false;
                } else if (isFinalPassRelationship(relationship)) {
                    result[i] = true;
                } else {
                    toCheck.add(relationship);
                    toCheckIndexes[toCheckCount++] = i;
                }
            }

            boolean[] checked = schemaMonitor.handle(
                    toCheck.toArray(new SchemaMonitor.Relationship[0]),
                    SchemaMonitor.NO_EXISTING_PROPERTY_KEYS_LOOKUP,
                    (entity, constraintDescription) -> {
                        var relationship = (SchemaMonitor.Relationship) entity;
                        badCollector.collectRelationshipViolatingConstraint(
                                namedProperties(relationship.propertiesMap()),
                                constraintDescription,
                                relationship.startId,
                                null,
                                relationshipTypeTokens.getName(relationship.relationshipType()),
                                relationship.endId,
                                null,
                                entity.sourceDescription,
                                entity.lineNumber);
                    },
                    EMPTY_UNIQUENESS_UPDATES_LISTENER);
            for (int i = 0; i < checked.length; i++) {
                result[toCheckIndexes[i]] = checked[i];
            }
            return result;
        }

        /**
         * Returns whether the relationship is a final-pass (deferred) record: the higher node ID side of a relationship
         * that spans node ID ranges. A final-pass record is read back from the intermediary (encoded) format and
         * therefore has encoded properties, whereas an initial-pass record is read from the raw input format and has no
         * encoded properties.
         */
        private static boolean isFinalPassRelationship(SchemaMonitor.Relationship relationship) {
            return relationship.encodedProperties != null;
        }

        /**
         * Resolves input start/end node ID to actual node IDs. Any relationships that have either start or end
         * node that cannot be found will be reported to the {@link Collector} and its corresponding index
         * in the array set to {@code null}.
         * @param entities entities in this batch to resolve node IDs for.
         * @param idMapperGetter IdMapper.Getter to use.
         * @param badReporter called for relationships that have either start or end node that couldn't be found.
         */
        static void resolveStartEndNodeIds(
                InputEntity[] entities, IdMapper.Getter idMapperGetter, Consumer<InputEntity> badReporter) {
            List<Object> inputIds = null;
            List<Group> groups = null;
            for (int i = 0; i < entities.length; i++) {
                var entity = entities[i];
                assert entity.hasLongStartId == entity.hasLongEndId;
                if (!entity.hasLongStartId) {
                    if (inputIds == null) {
                        inputIds = new ArrayList<>(entities.length * 2);
                        groups = new ArrayList<>(entities.length * 2);
                    }
                    inputIds.add(entity.objectStartId);
                    groups.add(entity.startIdGroup);
                    inputIds.add(entity.objectEndId);
                    groups.add(entity.endIdGroup);
                } else if (entity.longStartId == BlockConstants.NULL || entity.longEndId == BlockConstants.NULL) {
                    badReporter.accept(entity);
                    entities[i] = null;
                }
            }

            if (inputIds != null) {
                long[] foundIds = idMapperGetter.get(inputIds.toArray(), groups.toArray(new Group[0]));
                int index = 0;
                for (int i = 0, entitiesLength = entities.length; i < entitiesLength; i++) {
                    var entity = entities[i];
                    if (entity == null) {
                        continue;
                    }

                    if (!entity.hasLongStartId) {
                        if (foundIds[index] != BlockConstants.NULL) {
                            entity.startId(foundIds[index]);
                        }
                        if (foundIds[index + 1] != BlockConstants.NULL) {
                            entity.endId(foundIds[index + 1]);
                        }
                        if (foundIds[index] == BlockConstants.NULL || foundIds[index + 1] == BlockConstants.NULL) {
                            badReporter.accept(entity);
                            entities[i] = null;
                        }
                        index += 2;
                    }
                }
            }
        }

        /**
         * Resolves relationship IDs for any input relationships that isn't resolved already.
         * These unresolved relationships are gathered and sent to {@link RelationshipDataApplier#identifyRelationships(RelationshipToIdentify[])}
         * as one batch for lookup.
         * @param inputRelationships relationships in this batch to resolve.
         * @param relationships relationships with resolved node ID and token IDs.
         * @return a new array of SchemaMonitor.Relationship containing resolved relationships.
         * @throws IOException on I/O error.
         */
        private SchemaMonitor.Relationship[] resolveRelationshipIds(
                InputEntity[] inputRelationships, SchemaMonitor.Relationship[] relationships) throws IOException {
            List<RelationshipToIdentify> relationshipsToIdentify = null;
            MutableIntList indexes = null;
            List<SchemaMonitor.Relationship> resolvedRelationships = new ArrayList<>();
            for (int i = 0; i < relationships.length; i++) {
                var relationship = relationships[i];
                if (relationship == null) {
                    continue;
                }
                if (relationship.entityId != BlockConstants.NULL) {
                    resolvedRelationships.add(relationship);
                    if (RelationshipId.isMapped(relationship.entityId)) {
                        highestExternalMappedRelationshipId =
                                Math.max(highestExternalMappedRelationshipId, relationship.entityId);
                    }
                    continue;
                }

                if (relationship.mode == ApplicationMode.CREATE) {
                    relationship.entityId = sorter.allocateRelationshipId(
                            cursorContext,
                            mappedRelationshipIdAllocator::nextId,
                            BlockConstants.NULL,
                            relationship.startNodeId,
                            relationship.endNodeId,
                            relationship.relationshipType(),
                            nodeIdRange);
                    resolvedRelationships.add(relationship);
                } else {
                    if (relationshipsToIdentify == null) {
                        relationshipsToIdentify = new ArrayList<>();
                        indexes = IntLists.mutable.empty();
                    }
                    relationshipsToIdentify.add(new RelationshipToIdentify(
                            relationship.startNodeId,
                            relationship.relationshipType(),
                            relationship.endNodeId,
                            relationship.identifyingProperties));
                    indexes.add(i);
                }
            }
            if (relationshipsToIdentify == null) {
                return relationships;
            }

            var additionalRelationshipIds =
                    dataApplier.identifyRelationships(relationshipsToIdentify.toArray(new RelationshipToIdentify[0]));
            for (int i = 0; i < additionalRelationshipIds.length; i++) {
                var additionalIds = additionalRelationshipIds[i];
                var baseRelationship = relationships[indexes.get(i)];
                var baseInputRelationship = inputRelationships[indexes.get(i)];
                if (additionalIds != null && additionalIds.length > 0) {
                    if (updateAllMatchingRelationships) {
                        for (long additionalId : additionalIds) {
                            resolvedRelationships.add(baseRelationship.newWithEntityId(additionalId));
                        }
                    } else {
                        if (additionalIds.length == 1) {
                            baseRelationship.entityId = additionalIds[0];
                            resolvedRelationships.add(baseRelationship);
                        } else {
                            reportBadRelationship(baseInputRelationship);
                        }
                    }
                } else {
                    reportBadRelationship(inputRelationships[indexes.get(i)]);
                }
            }
            return resolvedRelationships.toArray(new SchemaMonitor.Relationship[0]);
        }

        /**
         * Registers relationships into {@link BatchCollector.Sorter} for processing later on.
         * @param relationships relationships to register.
         * @param schemaMonitorResult result from {@link SchemaMonitor#handle(SchemaMonitor.Entity[], SchemaMonitor.ExistingPropertyKeysLookup, SchemaMonitor.ViolationVisitor, SchemaMonitor.UniquenessIndexUpdatesListener)}
         * where any {@code false} item will be skipped.
         * @throws IOException on I/O error.
         */
        private void registerRelationships(SchemaMonitor.Relationship[] relationships, boolean[] schemaMonitorResult)
                throws IOException {
            for (int i = 0; i < schemaMonitorResult.length; i++) {
                if (!schemaMonitorResult[i]) {
                    continue;
                }

                var relationship = relationships[i];
                dataApplier.clear();
                dataApplier.setProperties(relationship.properties);
                relationship.removedProperties.forEach(key -> dataApplier.setProperty(key, Values.NO_VALUE));
                if (relationship.encodedProperties != null) {
                    dataApplier.setEncodedProperties(new PropertiesEncoder.EncodedProperties(
                            BlockByteBuffer.wrap(relationship.encodedProperties),
                            relationship.encodedPropertiesOffloaded));
                }

                var registered = sorter.registerRelationship(
                        relationship.mode,
                        relationship.entityId,
                        relationship.startNodeId,
                        relationship.endNodeId,
                        relationship.relationshipType(),
                        dataApplier,
                        dataApplier,
                        progress,
                        id -> true,
                        nodeIdRange,
                        relationshipToImportLaterWriter);
                if (registered) {
                    detailedProgressReport.registerRelationshipStats(
                            relationship.mode, relationship.relationshipType());
                }
            }
        }

        /**
         * Resolves all tokens, e.g. entity tokens and property tokens and returns a list of {@link org.neo4j.internal.batchimport.SchemaMonitor.Relationship}
         * instances corresponding 1-to-1 with the {@code entities} array.
         * @param entities batch of {@link InputEntity} to resolve tokens for.
         * @return entities with resolved tokens.
         */
        private SchemaMonitor.Relationship[] resolveTokenIds(InputEntity[] entities) {
            var result = new SchemaMonitor.Relationship[entities.length];
            for (int i = 0; i < entities.length; i++) {
                var entity = entities[i];
                if (entity == null) {
                    continue;
                }
                if (entity.stringType == null && entity.intType == NO_TOKEN) {
                    reportBadRelationship(entity);
                    continue;
                }

                int relationshipType = resolveRelationshipType(entity);
                if (relationshipType == NO_TOKEN) {
                    reportBadRelationship(entity);
                    continue;
                }

                List<StorageProperty> properties = new ArrayList<>(entity.properties.size());
                List<StorageProperty> identifyingProperties = new ArrayList<>();
                extractProperties(entity, properties, identifyingProperties, propertyKeyTokens);
                IntSet removedProperties = entity.removedPropertyIds(propertyKeyTokens::get);
                result[i] = new SchemaMonitor.Relationship(
                        entity.longId,
                        properties,
                        identifyingProperties,
                        entity.encodedProperties,
                        entity.propertiesOffloaded,
                        removedProperties,
                        IntSets.immutable.empty(),
                        IntSets.immutable.of(relationshipType),
                        IntSets.immutable.empty(),
                        IntSets.immutable.empty(),
                        entity.applicationMode(),
                        entity.longStartId,
                        entity.longEndId,
                        entity.objectStartId,
                        entity.objectEndId,
                        entity.sourceDescription,
                        entity.lineNumber);
            }
            return result;
        }

        private int resolveRelationshipType(InputEntity entity) {
            if (entity.hasIntType) {
                if (entity.intType != NO_TOKEN) {
                    return entity.intType;
                }
            } else if (entity.stringType != null) {
                return relationshipTypeTokens.getOrCreateId(entity.stringType);
            }
            return NO_TOKEN;
        }

        private void reportBadRelationship(InputEntity relationship) {
            var startIdObject = relationship.objectStartId;
            var startId = relationship.longStartId;
            var startIdGroup = relationship.startIdGroup;
            var typeName = relationship.stringType;
            var type = relationship.intType;
            var endIdObject = relationship.objectEndId;
            var endId = relationship.longEndId;
            var endIdGroup = relationship.endIdGroup;
            var source = relationship.sourceDescription;
            var line = relationship.lineNumber;
            badCollector.collectBadRelationship(
                    idToReport(startIdObject, startId),
                    startIdGroup,
                    tokenToReport(typeName, type, relationshipTypeTokens),
                    idToReport(endIdObject, endId),
                    endIdGroup,
                    startId == BlockConstants.NULL ? startIdObject : endIdObject,
                    source,
                    line);
        }

        @Override
        public void close() throws IOException {
            closeAll(
                    super::close,
                    relationshipToImportLaterWriter,
                    propertyCursor,
                    idMapperGetter,
                    storeCursors,
                    cursorContext,
                    () -> mappedRelationshipIdAllocator.updateHighIdFromExternalAllocation(
                            highestExternalMappedRelationshipId + 1));
        }

        private Object idToReport(Object inputId, long recordFieldId) {
            return inputId != null ? inputId : recordFieldId != -1 ? recordFieldId : null;
        }

        private String tokenToReport(String name, int tokenId, BatchingTokens.Client tokenNameLookup) {
            if (name != null) {
                return name;
            }
            return tokenId == NO_TOKEN ? null : tokenNameLookup.getName(tokenId);
        }

        protected Map<String, Object> namedProperties(IntObjectMap<Value> properties) {
            Map<String, Object> result = new HashMap<>();
            properties.forEachKeyValue(
                    (keyId, value) -> result.put(propertyKeyTokens.getName(keyId), value.asObjectCopy()));
            return result;
        }
    }

    static void gatherCounts(
            CountsDelta counts, IntIterable labels, boolean outgoing, boolean loop, int type, int delta) {
        if (outgoing) {
            // ANY, ANY, ANY
            counts.incrementRelationshipCount(ANY_LABEL, ANY_RELATIONSHIP_TYPE, ANY_LABEL, delta);
            // ANY, type, ANY
            counts.incrementRelationshipCount(ANY_LABEL, type, ANY_LABEL, delta);
            // N, ANY, ANY
            // N, type, ANY
            labels.each(label -> {
                counts.incrementRelationshipCount(label, ANY_RELATIONSHIP_TYPE, ANY_LABEL, delta);
                counts.incrementRelationshipCount(label, type, ANY_LABEL, delta);
            });
        }
        if (!outgoing || loop) {
            // ANY, ANY, O
            // ANY, type, O
            labels.each(label -> {
                counts.incrementRelationshipCount(ANY_LABEL, ANY_RELATIONSHIP_TYPE, label, delta);
                counts.incrementRelationshipCount(ANY_LABEL, type, label, delta);
            });
        }
    }
}
