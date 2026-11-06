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

import static org.neo4j.internal.batchimport.cache.NumberArrayFactories.OFF_HEAP;
import static org.neo4j.internal.blockformat.BlockConstants.NULL;
import static org.neo4j.internal.blockformat.importer.BatchNodeWorker.generateDefaultPropertyValues;
import static org.neo4j.internal.blockformat.importer.NodeIdRange.RELATIONSHIP_COMMAND_HEAP_SIZE;
import static org.neo4j.internal.blockformat.importer.NodeIdRange.RELATIONSHIP_CONTAINER_HEAP_SIZE;
import static org.neo4j.internal.blockformat.importer.ResumableBlockImporterLogic.progressTicksAfterRelationshipsIR;

import java.io.IOException;
import java.io.InterruptedIOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.charset.Charset;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.eclipse.collections.api.factory.primitive.IntLists;
import org.eclipse.collections.api.factory.primitive.LongSets;
import org.eclipse.collections.api.list.primitive.IntList;
import org.eclipse.collections.api.set.primitive.ImmutableLongSet;
import org.eclipse.collections.api.set.primitive.IntSet;
import org.neo4j.batchimport.api.DetailedProgressReportBase;
import org.neo4j.batchimport.api.IndexImporterFactory;
import org.neo4j.batchimport.api.input.ApplicationMode;
import org.neo4j.batchimport.api.input.Collector;
import org.neo4j.batchimport.api.input.Estimates;
import org.neo4j.batchimport.api.input.FileGroup;
import org.neo4j.batchimport.api.input.IdType;
import org.neo4j.batchimport.api.input.RelationshipsIRPhase;
import org.neo4j.common.TokenNameLookup;
import org.neo4j.csv.reader.Configuration;
import org.neo4j.function.ThrowingAction;
import org.neo4j.function.ThrowingSupplier;
import org.neo4j.internal.batchimport.SchemaMonitors;
import org.neo4j.internal.batchimport.cache.idmapping.IdMapper;
import org.neo4j.internal.batchimport.input.csv.Header;
import org.neo4j.internal.blockformat.BlockCommandReaderFactory;
import org.neo4j.internal.blockformat.BlockCommandSerialization;
import org.neo4j.internal.blockformat.BlockFormatVersion;
import org.neo4j.internal.blockformat.BlockTransactionApplier;
import org.neo4j.internal.blockformat.GraphUpdates.SerializationContext;
import org.neo4j.internal.blockformat.MutableNode;
import org.neo4j.internal.blockformat.MutableRelationships;
import org.neo4j.internal.blockformat.MutableRelationships.Relationship;
import org.neo4j.internal.blockformat.ParallelUtils;
import org.neo4j.internal.blockformat.RelationshipsCommand;
import org.neo4j.internal.blockformat.Stores;
import org.neo4j.internal.blockformat.importer.BlockBatchImporterLogic.BatchingCounts;
import org.neo4j.internal.blockformat.importer.BlockBatchImporterLogic.BatchingTokens;
import org.neo4j.internal.blockformat.importer.BlockBatchImporterLogic.BatchingTokens.Client;
import org.neo4j.internal.blockformat.importer.BlockBatchImporterLogic.SingleIdAllocator;
import org.neo4j.internal.blockformat.importer.BlockImportLogicHelpers.ImportStoresContext;
import org.neo4j.internal.blockformat.importer.NodeReadingTask.NodeHandler;
import org.neo4j.internal.blockformat.importer.PropertiesEncoder.EncodedProperties;
import org.neo4j.internal.blockformat.importer.RangeImportContext.ApplyingPassContext;
import org.neo4j.internal.blockformat.importer.RelationshipIdAllocation.IdAllocator;
import org.neo4j.internal.blockformat.importer.RelationshipsIR.RelationshipsHandler;
import org.neo4j.internal.blockformat.importer.RelationshipsIRGrouping.AdaptiveLifecycle;
import org.neo4j.internal.blockformat.importer.SchemaEntryWritingStep.SchemaHandler;
import org.neo4j.internal.helpers.progress.ProgressListener;
import org.neo4j.internal.helpers.progress.ProgressMonitorFactory;
import org.neo4j.internal.helpers.progress.ProgressMonitorFactory.IndicatorListener;
import org.neo4j.io.IOUtils;
import org.neo4j.io.fs.StoreChannel;
import org.neo4j.io.pagecache.PageCacheOpenOptions;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.io.pagecache.context.CursorContextFactory;
import org.neo4j.logging.InternalLog;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.storageengine.api.CountsDelta;
import org.neo4j.storageengine.api.LogMetadataProvider;
import org.neo4j.storageengine.api.RelationshipDirection;
import org.neo4j.storageengine.api.StorageProperty;
import org.neo4j.storageengine.util.IdGeneratorUpdatesWorkSync;
import org.neo4j.token.api.TokenConstants;
import org.neo4j.util.FeatureToggles;

class StoreWritingStep {

    private static final double WORKER_RAM_SCALING =
            FeatureToggles.getDouble(StoreWritingStep.class, "workerRAMScaling", 0.75);

    private static final IntList REMOVED_PROPERTIES = IntLists.immutable.empty();

    private final ImportFilesDataManager filesDataManager;
    private final Estimates estimates;
    private final NodeIdRange nodeIdRange;
    private final ImportStoresContext importStoresContext;
    private final IndexImporterFactory indexImporterFactory;
    private final SchemaMonitors nodeSchemaMonitors;
    private final SchemaMonitors relationshipSchemaMonitors;
    private final SchemaMonitors relationshipEndpointLabelSchemaMonitors;
    private final Collector badCollector;
    private final ProgressMonitorFactory progressMonitorFactory;
    private final BlockCommandSerialization serialization;
    private final BlockFormatVersion version;
    private final CommandApplierFactory commandApplierFactory;
    private final BatchingTokens labelTokens;
    private final BatchingTokens propertyKeyTokens;
    private final BatchingTokens relationshipTypeTokens;
    private final CursorContextFactory contextFactory;
    private final MemoryTracker memoryTracker;
    private final int maxNumberOfWorkerThreads;
    private final long relationshipBufferWorkerHeapThreshold;
    private final int offHeapIRTrackingPerRange;
    private final int propertiesBufferSize;
    private final int maxPropertiesBuffers;
    private final IdGeneratorUpdatesWorkSync idUpdatesWorkSync;
    private final DetailedProgressReportBase detailedProgressReport;
    private final InternalLog log;
    private final RelationshipsIR relationshipsIR;
    private final CompletedRangeTracker irsRangeTracker;
    private final boolean multiversion;
    private final ImportError errors;
    private final NodeReadingTask nodeReadingTask;

    StoreWritingStep(
            ImportFilesDataManager filesDataManager,
            Estimates estimates,
            NodeIdRange nodeIdRange,
            RelationshipsIR relationshipsIR,
            Charset encoding,
            Map<Path, Header> headersByPath,
            Configuration csvConfiguration,
            IdType idType,
            Map<Set<String>, List<FileGroup>> nodeFileGroupsByAdditionalLabels,
            ImportStoresContext importStoresContext,
            IndexImporterFactory indexImporterFactory,
            SchemaMonitors nodeSchemaMonitors,
            SchemaMonitors relationshipSchemaMonitors,
            SchemaMonitors relationshipEndpointLabelSchemaMonitors,
            LogMetadataProvider logMetadataProvider,
            OffHeapImportSettings importMemorySettings,
            boolean delimitIds,
            Collector badCollector,
            IdMapper idMapper,
            ProgressMonitorFactory progressMonitorFactory,
            DetailedProgressReportBase detailedProgressReport,
            InternalLog log,
            MemoryTracker memoryTracker,
            CursorContextFactory contextFactory) {
        this.filesDataManager = filesDataManager;
        this.estimates = estimates;
        this.nodeIdRange = nodeIdRange;
        this.importStoresContext = importStoresContext;
        this.indexImporterFactory = indexImporterFactory;
        this.nodeSchemaMonitors = nodeSchemaMonitors;
        this.relationshipSchemaMonitors = relationshipSchemaMonitors;
        this.relationshipEndpointLabelSchemaMonitors = relationshipEndpointLabelSchemaMonitors;

        this.contextFactory = contextFactory;
        this.memoryTracker = memoryTracker;
        this.maxNumberOfWorkerThreads = Math.max(1, importMemorySettings.workers());
        this.relationshipBufferWorkerHeapThreshold =
                relationshipBufferWorkerHeapThreshold(importMemorySettings.workers());
        this.offHeapIRTrackingPerRange = importMemorySettings.irTrackingPerRange();
        this.propertiesBufferSize = importMemorySettings.irPropertiesBufferSize();
        this.maxPropertiesBuffers = importMemorySettings.maxIrPropertiesBuffers();
        this.idUpdatesWorkSync = importStoresContext.idUpdatesWorkSync();

        this.badCollector = badCollector;
        this.progressMonitorFactory = progressMonitorFactory;

        this.detailedProgressReport = detailedProgressReport;
        this.log = log;
        var kernelVersion = logMetadataProvider.kernelVersion();
        this.serialization = BlockCommandReaderFactory.INSTANCE.get(kernelVersion);
        Stores stores = importStoresContext.stores();
        this.version = stores.layoutVersion().latestSupportedVersion(kernelVersion);
        this.commandApplierFactory = new CommandApplierFactory(stores, kernelVersion);
        this.labelTokens = new BatchingTokens(stores.labelTokenStore, kernelVersion, contextFactory);
        this.propertyKeyTokens = new BatchingTokens(stores.propertyKeyTokenStore, kernelVersion, contextFactory);
        this.relationshipTypeTokens = new BlockBatchImporterLogic.BatchingTokens(
                stores.relationshipTypeTokenStore, kernelVersion, contextFactory);
        this.relationshipsIR = relationshipsIR;
        this.irsRangeTracker = new CompletedRangeTracker(nodeIdRange.numRanges());
        this.multiversion = importStoresContext.stores().openOptions.contains(PageCacheOpenOptions.MULTI_VERSIONED);
        this.errors = new ImportError(log);
        this.nodeReadingTask = new NodeReadingTask(
                filesDataManager,
                nodeIdRange,
                encoding,
                headersByPath,
                csvConfiguration,
                labelTokens,
                propertyKeyTokens,
                idType,
                nodeFileGroupsByAdditionalLabels,
                delimitIds,
                idMapper,
                errors,
                contextFactory);
    }

    void applyToStore(IndicatorListener indicatorListener) throws IOException {
        detailedProgressReport.setTokenNameLookup(tokenNameLookup());
        log.debug(
                "Applying nodes and relationships IR to store: threads=%d, ranges=%s",
                maxNumberOfWorkerThreads, nodeIdRange);
        try (CursorContext cursorContext = contextFactory.create("StoreWritingStep");
                BatchingCounts countsUpdater = new BatchingCounts(importStoresContext.stores(), cursorContext);
                SchemaEntryWritingStep schemaEntryWritingStep = schemaEntryWritingStep()) {
            try (SingleIdAllocator mappedIdAllocator = new SingleIdAllocator(
                            importStoresContext.stores().relationshipIdMapStore.idGenerator());
                    RelationshipIdAllocation idAllocation = new RelationshipIdAllocation(
                            filesDataManager.fileSystem(),
                            importStoresContext.pageCache(),
                            importStoresContext.pageCache().pagePayloadSize(importStoresContext.stores().openOptions),
                            filesDataManager.relationshipsIdsDirectory(),
                            maxNumberOfWorkerThreads,
                            nodeIdRange,
                            OFF_HEAP,
                            mappedIdAllocator,
                            memoryTracker,
                            cursorContext)) {
                // We skip this if there is no data to import, but do the rest so we end up with a consistent store
                // and also create indexes, etc.
                try (ProgressListener progressListener = progressMonitorFactory.singlePart(
                        "Writing the node and relationship stores",
                        progressTicksAfterRelationshipsIR(estimates),
                        indicatorListener)) {
                    if (nodeIdRange.numNodesPerRange() > 0) {
                        List<Runnable> tasks = new ArrayList<>();
                        for (int rangeIdx = 0; rangeIdx < nodeIdRange.numRanges(); rangeIdx++) {
                            int theRangeIdx = rangeIdx;
                            tasks.add(() -> importRange(
                                    countsUpdater,
                                    theRangeIdx,
                                    schemaEntryWritingStep,
                                    idAllocation,
                                    progressListener,
                                    cursorContext));
                        }
                        ParallelUtils.runAll("Running StoreWritingStep", tasks, maxNumberOfWorkerThreads);

                        if (errors.hasError()) {
                            Throwable error = errors.error();
                            if (error instanceof IOException ioex) {
                                throw ioex;
                            }
                            if (error instanceof UncheckedIOException uioex) {
                                throw uioex.getCause();
                            }
                            throw new IOException("Something went wrong during the (resumable) import", error);
                        }
                    }
                }
            }

            schemaEntryWritingStep.completeSchemaAndDeleteViolatingData(countsUpdater);
        }
    }

    private void importRange(
            BatchingCounts countsUpdater,
            int rangeIx,
            SchemaEntryWritingStep schemaEntryWritingStep,
            RelationshipIdAllocation idAllocation,
            ProgressListener progressListener,
            CursorContext cursorContext) {
        if (errors.hasError()) {
            return;
        }

        var range = nodeIdRange.range(rangeIx);
        try (var schemaHandler = schemaEntryWritingStep.newHandler(rangeIx)) {
            ImmutableLongSet invalidNodeIds;
            Collector readBadCollector;
            if (schemaHandler.hasNodeConstraintChecks()) {
                // this would kick in for simple node indexes too
                // future PR should fix the SchemaMonitor check to be more exacting
                invalidNodeIds = nodeReadingTask.checkNodeConstraints(rangeIx, schemaHandler, badCollector);

                detailedProgressReport.nodeStats().numProcessed().add(invalidNodeIds.size());
                progressListener.add(invalidNodeIds.size());
                // don't need to bad collect twice when reading as checkNodeConstraints will already have done it
                readBadCollector = Collector.EMPTY;

                if (errors.hasError()) {
                    return;
                }
            } else {
                invalidNodeIds = LongSets.immutable.empty();
                readBadCollector = badCollector;
            }

            try (var writeContext = RangeImportContext.applyingPassContext(
                            importStoresContext.stores(),
                            serialization,
                            version,
                            commandApplierFactory,
                            idUpdatesWorkSync,
                            schemaHandler.updateListener(),
                            cursorContext,
                            memoryTracker,
                            multiversion);
                    var irGrouping = relationshipsIRGrouping(rangeIx);
                    var irGrouper = new RelationshipsIRGroupedByNode(
                            relationshipsIR,
                            irGrouping,
                            rangeIx,
                            propertiesBufferSize,
                            maxPropertiesBuffers,
                            writeContext.serializationContext(),
                            writeContext.idUpdates(),
                            memoryTracker);
                    var localReporter = progressListener.threadLocalReporter()) {
                var typesClient = relationshipTypeTokens.newClient();
                try (var irBuilder = new SortingIrBuilder(
                        importStoresContext.stores(),
                        () -> idAllocation.createAllocator(range, cursorContext),
                        irGrouper,
                        rangeIx,
                        typesClient,
                        propertyKeyTokens.newClient(),
                        schemaHandler,
                        invalidNodeIds,
                        localReporter)) {
                    relationshipsIR.read(rangeIx, irBuilder);
                }

                if (errors.hasError()) {
                    return;
                }

                try (var storeWriter = new StoreWriter(
                        importStoresContext.stores(),
                        irGrouper,
                        countsUpdater,
                        writeContext,
                        schemaHandler,
                        typesClient,
                        localReporter)) {
                    nodeReadingTask.read(rangeIx, storeWriter, readBadCollector, invalidNodeIds);
                }

                relationshipsIR.rangeCompleted(rangeIx);
            }
        } catch (Throwable e) {
            errors.error(e);
        }
    }

    private SchemaEntryWritingStep schemaEntryWritingStep() throws IOException {
        return new SchemaEntryWritingStep(
                filesDataManager.fileSystem(),
                importStoresContext,
                serialization,
                version,
                commandApplierFactory,
                indexImporterFactory,
                nodeSchemaMonitors,
                relationshipSchemaMonitors,
                relationshipEndpointLabelSchemaMonitors,
                relationshipTypeTokens,
                progressMonitorFactory,
                badCollector,
                detailedProgressReport,
                memoryTracker,
                contextFactory);
    }

    private RelationshipsIRGrouping relationshipsIRGrouping(int rangeIx) throws IOException {
        return RelationshipsIRGrouping.adaptiveGrouping(
                new AdaptiveLifecycle() {

                    private boolean channelCreated;

                    @Override
                    public StoreChannel createChannel() throws IOException {
                        channelCreated = true;
                        return filesDataManager
                                .fileSystem()
                                .open(
                                        relationshipsIR.pathForDenseRelationships(rangeIx),
                                        Set.of(
                                                StandardOpenOption.CREATE,
                                                StandardOpenOption.READ,
                                                StandardOpenOption.WRITE));
                    }

                    @Override
                    public void onWritingComplete() throws IOException {
                        if (channelCreated) {
                            log.info("Writing IR grouping for range %d complete", rangeIx);
                            relationshipsIR.clearInitialAndFinalIRs(rangeIx);
                        } else {
                            log.info("Buffering IR grouping for range %d complete", rangeIx);
                        }
                    }

                    @Override
                    public void onReadingComplete() throws IOException {
                        log.info("Reading IR grouping for range %d complete", rangeIx);

                        relationshipsIR.clearProperties(rangeIx);
                        if (channelCreated) {
                            relationshipsIR.clearGroupedIR(rangeIx);
                        }
                    }
                },
                offHeapIRTrackingPerRange,
                memoryTracker);
    }

    /**
     * A {@link TokenNameLookup} over the imported token stores. Tokens are loaded eagerly into memory, so the lookup
     * keeps working after the stores are closed.
     */
    private TokenNameLookup tokenNameLookup() {
        return new TokenNameLookup() {
            @Override
            public String labelGetName(int labelId) {
                return labelTokens.newClient().getName(labelId);
            }

            @Override
            public String relationshipTypeGetName(int relationshipTypeId) {
                return relationshipTypeTokens.newClient().getName(relationshipTypeId);
            }

            @Override
            public String propertyKeyGetName(int propertyKeyId) {
                return propertyKeyTokens.newClient().getName(propertyKeyId);
            }
        };
    }

    /**
     * Heap one store-writing worker may buffer relationships in before flushing: its 1/numWorkers slice of the JVM
     * heap. This is also scaled back slightly to allow for other JVM activities outside an import range, ex. error
     * collection would also need some heap to build the JSON required for reporting.
     */
    private static long relationshipBufferWorkerHeapThreshold(int numberOfWorkerThreads) {
        return (long) ((Runtime.getRuntime().maxMemory() * WORKER_RAM_SCALING) / Math.max(1.0, numberOfWorkerThreads));
    }

    private class SortingIrBuilder implements RelationshipsHandler, AutoCloseable {
        private final Stores stores;
        private final ThrowingSupplier<IdAllocator, IOException> idAllocatorSupplier;
        private final RelationshipsIRGroupedByNode relationshipsGrouping;
        private final int rangeIx;
        private final Client typesClient;
        private final Client propertiesClient;
        private final SchemaHandler schemaHandler;
        private final ImmutableLongSet invalidNodeIds;
        private final ProgressListener progressListener;

        private IdAllocator idAllocator;

        private SortingIrBuilder(
                Stores stores,
                ThrowingSupplier<IdAllocator, IOException> idAllocatorSupplier,
                RelationshipsIRGroupedByNode relationshipsGrouping,
                int rangeIx,
                Client typesClient,
                Client propertiesClient,
                SchemaHandler schemaHandler,
                ImmutableLongSet invalidNodeIds,
                ProgressListener progressListener) {
            this.stores = stores;
            this.idAllocatorSupplier = idAllocatorSupplier;
            this.relationshipsGrouping = relationshipsGrouping;
            this.rangeIx = rangeIx;
            this.typesClient = typesClient;
            this.propertiesClient = propertiesClient;
            this.schemaHandler = schemaHandler;
            this.invalidNodeIds = invalidNodeIds;
            this.progressListener = progressListener;
        }

        @Override
        public int resolveRelationshipType(String type) {
            return typesClient.getOrCreateId(type);
        }

        @Override
        public int resolveProperty(String type) {
            return propertiesClient.getOrCreateId(type);
        }

        @Override
        public void onStart(RelationshipsIRPhase phase, boolean hasRelationships) throws IOException {
            if (phase == RelationshipsIRPhase.INITIAL_PASS) {
                if (hasRelationships) {
                    idAllocator = idAllocatorSupplier.get();
                } else {
                    waitForPreviousRangesToComplete(null);
                }
            } else {
                // all IDs should already be allocated at this point
                IOUtils.closeAll(idAllocator);
                idAllocator = null;
            }
        }

        @Override
        public void onRelationship(long start, int type, long end, List<StorageProperty> properties)
                throws IOException {
            BatchRelationshipsWorker.generateDefaultPropertyValues(stores, NULL, type, properties);
            if (skipInitialPassRelationship(start, type, end, properties)) {
                // need to account for the relationship's whole progress budget here,
                // need to account for both possible directions AND that it won't get passed to StoreWriter
                progressListener.add(4);
                return;
            }

            relationshipsGrouping.addRelationship(idAllocator.nextId(start, type, end), start, type, end, properties);
            progressListener.add(1);
        }

        private boolean skipInitialPassRelationship(long start, int type, long end, List<StorageProperty> properties) {
            long ownerId = Math.min(start, end);
            if (invalidNodeIds.contains(ownerId)) {
                badCollector.collectBadRelationship(
                        start, null, typesClient.getName(type), end, null, ownerId, null, -1);
                return true;
            }

            return !schemaHandler.checkNonEndpointRelationshipConstraints(
                    start, type, end, properties, typesClient::getName, propertiesClient::getName);
        }

        @Override
        public void onRelationship(long id, long start, int type, long end, EncodedProperties properties)
                throws IOException {
            assert idAllocator == null && id != NULL;
            relationshipsGrouping.addRelationship(id, start, type, end, properties);
            progressListener.add(1);
        }

        @Override
        public void onEnd(RelationshipsIRPhase phase) throws IOException {
            relationshipsGrouping.allRelationshipsAdded(phase);

            if (phase == RelationshipsIRPhase.INITIAL_PASS) {
                waitForPreviousRangesToComplete(() -> relationshipsIR.onFinalPhaseComplete(rangeIx));
            }
        }

        @Override
        public void close() throws Exception {
            IOUtils.closeAll(idAllocator);
        }

        private void waitForPreviousRangesToComplete(ThrowingAction<IOException> action) throws IOException {
            if (!irsRangeTracker.awaitCompletedUpTo(rangeIx, errors)) {
                return;
            }

            if (action != null) {
                action.apply();
            }
            irsRangeTracker.markerCleared(rangeIx);
        }
    }

    private class StoreWriter implements NodeHandler, AutoCloseable {
        private final Stores stores;
        private final RelationshipsIRGroupedByNode relationshipsGrouping;
        private final BatchingCounts countsUpdater;
        private final SchemaHandler schemaHandler;
        private final Client typesClient;
        private final ProgressListener progressListener;
        private final RelationshipsWorkerMemoryTracker relationshipsMemoryTracker;

        private final BlockTransactionApplier applier;
        private final IdUpdates idUpdates;
        private final SerializationContext serializationContext;
        private final MutableNode nodeChanges;
        private final MutableRelationships relationshipChanges;
        private final CountsDelta counts;
        private final EmptyX1RecordCreator emptyRecords;

        private int relationshipChunksApplied;

        private StoreWriter(
                Stores stores,
                RelationshipsIRGroupedByNode relationshipsGrouping,
                BatchingCounts countsUpdater,
                ApplyingPassContext writeContext,
                SchemaHandler schemaHandler,
                Client typesClient,
                ProgressListener progressListener) {
            this.stores = stores;
            this.relationshipsGrouping = relationshipsGrouping;
            this.countsUpdater = countsUpdater;
            this.schemaHandler = schemaHandler;
            this.typesClient = typesClient;
            this.progressListener = progressListener;
            this.relationshipsMemoryTracker =
                    new RelationshipsWorkerMemoryTracker(memoryTracker, relationshipBufferWorkerHeapThreshold);

            this.applier = writeContext.applier();
            applier.forDirectApplication(false, true);
            this.idUpdates = writeContext.idUpdates();
            this.serializationContext = writeContext.serializationContext();
            this.nodeChanges = MutableNode.create();
            this.relationshipChanges = MutableRelationships.create();
            this.counts = new CountsDelta();
            this.emptyRecords = new EmptyX1RecordCreator(
                    serializationContext.serialization(),
                    serializationContext.version(),
                    importStoresContext.stores(),
                    serializationContext.commitSerializationBuffers(),
                    serializationContext.memoryTracker(),
                    serializationContext.cursorContext());
        }

        @Override
        public void onNode(long nodeId, IntSet labels, List<StorageProperty> properties) throws IOException {
            addNode(nodeId, labels, properties);
            addRelationships(nodeId, labels);

            idUpdates.maybeFlush();
            countsUpdater.maybeFlush(counts);
        }

        @Override
        public void onInValidNode(long nodeId) {
            long skipped = 0;

            var relationships = relationshipsGrouping.relationships(nodeId, propertiesSize -> {});
            while (relationships.hasNext()) {
                var relationship = relationships.next();
                skipped++;

                // this is a relationship that was added for a valid node in a previous range BUT the node in the
                // higher range is invalid - so we need to delete it from the previous node too
                schemaHandler.deleteRelationshipForLowerRange(relationship, typesClient::getName);
            }

            detailedProgressReport.relationshipStats().numProcessed().add(skipped);
            progressListener.add(skipped);
        }

        @Override
        public void close() throws IOException {
            try (relationshipsMemoryTracker) {
                idUpdates.flush(true);
                countsUpdater.flush(counts);
            }
        }

        private void addNode(long nodeId, IntSet labels, List<StorageProperty> properties) throws IOException {
            nodeChanges.updateLabels(labels, null);
            generateDefaultPropertyValues(stores, labels, properties, ignore -> {});
            nodeChanges.updateProperties(nodeId, properties, REMOVED_PROPERTIES);

            applier.handle(nodeChanges.serialize(nodeId, serializationContext));
            nodeChanges.resetInSameState();

            detailedProgressReport.nodeStats().numProcessed().add(1);
            detailedProgressReport.registerNodeStats(ApplicationMode.CREATE, labels);
            progressListener.add(1);

            counts.incrementNodeCount(TokenConstants.ANY_LABEL, 1);
            counts.incrementNodeCount(labels.toArray(), 1);
        }

        private void addRelationships(long nodeId, IntSet labels) throws IOException {
            relationshipChunksApplied = 0;
            relationshipsMemoryTracker.allocateHeap(RELATIONSHIP_COMMAND_HEAP_SIZE + RELATIONSHIP_CONTAINER_HEAP_SIZE);

            var relationships = relationshipsGrouping.relationships(nodeId, propertiesSize -> {
                if (!relationshipsMemoryTracker.canAllocate(bufferHeapCost(propertiesSize))) {
                    applyRelationshipsBatch(nodeId);
                }
            });
            while (relationships.hasNext()) {
                var relationship = relationships.next();
                if (!schemaHandler.checkEndpointRelationshipConstraints(nodeId, relationship, typesClient::getName)) {
                    continue;
                }

                relationshipsMemoryTracker.allocateHeap(bufferHeapCost(relationship));
                relationshipChanges.track(relationship);

                updateCounts(relationship, labels);

                if (nodeId == Math.min(relationship.nodeId(), relationship.otherNodeId())) {
                    detailedProgressReport.registerRelationshipStats(ApplicationMode.CREATE, relationship.type());
                }
            }

            applyRelationshipsBatch(nodeId);
        }

        private void applyRelationshipsBatch(long nodeId) throws IOException {
            RelationshipsCommand command;
            if (relationshipChunksApplied == 0) {
                if (relationshipChanges.isEmpty()) {
                    command = emptyRecords.createEmptyRelationships(nodeId);
                } else {
                    command = relationshipChanges.create(nodeId, serializationContext);
                }
            } else {
                command = relationshipChanges.update(nodeId, serializationContext);
            }

            applier.handle(command);

            long processedCount = relationshipChanges.modifiedRelationshipsCount();
            if (processedCount > 0) {
                detailedProgressReport.relationshipStats().numProcessed().add(processedCount);
                progressListener.add(processedCount);
            }

            relationshipChanges.resetInSameState();
            relationshipsMemoryTracker.reset();
            relationshipChunksApplied++;
        }

        private void updateCounts(Relationship relationship, IntSet labels) {
            var direction = relationship.direction();
            BatchRelationshipsWorker.gatherCounts(
                    counts,
                    labels,
                    // For the counts a loop also counts as outgoing.
                    direction == RelationshipDirection.OUTGOING || direction == RelationshipDirection.LOOP,
                    direction == RelationshipDirection.LOOP,
                    relationship.type(),
                    1);
        }

        /**
         * Heap the just-tracked relationship adds to the buffer: its record and list slot plus the retained property
         * bytes (small for offloaded values, which live in their stores), and the per-node container when this is the
         * node's first relationship in the buffer. Mirrors the estimate {@link NodeIdRange} sizes the budget against.
         */
        private static long bufferHeapCost(Relationship relationship) {
            ByteBuffer properties = relationship.mergedProperties();
            return bufferHeapCost(properties != null ? properties.remaining() : 0);
        }

        private static long bufferHeapCost(int propertiesSize) {
            return NodeIdRange.PER_RELATIONSHIP_HEAP_COST + propertiesSize;
        }
    }

    private static class CompletedRangeTracker {

        // A range that fails aborts without marking itself completed, so its waiters are never notified and can only
        // observe the failure by re-checking. Hence the bounded wait rather than an indefinite one.
        private static final long ERROR_CHECK_INTERVAL_MILLIS = 100;

        private final BitSet completedRanges;
        private int completedUpToRange;

        CompletedRangeTracker(int numberOfNodeRanges) {
            this.completedRanges = new BitSet(numberOfNodeRanges);
        }

        synchronized boolean awaitCompletedUpTo(int rangeIx, ImportError errors) throws InterruptedIOException {
            while (completedUpToRange < rangeIx) {
                if (errors.hasError()) {
                    return false;
                }

                try {
                    wait(ERROR_CHECK_INTERVAL_MILLIS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new InterruptedIOException(
                            "Interrupted while waiting for the ranges before " + rangeIx + " to complete");
                }
            }
            return true;
        }

        synchronized void markerCleared(int rangeIx) {
            completedRanges.set(rangeIx);
            completedUpToRange = Math.max(completedUpToRange, completedRanges.nextClearBit(completedUpToRange));
            notifyAll();
        }

        @Override
        public String toString() {
            return "[completed=%d, tracked=%s]".formatted(completedUpToRange, completedRanges);
        }
    }
}
