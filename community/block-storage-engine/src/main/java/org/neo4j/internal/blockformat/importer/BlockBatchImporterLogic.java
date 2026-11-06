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

import static java.lang.System.currentTimeMillis;
import static org.neo4j.collection.Dependencies.dependenciesOf;
import static org.neo4j.configuration.GraphDatabaseInternalSettings.strictly_prioritize_id_freelist;
import static org.neo4j.dbms.database.readonly.DatabaseReadOnlyChecker.writable;
import static org.neo4j.index.internal.gbptree.RecoveryCleanupWorkCollector.immediate;
import static org.neo4j.internal.batchimport.cache.NumberArrayFactories.auto;
import static org.neo4j.internal.batchimport.cache.idmapping.IdMappers.combineSkipListSorted;
import static org.neo4j.internal.blockformat.BlockNodeCursor.BlockCursorType.IMPORT;
import static org.neo4j.internal.blockformat.CursorAccessPatternTracer.NO_TRACING;
import static org.neo4j.internal.blockformat.Stores.blockStores;
import static org.neo4j.internal.blockformat.Stores.openOptions;
import static org.neo4j.internal.blockformat.importer.BlockImportLogicHelpers.assertResolvedSchemaCommands;
import static org.neo4j.internal.blockformat.metadata.TokenNamePartitioner.numberOfPartitions;
import static org.neo4j.internal.helpers.progress.ProgressMonitorFactory.mappedFraction;
import static org.neo4j.internal.schema.SchemaDescriptors.forAnyEntityTokens;
import static org.neo4j.io.ByteUnit.gibiBytes;
import static org.neo4j.io.ByteUnit.mebiBytes;
import static org.neo4j.io.IOUtils.closeAll;
import static org.neo4j.io.async.AsyncBlockAccessor.EMPTY_ASYNC_BLOCK_ACCESSOR;
import static org.neo4j.kernel.lifecycle.LifecycleAdapter.onShutdown;
import static org.neo4j.storageengine.api.TransactionIdStore.BASE_TX_COMMIT_TIMESTAMP;
import static org.neo4j.storageengine.api.TransactionIdStore.UNKNOWN_CONSENSUS_INDEX;

import java.io.Closeable;
import java.io.IOException;
import java.io.OutputStream;
import java.io.PrintStream;
import java.io.UncheckedIOException;
import java.nio.file.OpenOption;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;
import java.util.function.IntFunction;
import java.util.function.LongFunction;
import java.util.function.Predicate;
import org.eclipse.collections.api.factory.primitive.LongSets;
import org.eclipse.collections.api.factory.primitive.ObjectIntMaps;
import org.eclipse.collections.api.iterator.LongIterator;
import org.eclipse.collections.api.map.primitive.MutableObjectIntMap;
import org.eclipse.collections.api.set.ImmutableSet;
import org.eclipse.collections.api.set.primitive.LongSet;
import org.neo4j.batchimport.api.AdditionalInitialIds;
import org.neo4j.batchimport.api.Configuration;
import org.neo4j.batchimport.api.DetailedProgressReportBase;
import org.neo4j.batchimport.api.IndexConfig;
import org.neo4j.batchimport.api.IndexImporter;
import org.neo4j.batchimport.api.IndexImporterFactory;
import org.neo4j.batchimport.api.InputIterator;
import org.neo4j.batchimport.api.Monitor;
import org.neo4j.batchimport.api.input.Collector;
import org.neo4j.batchimport.api.input.Estimates;
import org.neo4j.batchimport.api.input.Input;
import org.neo4j.collection.Dependencies;
import org.neo4j.common.EntityType;
import org.neo4j.common.TokenNameLookup;
import org.neo4j.configuration.Config;
import org.neo4j.configuration.pagecache.ConfigurableIOBufferFactory;
import org.neo4j.counts.CountsUpdater;
import org.neo4j.internal.batchimport.BackgroundFlusher;
import org.neo4j.internal.batchimport.DefaultAdditionalIds;
import org.neo4j.internal.batchimport.OtherAffectedSchemaMonitors;
import org.neo4j.internal.batchimport.OtherAffectedSchemaMonitors.NodeLabelChecker;
import org.neo4j.internal.batchimport.SchemaMonitor;
import org.neo4j.internal.batchimport.SchemaMonitors;
import org.neo4j.internal.batchimport.cache.NumberArrayFactory;
import org.neo4j.internal.batchimport.cache.idmapping.IdMapper;
import org.neo4j.internal.batchimport.cache.idmapping.IdMappers;
import org.neo4j.internal.batchimport.cache.idmapping.IndexIdMapper;
import org.neo4j.internal.batchimport.cache.idmapping.cuckoo.CuckooIdMapper;
import org.neo4j.internal.batchimport.cache.idmapping.string.EncodingIdMapper;
import org.neo4j.internal.blockformat.BlockCachedStoreCursors;
import org.neo4j.internal.blockformat.BlockCommandReaderFactory;
import org.neo4j.internal.blockformat.BlockCommandSerialization;
import org.neo4j.internal.blockformat.BlockDatabaseLayout;
import org.neo4j.internal.blockformat.BlockFormatVersion;
import org.neo4j.internal.blockformat.BlockNodeCursor;
import org.neo4j.internal.blockformat.BlockStorageEngineFactory;
import org.neo4j.internal.blockformat.BlockStorageIndexingBehaviour;
import org.neo4j.internal.blockformat.BlockStoreVersions;
import org.neo4j.internal.blockformat.BlockTokenLengthValidator;
import org.neo4j.internal.blockformat.BlockX1IdGeneratorRebuilder;
import org.neo4j.internal.blockformat.DirectVectorStoreCreator;
import org.neo4j.internal.blockformat.ParallelUtils;
import org.neo4j.internal.blockformat.Stores;
import org.neo4j.internal.blockformat.VectorStoreHolderFactory;
import org.neo4j.internal.blockformat.WorkSyncRegisteringIdGeneratorFactory;
import org.neo4j.internal.blockformat.importer.ImporterSchemaManager.SchemaUpdates;
import org.neo4j.internal.blockformat.metadata.GBPTreeTokenStore;
import org.neo4j.internal.helpers.Format;
import org.neo4j.internal.helpers.progress.ProgressListener;
import org.neo4j.internal.helpers.progress.ProgressMonitorFactory;
import org.neo4j.internal.id.DefaultIdGeneratorFactory;
import org.neo4j.internal.id.IdGenerator;
import org.neo4j.internal.id.IdGeneratorFactory;
import org.neo4j.internal.id.IdSequence;
import org.neo4j.internal.kernel.api.TokenWrite;
import org.neo4j.internal.kernel.api.exceptions.schema.IllegalTokenNameException;
import org.neo4j.internal.schema.IndexDescriptor;
import org.neo4j.internal.schema.IndexType;
import org.neo4j.internal.schema.SchemaCache;
import org.neo4j.internal.schema.SchemaCommand;
import org.neo4j.io.ByteUnit;
import org.neo4j.io.IOUtils;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.pagecache.ExternallyManagedPageCache;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.io.pagecache.context.CursorContextFactory;
import org.neo4j.io.pagecache.impl.muninn.MuninnPageCache;
import org.neo4j.io.pagecache.impl.muninn.VersionStorage;
import org.neo4j.io.pagecache.tracing.DatabaseFlushEvent;
import org.neo4j.io.pagecache.tracing.FileFlushEvent;
import org.neo4j.io.pagecache.tracing.PageCacheTracer;
import org.neo4j.kernel.DatabaseCreationOptions;
import org.neo4j.kernel.KernelVersion;
import org.neo4j.kernel.api.index.IndexPopulator;
import org.neo4j.kernel.api.index.IndexProvidersAccess;
import org.neo4j.kernel.impl.api.index.IndexProviderMap;
import org.neo4j.kernel.impl.api.index.stats.IndexStatisticsStore;
import org.neo4j.kernel.lifecycle.Lifespan;
import org.neo4j.logging.InternalLog;
import org.neo4j.logging.internal.LogService;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.scheduler.Group;
import org.neo4j.scheduler.JobHandle;
import org.neo4j.scheduler.JobScheduler;
import org.neo4j.storageengine.api.CountsDelta;
import org.neo4j.storageengine.api.LogFilesInitializer;
import org.neo4j.storageengine.api.LogMetadataProvider;
import org.neo4j.storageengine.api.StandardConstraintRuleAccessor;
import org.neo4j.storageengine.util.IdGeneratorUpdatesWorkSync;
import org.neo4j.token.TokenHolders;
import org.neo4j.token.api.NamedToken;
import org.neo4j.token.api.TokenConstants;
import org.neo4j.util.Preconditions;

public class BlockBatchImporterLogic implements PageCacheSwitchListener, BlockBatchImportSteps {
    private static final double NODE_IMPORT_REGRESSION_REPORTING_THRESHOLD = 0.4;
    private static final double RELATIONSHIP_IMPORT_REGRESSION_REPORTING_THRESHOLD = 0.2;

    private static final int PROGRESS_INCREMENT_PER_RELATIONSHIP = 4;

    private final BlockDatabaseLayout databaseLayout;
    private final FileSystemAbstraction fileSystem;
    private final JobScheduler jobScheduler;
    private final Config dbConfig;
    private final PageCacheTracer pageCacheTracer;
    private final CursorContextFactory contextFactory;
    private final int numberOfWorkers;
    private final Configuration importConfiguration;
    private final LogService logService;
    private final InternalLog log;
    private final PrintStream progressOutput;
    private final boolean verboseProgressOutput;
    private final Collector badCollector;
    private final LogFilesInitializer logFilesInitializer;
    private Path temporaryArea;
    private final MemoryTracker memoryTracker;
    private final BlockStoreVersions supportedVersions;
    private final Monitor monitor;
    private final IndexProvidersAccess indexProvidersAccess;
    private final Function<Stores.Builder, Stores.Builder> storeCustomizations;
    private final IndexImporterFactory indexImporterFactory;
    private final IndexConfig indexConfig;
    private final List<PageCacheSwitchListener> externalPageCacheSwitchListeners = new ArrayList<>();
    private final LogMetadataProvider logMetadataProvider;
    private final DatabaseCreationOptions databaseCreationOptions;

    private DetailedProgressReportBase detailedProgressReport;
    private CustomizationHooks customizationHooks;
    private long importStart;
    private boolean importDone;
    private Estimates estimates;
    private PageCache pageCache;
    private Stores stores;
    private Completion nodeImportCompletion;
    private BlockCommandSerialization serialization;
    private BlockFormatVersion version;
    private IdMapper idMapper;
    private Input input;
    private ProgressMonitorFactory progressFactory;
    private BatchNodeInputs nodeIdInputs;
    private IndexImporter nodeLookupIndex;
    private IndexImporter relationshipLookupIndex;
    private BatchingTokens propertyTokens;
    private BatchingTokens labelTokens;
    private BatchingTokens relationshipTypeTokens;
    private ExternalProgressMonitor externalProgress;
    private IdGeneratorUpdatesWorkSync idUpdatesWorkSync;
    private NumberArrayFactory numberArrayFactory;
    private RelationshipsToImportLater relationshipsToImportLater;
    private CommandApplierFactory commandApplierFactory;
    private BatchingCounts countsUpdater;
    private RelationshipsToImportLater relationshipsToDeleteLater;
    private IndexingContext indexingContext;
    private NodeIdRange nodeIdRange;
    private JobHandle<?> detailedProgressReportJob = JobHandle.EMPTY;
    private final AtomicBoolean hasCapturedSomething = new AtomicBoolean(false);
    private final Path instrumentationDir;
    private BlockImportProfileRecorder profileRecorder;

    public BlockBatchImporterLogic(
            BlockDatabaseLayout databaseLayout,
            FileSystemAbstraction fileSystem,
            JobScheduler jobScheduler,
            Config dbConfig,
            PageCacheTracer pageCacheTracer,
            CursorContextFactory contextFactory,
            Configuration importConfiguration,
            LogService logService,
            LogFilesInitializer logFilesInitializer,
            IndexImporterFactory indexImporterFactory,
            PrintStream progressOutput,
            boolean verboseProgressOutput,
            Collector badCollector,
            MemoryTracker memoryTracker,
            AdditionalInitialIds additionalInitialIds,
            BlockStoreVersions supportedVersions,
            Monitor monitor,
            LogMetadataProvider logMetadataProvider,
            IndexProvidersAccess indexProvidersAccess,
            Function<Stores.Builder, Stores.Builder> storeCustomizations,
            DatabaseCreationOptions databaseCreationOptions) {
        this.jobScheduler = jobScheduler;
        this.dbConfig = dbConfig;
        this.instrumentationDir = BlockImportLogicHelpers.instrumentationDir(importConfiguration, dbConfig);
        this.pageCacheTracer = pageCacheTracer;
        this.contextFactory = contextFactory;
        this.numberOfWorkers = importConfiguration.maxNumberOfWorkerThreads();
        this.databaseLayout = databaseLayout;
        this.fileSystem = fileSystem;
        this.importConfiguration = importConfiguration;
        this.indexConfig = importConfiguration.indexConfig();
        this.logService = logService;
        this.log = logService.getUserLog(this.getClass());
        this.logFilesInitializer = logFilesInitializer;
        this.indexImporterFactory = indexImporterFactory;
        this.progressOutput = progressOutput;
        this.verboseProgressOutput = verboseProgressOutput;
        this.badCollector = badCollector;
        this.memoryTracker = memoryTracker;
        this.supportedVersions = supportedVersions;
        this.monitor = monitor;
        this.logMetadataProvider = logMetadataProvider;
        this.indexProvidersAccess = indexProvidersAccess;
        this.storeCustomizations = storeCustomizations;
        this.databaseCreationOptions = databaseCreationOptions;

        if (additionalInitialIds != DefaultAdditionalIds.EMPTY) {
            this.logMetadataProvider.setLastCommittedAndClosedTransactionId(
                    additionalInitialIds.lastCommittedTransactionId(),
                    additionalInitialIds.lastCommittedTransactionAppendIndex(),
                    logMetadataProvider.kernelVersion(),
                    BASE_TX_COMMIT_TIMESTAMP,
                    additionalInitialIds.lastCommittedTransactionLogByteOffset(),
                    additionalInitialIds.lastCommittedTransactionLogVersion(),
                    additionalInitialIds.lastAppendIndex(),
                    UNKNOWN_CONSENSUS_INDEX,
                    additionalInitialIds.lastCommittedBatchChecksum());
            this.logMetadataProvider.setCheckpointLogVersion(additionalInitialIds.checkpointLogVersion());
        }
    }

    public LogMetadataProvider logMetadataProvider() {
        return logMetadataProvider;
    }

    private BatchCollector.Configuration collectRelationshipsConfiguration() {
        return new BatchCollector.Configuration(
                numberOfWorkers,
                temporaryArea,
                64, // Number of nodes in each applier batch. Should preferably cover full page(s) in x1 store
                BatchCollector.Configuration.DEFAULT_SORTER_SIZE_SWITCH_FACTOR);
    }

    void addPageCacheSwitchListener(PageCacheSwitchListener listener) {
        externalPageCacheSwitchListeners.add(listener);
    }

    @Override
    public void initialize(Input input, CustomizationHooks customizationHooks) throws IOException {
        // This initialization will be mainly (or rather tuned) for the node import
        this.customizationHooks = customizationHooks;
        importStart = currentTimeMillis();
        importDone = false;

        if (customizationHooks.isInitialImport()) {
            BlockImportLogicHelpers.assertDatabaseIsNonExistent(fileSystem, databaseLayout);
        }

        this.temporaryArea = BlockImportLogicHelpers.createTemporaryArea(
                fileSystem, importConfiguration, databaseLayout.databaseDirectory());

        estimates = input.validateAndEstimate(
                new BlockPropertySizeCalculator(), importConfiguration.maxNumberOfWorkerThreads());

        var detailedProgressReportInterval = monitor.detailedProgressReportIntervalMillis();
        detailedProgressReport = new DetailedProgressReportBase(
                estimates.numberOfNodes(), estimates.numberOfRelationships(), detailedProgressReportInterval > 0);

        long maxPageCacheSize = calculateMaxPageCacheSize(input, estimates, importConfiguration.maxOffHeapMemory());

        @SuppressWarnings("resource")
        var providedPageCache = importConfiguration.providedPageCache();
        this.pageCache = providedPageCache == null
                ? instantiatePageCache(
                        Math.min(maxPageCacheSize, gibiBytes(2)),
                        memoryTracker,
                        pageCacheTracer,
                        dbConfig,
                        fileSystem,
                        jobScheduler)
                : providedPageCache;
        openStores();

        stores.x1Store.idGenerator().setHighId(customizationHooks.firstIncrementalNodeId());
        stores.relationshipIdMapStore
                .idGenerator()
                .setHighId(customizationHooks.firstIncrementalMappedRelationshipId());

        printGlobalImportStats(estimates, pageCache);
        monitor.started();

        var kernelVersion = logMetadataProvider.kernelVersion();
        serialization = BlockCommandReaderFactory.INSTANCE.get(kernelVersion);
        version = stores.layoutVersion().latestSupportedVersion(kernelVersion);
        stores.layoutVersion().assertValidVersion(version);

        nodeIdInputs = new BatchNodeInputs(pageCache, temporaryArea, stores.openOptions);
        progressFactory = ProgressMonitorFactory.textual(progressOutput, true, 10, 5, 20);

        input = BlockImportLogicHelpers.inputWithResolveSchemaCommands(input, stores, contextFactory, memoryTracker);
        customizationHooks
                .hardwareValidator()
                .validateFor(assertResolvedSchemaCommands(input.schemaCommandSource()), estimates);

        var schemaUpdates = BlockImportLogicHelpers.createSchemaUpdates(
                assertResolvedSchemaCommands(input.schemaCommandSource()),
                stores.schemaCache,
                estimates,
                new PrintStream(OutputStream.nullOutputStream()));

        // Main operations taking time are:
        // - node import
        // - converting relationships to intermediary format
        // - relationship import
        // - indexing creation / constraint validation
        //
        // The relationship tasks takes roughly the same amount of time and so that's the *2 for relationship progress
        // in the external progress
        externalProgress = new ExternalProgressMonitor(
                estimates.numberOfNodes()
                        + (BlockImportLogicHelpers.relationshipProgressTotal(estimates) * 2)
                        + schemaUpdates.estimateTotal(),
                monitor);
        if (importConfiguration.captureProfile()) {
            profileRecorder = BlockImportProfileRecorder.create(
                    fileSystem, importConfiguration, log, instrumentationDir, jobScheduler);
            profileRecorder.runProfile();
        }

        reportDetailedProgressReport();
        if (detailedProgressReportInterval > 0) {
            detailedProgressReportJob = jobScheduler.scheduleRecurring(
                    Group.DATA_COLLECTOR,
                    this::reportDetailedProgressReport,
                    detailedProgressReportInterval,
                    detailedProgressReportInterval,
                    TimeUnit.MILLISECONDS);
        }

        // Mark initialized
        this.input = input;
    }

    private void reportDetailedProgressReport() {
        if (detailedProgressReport != null) {
            monitor.detailedProgressReport(detailedProgressReport.snapshot());
        }
    }

    static long calculateMaxPageCacheSize(Input input, Estimates estimates, long maxOffHeapMemory) {
        long estimatedIdMapperMemoryUsage;
        if (IdMappers.USE_CUCKOO_MAPPER) {
            estimatedIdMapperMemoryUsage = CuckooIdMapper.estimateMemory(estimates.numberOfNodes());
        } else {
            estimatedIdMapperMemoryUsage = (long) (EncodingIdMapper.estimateMemory(
                            estimates.numberOfNodes(), input.groups().size())
                    * 1.1D);
        }
        return Math.max(maxOffHeapMemory - estimatedIdMapperMemoryUsage, maxOffHeapMemory / 2);
    }

    private void openStores() throws IOException {
        idUpdatesWorkSync = new IdGeneratorUpdatesWorkSync(true);
        final IdGeneratorFactory idGeneratorFactory = new WorkSyncRegisteringIdGeneratorFactory(
                customizationHooks.isInitialImport()
                        ? new BlockImportIdGeneratorFactory(
                                fileSystem, pageCacheTracer, databaseLayout.getDatabaseName())
                        : new DefaultIdGeneratorFactory(
                                fileSystem,
                                immediate(),
                                true,
                                pageCacheTracer,
                                databaseLayout.getDatabaseName(),
                                true,
                                true,
                                null),
                idUpdatesWorkSync);

        var storeBuilder = blockStores(fileSystem, databaseLayout, pageCache, supportedVersions, logMetadataProvider)
                .with(VectorStoreHolderFactory.defaultWith(DirectVectorStoreCreator.of(() -> stores.vectorStores)))
                .with(contextFactory)
                .with(idGeneratorFactory)
                .withMultiWritesAllowed()
                .with(Dependencies.dependenciesOf(VersionStorage.EMPTY_STORAGE))
                .with(Config.newBuilder()
                        .fromConfig(dbConfig)
                        .set(strictly_prioritize_id_freelist, false)
                        .build())
                .with(dependenciesOf(VersionStorage.EMPTY_STORAGE))
                .with(databaseCreationOptions)
                .with(jobScheduler);
        stores = storeCustomizations.apply(storeBuilder).build();
        stores.start();
        stores.reloadSchemaCacheUnchecked();
        propertyTokens =
                new BatchingTokens(stores.propertyKeyTokenStore, logMetadataProvider.kernelVersion(), contextFactory);
        labelTokens = new BatchingTokens(stores.labelTokenStore, logMetadataProvider.kernelVersion(), contextFactory);
        relationshipTypeTokens = new BatchingTokens(
                stores.relationshipTypeTokenStore, logMetadataProvider.kernelVersion(), contextFactory);
        detailedProgressReport.setTokenNameLookup(tokenNameLookup(propertyTokens, labelTokens, relationshipTypeTokens));

        numberArrayFactory = auto(fileSystem, temporaryArea, log);

        nodeLookupIndex = getOrCreateLookupIndexImporter(
                EntityType.NODE, indexConfig.createLabelIndex(), customizationHooks.isInitialImport());
        relationshipLookupIndex = getOrCreateLookupIndexImporter(
                EntityType.RELATIONSHIP, indexConfig.createRelationshipIndex(), customizationHooks.isInitialImport());
        commandApplierFactory = new CommandApplierFactory(stores, logMetadataProvider.kernelVersion());
        countsUpdater = new BatchingCounts(stores, contextFactory.create("counts"));
    }

    @Override
    public void beforeFlushPageCache() throws IOException {
        closeLookupsCountsAndTokenStores();
    }

    @Override
    public void beforeClosePageCache() throws IOException {
        try (CursorContext context = contextFactory.create("beforeClosePageCache")) {
            stores.checkpoint(DatabaseFlushEvent.NULL, EMPTY_ASYNC_BLOCK_ACCESSOR, context);
        }
        stores.close();
    }

    @Override
    public void afterSwitchPageCache(PageCache pageCache) throws IOException {
        this.pageCache = pageCache;
        openStores();
    }

    private void switchToRelationshipImportPageCacheAndStores(NodeIdRange nodeIdRange, boolean closeIdMapper)
            throws IOException {
        endNodeImport(closeIdMapper);

        //noinspection resource
        if (importConfiguration.providedPageCache() != null) {
            return;
        }

        beforeFlushPageCache();
        for (var listener : externalPageCacheSwitchListeners) {
            listener.beforeFlushPageCache();
        }
        pageCache.flushAndForce(DatabaseFlushEvent.NULL);
        beforeClosePageCache();
        for (var listener : externalPageCacheSwitchListeners) {
            listener.beforeClosePageCache();
        }
        pageCache.close();

        long reservedOffHeapMemory = calculateNodeTempDataCacheSize(nodeIdRange.numNodesPerRange());
        if (!closeIdMapper) {
            reservedOffHeapMemory +=
                    BlockImportLogicHelpers.calculateIdMapperOffHeapMemory(idMapper, stores.x1Store.getHighId());
        }

        long largePageCacheSize = importConfiguration.maxOffHeapMemory() - reservedOffHeapMemory;
        this.pageCache = instantiatePageCache(
                largePageCacheSize, memoryTracker, pageCacheTracer, dbConfig, fileSystem, jobScheduler);
        printlnVerbose(
                "Switched to bigger page cache for relationship import %s",
                ByteUnit.bytesToStringWithoutScientificNotation(pageCache.maxCachedPages() * pageCache.pageSize()));
        openStores();
        var externallyManagedPageCache = new ExternallyManagedPageCache(pageCache);
        for (var listener : externalPageCacheSwitchListeners) {
            listener.afterSwitchPageCache(externallyManagedPageCache);
        }
    }

    static long calculateNodeTempDataCacheSize(long numberOfNodes) {
        return numberOfNodes * (NodeRelationshipData.CACHE_SIZE_PER_NODE + NodeRangeData.SIZE_PER_NODE);
    }

    void endNodeImport(boolean closeIdMapper) throws IOException {
        nodeIdInputs.close();
        nodeIdInputs = null;
        if (closeIdMapper) {
            idMapper.close();
            idMapper = null;
        }
        nodeImportCompletion.run();
    }

    private void printlnVerbose(String format, Object... params) {
        if (verboseProgressOutput) {
            progressOutput.printf(format + "%n", params);
        }
    }

    ProgressMonitorFactory progressMonitorFactory() {
        return progressFactory;
    }

    /**
     * For e.g. incremental import there's a relationship between its IdMapper and SchemaMonitors and
     * the simplest way to loosen that relationship is to instantiate the IdMapper sort of lazily.
     */
    private void ensureIdMapperInstantiated() throws IOException {
        if (idMapper != null) {
            return;
        }

        long idMapperMaxOffHeapMemory =
                Math.max(importConfiguration.maxOffHeapMemory() - pageCache.maxCachedPages() * pageCache.pageSize(), 0);
        idMapper = customizationHooks.idMapper(
                input,
                estimates,
                importConfiguration,
                numberArrayFactory,
                limitOffHeapMemory(memoryTracker, idMapperMaxOffHeapMemory),
                nodeIdInputs,
                this::indexingContext);
    }

    @Override
    public void importSchema() throws IOException {
        importSchema(ImporterSchemaManager.ALLOCATE_NEW);
    }

    public ImporterSchemaManager.SchemaResults importSchema(
            ImporterSchemaManager.SchemaRuleIdAllocation schemaRuleIdAllocation) throws IOException {
        return importSchema(schemaRuleIdAllocation, assertResolvedSchemaCommands(input.schemaCommandSource()), true);
    }

    public ImporterSchemaManager.SchemaResults importSchema(
            ImporterSchemaManager.SchemaRuleIdAllocation schemaRuleIdAllocation,
            List<SchemaCommand> schemaCommands,
            boolean failOnErrors)
            throws IOException {
        if (schemaCommands.isEmpty()) {
            return new ImporterSchemaManager.SchemaResults(
                    0, 0, 0, 0, false, Collections.emptyMap(), Collections.emptyMap());
        }

        // pre generate tokens used in indexes/constraints just in case none of the data actually contains these tokens
        IOUtils.closeAll(nodeLookupIndex, relationshipLookupIndex);
        nodeLookupIndex = null;
        relationshipLookupIndex = null;

        var schemaUpdates = BlockImportLogicHelpers.createSchemaUpdatesAndTokens(
                schemaCommands,
                stores.schemaCache,
                labelTokens,
                relationshipTypeTokens,
                propertyTokens,
                estimates,
                progressOutput);

        var result = executeSchemaCommands(schemaRuleIdAllocation, schemaUpdates, failOnErrors);
        nodeLookupIndex = getOrCreateLookupIndexImporter(EntityType.NODE, false);
        relationshipLookupIndex = getOrCreateLookupIndexImporter(EntityType.RELATIONSHIP, false);
        return result;
    }

    @Override
    public void importNodes() throws IOException {
        try (var schemaMonitors = schemaMonitors(EntityType.NODE)) {
            importNodes(schemaMonitors);
        }
    }

    public void importNodes(SchemaMonitors schemaMonitors) throws IOException {
        importNodes(schemaMonitors, (workerId, schemaMonitor) -> newNodeDataApplier(true, schemaMonitor));
    }

    public SchemaMonitors schemaMonitors(EntityType entityType) throws IOException {
        return schemaMonitors(entityType, this::storeBackedNodeLabelChecker);
    }

    /**
     * @param relationshipNodeLabelCheckerFactory factory for the {@link NodeLabelChecker} used to check
     * relationship endpoint label constraints, or {@link NodeLabelChecker#DISABLED_NODE_CHECKER_FACTORY}
     * for callers enforcing those constraints elsewhere.
     */
    public SchemaMonitors schemaMonitors(
            EntityType entityType, IntFunction<NodeLabelChecker> relationshipNodeLabelCheckerFactory)
            throws IOException {
        if (entityType == EntityType.NODE) {
            ensureIdMapperInstantiated();
        }

        // If there's' any constraint, or if there's any index except LOOKUP indexes and those managed by the IdMapper
        // then we need to use the real OtherAffectedSchemaMonitors
        if (!needsSchemaMonitoring(entityType)) {
            return SchemaMonitors.NO_SCHEMA;
        }

        IntFunction<NodeLabelChecker> nodeLabelCheckerFactory =
                switch (entityType) {
                    case NODE -> NodeLabelChecker.DISABLED_NODE_CHECKER_FACTORY;
                    case RELATIONSHIP -> relationshipNodeLabelCheckerFactory;
                };

        return instantiateOtherAffectedSchemaMonitors(entityType, nodeLabelCheckerFactory);
    }

    public NodeLabelChecker storeBackedNodeLabelChecker(int workerId) {
        return StoreBackedNodeLabelChecker.of(
                stores, memoryTracker, contextFactory.create("node-label-checker-" + workerId));
    }

    private boolean needsSchemaMonitoring(EntityType entityType) {
        return BlockImportLogicHelpers.needsSchemaMonitoring(
                stores.schemaCache, entityType, indexesManagedByIdMapper(entityType));
    }

    private Predicate<IndexDescriptor> indexesManagedByIdMapper(EntityType entityType) {
        if (entityType == EntityType.NODE && idMapper instanceof IndexIdMapper indexIdMapper) {
            final var excludedIndexes = indexIdMapper.indexDescriptors(true);
            return ix -> excludedIndexes.contains(ix) || indexConfig.isExcludedFromPopulating(ix);
        } else {
            return indexConfig::isExcludedFromPopulating;
        }
    }

    OtherAffectedSchemaMonitors instantiateOtherAffectedSchemaMonitors(
            EntityType entityType, IntFunction<NodeLabelChecker> nodeLabelCheckerFactory) throws IOException {
        @SuppressWarnings("resource")
        final var indexing = indexingContext();
        return BlockImportLogicHelpers.instantiateOtherAffectedSchemaMonitors(
                fileSystem,
                indexing,
                entityType,
                jobScheduler,
                importConfiguration,
                dbConfig,
                indexesManagedByIdMapper(entityType),
                calculateIndexPopulationConfiguration(entityType),
                nodeLabelCheckerFactory);
    }

    /**
     * This calculation is designed to potentially limit the max amount of heap memory that index data buffering
     * can occupy during import. What factors in are:
     * <ul>
     *     <li>number of indexes (of the given entity type)</li>
     *     <li>number of worker threads</li>
     *     <li>index population buffer count amplification (e.g. number of shards)</li>
     * </ul>
     * Each of these buffers has an empirically observed rough worst-case of 6x that of the serialized buffer size.
     * So the calculation is about not letting max amount of this memory to take more than 1/3 of the max heap or so.
     */
    private IndexPopulator.Configuration calculateIndexPopulationConfiguration(EntityType entityType) {
        return BlockImportLogicHelpers.calculateIndexPopulationConfiguration(
                stores.schemaCache,
                entityType,
                importConfiguration,
                numberOfWorkers,
                dbConfig,
                progressOutput,
                verboseProgressOutput);
    }

    BatchNodeWorker.DataApplier newNodeDataApplier(boolean ignoreX1NodeCreate, SchemaMonitor schemaMonitor) {
        // In the typical case progress is reported by the "entity visitor", not the applier.
        // This results in a more accurate progress (i.e. progressing through the input even for entities
        // that ends up not being applied). However, for distributed "slave" mode appliers needs to report progress
        // since the entity visitor is actually run somewhere else.
        return newNodeDataApplier(ignoreX1NodeCreate, schemaMonitor, ProgressListener.NONE);
    }

    BatchNodeWorker.DataApplier newNodeDataApplier(
            boolean ignoreX1NodeCreate, SchemaMonitor schemaMonitor, ProgressListener progress) {
        return new BatchNodeWorker.DataApplier(
                serialization,
                version,
                stores,
                nodeLookupIndex,
                relationshipLookupIndex,
                commandApplierFactory,
                relationshipsToDeleteLater,
                countsUpdater,
                idUpdatesWorkSync,
                ignoreX1NodeCreate,
                schemaMonitor,
                contextFactory,
                memoryTracker,
                progress);
    }

    public BatchNodeWorker.NodeContext importNodes(
            SchemaMonitors schemaMonitors, BatchNodeWorker.NodeDataApplierFactory dataApplierFactory)
            throws IOException {
        detailedProgressReport.nodeTimer().start();
        ensureIdMapperInstantiated();
        if (estimates.containsNodeUpdates()) {
            relationshipsToDeleteLater = new RelationshipsToImportLater(
                    fileSystem,
                    temporaryArea.resolve("deletions"),
                    serialization.versionCustomizations(),
                    NodeIdRange.singleRange(Long.MAX_VALUE),
                    importConfiguration.intermediaryBufferSize(),
                    memoryTracker);
        }
        var context = new BatchNodeWorker.NodeContext(new ImportError(log));

        if (estimates.containsNodeUpdates()) {
            // If the incremental data contains updates we're going to be updating existing nodes, and
            // we don't know the order in which they are provided, or rather a good assumption is that they
            // won't be ordered in internal node ID order. Therefor go through the updates nodes and bucket-sort
            // them based on their (looked up) node ID, and import them bucket by bucket.

            var nodeIdRange = NodeIdRange.fromPageCacheSize(
                    pageCache.maxCachedPages() * pageCache.pageSize(),
                    stores.x1Store.getHighId(),
                    0,
                    2,
                    pageCache.pagePayloadSize(stores.openOptions));
            printlnVerbose("Range data for intermediary node conversion: %s", nodeIdRange);
            var updatedNodes = new NodesToImportLater(
                    fileSystem,
                    temporaryArea.resolve("updated-nodes"),
                    serialization.versionCustomizations(),
                    nodeIdRange,
                    input.groups(),
                    importConfiguration.intermediaryBufferSize(),
                    memoryTracker);
            var createdNodes = new NodesToImportLater(
                    fileSystem,
                    temporaryArea.resolve("created-nodes"),
                    serialization.versionCustomizations(),
                    NodeIdRange.singleRange(Long.MAX_VALUE),
                    input.groups(),
                    importConfiguration.intermediaryBufferSize(),
                    memoryTracker);
            convertNodesToIntermediaryFormat(updatedNodes, createdNodes);
            var updates = updatedNodes.readAll();
            var creations = createdNodes.readAll();
            long count = updatedNodes.count() + createdNodes.count();
            importNodes(schemaMonitors, dataApplierFactory, context, count, updates, creations);
        } else {
            importNodes(
                    schemaMonitors,
                    dataApplierFactory,
                    context,
                    estimates.numberOfNodes(),
                    input.nodes(badCollector).iterator());
        }

        // Compare notes with schema monitors
        LongSet otherViolatingNodes;
        try (var progress = !schemaMonitors.affectedIndexes().isEmpty()
                ? progressFactory.singlePart("Complete indexes", 1_000)
                : ProgressListener.NONE) {
            otherViolatingNodes = schemaMonitors.validate(badCollector, mappedFraction(progress, 0.7f));
            idMapper.prepare(nodeIdInputs, badCollector, progressFactory, otherViolatingNodes);
            schemaMonitors.writeToTarget(null, LongSets.immutable.empty(), mappedFraction(progress, 0.3f));
        }

        // Delete duplicate/violating entities
        deleteNodes(
                combineSkipListSorted(idMapper.leftOverDuplicateNodesIds(), otherViolatingNodes),
                dataApplierFactory,
                schemaMonitors);

        postImportNodes(context.hasExternallyChosenActualIds());

        detailedProgressReport.nodeTimer().end();
        progressOutput.printf(
                "Imported %s nodes in %s%n",
                detailedProgressReport.nodeStats().snapshot(),
                Format.duration(detailedProgressReport.nodeTimer().snapshot().toMillis()));
        reportDetailedProgressReport();
        return context;
    }

    private void importNodes(
            SchemaMonitors schemaMonitors,
            BatchNodeWorker.NodeDataApplierFactory dataApplierFactory,
            BatchNodeWorker.NodeContext context,
            long numberOfNodes,
            InputIterator... nodesToImport)
            throws IOException {
        try (var pageCacheFlusher =
                        new BackgroundFlusher(pageCache, 0, importConfiguration.sequentialBackgroundFlushing());
                ImportPerformanceInstrumentation nodeInstrumentation = importConfiguration.enableInstrumentation()
                        ? new ReportingImportPerformanceInstrumentation(
                                "node-import",
                                jobScheduler,
                                detailedProgressReport.nodeTimer(),
                                instrumentationDir,
                                fileSystem,
                                hasCapturedSomething,
                                NODE_IMPORT_REGRESSION_REPORTING_THRESHOLD,
                                verboseProgressOutput,
                                importConfiguration.instrumentationCaptureJFRs(),
                                importConfiguration.instrumentationCaptureThreadDumps())
                        : ImportPerformanceInstrumentation.NO_INSTRUMENTATION;
                var importProgress = progressFactory.singlePart(
                        "Importing nodes",
                        numberOfNodes,
                        new WrappedExternalProgressMonitor(externalProgress.next(), nodeInstrumentation))) {
            pageCacheFlusher.resume();
            for (InputIterator nodes : nodesToImport) {
                try (nodes) {
                    List<Callable<Void>> tasks = new ArrayList<>();
                    for (var i = 0; i < numberOfWorkers; i++) {
                        tasks.add(new BatchNodeWorker(
                                i,
                                context,
                                idMapper,
                                nodeIdInputs,
                                propertyTokens,
                                labelTokens,
                                stores,
                                contextFactory,
                                nodes,
                                badCollector,
                                importProgress,
                                schemaMonitors,
                                detailedProgressReport,
                                dataApplierFactory,
                                importConfiguration));
                    }
                    ParallelUtils.runAllTasks("Import Nodes", tasks);
                }
            }
        }
    }

    private void convertNodesToIntermediaryFormat(NodesToImportLater updatedNodes, NodesToImportLater createdNodes)
            throws IOException {
        try (var progress =
                        progressFactory.singlePart("Convert nodes to intermediary format", estimates.numberOfNodes());
                var inputNodes = input.nodes(badCollector).iterator()) {
            List<Callable<Void>> tasks = new ArrayList<>();
            for (int i = 0; i < numberOfWorkers; i++) {
                int workerId = i;
                Callable<Void> task = () -> {
                    try (var writer = new IntermediaryNodeFormatConverter(
                                    workerId,
                                    updatedNodes,
                                    createdNodes,
                                    idMapper,
                                    labelTokens,
                                    propertyTokens,
                                    badCollector,
                                    progress,
                                    importConfiguration);
                            var chunk = inputNodes.newChunk()) {
                        while (inputNodes.next(chunk)) {
                            //noinspection StatementWithEmptyBody
                            while (chunk.next(writer)) {
                                // just loop through them
                            }
                        }
                    }
                    return null;
                };
                tasks.add(task);
            }
            ParallelUtils.runAllTasks("Convert nodes to interim.format", tasks);
        }
    }

    void postImportNodes(boolean hasExternallyChosenNodeIds) {
        stores.x1Store.idGenerator().markHighestWrittenAtHighId();
        nodeImportCompletion = hasExternallyChosenNodeIds
                ? new BlockX1IdGeneratorRebuilder(
                        fileSystem,
                        pageCache,
                        databaseLayout,
                        dbConfig,
                        stores,
                        progressFactory,
                        pageCacheTracer,
                        contextFactory)
                : Completion.EMPTY;
    }

    @Override
    public void prepareRelationshipImport() throws IOException {
        detailedProgressReport.relationshipTimer().start();
        nodeIdRange = calculateNodeIdRange();
        printlnVerbose("Range partitioning on node ID: %s", nodeIdRange);
        if (nodeIdRange.hasMultipleRanges()) {
            printlnVerbose("Each range completion is marked with a `-` character in the progress");
            printlnVerbose("Range splitting into sub-ranges marks splits with a '|' character in the progress");
        }

        boolean closeIdMapper = false;
        if (nodeIdRange.hasMultipleRanges()) {
            relationshipsToImportLater = convertToIntermediaryRelationshipFormat(
                    input.relationships(badCollector).iterator(), nodeIdRange);
            // We're now done with the IdMapper due to eagerly bucket-sorting all relationship data based
            // on their internal node IDs.
            closeIdMapper = true;
        }
        if (estimates.numberOfRelationships() > 0) {
            switchToRelationshipImportPageCacheAndStores(nodeIdRange, closeIdMapper);
        }
    }

    @Override
    public void importRelationships() throws IOException {
        try (var schemaMonitors = schemaMonitors(EntityType.RELATIONSHIP)) {
            importRelationships(schemaMonitors);
        }
    }

    public void importRelationships(SchemaMonitors schemaMonitors) throws IOException {
        importRelationships(schemaMonitors, this::newRelationshipDataApplier, NodeApplyLocking.NodeApplyLocker::new);
    }

    public void importRelationships(
            SchemaMonitors schemaMonitors,
            BatchRelationshipsWorker.RelationshipDataApplierFactory dataApplierFactory,
            LongFunction<NodeApplyLocking> nodeLockingFactory)
            throws IOException {
        // for relationship import we compare performance in the difference phases (sort and apply) to themselves to
        // get a more accurate performance instrumentation
        int relationshipPhaseCount = 2;
        detailedProgressReport.relationshipTimer().start();
        InputIterator relationships = null;
        var collectorConfiguration = collectRelationshipsConfiguration();
        progressOutput.printf("  using configuration:%s%n", collectorConfiguration);
        var x1Warmer = nodeIdRange.hasMultipleRanges()
                ? new X1Warmer(stores, pageCache, contextFactory, jobScheduler)
                : X1Warmer.EMPTY;
        ImportPerformanceInstrumentation relationshipInstrumentation = importConfiguration.enableInstrumentation()
                ? new ReportingImportPerformanceInstrumentation(
                        "relationship-import",
                        jobScheduler,
                        detailedProgressReport.relationshipTimer(),
                        instrumentationDir,
                        fileSystem,
                        hasCapturedSomething,
                        RELATIONSHIP_IMPORT_REGRESSION_REPORTING_THRESHOLD,
                        verboseProgressOutput,
                        importConfiguration.instrumentationCaptureJFRs(),
                        importConfiguration.instrumentationCaptureThreadDumps(),
                        relationshipPhaseCount)
                : ImportPerformanceInstrumentation.NO_INSTRUMENTATION;
        WrappedExternalProgressMonitor wrappedExternalProgressMonitor =
                new WrappedExternalProgressMonitor(externalProgress.next(), relationshipInstrumentation);
        try (relationshipInstrumentation;
                var importProgress = progressFactory.singlePart(
                        "Importing relationships",
                        BlockImportLogicHelpers.relationshipProgressTotal(estimates),
                        wrappedExternalProgressMonitor);
                var pageCacheFlusher =
                        new BackgroundFlusher(pageCache, 0, importConfiguration.sequentialBackgroundFlushing());
                var collector = new BatchCollector(
                        fileSystem,
                        pageCache,
                        collectorConfiguration,
                        logService,
                        stores.x1Store.getHighId(),
                        stores.openOptions,
                        nodeIdRange,
                        numberArrayFactory,
                        x1Warmer,
                        pageCacheFlusher,
                        nodeLockingFactory.apply(stores.x1Store.getHighId()),
                        wrappedExternalProgressMonitor,
                        verboseProgressOutput);
                var relationshipIdAllocator = new SingleIdAllocator(stores.relationshipIdMapStore.idGenerator())) {
            for (int rangeIndex = 0; rangeIndex < nodeIdRange.numRanges(); rangeIndex++) {
                if (rangeIndex > 0) {
                    pageCacheFlusher.resumeSingle();
                }
                var roundRange = nodeIdRange.range(rangeIndex);
                collector.initializeRange(rangeIndex);
                if (relationships != null) {
                    relationships.close();
                }
                relationships = nodeIdRange.hasMultipleRanges()
                        ? relationshipsToImportLater.read(rangeIndex)
                        : input.relationships(badCollector).iterator();
                if (verboseProgressOutput && rangeIndex > 0) {
                    importProgress.mark('-');
                }
                var tasks = new ArrayList<Callable<Void>>();
                for (var i = 0; i < numberOfWorkers; i++) {
                    tasks.add(new BatchRelationshipsWorker(
                            i,
                            idMapper,
                            relationshipIdAllocator,
                            collector,
                            propertyTokens,
                            relationshipTypeTokens,
                            stores,
                            relationships,
                            contextFactory,
                            badCollector,
                            importProgress,
                            memoryTracker,
                            schemaMonitors,
                            roundRange,
                            relationshipsToImportLater,
                            detailedProgressReport,
                            dataApplierFactory,
                            importConfiguration));
                }
                ParallelUtils.runAllTasks("Import relationships", tasks);
                collector.endRange();
            }
        } finally {
            if (relationships != null) {
                relationships.close();
            }
        }

        // Compare notes with schema monitors
        LongSet otherViolatingRelationships;
        try (var progress = !schemaMonitors.affectedIndexes().isEmpty()
                ? progressFactory.singlePart("Complete indexes", 1_000)
                : ProgressListener.NONE) {
            otherViolatingRelationships = schemaMonitors.validate(badCollector, mappedFraction(progress, 0.7f));
            schemaMonitors.writeToTarget(null, LongSets.immutable.empty(), mappedFraction(progress, 0.3f));
        }

        // Delete violating entities
        deleteRelationships(otherViolatingRelationships, dataApplierFactory, schemaMonitors);
        reportDetailedProgressReport();

        detailedProgressReport.relationshipTimer().end();
        progressOutput.printf(
                "Imported %s relationships in %s%n",
                detailedProgressReport.relationshipStats().snapshot(),
                Format.duration(
                        detailedProgressReport.relationshipTimer().snapshot().toMillis()));
    }

    private NodeIdRange calculateNodeIdRange() {
        if (importConfiguration.forcedNumberOfNodeIdRanges() != -1) {
            return NodeIdRange.fromNumRanges(
                    stores.x1Store.getHighId(), importConfiguration.forcedNumberOfNodeIdRanges());
        }

        long idMapperMemory =
                BlockImportLogicHelpers.calculateIdMapperOffHeapMemory(idMapper, stores.x1Store.getHighId());
        int payloadSize = pageCache.pagePayloadSize(stores.openOptions);

        // If we can do relationship import in one range w/ a page cache co-existing w/ the ID mapper
        // then we can skip the conversion to intermediary format, otherwise we have to do the conversion
        // to get an efficient page cache access (and in this case space-wise it's better to do at least two ranges
        // so that we can prune temp data along the way between ranges).
        var nodeIdRangeWithCoexistingIdMapper = NodeIdRange.fromPageCacheSize(
                importConfiguration.maxOffHeapMemory()
                        - idMapperMemory
                        - calculateNodeTempDataCacheSize(estimates.numberOfNodes()),
                stores.x1Store.getHighId(),
                BlockImportLogicHelpers.estimateRelationshipTempDataSize(estimates, true),
                1,
                payloadSize);
        if (!nodeIdRangeWithCoexistingIdMapper.hasMultipleRanges()
                && (relationshipsToDeleteLater == null || relationshipsToDeleteLater.count() == 0)) {
            return nodeIdRangeWithCoexistingIdMapper;
        }
        return NodeIdRange.fromPageCacheSize(
                importConfiguration.maxOffHeapMemory(),
                stores.x1Store.getHighId(),
                BlockImportLogicHelpers.estimateRelationshipTempDataSize(estimates, false),
                2,
                payloadSize);
    }

    BatchRelationshipsWorker.DataApplier newRelationshipDataApplier(
            int workerId, ProgressListener progress, SchemaMonitor schemaMonitor) {
        return new BatchRelationshipsWorker.DataApplier(
                stores,
                serialization,
                version,
                commandApplierFactory,
                idUpdatesWorkSync,
                relationshipLookupIndex,
                countsUpdater,
                memoryTracker,
                schemaMonitor,
                contextFactory,
                customizationHooks.lazilyCreateNodes(),
                progress);
    }

    private RelationshipsToImportLater convertToIntermediaryRelationshipFormat(
            InputIterator relationships, NodeIdRange nodeIdRange) throws IOException {
        var relationshipToImportLater = new RelationshipsToImportLater(
                fileSystem,
                temporaryArea.resolve("rels-for-later"),
                serialization.versionCustomizations(),
                nodeIdRange,
                importConfiguration.intermediaryBufferSize(),
                memoryTracker);
        long deletionsCount = relationshipsToDeleteLater != null ? relationshipsToDeleteLater.count() : 0;
        try (var progress = progressFactory.singlePart(
                "Dividing relationships into ranges based on their node IDs",
                BlockImportLogicHelpers.relationshipProgressTotal(estimates) + deletionsCount * 2,
                externalProgress.next())) {
            if (relationshipsToDeleteLater != null) {
                try (var deletions = relationshipsToDeleteLater.read(0)) {
                    BlockImportLogicHelpers.writeRelationships(
                            deletions,
                            relationshipToImportLater,
                            progress,
                            PROGRESS_INCREMENT_PER_RELATIONSHIP,
                            idMapper,
                            relationshipTypeTokens,
                            propertyTokens,
                            badCollector,
                            importConfiguration);
                }
            }
            try (relationships) {
                BlockImportLogicHelpers.writeRelationships(
                        relationships,
                        relationshipToImportLater,
                        progress,
                        PROGRESS_INCREMENT_PER_RELATIONSHIP,
                        idMapper,
                        relationshipTypeTokens,
                        propertyTokens,
                        badCollector,
                        importConfiguration);
            }
        }
        return relationshipToImportLater;
    }

    private ImporterSchemaManager.SchemaResults executeSchemaCommands(
            ImporterSchemaManager.SchemaRuleIdAllocation schemaRuleIdAllocation,
            SchemaUpdates schemaUpdates,
            boolean failOnErrors)
            throws IOException {
        if (!schemaUpdates.hasChanges()) {
            return null;
        }

        stores.reloadSchemaCacheUnchecked();
        try {
            return BlockImportLogicHelpers.executeSchemaCommands(
                    stores,
                    schemaUpdates,
                    indexConfig,
                    tokenHolders -> new ImporterSchemaManager(
                            dbConfig,
                            fileSystem,
                            databaseLayout,
                            stores,
                            tokenHolders,
                            contextFactory,
                            indexImporterFactory,
                            context -> new PartitionedConstraintValidator(
                                    stores,
                                    context.tokenHolders(),
                                    context.contextFactory(),
                                    context.memoryTracker(),
                                    numberOfWorkers,
                                    context.badCollector()),
                            pageCache,
                            logMetadataProvider,
                            jobScheduler,
                            pageCacheTracer,
                            logService,
                            badCollector,
                            total -> progressFactory.singlePart("Building schema", total, externalProgress.next()),
                            memoryTracker,
                            detailedProgressReport),
                    schemaRuleIdAllocation,
                    progressOutput,
                    failOnErrors,
                    contextFactory);
        } finally {
            stores.reloadSchemaCacheUnchecked();
        }
    }

    private void closeLookupsCountsAndTokenStores() throws IOException {
        IOUtils.closeAll(nodeLookupIndex, relationshipLookupIndex, countsUpdater);

        nodeLookupIndex = null;
        relationshipLookupIndex = null;
        propertyTokens = null;
        labelTokens = null;
        relationshipTypeTokens = null;
        countsUpdater = null;

        if (indexingContext != null) {
            indexingContext.close();
            indexingContext = null;
        }
    }

    @Override
    public void postProcessing(Set<PostProcessingTask> tasks) throws IOException {
        if (tasks.contains(PostProcessingTask.prepare)) {
            closeLookupsCountsAndTokenStores();
            logFilesInitializer.initializeLogFiles(
                    databaseLayout,
                    stores.metaDataStore,
                    logMetadataProvider,
                    fileSystem,
                    "Batch importer checkpoint",
                    dbConfig);
            stores.catchUpCountsStores(logMetadataProvider);
        }

        if (tasks.contains(PostProcessingTask.flush_page_cache) || tasks.contains(PostProcessingTask.checkpoint)) {
            var flushStart = currentTimeMillis();
            progressOutput.println("Flushing stores");
            try (var flushEvent = pageCacheTracer.beginDatabaseFlush();
                    var flushContext = contextFactory.create("flushing")) {
                // Do the page-cache global flushAndForce before checkpointing to enjoy parallel flushing
                if (tasks.contains(PostProcessingTask.flush_page_cache)) {
                    pageCache.flushAndForce(flushEvent);
                }
                if (tasks.contains(PostProcessingTask.checkpoint)) {
                    stores.checkpoint(flushEvent, EMPTY_ASYNC_BLOCK_ACCESSOR, flushContext);
                }
            }
            progressOutput.printf("Flush completed in %s%n", Format.duration(currentTimeMillis() - flushStart));
        }
        if (tasks.contains(PostProcessingTask.checkpoint)) {
            importDone = true;
        }
    }

    @Override
    public void close() throws IOException {
        final var duration = Format.duration(currentTimeMillis() - importStart);
        log.info("Import %s, took %s.", importDone ? "completed successfully" : "failed", duration);
        closeAll(
                this::reportDetailedProgressReport,
                () -> detailedProgressReportJob.cancel(),
                indexingContext,
                relationshipsToImportLater,
                relationshipsToDeleteLater,
                nodeIdInputs,
                nodeLookupIndex,
                relationshipLookupIndex,
                idMapper,
                countsUpdater,
                stores,
                nodeImportCompletion,
                pageCache,
                numberArrayFactory,
                () -> {
                    if (temporaryArea != null) {
                        fileSystem.deleteRecursively(temporaryArea);
                    }
                },
                profileRecorder);
        if (hasCapturedSomething.get()) {
            progressOutput.println(
                    "Additional diagnostic information captured during import step(s), logs can be found in "
                            + instrumentationDir);
        }
        progressOutput.printf("IMPORT %s in %s.%n", importDone ? "DONE" : "FAILED", duration);
        monitor.completed(importDone);
    }

    public boolean successful() {
        return importDone;
    }

    static MuninnPageCache instantiatePageCache(
            long pageCacheSize,
            MemoryTracker memoryTracker,
            PageCacheTracer pageCacheTracer,
            Config dbConfig,
            FileSystemAbstraction fileSystem,
            JobScheduler jobScheduler) {
        var pageCacheConfiguration = MuninnPageCache.forMemory(Math.max(pageCacheSize, mebiBytes(8)))
                .memoryTracker(memoryTracker)
                .pageCacheTracer(pageCacheTracer)
                .bufferFactory(new ConfigurableIOBufferFactory(dbConfig, memoryTracker))
                .closeAllocatorOnShutdown(true)
                .faultLockStriping(1 << 11);
        return new MuninnPageCache(fileSystem, jobScheduler, pageCacheConfiguration);
    }

    private void printGlobalImportStats(Estimates estimates, PageCache pageCache) {
        progressOutput.println("Import starting");
        progressOutput.printf(
                "  Page cache size: %s%n", ByteUnit.bytesToString(pageCache.pageSize() * pageCache.maxCachedPages()));
        progressOutput.printf("  Number of worker threads: %d%n", numberOfWorkers);
        progressOutput.printf(
                "  Estimated number of nodes: %s%n", Format.numberToStringWithGroups(estimates.numberOfNodes(), '.'));
        progressOutput.printf(
                "  Estimated number of relationships: %s%n",
                Format.numberToStringWithGroups(estimates.numberOfRelationships(), '.'));
        progressOutput.println();
    }

    private IndexImporter getOrCreateLookupIndexImporter(
            EntityType entityType, boolean enabledByConfig, boolean isInitialImport) throws IOException {
        return !isInitialImport || enabledByConfig
                ? getOrCreateLookupIndexImporter(entityType, isInitialImport)
                : IndexImporter.EMPTY_IMPORTER;
    }

    private IndexImporter getOrCreateLookupIndexImporter(EntityType entityType, boolean allowCreate)
            throws IOException {
        try (var cursorContext = contextFactory.create("indexLookupFor" + entityType)) {
            var indexDescriptor =
                    stores.schemaCache.indexForSchemaAndType(forAnyEntityTokens(entityType), IndexType.LOOKUP);
            if (indexDescriptor == null) {
                if (!allowCreate) {
                    return IndexImporter.EMPTY_IMPORTER;
                }

                indexDescriptor = BlockImportLogicHelpers.lookupIndexDescriptor(
                        entityType, stores, logMetadataProvider.kernelVersion(), cursorContext);
            }

            return indexImporterFactory.getImporter(
                    indexDescriptor,
                    databaseLayout,
                    fileSystem,
                    pageCache,
                    contextFactory,
                    PageCacheTracer.NULL,
                    stores.openOptions,
                    stores.indexingBehaviour);
        }
    }

    private void deleteNodes(
            LongIterator nodeIds,
            BatchNodeWorker.NodeDataApplierFactory dataApplierFactory,
            SchemaMonitors schemaMonitors)
            throws IOException {
        if (!nodeIds.hasNext()) {
            return;
        }

        try (var schemaMonitor = schemaMonitors.newMonitor(0);
                var dataApplier = dataApplierFactory.newApplier(0, schemaMonitor)) {
            while (nodeIds.hasNext()) {
                dataApplier.delete(nodeIds.next());
                detailedProgressReport.nodeStats().unregister();
            }
        }
    }

    void deleteRelationships(
            LongSet relationshipIds,
            BatchRelationshipsWorker.RelationshipDataApplierFactory dataApplierFactory,
            SchemaMonitors schemaMonitors)
            throws IOException {
        if (relationshipIds.isEmpty()) {
            return;
        }

        try (var schemaMonitor = schemaMonitors.newMonitor(0);
                var dataApplier = dataApplierFactory.newApplier(0, ProgressListener.NONE, schemaMonitor);
                var deletionBatch = new RelationshipDeletions(stores, contextFactory, memoryTracker)) {
            dataApplier.apply(deletionBatch.asRelationshipBatch(relationshipIds));
            detailedProgressReport.relationshipStats().unregister(relationshipIds.size());
        } catch (IOException e) {
            throw e;
        } catch (Exception e) {
            throw new IOException(e);
        }
    }

    Stores stores() {
        return stores;
    }

    BatchingTokens propertyKeyTokens() {
        return propertyTokens;
    }

    BatchingTokens labelTokens() {
        return labelTokens;
    }

    BatchingTokens relationshipTypeTokens() {
        return relationshipTypeTokens;
    }

    PageCache pageCache() {
        return pageCache;
    }

    public IdMapper idMapper() {
        return idMapper;
    }

    public Estimates estimates() {
        return estimates;
    }

    public JobScheduler jobScheduler() {
        return jobScheduler;
    }

    public Configuration configuration() {
        return importConfiguration;
    }

    IndexingContext indexingContext() throws IOException {
        if (indexingContext == null) {
            try (CursorContext context = contextFactory.create("loadTokens")) {
                TokenHolders tokenHolders = stores.loadTokens(context);
                indexingContext = instantiateIndexingContext(tokenHolders);
            }
        }
        return indexingContext;
    }

    IndexingContext instantiateIndexingContext(TokenHolders tokenHolders) throws IOException {
        return new IndexingContext(
                databaseLayout,
                fileSystem,
                pageCache,
                dbConfig,
                pageCacheTracer,
                contextFactory,
                tokenHolders,
                stores.indexingBehaviour,
                stores.schemaCache,
                indexProvidersAccess);
    }

    public TokenHolders tokenHolders() {
        // This is for a niche use case and loads tokens again (unnecessarily, but usually no big deal)
        try (var context = contextFactory.create("load tokens")) {
            return stores.loadTokens(context);
        }
    }

    public Input getInput() {
        assert input != null : "logic was not initialized";
        return input;
    }

    /**
     * @return a {@link TokenNameLookup} over the internal token state during import.
     */
    public TokenNameLookup tokenNameLookup() {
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
                return propertyTokens.newClient().getName(propertyKeyId);
            }
        };
    }

    static class BatchingTokens {
        private final Map<String, Integer> map = new ConcurrentHashMap<>();
        private final Map<Integer, String> reverseMap = new ConcurrentHashMap<>();
        private final GBPTreeTokenStore store;
        private final CursorContext cursorContext;
        private final KernelVersion kernelVersion;

        BatchingTokens(GBPTreeTokenStore store, KernelVersion kernelVersion, CursorContextFactory contextFactory) {
            this(store, kernelVersion, contextFactory.create(store.tokenType.getName()));
        }

        BatchingTokens(GBPTreeTokenStore store, KernelVersion kernelVersion, CursorContext cursorContext) {
            this.kernelVersion = kernelVersion;
            this.cursorContext = cursorContext;
            this.store = store;
            store.loadTokens(cursorContext).forEach(token -> put(token.name(), token.id()));
        }

        Client newClient() {
            return new Client();
        }

        private void put(String key, int id) {
            map.put(key, id);
            reverseMap.put(id, key);
        }

        class Client {
            private final MutableObjectIntMap<String> localCache = ObjectIntMaps.mutable.empty();
            private int lastId = TokenConstants.NO_TOKEN;
            private String lastKey;

            int getOrCreateId(String key) {
                if (key.equals(lastKey)) {
                    return lastId;
                }

                var cachedId = localCache.getIfAbsent(key, TokenConstants.NO_TOKEN);
                if (cachedId != TokenConstants.NO_TOKEN) {
                    lastKey = key;
                    lastId = cachedId;
                    return cachedId;
                }

                try {
                    BlockTokenLengthValidator.validateLength(key, store.tokenType, kernelVersion);
                    TokenWrite.checkValidTokenName(key, store.tokenType);
                } catch (IllegalTokenNameException e) {
                    throw new IllegalArgumentException(e);
                }
                int id = map.computeIfAbsent(key, k -> {
                    int newId = Math.toIntExact(store.idGenerator()
                            .nextConsecutiveIdRange(numberOfPartitions(key), 0, cursorContext)
                            .id());
                    try {
                        store.writeToken(new NamedToken(k, newId), cursorContext);
                    } catch (IOException e) {
                        throw new UncheckedIOException(e);
                    }
                    return newId;
                });
                reverseMap.put(id, key);
                localCache.put(key, id);
                lastKey = key;
                lastId = id;
                return id;
            }

            void copyFrom(BatchingTokens other) {
                other.map.forEach(this::create);
                updateHighId();
            }

            private void updateHighId() {
                store.idGenerator()
                        .setHighestPossibleIdInUse(
                                map.values().stream().mapToInt(id -> id).max().orElse(-1));
            }

            private void create(String key, int id) {
                map.computeIfAbsent(key, k -> {
                    try {
                        store.writeToken(new NamedToken(k, id), cursorContext);
                    } catch (IOException e) {
                        throw new UncheckedIOException(e);
                    }
                    reverseMap.put(id, key);
                    return id;
                });
            }

            int get(String key) {
                var cachedId = localCache.getIfAbsent(key, TokenConstants.NO_TOKEN);
                if (cachedId != TokenConstants.NO_TOKEN) {
                    return cachedId;
                }
                Integer id = map.get(key);
                return id != null ? id : TokenConstants.NO_TOKEN;
            }

            String getName(int id) {
                return reverseMap.get(id);
            }

            void addAllIdempotent(List<NamedToken> tokens) {
                for (var token : tokens) {
                    boolean nameExists = map.containsKey(token.name());
                    boolean idExists = reverseMap.containsKey(token.id());
                    Preconditions.checkState(nameExists == idExists, "Inconsistent token state " + token);
                    Preconditions.checkState(
                            !nameExists || map.get(token.name()) == token.id(), "Inconsistent token state " + token);
                    create(token.name(), token.id());
                }
                updateHighId();
            }

            List<NamedToken> getAll() {
                List<NamedToken> tokens = new ArrayList<>();
                map.forEach((name, id) -> tokens.add(new NamedToken(name, id)));
                return tokens;
            }
        }
    }

    /**
     * Serializes access to underlying non-thread safe updater.
     */
    static class BatchingCounts implements Closeable {
        private static final int NUM_COLLECTED_COUNTS = 10_000;

        private final CountsUpdater updater;

        BatchingCounts(Stores stores, CursorContext cursorContext) throws IOException {
            this.updater = stores.countsStore.directUpdater(cursorContext);
        }

        void maybeFlush(CountsDelta counts) {
            if (counts.size() >= NUM_COLLECTED_COUNTS) {
                internalFlush(counts);
            }
        }

        void flush(CountsDelta counts) {
            if (counts.hasChanges()) {
                internalFlush(counts);
            }
        }

        private synchronized void internalFlush(CountsDelta counts) {
            counts.accept(new CountsDelta.Visitor() {
                @Override
                public void visitNodeCount(int labelId, long count) {
                    updater.incrementNodeCount(labelId, count);
                }

                @Override
                public void visitRelationshipCount(int startLabelId, int typeId, int endLabelId, long count) {
                    updater.incrementRelationshipCount(startLabelId, typeId, endLabelId, count);
                }
            });
            counts.clear();
        }

        @Override
        public synchronized void close() throws IOException {
            this.updater.close();
        }
    }

    /**
     * Much simpler ID allocator which keeps a single highId and tells the id generator about it in the end, when closed.
     */
    static class SingleIdAllocator implements IdSequence, AutoCloseable {
        private final IdGenerator idGenerator;
        private final AtomicLong highId = new AtomicLong();

        SingleIdAllocator(IdGenerator idGenerator) {
            this.idGenerator = idGenerator;
            this.highId.set(idGenerator.getHighId());
        }

        void updateHighIdFromExternalAllocation(long highId) {
            this.highId.updateAndGet(existing -> Math.max(highId, existing));
        }

        @Override
        public long nextId(CursorContext cursorContext) {
            return highId.getAndIncrement();
        }

        @Override
        public void close() {
            idGenerator.setHighId(highId.get());
            idGenerator.markHighestWrittenAtHighId();
        }
    }

    static class IndexingContext implements Closeable {
        private final Lifespan lifespan = new Lifespan();

        final ImmutableSet<OpenOption> openOptions;
        private final IndexProvidersAccess indexProvidersAccess;
        private final PageCache pageCache;
        final TokenHolders tokenHolders;
        final BlockStorageIndexingBehaviour indexingBehaviour;
        final SchemaCache schemaCache;
        final BlockDatabaseLayout layout;
        private final FileSystemAbstraction fileSystem;

        IndexProviderMap indexProviders;
        IndexProviderMap tempIndexProviders;
        IndexStatisticsStore indexStatisticsStore;

        IndexingContext(
                BlockDatabaseLayout layout,
                FileSystemAbstraction fileSystem,
                PageCache pageCache,
                Config dbConfig,
                PageCacheTracer pageCacheTracer,
                CursorContextFactory contextFactory,
                TokenHolders tokenHolders,
                BlockStorageIndexingBehaviour indexingBehaviour,
                SchemaCache schemaCache,
                IndexProvidersAccess indexProvidersAccess)
                throws IOException {
            this.layout = layout;
            this.fileSystem = fileSystem;
            this.pageCache = pageCache;
            this.tokenHolders = tokenHolders;
            this.indexingBehaviour = indexingBehaviour;
            this.schemaCache = schemaCache;
            this.openOptions = openOptions(dbConfig, pageCache);
            this.indexProvidersAccess = indexProvidersAccess;
            instantiateIndexProviders(pageCacheTracer, contextFactory);
        }

        IndexingContext(
                BlockStorageEngineFactory storageEngineFactory,
                BlockDatabaseLayout layout,
                FileSystemAbstraction fileSystem,
                PageCache pageCache,
                Config dbConfig,
                PageCacheTracer pageCacheTracer,
                CursorContextFactory contextFactory,
                MemoryTracker memoryTracker,
                IndexProvidersAccess indexProvidersAccess,
                int x1RecordsPerPage)
                throws IOException {
            this.layout = layout;
            this.fileSystem = fileSystem;
            this.pageCache = pageCache;
            this.indexProvidersAccess = indexProvidersAccess;
            this.indexingBehaviour = new BlockStorageIndexingBehaviour(x1RecordsPerPage);
            this.openOptions = openOptions(dbConfig, pageCache);
            this.tokenHolders = storageEngineFactory.loadReadOnlyTokens(
                    fileSystem, layout, dbConfig, pageCache, pageCacheTracer, false, contextFactory, memoryTracker);
            instantiateIndexProviders(pageCacheTracer, contextFactory);
            this.schemaCache = new SchemaCache(new StandardConstraintRuleAccessor(), indexProviders, indexingBehaviour);
            this.schemaCache.load(storageEngineFactory.loadSchemaRules(
                    fileSystem,
                    pageCache,
                    pageCacheTracer,
                    dbConfig,
                    layout,
                    false,
                    r -> r,
                    contextFactory,
                    memoryTracker));
        }

        private void instantiateIndexProviders(PageCacheTracer pageCacheTracer, CursorContextFactory contextFactory)
                throws IOException {
            this.indexProviders = indexProvidersAccess.access(pageCache, layout, writable(), tokenHolders);
            this.tempIndexProviders = instantiateTempIndexProviderMap("temp-indexes");
            this.indexStatisticsStore = lifespan.add(new IndexStatisticsStore(
                    pageCache, fileSystem, layout, immediate(), false, contextFactory, pageCacheTracer, openOptions));
            lifespan.add(onShutdown(() -> {
                try (CursorContext context = contextFactory.create("checkpointIndexStatistic")) {
                    indexStatisticsStore.checkpoint(FileFlushEvent.NULL, EMPTY_ASYNC_BLOCK_ACCESSOR, context);
                }
                indexStatisticsStore.shutdown();
            }));
        }

        IndexProviderMap instantiateTempIndexProviderMap(String name) {
            var tempIndexesLayout =
                    BlockDatabaseLayout.ofFlat(layout.databaseDirectory().resolve(name));
            lifespan.add(onShutdown(() -> fileSystem.deleteRecursively(tempIndexesLayout.databaseDirectory())));
            return indexProvidersAccess.access(pageCache, tempIndexesLayout, writable(), tokenHolders);
        }

        @Override
        public void close() throws IOException {
            lifespan.close();
        }
    }

    private MemoryTracker limitOffHeapMemory(MemoryTracker memoryTracker, long maxOffHeapMemory) {
        return new MemoryTracker() {
            private volatile long allocatedOffHeapMemory;

            @Override
            public long usedNativeMemory() {
                return allocatedOffHeapMemory;
            }

            @Override
            public long estimatedHeapMemory() {
                return memoryTracker.estimatedHeapMemory();
            }

            @Override
            public synchronized void allocateNative(long bytes) {
                if (allocatedOffHeapMemory + bytes > maxOffHeapMemory) {
                    throw new OutOfMemoryError(
                            String.format("Memory limit %s reached", ByteUnit.bytesToString(maxOffHeapMemory)));
                }
                memoryTracker.allocateNative(bytes);
                allocatedOffHeapMemory += bytes;
            }

            @Override
            public synchronized void releaseNative(long bytes) {
                memoryTracker.releaseNative(bytes);
                allocatedOffHeapMemory -= bytes;
            }

            @Override
            public void allocateHeap(long bytes) {
                memoryTracker.allocateHeap(bytes);
            }

            @Override
            public void releaseHeap(long bytes) {
                memoryTracker.releaseHeap(bytes);
            }

            @Override
            public long heapHighWaterMark() {
                return memoryTracker.heapHighWaterMark();
            }

            @Override
            public void reset() {
                memoryTracker.reset();
            }

            @Override
            public MemoryTracker getScopedMemoryTracker() {
                throw new UnsupportedOperationException();
            }
        };
    }

    private static TokenNameLookup tokenNameLookup(
            BatchingTokens propertyTokens, BatchingTokens labelTokens, BatchingTokens relationshipTypeTokens) {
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
                return propertyTokens.newClient().getName(propertyKeyId);
            }
        };
    }

    record StoreBackedNodeLabelChecker(BlockCachedStoreCursors storeCursors, BlockNodeCursor cursor, CursorContext ctx)
            implements NodeLabelChecker {

        static NodeLabelChecker of(Stores stores, MemoryTracker memoryTracker, CursorContext ctx) {
            var storeCursors = new BlockCachedStoreCursors(
                    stores, ctx, true /* we need to use write cursors to avoid shouldRetry soft-locks */);
            return new StoreBackedNodeLabelChecker(
                    storeCursors,
                    new BlockNodeCursor(stores, NO_TRACING, ctx, storeCursors, memoryTracker, IMPORT),
                    ctx);
        }

        public StoreBackedNodeLabelChecker {
            Objects.requireNonNull(storeCursors);
            Objects.requireNonNull(cursor);
            Objects.requireNonNull(ctx);
        }

        @Override
        public boolean nodeHasLabel(long nodeId, int labelId) {
            cursor.single(nodeId);
            if (!cursor.next()) {
                throw new IllegalStateException(
                        "Expected to read from Node(" + nodeId + "), but it was absent in the store.");
            }

            return cursor.hasLabel(labelId);
        }

        @Override
        public void close() {
            IOUtils.closeAllUnchecked(cursor, storeCursors, ctx);
        }
    }
}
