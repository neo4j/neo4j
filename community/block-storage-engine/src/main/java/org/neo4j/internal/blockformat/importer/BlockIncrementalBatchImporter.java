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
import static java.lang.System.currentTimeMillis;
import static java.util.function.Function.identity;
import static java.util.stream.Collectors.toMap;
import static org.neo4j.batchimport.api.ReadBehaviour.INCLUSIVE_STRICT;
import static org.neo4j.collection.Dependencies.dependenciesOf;
import static org.neo4j.dbms.database.readonly.DatabaseReadOnlyChecker.writable;
import static org.neo4j.internal.batchimport.IncrementalBatchImportUtil.acquireTargetDatabaseLock;
import static org.neo4j.internal.batchimport.IncrementalBatchImportUtil.buildIndexIdMapper;
import static org.neo4j.internal.batchimport.IncrementalBatchImportUtil.copyIndexFilesFromTargetDatabase;
import static org.neo4j.internal.batchimport.IncrementalBatchImportUtil.copyStoreFiles;
import static org.neo4j.internal.batchimport.IncrementalBatchImportUtil.estimateIndexSize;
import static org.neo4j.internal.batchimport.IncrementalBatchImportUtil.findIdMapperIndexes;
import static org.neo4j.internal.batchimport.IncrementalBatchImportUtil.findPreparedIncrementalDatabaseLayout;
import static org.neo4j.internal.batchimport.IncrementalBatchImportUtil.mergeIndexes;
import static org.neo4j.internal.blockformat.NodeRelsFormat.readRelationshipX1DataHeader;
import static org.neo4j.internal.blockformat.NodeRelsFormat.readRelationshipXDDataHeader;
import static org.neo4j.internal.blockformat.NodeRelsFormat.relationshipX1DataHeaderMayHaveDense;
import static org.neo4j.internal.blockformat.NodeRelsFormat.relationshipX1HeaderRelationshipsSize;
import static org.neo4j.internal.blockformat.NodeRelsFormat.relationshipXDHeaderRelationshipsSize;
import static org.neo4j.internal.blockformat.NodeRelsFormat.x1RelTypeFilterPosition;
import static org.neo4j.internal.blockformat.ParallelUtils.partitionIdSpace;
import static org.neo4j.internal.blockformat.ParallelUtils.runAllTasks;
import static org.neo4j.internal.blockformat.importer.BlockEstimations.outputIncrementalEstimates;
import static org.neo4j.io.async.AsyncBlockAccessor.EMPTY_ASYNC_BLOCK_ACCESSOR;

import java.io.Closeable;
import java.io.IOException;
import java.io.PrintStream;
import java.util.ArrayList;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.function.Function;
import java.util.function.IntFunction;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import org.eclipse.collections.api.map.primitive.MutableIntIntMap;
import org.eclipse.collections.impl.factory.primitive.IntIntMaps;
import org.eclipse.collections.impl.factory.primitive.LongSets;
import org.neo4j.batchimport.api.Configuration;
import org.neo4j.batchimport.api.IncrementalBatchImporter;
import org.neo4j.batchimport.api.IndexConfig;
import org.neo4j.batchimport.api.IndexImporterFactory;
import org.neo4j.batchimport.api.Monitor;
import org.neo4j.batchimport.api.input.Collector;
import org.neo4j.batchimport.api.input.Input;
import org.neo4j.common.EntityType;
import org.neo4j.configuration.Config;
import org.neo4j.configuration.GraphDatabaseInternalSettings;
import org.neo4j.configuration.GraphDatabaseSettings;
import org.neo4j.function.ThrowingSupplier;
import org.neo4j.importer.SchemaCommandSource;
import org.neo4j.internal.batchimport.DefaultAdditionalIds;
import org.neo4j.internal.batchimport.ImportLabelConstraintEnforcer;
import org.neo4j.internal.batchimport.IncrementalBatchImportUtil.ImportState;
import org.neo4j.internal.batchimport.OtherAffectedSchemaMonitors.NodeLabelChecker;
import org.neo4j.internal.batchimport.PopulationWorkJobScheduler;
import org.neo4j.internal.batchimport.SchemaMonitors;
import org.neo4j.internal.batchimport.cache.idmapping.IndexIdMapper;
import org.neo4j.internal.blockformat.BlockByteBuffer;
import org.neo4j.internal.blockformat.BlockCachedStoreCursors;
import org.neo4j.internal.blockformat.BlockDatabaseFile;
import org.neo4j.internal.blockformat.BlockDatabaseLayout;
import org.neo4j.internal.blockformat.BlockStorageEngineFactory;
import org.neo4j.internal.blockformat.BlockStoreVersions;
import org.neo4j.internal.blockformat.DynamicRecord;
import org.neo4j.internal.blockformat.RelationshipId;
import org.neo4j.internal.blockformat.RelationshipTypeBloomFilter;
import org.neo4j.internal.blockformat.SparseRelationshipsFormat;
import org.neo4j.internal.blockformat.Stores;
import org.neo4j.internal.blockformat.importer.BlockBatchImporterLogic.IndexingContext;
import org.neo4j.internal.blockformat.importer.BlockBatchImporterLogic.StoreBackedNodeLabelChecker;
import org.neo4j.internal.helpers.progress.ProgressMonitorFactory;
import org.neo4j.internal.schema.IndexDescriptor;
import org.neo4j.io.IOUtils;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.layout.DatabaseLayout;
import org.neo4j.io.pagecache.ExternallyManagedPageCache;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.io.pagecache.context.CursorContextFactory;
import org.neo4j.io.pagecache.impl.muninn.MuninnPageCache;
import org.neo4j.io.pagecache.impl.muninn.VersionStorage;
import org.neo4j.io.pagecache.tracing.PageCacheTracer;
import org.neo4j.kernel.DatabaseCreationOptions;
import org.neo4j.kernel.KernelVersion;
import org.neo4j.kernel.api.index.IndexProvidersAccess;
import org.neo4j.kernel.impl.api.index.IndexProviderMap;
import org.neo4j.logging.internal.LogService;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.scheduler.JobScheduler;
import org.neo4j.storageengine.api.DeprecatedFormatWarning;
import org.neo4j.storageengine.api.LogFilesInitializer;
import org.neo4j.storageengine.api.LogMetadataProvider;
import org.neo4j.storageengine.api.LogMetadataProviderImpl;
import org.neo4j.storageengine.api.StorageEngineFactory;
import org.neo4j.storageengine.api.StoreId;
import org.neo4j.storageengine.api.TransactionId;
import org.neo4j.token.TokenHolders;
import org.neo4j.util.Preconditions;
import org.neo4j.wal.EmptyLogTailMetadata;
import org.neo4j.wal.LogTailMetadata;

public class BlockIncrementalBatchImporter implements IncrementalBatchImporter {
    private final BlockDatabaseLayout layout;
    protected final FileSystemAbstraction fileSystem;
    protected final PageCacheTracer pageCacheTracer;
    protected final Configuration config;
    protected final LogService logService;
    protected final PrintStream progressOutput;
    protected final boolean verboseProgressOutput;
    protected final ThrowingSupplier<LogTailMetadata, IOException> logTailMetadataSupplier;
    protected final Config dbConfig;
    protected final JobScheduler jobScheduler;
    protected final Collector badCollector;
    protected final LogFilesInitializer logFilesInitializer;
    protected final IndexImporterFactory indexImporterFactory;
    protected final CursorContextFactory contextFactory;
    protected final Supplier<IndexProvidersAccess> indexProvidersAccessSupplier;
    private final BlockStoreVersions blockStoreVersions;
    private final BlockStorageEngineFactory storageEngineFactory;
    protected final MemoryTracker memoryTracker;
    protected final boolean importWithoutIntermittentBuildLayer;

    public BlockIncrementalBatchImporter(
            BlockDatabaseLayout layout,
            FileSystemAbstraction fileSystem,
            PageCacheTracer pageCacheTracer,
            Configuration config,
            LogService logService,
            PrintStream progressOutput,
            boolean verboseProgressOutput,
            ThrowingSupplier<LogTailMetadata, IOException> logTailMetadataSupplier,
            Config dbConfig,
            JobScheduler jobScheduler,
            Collector badCollector,
            LogFilesInitializer logFilesInitializer,
            IndexImporterFactory indexImporterFactory,
            CursorContextFactory contextFactory,
            Supplier<IndexProvidersAccess> indexProvidersAccess,
            BlockStoreVersions blockStoreVersions,
            BlockStorageEngineFactory storageEngineFactory,
            MemoryTracker memoryTracker,
            boolean importWithoutIntermittentBuildLayer) {
        this.layout = layout;
        this.fileSystem = fileSystem;
        this.pageCacheTracer = pageCacheTracer;
        this.config = new Configuration.Overridden(config) {
            @Override
            public boolean defragmentInternalStores() {
                // Don't do this for incremental import, since the cost is higher for lower gain
                return false;
            }
        };
        this.logService = logService;
        this.progressOutput = progressOutput;
        this.verboseProgressOutput = verboseProgressOutput;
        this.logTailMetadataSupplier = logTailMetadataSupplier;
        this.dbConfig = dbConfig;
        this.jobScheduler = jobScheduler;
        this.badCollector = badCollector;
        this.logFilesInitializer = logFilesInitializer;
        this.indexImporterFactory = indexImporterFactory;
        this.contextFactory = contextFactory;
        this.blockStoreVersions = blockStoreVersions;
        this.indexProvidersAccessSupplier = indexProvidersAccess;
        this.storageEngineFactory = storageEngineFactory;
        this.memoryTracker = memoryTracker;
        this.importWithoutIntermittentBuildLayer = importWithoutIntermittentBuildLayer;
    }

    @Override
    public void doDryRun(Input input, PrintStream output) throws IOException {
        try (var ignored = acquireTargetDatabaseLock(fileSystem, layout);
                var pageCache = pageCache(config.maxOffHeapMemory());
                var readOnlyStore = readOnlyStore(pageCache)) {
            outputIncrementalEstimates(
                    BlockImportLogicHelpers.inputWithResolveSchemaCommands(
                            input, readOnlyStore, contextFactory, memoryTracker),
                    config.maxNumberOfWorkerThreads(),
                    output);
        }
    }

    @Override
    public void prepare(Input input) throws IOException {
        if (SchemaCommandSource.mayHaveCommands(input.schemaCommandSource())) {
            throw new IllegalArgumentException(
                    "Schema changes should only be applied when run via the 'all' stage operation");
        }

        var incrementalLayout = BlockDatabaseLayout.of(
                layout.getNeo4jLayout(), format("%s-incremental-%d", layout.getDatabaseName(), currentTimeMillis()));
        try (var ignored = acquireTargetDatabaseLock(fileSystem, layout);
                var pageCache = pageCache(config.maxOffHeapMemory());
                var temporaryInformation = new TempInfo(fileSystem, incrementalLayout)) {
            fileSystem.mkdirs(incrementalLayout.databaseDirectory());

            // Copy referenced index files and some state for comparison later in merge
            var logTailMetadata = logTailMetadataSupplier.get();
            LogMetadataProvider logMetadataProvider = new LogMetadataProviderImpl(logTailMetadata);
            try (var cursorContext = contextFactory.create("prepare index files");
                    var stores = openStores(layout, pageCache, blockStoreVersions, logMetadataProvider);
                    var indexProvidersAccess = indexProvidersAccessSupplier.get()) {
                printFormatDeprecationWarning(stores);

                // Copy store files which will be relevant during incremental import
                copyStoreFiles(
                        fileSystem,
                        layout,
                        incrementalLayout,
                        BlockDatabaseFile.PROPERTY_KEY_TOKEN_STORE,
                        BlockDatabaseFile.LABEL_TOKEN_STORE,
                        BlockDatabaseFile.RELATIONSHIP_TYPE_TOKEN_STORE,
                        BlockDatabaseFile.SCHEMA_STORE);

                prepareIncrementalLayout(
                        stores,
                        input,
                        incrementalLayout,
                        stores.loadTokens(cursorContext),
                        pageCache,
                        logTailMetadata,
                        temporaryInformation,
                        indexProvidersAccess);
                temporaryInformation.setFormatName(stores.storeVersion().formatName());
            }

            temporaryInformation.kernelVersion(KernelVersion.getLatestVersion(dbConfig));
            writeProgress(temporaryInformation, ImportState.PREPARE_STARTED, ImportState.PREPARE_COMPLETED);
        }
    }

    private void prepareIncrementalLayout(
            Stores stores,
            Input input,
            BlockDatabaseLayout incrementalLayout,
            TokenHolders tokenHolders,
            PageCache pageCache,
            LogTailMetadata logTailMetadata,
            TempInfo temporaryInformation,
            IndexProvidersAccess indexProvidersAccess)
            throws IOException {
        temporaryInformation.firstIncrementalNodeId(stores.x1Store.getHighId());
        temporaryInformation.lastCommittedTxId(
                logTailMetadata.getLastCommittedTransaction().id());
        temporaryInformation.x1RecordsPerPage(stores.x1Store.recordUnitsPerPage());

        copyIndexFilesFromTargetDatabase(
                fileSystem,
                indexProvidersAccess,
                layout,
                pageCache,
                incrementalLayout,
                input.referencedNodeSchema(tokenHolders),
                stores.schemaCache,
                stores.tokenNameLookup,
                stores.openOptions,
                contextFactory,
                memoryTracker);

        buildHighNodeLocalRelationshipIds(stores, incrementalLayout, pageCache);
        temporaryInformation.firstIncrementalMappedRelationshipId(stores.relationshipIdMapStore.getHighId());
    }

    @Override
    public void build(Input input) throws IOException {
        if (SchemaCommandSource.mayHaveCommands(input.schemaCommandSource())) {
            throw new IllegalArgumentException(
                    "Schema changes should only be applied when run via the 'all' stage operation");
        }

        var incrementalLayout =
                storageEngineFactory.formatSpecificDatabaseLayout(findPreparedIncrementalDatabaseLayout(layout));
        try (var pageCache = pageCache(config.maxOffHeapMemory());
                var indexProvidersAccess = indexProvidersAccessSupplier.get();
                var temporaryInformation = new TempInfo(fileSystem, incrementalLayout)) {
            // IdMapper is closed by importer itself, perhaps a weird relationship but that's how we plug this thing in
            var customizationHooks = CustomizationHooks.newBuilder()
                    .idMapperFactory(deps -> buildIdMapper(
                            input,
                            incrementalLayout,
                            deps.resolveDependency(IndexingContext.class),
                            temporaryInformation))
                    .firstIncrementalNodeId(temporaryInformation.firstIncrementalNodeId())
                    .firstIncrementalMappedRelationshipId(temporaryInformation.firstIncrementalMappedRelationshipId())
                    .lazilyCreateNodes()
                    .build();
            var config = new Configuration.Overridden(this.config) {
                @Override
                public IndexConfig indexConfig() {
                    // Don't build lookup indexes
                    return IndexConfig.create();
                }

                @Override
                public ExternallyManagedPageCache providedPageCache() {
                    //noinspection resource
                    var providedPageCache = super.providedPageCache();
                    return providedPageCache != null ? providedPageCache : new ExternallyManagedPageCache(pageCache);
                }
            };
            var dbConfig = withDbFormat(this.dbConfig, temporaryInformation.formatName());
            EmptyLogTailMetadata emptyLogTailMetadata = new EmptyLogTailMetadata(dbConfig);
            LogMetadataProvider logMetadataProvider = new LogMetadataProviderImpl(emptyLogTailMetadata);
            try (var importLogic = instantiateImportLogic(
                    incrementalLayout, dbConfig, config, logMetadataProvider, indexProvidersAccess)) {
                verifyCorrectVersion(temporaryInformation, incrementalLayout);
                writeProgress(temporaryInformation, ImportState.PREPARE_COMPLETED, ImportState.BUILD_STARTED);
                importLogic.initialize(input, customizationHooks);

                try (var otherAffectedSchema = importLogic.instantiateOtherAffectedSchemaMonitors(
                        EntityType.NODE, NodeLabelChecker.DISABLED_NODE_CHECKER_FACTORY)) {
                    importLogic.importNodes(otherAffectedSchema);
                    temporaryInformation.setAffectedNodeIndexes(otherAffectedSchema.affectedIndexes());
                }

                importLogic.prepareRelationshipImport();
                try (var otherAffectedSchema = importLogic.instantiateOtherAffectedSchemaMonitors(
                        EntityType.RELATIONSHIP,
                        NodeLabelChecker
                                .DISABLED_NODE_CHECKER_FACTORY /* In build-phases, we defer the checks to MERGE */)) {
                    importLogic.importRelationships(otherAffectedSchema);
                    temporaryInformation.setAffectedRelationshipIndexes(otherAffectedSchema.affectedIndexes());
                }

                importLogic.postProcessing(BlockBatchImportSteps.PostProcessingTask.all());
                temporaryInformation.incrementalStoreLastCommittedTxId(
                        importLogic.logMetadataProvider().getLastCommittedTransactionId());
                writeProgress(temporaryInformation, ImportState.BUILD_STARTED, ImportState.BUILD_COMPLETED);
            }
        }
    }

    @Override
    public void merge() throws IOException {
        var incrementalLayout =
                storageEngineFactory.formatSpecificDatabaseLayout(findPreparedIncrementalDatabaseLayout(layout));
        var logTailMetadata = logTailMetadataSupplier.get();
        LogMetadataProvider logMetadataProvider = new LogMetadataProviderImpl(logTailMetadata);
        var totalMaxOffHeapMemory = config.maxOffHeapMemory();
        var pageCacheSizeOfInput = totalMaxOffHeapMemory / 8;
        var pageCacheSizeOfImporter = totalMaxOffHeapMemory - pageCacheSizeOfInput;
        try (var ignored = acquireTargetDatabaseLock(fileSystem, layout);
                var inputPageCache = pageCache(pageCacheSizeOfInput);
                var indexProvidersAccess = indexProvidersAccessSupplier.get();
                var temporaryInformation = new TempInfo(fileSystem, incrementalLayout);
                var incrementalStores = openStores(
                        incrementalLayout,
                        inputPageCache,
                        blockStoreVersions,
                        // The incremental store is on a different tx id and therefor needs a separate metadata provider
                        new LogMetadataProviderImpl(withLastCommittedTxId(
                                logTailMetadata, temporaryInformation.incrementalStoreLastCommittedTxId())))) {
            assertNoWriteTransactionsSincePrepare(logTailMetadata, temporaryInformation);
            verifyCorrectVersion(temporaryInformation, incrementalLayout);
            writeProgress(temporaryInformation, ImportState.BUILD_COMPLETED, ImportState.MERGE_STARTED);
            var config = new Configuration.Overridden(this.config) {
                @Override
                public long maxOffHeapMemory() {
                    return pageCacheSizeOfImporter;
                }
            };
            var customizationHooks = CustomizationHooks.newBuilder()
                    .firstIncrementalNodeId(temporaryInformation.firstIncrementalNodeId())
                    .firstIncrementalMappedRelationshipId(temporaryInformation.firstIncrementalMappedRelationshipId())
                    .continuedImport()
                    .build();
            var dbConfigWithLessStrictIdFreelist = Config.newBuilder()
                    .fromConfig(dbConfig)
                    .set(GraphDatabaseInternalSettings.strictly_prioritize_id_freelist, false)
                    .build();
            try (var importLogic = instantiateImportLogic(
                            layout,
                            dbConfigWithLessStrictIdFreelist,
                            config,
                            logMetadataProvider,
                            indexProvidersAccess);
                    var incrementalIndexing = indexingContext(
                            incrementalLayout,
                            inputPageCache,
                            incrementalStores.x1Store.recordUnitsPerPage(),
                            indexProvidersAccess)) {
                temporaryInformation.progress(ImportState.MERGE_STARTED);
                var input = new BlockBatchInput(
                        incrementalStores,
                        INCLUSIVE_STRICT,
                        false,
                        memoryTracker,
                        contextFactory,
                        temporaryInformation.firstIncrementalNodeId(),
                        true,
                        true);
                importLogic.initialize(input, customizationHooks);
                importLogic.importNodes(SchemaMonitors.NO_SCHEMA);
                importLogic.prepareRelationshipImport();

                // Provide the means of validating EndpointLabelConstraints while importing relationships
                IntFunction<NodeLabelChecker> nodeLabelCheckerFactory = workerId -> StoreBackedNodeLabelChecker.of(
                        importLogic.stores(), memoryTracker, contextFactory.create("node-label-checker-" + workerId));

                try (var schemaMonitors = ImportLabelConstraintEnforcer.of(
                        importLogic.stores().schemaCache, incrementalStores.tokenNameLookup, nodeLabelCheckerFactory)) {
                    importLogic.importRelationships(schemaMonitors);
                }
                importLogic.postProcessing(BlockBatchImportSteps.PostProcessingTask.all());

                var targetIndexProviders = indexProvidersAccess.access(
                        inputPageCache, layout, writable(), incrementalIndexing.tokenHolders);
                var stores = importLogic.stores();
                mergeBackIndexes(
                        temporaryInformation,
                        incrementalIndexing,
                        stores,
                        targetIndexProviders,
                        importLogic.progressMonitorFactory());
                changeStoreId(stores, layout, logMetadataProvider);
            }

            writeProgress(temporaryInformation, ImportState.MERGE_STARTED, ImportState.MERGE_COMPLETED);
        }

        // We're now done with the merge, so delete the increment database directory
        fileSystem.deleteRecursively(incrementalLayout.databaseDirectory());
    }

    private static Config withDbFormat(Config dbConfig, String targetDbFormat) {
        return Config.newBuilder()
                .fromConfig(dbConfig)
                .set(GraphDatabaseSettings.db_format, targetDbFormat)
                .build();
    }

    private void printFormatDeprecationWarning(Stores stores) {
        StorageEngineFactory storageEngineFactory =
                StorageEngineFactory.selectStorageEngine(fileSystem, layout, dbConfig);
        String format = stores.storeVersion().formatName();
        if (storageEngineFactory.isDeprecated(format)) {
            progressOutput.println("WARNING: " + DeprecatedFormatWarning.getTargetFormatWarning(format));
        }
    }

    @Override
    public void doImport(Input input) throws IOException {
        var estimatesCachingInput = Input.estimatesCachingInput(input);
        var estimates = estimatesCachingInput.validateAndEstimate(
                new BlockPropertySizeCalculator(), config.maxNumberOfWorkerThreads());
        if (!importWithoutIntermittentBuildLayer
                && !estimates.containsNodeUpdates()
                && !estimates.containsRelationshipUpdates()
                && !SchemaCommandSource.mayHaveCommands(estimatesCachingInput.schemaCommandSource())) {
            doImportInPhases(estimatesCachingInput);
        } else {
            doImportWithoutIntermittentBuildLayer(estimatesCachingInput);
        }
    }

    private void doImportInPhases(Input input) throws IOException {
        prepare(input);
        build(input);
        merge();
    }

    private void doImportWithoutIntermittentBuildLayer(Input input) throws IOException {
        // build/merge in a single step, i.e. w/o the intermittent incremental db created
        try (var ignored = acquireTargetDatabaseLock(fileSystem, layout);
                var pageCache = pageCache(config.maxOffHeapMemory());
                var indexProvidersAccess = indexProvidersAccessSupplier.get()) {
            var logTailMetadata = logTailMetadataSupplier.get();
            LogMetadataProvider logMetadataProvider = new LogMetadataProviderImpl(logTailMetadata);

            long x1HighId;
            long mappedRelsHighId;
            try (var stores = openStores(layout, pageCache, blockStoreVersions, logMetadataProvider)) {
                stores.reloadSchemaCacheUnchecked();
                buildHighNodeLocalRelationshipIds(stores, layout, pageCache);
                x1HighId = stores.x1Store.getHighId();
                mappedRelsHighId = stores.relationshipIdMapStore.getHighId();
            }
            var customizationHooks = CustomizationHooks.newBuilder()
                    .idMapperFactory(
                            deps -> buildIdMapper(input, layout, deps.resolveDependency(IndexingContext.class), null))
                    .firstIncrementalNodeId(x1HighId)
                    .firstIncrementalMappedRelationshipId(mappedRelsHighId)
                    .continuedImport()
                    .build();
            try (var importLogic = instantiateImportLogic(
                    layout, dbConfig, withExternalPageCache(pageCache), logMetadataProvider, indexProvidersAccess)) {
                importLogic.initialize(input, customizationHooks);
                importLogic.runAllImportSteps();
                changeStoreId(importLogic.stores(), layout, logMetadataProvider);
            }
        }
    }

    protected void buildHighNodeLocalRelationshipIds(Stores stores, BlockDatabaseLayout layout, PageCache pageCache)
            throws IOException {
        var tempDirectory = config.tempDirectory(layout.databaseDirectory());
        fileSystem.mkdirs(tempDirectory);
        int numThreads = config.maxNumberOfWorkerThreads();
        var x1HighId = stores.x1Store.getHighId();
        var xdHighId = stores.dynamicRelationshipStore.getHighId();
        var highRelationshipTypeId = stores.relationshipTypeTokenStore.getHighId();
        try (var nodeLocalIdsFile = new NodeRelationshipData(
                        pageCache, tempDirectory, pageCache.pagePayloadSize(stores.openOptions), null, false);
                var progress = ProgressMonitorFactory.textual(progressOutput, true, 10, 5, 20)
                        .singlePart("Capture relationship ID state", x1HighId + xdHighId)) {
            runAllTasks(
                    "buildHighNodeLocalRelationshipIds-X1",
                    partitionIdSpace(x1HighId, numThreads, 100).stream()
                            .map(partition -> (Callable<Void>) () -> {
                                try (var cursorContext = contextFactory.create("buildHighNodeLocalRelationshipIds");
                                        var storeCursors = new BlockCachedStoreCursors(stores, cursorContext);
                                        var nodeLocalIdsCursor = nodeLocalIdsFile.newClient(cursorContext);
                                        var localProgress = progress.threadLocalReporter()) {
                                    var reader = new SparseRelationshipsFormat.Reader();
                                    var x1Record = stores.x1Store.relationships.newRecord();
                                    var types = IntIntMaps.mutable.empty();
                                    var relTypeFilter = RelationshipTypeBloomFilter.empty(
                                            stores.recordSizes.relationshipTypeBloomFilterNumLongs);
                                    for (long nodeId = partition.fromId(); nodeId < partition.toId(); nodeId++) {
                                        if (stores.x1Store.relationships.read(storeCursors, x1Record, nodeId)
                                                && x1Record.inUse()) {
                                            var data = x1Record.data();
                                            var x1DataHeader = readRelationshipX1DataHeader(data);
                                            int relationshipDataSize =
                                                    relationshipX1HeaderRelationshipsSize(x1DataHeader);
                                            if (relationshipDataSize > 0) {
                                                readHighestLocalIds(data, reader, nodeId, relationshipDataSize, types);
                                            }
                                            if (relationshipX1DataHeaderMayHaveDense(x1DataHeader)) {
                                                relTypeFilter.deserialize(
                                                        data.position(x1RelTypeFilterPosition(x1DataHeader)));
                                                for (int relTypeId = 0;
                                                        relTypeId < highRelationshipTypeId;
                                                        relTypeId++) {
                                                    if (relTypeFilter.mayHaveType(relTypeId)) {
                                                        types.put(relTypeId, RelationshipId.MAX_LOCAL_ID);
                                                    }
                                                }
                                            }
                                            if (!types.isEmpty()) {
                                                writeHighNodeLocalRelationshipIds(nodeLocalIdsCursor, nodeId, types);
                                                types.clear();
                                            }
                                        }
                                        localProgress.add(1);
                                    }
                                }
                                return null;
                            })
                            .collect(Collectors.toList()));

            runAllTasks(
                    "buildHighNodeLocalRelationshipIds-XD",
                    partitionIdSpace(xdHighId, numThreads, 100, stores.dynamicRelationshipStore.recordUnitsPerPage())
                            .stream()
                            .map(partition -> (Callable<Void>) () -> {
                                try (var cursorContext = contextFactory.create("buildHighNodeLocalRelationshipIds");
                                        var storeCursors = new BlockCachedStoreCursors(stores, cursorContext);
                                        var nodeLocalIdsCursor = nodeLocalIdsFile.newClient(cursorContext);
                                        var localProgress = progress.threadLocalReporter()) {
                                    var reader = new SparseRelationshipsFormat.Reader();
                                    var dynamicRecord = stores.dynamicRelationshipStore.newRecord();
                                    var types = IntIntMaps.mutable.empty();
                                    for (long xdId = partition.fromId(); xdId < partition.toId(); ) {
                                        if (stores.dynamicRelationshipStore.read(storeCursors, dynamicRecord, xdId)) {
                                            var data = dynamicRecord.data();
                                            var xdDataHeader = readRelationshipXDDataHeader(data);
                                            var nodeId = DynamicRecord.readOwnerId(data);
                                            int relationshipDataSize =
                                                    relationshipXDHeaderRelationshipsSize(xdDataHeader);
                                            if (relationshipDataSize > 0) {
                                                storeHighNodeLocalRelationshipIds(
                                                        nodeLocalIdsCursor,
                                                        data,
                                                        reader,
                                                        nodeId,
                                                        relationshipDataSize,
                                                        types);
                                            }
                                            xdId += dynamicRecord.idSize();
                                            localProgress.add(dynamicRecord.idSize());
                                        } else {
                                            xdId++;
                                            localProgress.add(1);
                                        }
                                    }
                                }
                                return null;
                            })
                            .collect(Collectors.toList()));
        }
    }

    private static void storeHighNodeLocalRelationshipIds(
            NodeRelationshipData.Client nodeLocalIdsCursor,
            BlockByteBuffer data,
            SparseRelationshipsFormat.Reader reader,
            long nodeId,
            int relationshipDataSize,
            MutableIntIntMap types)
            throws IOException {
        types.clear();
        readHighestLocalIds(data, reader, nodeId, relationshipDataSize, types);
        writeHighNodeLocalRelationshipIds(nodeLocalIdsCursor, nodeId, types);
    }

    private static void readHighestLocalIds(
            BlockByteBuffer data,
            SparseRelationshipsFormat.Reader reader,
            long nodeId,
            int relationshipDataSize,
            MutableIntIntMap types) {
        reader.initialize(data, nodeId, relationshipDataSize);
        while (reader.nextGroup()) {
            int type = reader.currentType();
            int highestLocalId = -1;
            while (reader.nextRelationship()) {
                long relationshipId = reader.currentRelationshipId();
                if (!RelationshipId.isMapped(relationshipId)) {
                    var scheme = RelationshipId.LocalScheme.decode(relationshipId);
                    if (scheme.nodeId(relationshipId) == nodeId) {
                        highestLocalId = Math.max(highestLocalId, scheme.localId(relationshipId));
                    }
                }
            }
            types.put(type, highestLocalId);
        }
    }

    private static void writeHighNodeLocalRelationshipIds(
            NodeRelationshipData.Client nodeLocalIdsCursor, long nodeId, MutableIntIntMap types) throws IOException {
        nodeLocalIdsCursor.mergeLocalRelationshipIds(nodeId, types);
    }

    private void mergeBackIndexes(
            TempInfo temporaryInformation,
            IndexingContext incrementalIndexing,
            Stores stores,
            IndexProviderMap targetIndexProviders,
            ProgressMonitorFactory progressMonitorFactory)
            throws IOException {
        var indexIds = LongSets.mutable.of(temporaryInformation.idMapperIndexes());
        indexIds.addAll(temporaryInformation.getAffectedNodeIndexes());
        indexIds.addAll(temporaryInformation.getAffectedRelationshipIndexes());

        long totalIndexProgress = 0;
        for (long indexId : indexIds.toArray()) {
            totalIndexProgress += estimateIndexSize(
                    stores.schemaCache.getIndex(indexId),
                    incrementalIndexing.indexProviders,
                    incrementalIndexing.tokenHolders,
                    incrementalIndexing.openOptions,
                    incrementalIndexing.indexingBehaviour,
                    dbConfig,
                    contextFactory);
        }

        var toCloseBeforePageCacheClose = new ArrayList<Closeable>();
        try (var progress = progressMonitorFactory.singlePart("Merge indexes", totalIndexProgress)) {
            mergeIndexes(
                    indexIds,
                    stores.schemaCache,
                    incrementalIndexing.tokenHolders,
                    targetIndexProviders,
                    incrementalIndexing.tokenHolders,
                    incrementalIndexing.indexProviders,
                    stores.openOptions,
                    id -> id,
                    progress,
                    toCloseBeforePageCacheClose,
                    stores.indexingBehaviour,
                    fileSystem,
                    dbConfig,
                    contextFactory,
                    config,
                    jobScheduler);
        } finally {
            IOUtils.closeAll(toCloseBeforePageCacheClose);
        }
    }

    private void assertNoWriteTransactionsSincePrepare(LogTailMetadata logTailMetadata, TempInfo temporaryInformation) {
        long prepareTxId = temporaryInformation.lastCommittedTxId();
        long mergeTxId = logTailMetadata.getLastCommittedTransaction().id();
        Preconditions.checkState(
                prepareTxId == mergeTxId,
                "Write transactions were committed in target database since preparing this increment");
    }

    protected BlockBatchImporterLogic instantiateImportLogic(
            BlockDatabaseLayout layout,
            Config dbConfig,
            Configuration config,
            LogMetadataProvider logMetadataProvider,
            IndexProvidersAccess indexProvidersAccess) {
        return new BlockBatchImporterLogic(
                layout,
                fileSystem,
                jobScheduler,
                dbConfig,
                pageCacheTracer,
                contextFactory,
                config,
                logService,
                logFilesInitializer,
                indexImporterFactory,
                progressOutput,
                verboseProgressOutput,
                badCollector,
                memoryTracker,
                DefaultAdditionalIds.EMPTY,
                blockStoreVersions,
                Monitor.NO_MONITOR,
                logMetadataProvider,
                indexProvidersAccess,
                identity(),
                DatabaseCreationOptions.EMPTY_CREATION_OPTIONS);
    }

    private LogTailMetadata withLastCommittedTxId(LogTailMetadata actual, long lastCommittedTxId) {
        return new DelegatingLogTailMetaData(actual) {
            @Override
            public TransactionId getLastCommittedTransaction() {
                var actualTx = actual.getLastCommittedTransaction();
                return new TransactionId(lastCommittedTxId, actualTx.appendIndex(), actualTx.commitTimestamp());
            }
        };
    }

    protected void changeStoreId(Stores stores, DatabaseLayout databaseLayout, LogMetadataProvider logMetadataProvider)
            throws IOException {
        var metaDataStore = stores.metaDataStore;
        var existingExternalStoreId = metaDataStore.getExternalStoreId().id();
        try (var cursorContext = contextFactory.create("Change Store ID")) {
            var storeVersion = stores.storeVersion();
            var newStoreId = StoreId.generateNew(
                    BlockStorageEngineFactory.NAME,
                    storeVersion.formatName(),
                    storeVersion.majorVersion(),
                    storeVersion.minorVersion());
            metaDataStore.regenerateMetadata(newStoreId, existingExternalStoreId, cursorContext);
        }
        logFilesInitializer.clearHistoryAndInitializeLogFiles(
                databaseLayout, metaDataStore, logMetadataProvider, fileSystem, "Incremental import");
        stores.catchUpCountsStores(logMetadataProvider);

        try (var flushEvent = pageCacheTracer.beginDatabaseFlush();
                var cursorContext = contextFactory.create("flush")) {
            stores.checkpoint(flushEvent, EMPTY_ASYNC_BLOCK_ACCESSOR, cursorContext);
        }
    }

    protected Stores openStores(
            BlockDatabaseLayout layout,
            PageCache pageCache,
            BlockStoreVersions blockStoreVersions,
            LogMetadataProvider logMetadataProvider)
            throws IOException {
        return openStores(layout, pageCache, logMetadataProvider, blockStoreVersions, identity());
    }

    protected Stores openStores(
            BlockDatabaseLayout layout,
            PageCache pageCache,
            LogMetadataProvider logMetadataProvider,
            BlockStoreVersions blockStoreVersions,
            Function<Stores.Builder, Stores.Builder> additionalOptions)
            throws IOException {
        Stores.Builder builder = Stores.blockStores(
                        fileSystem, layout, pageCache, blockStoreVersions, logMetadataProvider)
                .with(dbConfig)
                .with(memoryTracker)
                .with(pageCacheTracer)
                .with(logService.getInternalLogProvider())
                .with(contextFactory)
                .withMultiWritesAllowed()
                .with(dependenciesOf(VersionStorage.EMPTY_STORAGE))
                .with(jobScheduler);
        builder = additionalOptions.apply(builder);
        Stores stores = builder.build();
        stores.start();
        stores.reloadSchemaCacheUnchecked();
        return stores;
    }

    protected IndexIdMapper buildIdMapper(
            Input input,
            BlockDatabaseLayout incrementalLayout,
            IndexingContext indexingContext,
            TempInfo temporaryInformation)
            throws IOException {
        var idMapperIndexes = findIdMapperIndexes(
                input.referencedNodeSchema(indexingContext.tokenHolders),
                indexingContext.schemaCache,
                indexingContext.tokenHolders,
                indexingContext.openOptions,
                contextFactory,
                indexingContext.indexProviders);
        if (temporaryInformation != null) {
            temporaryInformation.idMapperIndexes(idMapperIndexes.values().stream()
                    .mapToLong(IndexDescriptor::getId)
                    .toArray());
        }
        return buildIndexIdMapper(
                input,
                config,
                pageCacheTracer,
                new PopulationWorkJobScheduler(jobScheduler, incrementalLayout),
                indexingContext.indexProviders,
                indexingContext.schemaCache,
                idMapperIndexes.entrySet().stream()
                        .collect(toMap(Map.Entry::getKey, e -> e.getValue().getId())),
                indexingContext.tokenHolders,
                indexingContext.openOptions,
                indexingContext.tempIndexProviders,
                indexingContext.indexStatisticsStore,
                indexingContext.indexingBehaviour);
    }

    protected PageCache pageCache(long memory) {
        var pageCache = config.providedPageCache();
        if (pageCache != null) {
            return pageCache;
        }

        return new MuninnPageCache(
                fileSystem,
                jobScheduler,
                MuninnPageCache.forMemory(memory)
                        .memoryTracker(memoryTracker)
                        .faultLockStriping(1 << 11)
                        .closeAllocatorOnShutdown(true));
    }

    private IndexingContext indexingContext(
            BlockDatabaseLayout layout,
            PageCache pageCache,
            int x1RecordsPerPage,
            IndexProvidersAccess indexProvidersAccess)
            throws IOException {
        return new IndexingContext(
                storageEngineFactory,
                layout,
                fileSystem,
                pageCache,
                dbConfig,
                pageCacheTracer,
                contextFactory,
                memoryTracker,
                indexProvidersAccess,
                x1RecordsPerPage);
    }

    private void verifyCorrectVersion(TempInfo temporaryInformation, BlockDatabaseLayout incrementalLayout) {
        if (temporaryInformation.kernelVersion() != KernelVersion.getLatestVersion(dbConfig)) {
            throw new IllegalStateException(incrementalLayout + " was prepared with another version of Neo4j");
        }
    }

    private void writeProgress(TempInfo temporaryInformation, ImportState preState, ImportState newState)
            throws IOException {
        final var existingState = temporaryInformation.progress();
        if (preState != existingState) {
            throw new IllegalStateException(format(
                    "Unexpected progress '%s' when doing '%s', was expecting '%s'",
                    existingState.info, newState.info, preState.info));
        }
        temporaryInformation.progress(newState);
        temporaryInformation.write();
    }

    protected Configuration withExternalPageCache(PageCache pageCache) {
        return new Configuration.Overridden(config) {
            @Override
            public ExternallyManagedPageCache providedPageCache() {
                //noinspection resource
                return super.providedPageCache() != null
                        ? super.providedPageCache()
                        : new ExternallyManagedPageCache(pageCache);
            }
        };
    }

    private Stores readOnlyStore(PageCache pageCache) throws IOException {
        Stores.Builder readOnlyBuilder = Stores.blockStores(
                        fileSystem,
                        layout,
                        pageCache,
                        blockStoreVersions,
                        new LogMetadataProviderImpl(logTailMetadataSupplier.get()))
                .with(dbConfig)
                .with(memoryTracker)
                .with(pageCacheTracer)
                .with(logService.getInternalLogProvider())
                .with(contextFactory)
                .with(dependenciesOf(VersionStorage.EMPTY_STORAGE))
                .readOnly();
        var store = readOnlyBuilder.build();
        store.start();
        store.reloadSchemaCacheUnchecked();
        return store;
    }
}
