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

import static org.neo4j.configuration.BlockStorageSettings.dynamic_relationships_record_max_units;
import static org.neo4j.configuration.GraphDatabaseInternalSettings.counts_store_max_cached_entries;
import static org.neo4j.configuration.GraphDatabaseInternalSettings.versioned_degrees_cache_max_size;
import static org.neo4j.configuration.GraphDatabaseSettings.db_format;
import static org.neo4j.index.internal.gbptree.RecoveryCleanupWorkCollector.immediate;
import static org.neo4j.internal.blockformat.BareBoneSingleFileStore.NO_MONITOR;
import static org.neo4j.internal.blockformat.BlockCursorTypes.BIG_PROPERTY_CURSOR;
import static org.neo4j.internal.blockformat.BlockCursorTypes.RELATIONSHIP_ID_CURSOR;
import static org.neo4j.internal.blockformat.BlockCursorTypes.X1_CURSOR;
import static org.neo4j.internal.blockformat.BlockCursorTypes.XD_NODE_CURSOR;
import static org.neo4j.internal.blockformat.BlockCursorTypes.XD_RELATIONSHIPS_CURSOR;
import static org.neo4j.internal.blockformat.BlockOpenOptions.DEFAULT_OPEN_OPTIONS;
import static org.neo4j.internal.blockformat.BlockStoreVersion.MVCC_NAME;
import static org.neo4j.internal.blockformat.CursorAccessPatternTracer.NO_TRACING;
import static org.neo4j.internal.helpers.Numbers.ceilingPowerOfTwo;
import static org.neo4j.io.IOUtils.closeAllSilently;
import static org.neo4j.io.async.AsyncBlockAccessor.EMPTY_ASYNC_BLOCK_ACCESSOR;
import static org.neo4j.kernel.lifecycle.LifecycleAdapter.onShutdown;
import static org.neo4j.kernel.lifecycle.LifecycleAdapter.onStart;
import static org.neo4j.util.Preconditions.checkArgument;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.OpenOption;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.function.Consumer;
import java.util.function.Function;
import org.eclipse.collections.api.set.ImmutableSet;
import org.neo4j.common.DependencyResolver;
import org.neo4j.common.EmptyDependencyResolver;
import org.neo4j.common.TokenNameLookup;
import org.neo4j.configuration.Config;
import org.neo4j.configuration.GraphDatabaseInternalSettings;
import org.neo4j.configuration.GraphDatabaseSettings;
import org.neo4j.counts.CountsStore;
import org.neo4j.function.ThrowingFunction;
import org.neo4j.graphdb.Resource;
import org.neo4j.index.internal.gbptree.MultiRootGBPTree;
import org.neo4j.index.internal.gbptree.RecoveryCleanupWorkCollector;
import org.neo4j.internal.blockformat.BlockCachedStoreCursors.StorePageCursorSupplier;
import org.neo4j.internal.blockformat.BlockCachedStoreCursors.SupplierForCursorType;
import org.neo4j.internal.blockformat.counts.BlockCountsBuilder;
import org.neo4j.internal.blockformat.counts.BlockDegreesRebuildFromStore;
import org.neo4j.internal.blockformat.counts.BlockGBPTreeRelationshipDegreesStore;
import org.neo4j.internal.blockformat.counts.BlockRelationshipDegreesStore;
import org.neo4j.internal.blockformat.counts.BlockVersionedDegreeStore;
import org.neo4j.internal.blockformat.counts.nontx.NonTransactionalCountsStore;
import org.neo4j.internal.blockformat.dense.DenseRelationshipStore;
import org.neo4j.internal.blockformat.dense.MultiRootDenseRelationshipStore;
import org.neo4j.internal.blockformat.dense.SingleRootDenseRelationshipStore;
import org.neo4j.internal.blockformat.huge.HugeEntityStore;
import org.neo4j.internal.blockformat.huge.MultiRootHugeEntityStore;
import org.neo4j.internal.blockformat.huge.SingleRootHugeEntityStore;
import org.neo4j.internal.blockformat.metadata.GBPTreeMetaDataStore;
import org.neo4j.internal.blockformat.metadata.GBPTreeSchemaStore;
import org.neo4j.internal.blockformat.metadata.GBPTreeTokenStore;
import org.neo4j.internal.counts.GBPTreeCountsStore;
import org.neo4j.internal.counts.GBPTreeGenericCountsStore;
import org.neo4j.internal.helpers.progress.ProgressMonitorFactory;
import org.neo4j.internal.id.DefaultIdGeneratorFactory;
import org.neo4j.internal.id.IdGeneratorFactory;
import org.neo4j.internal.id.IdType;
import org.neo4j.internal.kernel.api.exceptions.schema.MalformedSchemaRuleException;
import org.neo4j.internal.schema.IndexConfigCompleter;
import org.neo4j.internal.schema.SchemaCache;
import org.neo4j.io.async.AsyncBlockAccessor;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.io.pagecache.PageCacheOpenOptions;
import org.neo4j.io.pagecache.PageCacheOpenOptions.SegmentedOpenOption;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.io.pagecache.context.CursorContextFactory;
import org.neo4j.io.pagecache.impl.muninn.StoreFile;
import org.neo4j.io.pagecache.tracing.DatabaseFlushEvent;
import org.neo4j.io.pagecache.tracing.PageCacheTracer;
import org.neo4j.kernel.DatabaseCreationOptions;
import org.neo4j.kernel.lifecycle.LifeContainer;
import org.neo4j.kernel.lifecycle.LifecycleAdapter;
import org.neo4j.kernel.recovery.RecoveryStartupChecker;
import org.neo4j.logging.InternalLog;
import org.neo4j.logging.InternalLogProvider;
import org.neo4j.logging.NullLogProvider;
import org.neo4j.memory.EmptyMemoryTracker;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.monitoring.DatabaseHealth;
import org.neo4j.scheduler.JobScheduler;
import org.neo4j.storageengine.CheckpointableStore;
import org.neo4j.storageengine.StoreIds;
import org.neo4j.storageengine.api.ConstraintRuleAccessor;
import org.neo4j.storageengine.api.LogMetadataProvider;
import org.neo4j.storageengine.api.StandardConstraintRuleAccessor;
import org.neo4j.storageengine.api.StorageFileSelection;
import org.neo4j.storageengine.api.StoreVersionIdentifier;
import org.neo4j.storageengine.api.cursor.StoreCursors;
import org.neo4j.token.TokenHolders;
import org.neo4j.token.api.NamedToken;
import org.neo4j.token.api.TokenType;
import org.neo4j.token.api.TokensLoader;
import org.neo4j.util.VisibleForTesting;

public class Stores extends LifeContainer implements Resource, SupplierForCursorType, TokensLoader {
    private static final int DEFAULT_X1_SIZE = 64;
    public static final BaseRecordUnitSizes DEFAULT_RECORD_SIZES =
            new BaseRecordUnitSizes(DEFAULT_X1_SIZE, DEFAULT_X1_SIZE);

    /**
     * In MVCC mode we have only 8176 bytes per page available (2 longs reserved). Within the X1 part size limits,
     * 146 bytes is the largest record size that divides it with no waste: 56 records per page.
     *
     * The relationships part takes its maximum of 65 bytes, bounded by the 6 bit size field in its X1 data header,
     * since every byte there keeps more relationships out of XD. The node part gets the remaining 81 bytes.
     */
    public static final BaseRecordUnitSizes MVCC_RECORD_SIZES = new BaseRecordUnitSizes(81, 65, x -> 112, x -> 112);

    public final SharedStore x1Store;
    public final BigPropertyValueStore bigPropertyValueStore;
    public final DenseRelationshipStore denseStore;
    public final BlockRelationshipDegreesStore relationshipDegreesStore;
    public final DynamicStore dynamicNodeStore;
    public final DynamicStore dynamicRelationshipStore;
    public final GBPTreeMetaDataStore metaDataStore;
    public final CountsStore countsStore;
    public final GBPTreeSchemaStore schemaStore;
    public final SchemaCache schemaCache;
    public final GBPTreeTokenStore propertyKeyTokenStore;
    public final GBPTreeTokenStore relationshipTypeTokenStore;
    public final GBPTreeTokenStore labelTokenStore;
    public final RelationshipIdMapStore relationshipIdMapStore;
    /// This needs to be volatile and not final, since we must be able to reassign this on an upgrade
    /// from a pre-vector-type-support version to a post-vector-type-support version.
    public volatile VectorStoreHolder vectorStores;
    public final HugeEntityStore hugeEntityStore;
    public final OntologyStore ontology;

    public final BlockStorageIndexingBehaviour indexingBehaviour;
    public final BlockStorageCharacteristics characteristics;
    private final LogMetadataProvider logMetadataProvider;
    private final DependencyResolver databaseDependencies;
    private final VectorStoreHolderFactory vectorStoreHolderFactory;
    private final RelationshipIdGenerator relationshipIdGenerator;
    public final TokenNameLookup tokenNameLookup;
    public final FileSystemAbstraction fs;
    private final PageCache pageCache;
    private final Config config;
    private final CursorContextFactory contextFactory;
    private final PageCacheTracer pageCacheTracer;
    private final RecoveryCleanupWorkCollector recoveryCleanupWorkCollector;
    private final boolean readOnly;
    protected final MemoryTracker memoryTracker;
    public final BlockDatabaseLayout databaseLayout;
    private final InternalLogProvider internalLogProvider;
    private final InternalLog log;
    private final BlockStoreVersion blockStoreVersion;
    public final ImmutableSet<OpenOption> openOptions;
    public final InternalRecordSizes recordSizes;

    @VisibleForTesting // and import
    public final IdGeneratorFactory idGeneratorSupplier;

    /**
     *
     * @param customBaseRecordUnitSizesOnCreate specifies the node/relationship X1 record sizes
     * to use in this store. These sizes are stored in the meta data store upon creating the store
     * for the first time and will be disregarded on opening an existing store. Can be {@code null},
     * which means to use default record sizes.
     */
    Stores(
            FileSystemAbstraction fs,
            BlockDatabaseLayout databaseLayout,
            PageCache pageCache,
            Config config,
            IdGeneratorFactory idGeneratorFactory,
            CursorContextFactory contextFactory,
            PageCacheTracer pageCacheTracer,
            RecoveryCleanupWorkCollector recoveryCleanupWorkCollector,
            boolean readOnly,
            boolean allowMultiWrites,
            ConstraintRuleAccessor constraintSemantics,
            IndexConfigCompleter indexConfigCompleter,
            MemoryTracker memoryTracker,
            CursorAccessPatternTracer cursorAccessPatternTracer,
            InternalLogProvider internalLogProvider,
            LogMetadataProvider logMetadataProvider,
            BlockStoreVersions supportedVersions,
            DependencyResolver databaseDependencies,
            BaseRecordUnitSizes customBaseRecordUnitSizesOnCreate,
            GBPTreeMetaDataStore.OnCreationHook additionalOnCreationHook,
            VectorStoreHolderFactory vectorStoreHolderFactory,
            DatabaseCreationOptions databaseCreationOptions,
            DatabaseHealth databaseHealth,
            JobScheduler jobScheduler,
            boolean singleThreadedApply,
            boolean singleRootDenseStore,
            RecoveryStartupChecker recoveryStartupChecker,
            boolean preallocateX1)
            throws IOException {
        this.fs = fs;
        this.pageCache = pageCache;
        this.config = config;
        this.contextFactory = contextFactory;
        this.pageCacheTracer = pageCacheTracer;
        this.recoveryCleanupWorkCollector = recoveryCleanupWorkCollector;
        this.readOnly = readOnly;
        this.memoryTracker = memoryTracker;
        this.databaseLayout = databaseLayout;
        this.logMetadataProvider = logMetadataProvider;
        this.internalLogProvider = internalLogProvider;
        this.databaseDependencies = databaseDependencies;
        this.vectorStoreHolderFactory = vectorStoreHolderFactory;
        SharedStore x1Store = null;
        BigPropertyValueStore bigPropertyValueStore = null;
        DenseRelationshipStore denseStore = null;
        RelationshipIdGenerator relationshipIdGenerator;
        RelationshipIdMapStore relationshipIdMapStore = null;
        BlockRelationshipDegreesStore relationshipDegreesStore = null;
        DynamicStore dynamicNodeStore = null;
        DynamicStore dynamicRelationshipStore = null;
        GBPTreeMetaDataStore metaDataStore = null;
        CountsStore countsStore = null;
        GBPTreeSchemaStore schemaStore = null;
        GBPTreeTokenStore propertyKeyTokenStore = null;
        GBPTreeTokenStore relationshipTypeTokenStore = null;
        GBPTreeTokenStore labelTokenStore = null;
        VectorStoreHolder vectorStores = null;
        HugeEntityStore hugeEntityStore = null;

        boolean success = false;

        try (var cursorContext = contextFactory.create("Open stores")) {
            String databaseName = databaseLayout.getDatabaseName();
            if (!readOnly) {
                fs.mkdirs(databaseLayout.databaseDirectory());
            }

            String formatNameForNewStore = config.get(db_format);

            // If the database already exists then open the metadata store first, because there's data in it
            // that dictates some configuration for other stores.
            var configBasedOpenOptions = openOptions(config, pageCache);
            metaDataStore = openMetadataStoreIfExists(supportedVersions, formatNameForNewStore, configBasedOpenOptions);
            var storeOpenOptions = selectOpenOptionsFromStoreOrConfig(configBasedOpenOptions, metaDataStore);
            boolean multiVersioned = storeOpenOptions.contains(PageCacheOpenOptions.MULTI_VERSIONED);
            if (allowMultiWrites && multiVersioned) {
                storeOpenOptions = storeOpenOptions.newWith(PageCacheOpenOptions.MVCC_MULTI_WRITER);
            }
            openOptions = storeOpenOptions;

            var localBlockStoreVersion =
                    detectBlockStoreVersion(supportedVersions, metaDataStore, formatNameForNewStore);
            var localRecordSizes = detectRecordSizes(customBaseRecordUnitSizesOnCreate, metaDataStore, multiVersioned);

            x1Store = SharedStore.create(
                    databaseLayout.getDatabaseName(),
                    databaseLayout.sharedX1Store(),
                    pageCache,
                    idGeneratorFactory,
                    readOnly,
                    localRecordSizes.x1NodeRecordUnitSize,
                    localRecordSizes.x1RelationshipsRecordUnitSize,
                    contextFactory,
                    config,
                    NO_MONITOR,
                    preallocateX1 ? openOptions : openOptions.newWith(PageCacheOpenOptions.NOPREALLOCATION),
                    localBlockStoreVersion.layoutVersion());
            indexingBehaviour = new BlockStorageIndexingBehaviour(x1Store.recordUnitsPerPage());
            characteristics = new BlockStorageCharacteristics(multiVersioned);

            denseStore = createDenseRelationshipStore(
                    fs,
                    databaseLayout,
                    pageCache,
                    config,
                    contextFactory,
                    pageCacheTracer,
                    recoveryCleanupWorkCollector,
                    readOnly,
                    cursorAccessPatternTracer,
                    databaseDependencies,
                    singleThreadedApply,
                    multiVersioned || singleRootDenseStore,
                    databaseName,
                    localBlockStoreVersion);
            BlockDegreesRebuildFromStore blockDegreesRebuildFromStore =
                    new BlockDegreesRebuildFromStore(logMetadataProvider, denseStore);
            relationshipDegreesStore = multiVersioned
                    ? new BlockVersionedDegreeStore(
                            pageCache,
                            databaseLayout.relationshipDegreeStore(),
                            fs,
                            recoveryCleanupWorkCollector,
                            blockDegreesRebuildFromStore,
                            readOnly,
                            contextFactory,
                            pageCacheTracer,
                            databaseName,
                            internalLogProvider,
                            openOptions,
                            databaseDependencies,
                            databaseHealth,
                            jobScheduler,
                            config.get(versioned_degrees_cache_max_size),
                            recoveryStartupChecker)
                    : new BlockGBPTreeRelationshipDegreesStore(
                            pageCache,
                            databaseLayout.relationshipDegreeStore(),
                            fs,
                            recoveryCleanupWorkCollector,
                            blockDegreesRebuildFromStore,
                            readOnly,
                            contextFactory,
                            pageCacheTracer,
                            GBPTreeGenericCountsStore.NO_MONITOR,
                            databaseName,
                            config.get(counts_store_max_cached_entries),
                            internalLogProvider,
                            openOptions,
                            recoveryStartupChecker);

            relationshipIdMapStore = new RelationshipIdMapStore(
                    databaseName,
                    databaseLayout.relationshipIdMapStore(),
                    pageCache,
                    idGeneratorFactory,
                    BlockStoreIdType.MAPPED_RELATIONSHIP,
                    readOnly,
                    contextFactory,
                    config,
                    NO_MONITOR,
                    openOptions);

            relationshipIdGenerator = new RelationshipIdGenerator(relationshipIdMapStore);

            dynamicNodeStore = DynamicStore.create(
                    databaseLayout.getDatabaseName(),
                    databaseLayout.dynamicNodeStore(),
                    pageCache,
                    idGeneratorFactory,
                    BlockStoreIdType.XD_NODE,
                    readOnly,
                    localRecordSizes.xdNodeRecordUnitSize,
                    Integer.MAX_VALUE,
                    contextFactory,
                    config,
                    NO_MONITOR,
                    XD_NODE_CURSOR,
                    openOptions);

            dynamicRelationshipStore = DynamicStore.create(
                    databaseLayout.getDatabaseName(),
                    databaseLayout.dynamicRelationshipStore(),
                    pageCache,
                    idGeneratorFactory,
                    BlockStoreIdType.XD_RELATIONSHIP,
                    readOnly,
                    localRecordSizes.xdRelationshipRecordUnitSize,
                    config.get(dynamic_relationships_record_max_units),
                    contextFactory,
                    config,
                    NO_MONITOR,
                    XD_RELATIONSHIPS_CURSOR,
                    openOptions);

            bigPropertyValueStore = BigPropertyValueStore.create(
                    databaseName,
                    databaseLayout.bigPropertyStore(),
                    pageCache,
                    idGeneratorFactory,
                    readOnly,
                    contextFactory,
                    config,
                    NO_MONITOR,
                    openOptions,
                    ctx -> new BigPropertyValueStoreFreeIds(this, ctx, 100_000, memoryTracker),
                    localBlockStoreVersion.layoutVersion());

            countsStore = openCountStore(
                    fs,
                    databaseLayout,
                    pageCache,
                    config,
                    contextFactory,
                    pageCacheTracer,
                    recoveryCleanupWorkCollector,
                    readOnly,
                    internalLogProvider,
                    logMetadataProvider,
                    recoveryStartupChecker,
                    multiVersioned,
                    databaseName,
                    jobScheduler);

            propertyKeyTokenStore = openTokenStore(
                    databaseName,
                    databaseLayout.propertyKeyTokenStore(),
                    BlockStoreIdType.PROPERTY_KEY_TOKEN,
                    BlockLimitations.MAX_PROPERTY_KEY_TOKEN_ID,
                    pageCache,
                    fs,
                    config,
                    idGeneratorFactory,
                    recoveryCleanupWorkCollector,
                    readOnly,
                    contextFactory,
                    pageCacheTracer,
                    openOptions,
                    memoryTracker,
                    TokenType.PROPERTY_KEY,
                    databaseDependencies);

            relationshipTypeTokenStore = openTokenStore(
                    databaseName,
                    databaseLayout.relationshipTypeTokenStore(),
                    BlockStoreIdType.RELATIONSHIP_TYPE_TOKEN,
                    BlockLimitations.MAX_RELATIONSHIP_TYPE_TOKEN_ID,
                    pageCache,
                    fs,
                    config,
                    idGeneratorFactory,
                    recoveryCleanupWorkCollector,
                    readOnly,
                    contextFactory,
                    pageCacheTracer,
                    openOptions,
                    memoryTracker,
                    TokenType.RELATIONSHIP_TYPE,
                    databaseDependencies);

            labelTokenStore = openTokenStore(
                    databaseName,
                    databaseLayout.labelTokenStore(),
                    BlockStoreIdType.LABEL_TOKEN,
                    BlockLimitations.MAX_LABEL_TOKEN_ID,
                    pageCache,
                    fs,
                    config,
                    idGeneratorFactory,
                    recoveryCleanupWorkCollector,
                    readOnly,
                    contextFactory,
                    pageCacheTracer,
                    openOptions,
                    memoryTracker,
                    TokenType.LABEL,
                    databaseDependencies);

            tokenNameLookup =
                    tokenNameLookup(propertyKeyTokenStore, relationshipTypeTokenStore, labelTokenStore, cursorContext);

            schemaStore = openSchemaStore(
                    databaseLayout,
                    pageCache,
                    fs,
                    config,
                    idGeneratorFactory,
                    recoveryCleanupWorkCollector,
                    tokenNameLookup,
                    readOnly,
                    contextFactory,
                    pageCacheTracer,
                    openOptions,
                    databaseDependencies);
            SchemaCache schemaCache = new SchemaCache(constraintSemantics, indexConfigCompleter, indexingBehaviour);

            vectorStores = vectorStoreHolderFactory.with(
                    logMetadataProvider.kernelVersion(),
                    fs,
                    databaseLayout,
                    databaseName,
                    pageCache,
                    idGeneratorFactory,
                    readOnly,
                    contextFactory,
                    config,
                    localBlockStoreVersion.layoutVersion(),
                    memoryTracker,
                    internalLogProvider,
                    databaseLayout.vectorStoresStore(),
                    recoveryCleanupWorkCollector,
                    pageCacheTracer,
                    openOptions,
                    databaseDependencies);

            hugeEntityStore = createHugeEntityStore(
                    pageCache,
                    fs,
                    databaseLayout,
                    recoveryCleanupWorkCollector,
                    readOnly,
                    contextFactory,
                    pageCacheTracer,
                    config,
                    databaseName,
                    bigPropertyValueStore,
                    vectorStores,
                    databaseDependencies,
                    multiVersioned,
                    localBlockStoreVersion);

            // If we're creating the database as part of this call we want to create the meta data store last
            // because of how "database existence" is based on the presence of the meta data store file.
            if (metaDataStore == null) {
                metaDataStore = instantiateMetadataStore(
                        openOptions,
                        supportedVersions,
                        formatNameForNewStore,
                        store -> {
                            store.setX1NodeRecordUnitSize(localRecordSizes.x1NodeRecordUnitSize);
                            store.setX1RelationshipRecordUnitSize(localRecordSizes.x1RelationshipsRecordUnitSize);
                            store.setXdNodeRecordUnitSize(localRecordSizes.xdNodeRecordUnitSize);
                            store.setXdRelationshipRecordUnitSize(localRecordSizes.xdRelationshipRecordUnitSize);
                            store.setStoreSegmentSize(storeSegmentSize(openOptions));
                            additionalOnCreationHook.onCreation(store);
                        },
                        databaseCreationOptions);
            }

            OntologyStore ontology =
                    OntologyStore.open(fs, databaseLayout.ontologyStore().baseSegment());

            success = true;

            this.x1Store = x1Store;
            this.bigPropertyValueStore = bigPropertyValueStore;
            this.denseStore = denseStore;
            this.relationshipIdMapStore = relationshipIdMapStore;
            this.relationshipIdGenerator = relationshipIdGenerator;
            this.relationshipDegreesStore = relationshipDegreesStore;
            this.dynamicNodeStore = dynamicNodeStore;
            this.dynamicRelationshipStore = dynamicRelationshipStore;
            this.metaDataStore = metaDataStore;
            this.countsStore = countsStore;
            this.schemaStore = schemaStore;
            this.schemaCache = schemaCache;
            this.propertyKeyTokenStore = propertyKeyTokenStore;
            this.relationshipTypeTokenStore = relationshipTypeTokenStore;
            this.labelTokenStore = labelTokenStore;
            this.vectorStores = vectorStores;
            this.hugeEntityStore = hugeEntityStore;
            this.ontology = ontology;
            addStoresToLife();
            this.log = internalLogProvider.getLog(getClass());
            this.blockStoreVersion = localBlockStoreVersion;
            this.recordSizes = localRecordSizes;
            this.idGeneratorSupplier = idGeneratorFactory;
        } finally {
            if (!success) {
                closeAllSilently(
                        x1Store,
                        bigPropertyValueStore,
                        denseStore,
                        relationshipDegreesStore,
                        relationshipIdMapStore,
                        dynamicNodeStore,
                        dynamicRelationshipStore,
                        metaDataStore,
                        countsStore,
                        schemaStore,
                        propertyKeyTokenStore,
                        relationshipTypeTokenStore,
                        labelTokenStore,
                        vectorStores,
                        hugeEntityStore);
            }
        }
    }

    private CountsStore openCountStore(
            FileSystemAbstraction fs,
            BlockDatabaseLayout databaseLayout,
            PageCache pageCache,
            Config config,
            CursorContextFactory contextFactory,
            PageCacheTracer pageCacheTracer,
            RecoveryCleanupWorkCollector recoveryCleanupWorkCollector,
            boolean readOnly,
            InternalLogProvider internalLogProvider,
            LogMetadataProvider logMetadataProvider,
            RecoveryStartupChecker recoveryStartupChecker,
            boolean multiVersioned,
            String databaseName,
            JobScheduler jobScheduler)
            throws IOException {
        if (multiVersioned) {
            return new NonTransactionalCountsStore(
                    pageCache,
                    fs,
                    databaseLayout.countStore(),
                    recoveryCleanupWorkCollector,
                    readOnly,
                    contextFactory,
                    pageCacheTracer,
                    databaseName,
                    internalLogProvider,
                    openOptions,
                    () -> logMetadataProvider.getLastClosedBatch().appendIndex(),
                    jobScheduler,
                    config.get(counts_store_max_cached_entries));
        }
        return new GBPTreeCountsStore(
                pageCache,
                databaseLayout.countStore(),
                fs,
                recoveryCleanupWorkCollector,
                new BlockCountsBuilder(this, logMetadataProvider, ProgressMonitorFactory.NONE, internalLogProvider),
                readOnly,
                GBPTreeGenericCountsStore.NO_MONITOR,
                databaseName,
                config.get(counts_store_max_cached_entries),
                internalLogProvider,
                contextFactory,
                pageCacheTracer,
                openOptions,
                recoveryStartupChecker);
    }

    private static long storeSegmentSize(ImmutableSet<OpenOption> openOptions) {
        for (OpenOption option : openOptions) {
            if (option instanceof SegmentedOpenOption(long pagesPerSegment)) {
                return pagesPerSegment;
            }
        }
        return 0;
    }

    private DenseRelationshipStore createDenseRelationshipStore(
            FileSystemAbstraction fs,
            BlockDatabaseLayout databaseLayout,
            PageCache pageCache,
            Config config,
            CursorContextFactory contextFactory,
            PageCacheTracer pageCacheTracer,
            RecoveryCleanupWorkCollector recoveryCleanupWorkCollector,
            boolean readOnly,
            CursorAccessPatternTracer cursorAccessPatternTracer,
            DependencyResolver databaseDependencies,
            boolean singleThreadedApply,
            boolean singleRoot,
            String databaseName,
            BlockStoreVersion localBlockStoreVersion) {
        if (singleRoot) {
            return new SingleRootDenseRelationshipStore(
                    databaseName,
                    pageCache,
                    fs,
                    databaseLayout.denseRelationshipsStore(),
                    recoveryCleanupWorkCollector,
                    readOnly,
                    contextFactory,
                    pageCacheTracer,
                    config,
                    cursorAccessPatternTracer,
                    openOptions,
                    localBlockStoreVersion.layoutVersion(),
                    databaseDependencies,
                    singleThreadedApply);
        }
        return new MultiRootDenseRelationshipStore(
                databaseName,
                pageCache,
                fs,
                databaseLayout.denseRelationshipsStore(),
                recoveryCleanupWorkCollector,
                readOnly,
                contextFactory,
                pageCacheTracer,
                config,
                cursorAccessPatternTracer,
                config.get(GraphDatabaseInternalSettings.dense_relationships_store_root_cache_size),
                openOptions,
                localBlockStoreVersion.layoutVersion(),
                databaseDependencies,
                singleThreadedApply);
    }

    private HugeEntityStore createHugeEntityStore(
            PageCache pageCache,
            FileSystemAbstraction fs,
            BlockDatabaseLayout databaseLayout,
            RecoveryCleanupWorkCollector recoveryCleanupWorkCollector,
            boolean readOnly,
            CursorContextFactory contextFactory,
            PageCacheTracer pageCacheTracer,
            Config config,
            String databaseName,
            BigPropertyValueStore bigPropertyValueStore,
            VectorStoreHolder vectorStores,
            DependencyResolver databaseDependencies,
            boolean multiVersioned,
            BlockStoreVersion localBlockStoreVersion) {
        if (multiVersioned) {
            return new SingleRootHugeEntityStore(
                    pageCache,
                    fs,
                    databaseLayout.hugeEntityStore(),
                    recoveryCleanupWorkCollector,
                    readOnly,
                    contextFactory,
                    pageCacheTracer,
                    config,
                    databaseName,
                    bigPropertyValueStore,
                    vectorStores,
                    openOptions,
                    localBlockStoreVersion.layoutVersion(),
                    databaseDependencies);
        }
        return new MultiRootHugeEntityStore(
                pageCache,
                fs,
                databaseLayout.hugeEntityStore(),
                recoveryCleanupWorkCollector,
                readOnly,
                contextFactory,
                pageCacheTracer,
                config,
                databaseName,
                bigPropertyValueStore,
                vectorStores,
                openOptions,
                localBlockStoreVersion.layoutVersion(),
                databaseDependencies);
    }

    private static BlockStoreVersion detectBlockStoreVersion(
            BlockStoreVersions supportedVersions, GBPTreeMetaDataStore metaDataStore, String formatName) {
        if (metaDataStore != null) {
            return supportedVersions.findStoreVersionOrThrow(metaDataStore.getStoreId());
        }
        return supportedVersions.findStoreVersionOrThrow(supportedVersions.findLatestVersion(formatName));
    }

    private static InternalRecordSizes detectRecordSizes(
            BaseRecordUnitSizes customBaseRecordUnitSizesOnCreate,
            GBPTreeMetaDataStore metaDataStore,
            boolean multiVersioned) {
        if (metaDataStore != null) {
            return loadX1AccessorsRecordUnitSizes(metaDataStore, multiVersioned);
        }
        return new InternalRecordSizes(
                customOrDefaultRecordUnitSizes(customBaseRecordUnitSizesOnCreate, multiVersioned));
    }

    static ImmutableSet<OpenOption> selectOpenOptionsFromStoreOrConfig(
            ImmutableSet<OpenOption> configBasedOpenOptions, GBPTreeMetaDataStore metaDataStore) {
        if (metaDataStore == null) {
            return configBasedOpenOptions;
        }

        var openOptions = configBasedOpenOptions.reject(option -> option instanceof SegmentedOpenOption);
        var storeSegmentSize = metaDataStore.getStoreSegmentSize();
        if (storeSegmentSize.isPresent()) {
            long segmentSize = storeSegmentSize.getAsLong();
            if (segmentSize > 0) {
                openOptions = openOptions.newWith(new SegmentedOpenOption(segmentSize));
            }
        }

        String existingFormat = metaDataStore.getStoreId().getFormatName();
        if (existingFormat.contains("multiversion")) {
            return openOptions.newWith(PageCacheOpenOptions.MULTI_VERSIONED);
        }

        return openOptions.newWithout(PageCacheOpenOptions.MULTI_VERSIONED);
    }

    private static BaseRecordUnitSizes customOrDefaultRecordUnitSizes(
            BaseRecordUnitSizes customBaseRecordUnitSizesOnCreate, boolean multiVersioned) {
        if (customBaseRecordUnitSizesOnCreate != DEFAULT_RECORD_SIZES) {
            return customBaseRecordUnitSizesOnCreate;
        }
        if (multiVersioned) {
            return MVCC_RECORD_SIZES;
        }
        return DEFAULT_RECORD_SIZES;
    }

    private GBPTreeMetaDataStore openMetadataStoreIfExists(
            BlockStoreVersions supportedVersions, String formatName, ImmutableSet<OpenOption> openOptions) {
        if (databaseLayout.metadataStore().exists(fs)) {
            try {
                return instantiateMetadataStore(
                        openOptions,
                        supportedVersions,
                        formatName,
                        store -> {
                            throw new MetadataStoreNotInitializedException();
                        },
                        DatabaseCreationOptions.EMPTY_CREATION_OPTIONS);
            } catch (MetadataStoreNotInitializedException e) {
                // There is a window where the file exists, but its first internal checkpoint hasn't been made
                // and so it's effectively the same as the file not existing.
            }
        }
        return null;
    }

    private GBPTreeMetaDataStore instantiateMetadataStore(
            ImmutableSet<OpenOption> openOptions,
            BlockStoreVersions supportedVersions,
            String formatName,
            GBPTreeMetaDataStore.OnCreationHook onCreationHook,
            DatabaseCreationOptions databaseCreationOptions) {
        return new GBPTreeMetaDataStore(
                databaseLayout.getDatabaseName(),
                pageCache,
                fs,
                databaseLayout.metadataStore(),
                readOnly,
                contextFactory,
                pageCacheTracer,
                openOptions,
                false,
                databaseDependencies,
                () -> {
                    // Just a safety measure to see that an actual KernelVersionProvider gets passed in
                    // for scenarios when the store may get created.
                    // The kernel version will be used during creation soon.
                    logMetadataProvider.kernelVersion();
                    StoreVersionIdentifier latestVersion = supportedVersions.findLatestVersion(formatName);
                    return StoreIds.generateNewStoreId(
                            latestVersion.getStorageEngineName(),
                            latestVersion.getFormatName(),
                            latestVersion.getMajorVersion(),
                            latestVersion.getMinorVersion(),
                            databaseCreationOptions);
                },
                onCreationHook,
                MultiRootGBPTree.NO_MONITOR);
    }

    public long lastCommittedTransactionId() {
        return logMetadataProvider.getLastCommittedTransactionId();
    }

    public InternalLogProvider getLogProvider() {
        return internalLogProvider;
    }

    public LogMetadataProvider getLogMetadataProvider() {
        return logMetadataProvider;
    }

    private void addStoresToLife() {
        life.add(x1Store);
        life.add(denseStore);
        life.add(relationshipIdMapStore);
        life.add(onStart(() -> {
            try (var context = contextFactory.create(Stores.class.getSimpleName() + " startup")) {
                relationshipDegreesStore.start(context, memoryTracker);
            }
        }));
        life.add(onShutdown(relationshipDegreesStore::close));
        life.add(bigPropertyValueStore);
        life.add(dynamicNodeStore);
        life.add(dynamicRelationshipStore);

        life.add(onShutdown(metaDataStore::close));
        life.add(schemaStore);
        life.add(propertyKeyTokenStore);
        life.add(relationshipTypeTokenStore);
        life.add(labelTokenStore);
        life.add(hugeEntityStore);
        life.add(new LifecycleAdapter() {
            @Override
            public void start() throws Exception {
                try (var context = contextFactory.create(Stores.class.getSimpleName() + " startup")) {
                    countsStore.start(context, memoryTracker);
                }
            }

            @Override
            public void shutdown() {
                countsStore.close();
            }
        });
        // Vector stores is the only store that opens its resources in `init``, instead of the constructor.
        // Other stores therefore fail to close their resources if they have not been `init`ialized and an
        // Exception occurs. To avoid that, we add the vectorStores last, so it gets initialized last.
        life.add(vectorStores);
    }

    /// This will close vectorStores and open a new vectorStores, regardless of
    /// the kernel version in the log tail.
    void resetVectorStores(Function<VectorStoreHolderFactory, VectorStoreHolderFactory.Method> methodForFactory)
            throws IOException {
        try (final CursorContext cursorContext = contextFactory.create("resetVectorStoresCheckpoint")) {
            vectorStores.checkpoint(pageCacheTracer, EMPTY_ASYNC_BLOCK_ACCESSOR, cursorContext);
        }
        life.remove(vectorStores);
        vectorStores = life.add(methodForFactory
                .apply(vectorStoreHolderFactory)
                .invoke(
                        fs,
                        databaseLayout,
                        databaseLayout.getDatabaseName(),
                        pageCache,
                        idGeneratorSupplier,
                        readOnly,
                        contextFactory,
                        config,
                        blockStoreVersion.layoutVersion(),
                        memoryTracker,
                        internalLogProvider,
                        databaseLayout.vectorStoresStore(),
                        recoveryCleanupWorkCollector,
                        pageCacheTracer,
                        openOptions,
                        databaseDependencies));
    }

    public void reloadSchemaCache(boolean ignoreMalformed) throws MalformedSchemaRuleException {
        try (var cursorContext = contextFactory.create("reloadSchemaCache")) {
            schemaCache.load(schemaStore.loadRules(ignoreMalformed, cursorContext));
        }
    }

    public void reloadSchemaCacheUnchecked() {
        try {
            reloadSchemaCache(false);
        } catch (MalformedSchemaRuleException e) {
            throw new RuntimeException(e);
        }
    }

    public RelationshipIdGenerator relationshipIdGenerator() {
        return relationshipIdGenerator;
    }

    private List<CheckpointableStore> allIndividualStores() {
        List<CheckpointableStore> allStores = new ArrayList<>(List.of(
                x1Store,
                bigPropertyValueStore,
                relationshipIdMapStore,
                denseStore,
                dynamicNodeStore,
                dynamicRelationshipStore,
                schemaStore,
                propertyKeyTokenStore,
                relationshipTypeTokenStore,
                labelTokenStore,
                hugeEntityStore,
                countsStore,
                relationshipDegreesStore,
                metaDataStore));
        if (vectorStores.enabled()) {
            allStores.add(vectorStores);
        }
        return allStores;
    }

    public void checkpoint(
            DatabaseFlushEvent flushEvent, AsyncBlockAccessor asyncBlockAccessor, CursorContext cursorContext)
            throws IOException {
        for (CheckpointableStore store : allIndividualStores()) {
            log.debug("Checkpointing %s", store.storeFile().baseSegment().getFileName());
            store.checkpoint(flushEvent, asyncBlockAccessor, cursorContext);
        }
    }

    public long compact(
            DatabaseFlushEvent flushEvent, AsyncBlockAccessor asyncBlockAccessor, CursorContext cursorContext)
            throws IOException {
        long numBytesTrimmed = 0;
        for (CheckpointableStore store : allIndividualStores()) {
            log.debug("Compacting %s", store.storeFile().baseSegment().getFileName());
            numBytesTrimmed += store.compact(flushEvent, asyncBlockAccessor, cursorContext);
        }
        return numBytesTrimmed;
    }

    long estimateAvailableReservedSpace() {
        return x1Store.estimateAvailableReservedSpace()
                + dynamicNodeStore.estimateAvailableReservedSpace()
                + dynamicRelationshipStore.estimateAvailableReservedSpace()
                + relationshipIdMapStore.estimateAvailableReservedSpace()
                + bigPropertyValueStore.estimateAvailableReservedSpace()
                + vectorStores.estimateAvailableReservedSpace();
    }

    public static ImmutableSet<OpenOption> openOptions(Config config, PageCache pageCache) {
        var result = DEFAULT_OPEN_OPTIONS;
        if (config.get(db_format).equals(MVCC_NAME)) {
            result = result.newWith(PageCacheOpenOptions.MULTI_VERSIONED);
        }

        if (config.get(GraphDatabaseSettings.pagecache_direct_io)) {
            result = result.newWith(PageCacheOpenOptions.DIRECT);
        }
        long segmentSizeBytes = config.get(GraphDatabaseInternalSettings.store_segment_size);
        if (segmentSizeBytes > 0) {
            long pagesPerSegment = segmentSizeBytes / pageCache.pageSize();
            result = result.newWith(new SegmentedOpenOption(pagesPerSegment));
        }

        return result;
    }

    public static GBPTreeSchemaStore openSchemaStore(
            FileSystemAbstraction fs,
            BlockDatabaseLayout databaseLayout,
            PageCache pageCache,
            PageCacheTracer pageCacheTracer,
            Config config,
            TokenNameLookup tokenNameLookup,
            CursorContextFactory contextFactory,
            DependencyResolver databaseDependencies)
            throws IOException {
        final var databaseName = databaseLayout.getDatabaseName();
        final var recoveryCleanupWorkCollector = immediate();
        return openSchemaStore(
                databaseLayout,
                pageCache,
                fs,
                config,
                createIdGeneratorFactory(databaseName, fs, recoveryCleanupWorkCollector, pageCacheTracer),
                recoveryCleanupWorkCollector,
                tokenNameLookup,
                true,
                contextFactory,
                pageCacheTracer,
                openOptions(config, pageCache),
                databaseDependencies);
    }

    private static TokenNameLookup tokenNameLookup(
            GBPTreeTokenStore propertyKeyTokens,
            GBPTreeTokenStore relationshipTypeTokens,
            GBPTreeTokenStore labelTokens,
            CursorContext cursorContext) {
        return new TokenNameLookup() {
            @Override
            public String labelGetName(int labelId) {
                return tokenName(labelId, id -> labelTokens.loadToken(id, cursorContext));
            }

            @Override
            public String relationshipTypeGetName(int relationshipTypeId) {
                return tokenName(relationshipTypeId, id -> relationshipTypeTokens.loadToken(id, cursorContext));
            }

            @Override
            public String propertyKeyGetName(int propertyKeyId) {
                return tokenName(propertyKeyId, id -> propertyKeyTokens.loadToken(id, cursorContext));
            }

            private String tokenName(int id, ThrowingFunction<Integer, NamedToken, IOException> lookup) {
                try {
                    NamedToken token = lookup.apply(id);
                    return token != null ? token.name() : "<unknown token with id:" + id + ">";
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            }
        };
    }

    private static GBPTreeTokenStore openTokenStore(
            String databaseName,
            StoreFile storeFile,
            IdType idType,
            int maxId,
            PageCache pageCache,
            FileSystemAbstraction fs,
            Config config,
            IdGeneratorFactory idGeneratorFactory,
            RecoveryCleanupWorkCollector recoveryCleanupWorkCollector,
            boolean readOnly,
            CursorContextFactory contextFactory,
            PageCacheTracer pageCacheTracer,
            ImmutableSet<OpenOption> openOptions,
            MemoryTracker memoryTracker,
            TokenType tokenType,
            DependencyResolver databaseDependencies)
            throws IOException {
        return new GBPTreeTokenStore(
                databaseName,
                pageCache,
                fs,
                storeFile,
                config,
                idGeneratorFactory,
                idType,
                maxId,
                recoveryCleanupWorkCollector,
                readOnly,
                contextFactory,
                pageCacheTracer,
                openOptions,
                memoryTracker,
                tokenType,
                databaseDependencies);
    }

    private static GBPTreeSchemaStore openSchemaStore(
            BlockDatabaseLayout databaseLayout,
            PageCache pageCache,
            FileSystemAbstraction fs,
            Config config,
            IdGeneratorFactory idGeneratorFactory,
            RecoveryCleanupWorkCollector recoveryCleanupWorkCollector,
            TokenNameLookup tokenNameLookup,
            boolean readOnly,
            CursorContextFactory contextFactory,
            PageCacheTracer pageCacheTracer,
            ImmutableSet<OpenOption> openOptions,
            DependencyResolver databaseDependencies)
            throws IOException {
        return new GBPTreeSchemaStore(
                databaseLayout.getDatabaseName(),
                pageCache,
                fs,
                databaseLayout.schemaStore(),
                config,
                idGeneratorFactory,
                recoveryCleanupWorkCollector,
                tokenNameLookup,
                readOnly,
                contextFactory,
                pageCacheTracer,
                openOptions,
                databaseDependencies);
    }

    private static IdGeneratorFactory createIdGeneratorFactory(
            String databaseName,
            FileSystemAbstraction fs,
            RecoveryCleanupWorkCollector recoveryCleanupWorkCollector,
            PageCacheTracer pageCacheTracer) {
        return new DefaultIdGeneratorFactory(
                fs, recoveryCleanupWorkCollector, true, pageCacheTracer, databaseName, true, true, null);
    }

    Collection<Path> listStorageFiles(StorageFileSelection selection) {
        List<Path> files = new ArrayList<>();
        if (selection.includeAtomicStoreFiles()) {
            files.addAll(databaseLayout.denseRelationshipsStore().allSegments(fs));
            files.addAll(databaseLayout.schemaStore().allSegments(fs));
            files.addAll(databaseLayout.labelTokenStore().allSegments(fs));
            files.addAll(databaseLayout.propertyKeyTokenStore().allSegments(fs));
            files.addAll(databaseLayout.relationshipTypeTokenStore().allSegments(fs));
            files.addAll(databaseLayout.metadataStore().allSegments(fs));
            if (selection.includeRecoverableFiles()) {
                files.addAll(databaseLayout.relationshipDegreeStore().allSegments(fs));
                files.addAll(databaseLayout.countStore().allSegments(fs));
            }
            files.addAll(databaseLayout.hugeEntityStore().allSegments(fs));
            // index statistics store is provided via IndexingService.snapshotIndexFiles()
        }
        if (selection.includeReplayableStoreFiles()) {
            var segmentsFilter = selection.segmentsFilter();
            files.addAll(segmentsFilter.filter(databaseLayout.dynamicNodeStore().allSegments(fs)));
            files.addAll(segmentsFilter.filter(
                    databaseLayout.dynamicRelationshipStore().allSegments(fs)));
            files.addAll(segmentsFilter.filter(databaseLayout.bigPropertyStore().allSegments(fs)));
            files.addAll(segmentsFilter.filter(databaseLayout.sharedX1Store().allSegments(fs)));
            files.addAll(segmentsFilter.filter(
                    databaseLayout.relationshipIdMapStore().allSegments(fs)));
            Path ontologyFile = databaseLayout.ontologyStore().baseSegment();
            if (fs.fileExists(ontologyFile)) {
                files.add(ontologyFile);
            }
        }
        if (selection.includeIdFiles()) {
            for (BlockDatabaseFile file : BlockDatabaseFile.values()) {
                databaseLayout.idFile(file).ifPresent(storePath -> files.addAll(storePath.allSegments(fs)));
            }
        }
        files.addAll(vectorStores.listFiles(selection));
        return files;
    }

    @Override
    public void close() {
        life.shutdown();
    }

    @Override
    public StorePageCursorSupplier storePageCursorSupplier(BlockAndVectorCursorType type) {
        return switch (type) {
            case X1_CURSOR -> x1Store;
            case XD_NODE_CURSOR -> dynamicNodeStore;
            case XD_RELATIONSHIPS_CURSOR -> dynamicRelationshipStore;
            case BIG_PROPERTY_CURSOR -> bigPropertyValueStore;
            case RELATIONSHIP_ID_CURSOR -> relationshipIdMapStore;
            case VectorCursorType vectorCursorType ->
                // We call into here lazily with vectorCursorTypes.
                // Therefore, we know the vector store must exist in the read path.
                // In the write path, we created the store when generating commands, while we call in here
                // when applying these commands.
                // In recovery, however, we might undo commands for vector stores that no longer exist.
                // Therefore, we allow returning null from here.
                vectorStores.maybeGet(
                        vectorCursorType.idType().coordinate(),
                        vectorCursorType.idType().dimensions());
        };
    }

    public int recordsPerPage(BlockIdType type) {
        return switch (type) {
            case BlockStoreIdType.X1 -> x1Store.recordUnitsPerPage;
            case BlockStoreIdType.XD_NODE -> dynamicNodeStore.recordUnitsPerPage;
            case BlockStoreIdType.XD_RELATIONSHIP -> dynamicRelationshipStore.recordUnitsPerPage;
            case BlockStoreIdType.MAPPED_RELATIONSHIP -> relationshipIdMapStore.recordUnitsPerPage;
            case BlockStoreIdType.BIG_PROPERTY_VALUE -> bigPropertyValueStore.recordUnitsPerPage;
            case BlockStoreIdType.SCHEMA -> 1;
            default -> throw new UnsupportedOperationException(type + " not supported.");
        };
    }

    @Override
    public List<NamedToken> getPropertyKeyTokens(StoreCursors storeCursors, MemoryTracker memoryTracker) {
        return propertyKeyTokenStore.loadTokens(((BlockCachedStoreCursors) storeCursors).context());
    }

    @Override
    public List<NamedToken> getLabelTokens(StoreCursors storeCursors, MemoryTracker memoryTracker) {
        return labelTokenStore.loadTokens(((BlockCachedStoreCursors) storeCursors).context());
    }

    @Override
    public List<NamedToken> getRelationshipTypeTokens(StoreCursors storeCursors, MemoryTracker memoryTracker) {
        return relationshipTypeTokenStore.loadTokens(((BlockCachedStoreCursors) storeCursors).context());
    }

    public TokenHolders loadTokens(CursorContext context) {
        try (var storeCursors = new BlockCachedStoreCursors(this, context)) {
            return TokenHolders.readOnlyTokenHolders(this, storeCursors, memoryTracker);
        }
    }

    public void catchUpCountsStores(LogMetadataProvider logMetadataProvider) {
        countsStore.catchUpToTransactionId(logMetadataProvider.getLastCommittedTransactionId());
        relationshipDegreesStore.catchUpToTransactionId(logMetadataProvider.getLastCommittedTransactionId());
    }

    private static InternalRecordSizes loadX1AccessorsRecordUnitSizes(
            GBPTreeMetaDataStore metaDataStore, boolean multiVersioned) {
        var defaults = multiVersioned ? MVCC_RECORD_SIZES : DEFAULT_RECORD_SIZES;
        int x1NodeRecordUnitSize = metaDataStore.getX1NodeRecordUnitSize().orElse(defaults.nodeRecordUnitSize);
        int x1RelationshipsRecordUnitSize =
                metaDataStore.getX1RelationshipRecordUnitSize().orElse(defaults.relationshipsRecordUnitSize);
        int xdNodeRecordUnitSize = metaDataStore
                .getXdNodeRecordUnitSize()
                .orElseGet(() -> defaults.xdNodeRecordUnitSizeFormula.apply(x1NodeRecordUnitSize));
        int xdRelationshipRecordUnitSize = metaDataStore
                .getXdRelationshipRecordUnitSize()
                .orElseGet(() -> defaults.xdRelationshipRecordUnitSizeFormula.apply(x1RelationshipsRecordUnitSize));
        return new InternalRecordSizes(
                x1NodeRecordUnitSize,
                x1RelationshipsRecordUnitSize,
                xdNodeRecordUnitSize,
                xdRelationshipRecordUnitSize);
    }

    /**
     * Convenience builder for constructing a {@link Stores} instance.
     */
    public static class Builder {
        private final FileSystemAbstraction fs;
        private final BlockDatabaseLayout databaseLayout;
        private final PageCache pageCache;
        private final BlockStoreVersions supportedVersions;

        // These fields below can be considered effectively final, but are not because of the particular
        // builder code used to prevent an explosion of really verbose and long "with" methods.
        // Each "with" method creates a new Builder instance, modifies one field and returns the new builder instance.
        private Config config;
        private IdGeneratorFactory idGeneratorFactory;
        private CursorContextFactory contextFactory;
        private PageCacheTracer pageCacheTracer;
        private RecoveryCleanupWorkCollector recoveryCleanupWorkCollector;
        private boolean readOnly;
        private boolean allowMultiWrites;
        private ConstraintRuleAccessor constraintSemantics;
        private IndexConfigCompleter indexConfigCompleter;
        private MemoryTracker memoryTracker;
        private CursorAccessPatternTracer cursorAccessPatternTracer;
        private InternalLogProvider internalLogProvider;
        private final LogMetadataProvider logMetadataProvider;
        private DependencyResolver dependencyResolver;
        private BaseRecordUnitSizes customBaseRecordUnitSizes;
        private GBPTreeMetaDataStore.OnCreationHook additionalOnCreationHook;
        private VectorStoreHolderFactory vectorStoreHolderFactory;
        private DatabaseCreationOptions databaseCreationOptions;
        private DatabaseHealth databaseHealth;
        private JobScheduler jobScheduler;
        private boolean singleThreadedApply;
        private boolean singleRootDenseStore;
        private RecoveryStartupChecker recoveryStartupChecker;
        private boolean preallocateX1 = true;

        private Builder(
                FileSystemAbstraction fs,
                BlockDatabaseLayout databaseLayout,
                PageCache pageCache,
                Config config,
                IdGeneratorFactory idGeneratorFactory,
                CursorContextFactory contextFactory,
                PageCacheTracer pageCacheTracer,
                RecoveryCleanupWorkCollector recoveryCleanupWorkCollector,
                boolean readOnly,
                boolean allowMultiWrites,
                ConstraintRuleAccessor constraintSemantics,
                IndexConfigCompleter indexConfigCompleter,
                MemoryTracker memoryTracker,
                CursorAccessPatternTracer cursorAccessPatternTracer,
                InternalLogProvider internalLogProvider,
                LogMetadataProvider logMetadataProvider,
                BlockStoreVersions supportedVersions,
                DependencyResolver dependencyResolver,
                BaseRecordUnitSizes customBaseRecordUnitSizes,
                GBPTreeMetaDataStore.OnCreationHook additionalOnCreationHook,
                VectorStoreHolderFactory vectorStoreHolderFactory,
                DatabaseCreationOptions databaseCreationOptions,
                DatabaseHealth databaseHealth,
                JobScheduler jobScheduler,
                boolean singleThreadedApply,
                boolean singleRootDenseStore,
                RecoveryStartupChecker recoveryStartupChecker) {
            this.fs = fs;
            this.databaseLayout = databaseLayout;
            this.pageCache = pageCache;
            this.config = config;
            this.idGeneratorFactory = idGeneratorFactory;
            this.contextFactory = contextFactory;
            this.pageCacheTracer = pageCacheTracer;
            this.recoveryCleanupWorkCollector = recoveryCleanupWorkCollector;
            this.readOnly = readOnly;
            this.allowMultiWrites = allowMultiWrites;
            this.constraintSemantics = constraintSemantics;
            this.indexConfigCompleter = indexConfigCompleter;
            this.memoryTracker = memoryTracker;
            this.cursorAccessPatternTracer = cursorAccessPatternTracer;
            this.internalLogProvider = internalLogProvider;
            this.logMetadataProvider = logMetadataProvider;
            this.supportedVersions = supportedVersions;
            this.dependencyResolver = dependencyResolver;
            this.customBaseRecordUnitSizes = customBaseRecordUnitSizes;
            this.additionalOnCreationHook = additionalOnCreationHook;
            this.vectorStoreHolderFactory = vectorStoreHolderFactory;
            this.databaseCreationOptions = databaseCreationOptions;
            this.databaseHealth = databaseHealth;
            this.jobScheduler = jobScheduler;
            this.singleThreadedApply = singleThreadedApply;
            this.singleRootDenseStore = singleRootDenseStore;
            this.recoveryStartupChecker = recoveryStartupChecker;
        }

        private Builder(Builder source, Consumer<Builder> modifier) {
            this(
                    source.fs,
                    source.databaseLayout,
                    source.pageCache,
                    source.config,
                    source.idGeneratorFactory,
                    source.contextFactory,
                    source.pageCacheTracer,
                    source.recoveryCleanupWorkCollector,
                    source.readOnly,
                    source.allowMultiWrites,
                    source.constraintSemantics,
                    source.indexConfigCompleter,
                    source.memoryTracker,
                    source.cursorAccessPatternTracer,
                    source.internalLogProvider,
                    source.logMetadataProvider,
                    source.supportedVersions,
                    source.dependencyResolver,
                    source.customBaseRecordUnitSizes,
                    source.additionalOnCreationHook,
                    source.vectorStoreHolderFactory,
                    source.databaseCreationOptions,
                    source.databaseHealth,
                    source.jobScheduler,
                    source.singleThreadedApply,
                    source.singleRootDenseStore,
                    source.recoveryStartupChecker);
            this.preallocateX1 = source.preallocateX1;
            modifier.accept(this);
        }

        public Builder with(Config config) {
            return new Builder(this, b -> b.config = config);
        }

        public Builder with(IdGeneratorFactory idGeneratorFactory) {
            return new Builder(this, b -> b.idGeneratorFactory = idGeneratorFactory);
        }

        public Builder with(CursorContextFactory contextFactory) {
            return new Builder(this, b -> b.contextFactory = contextFactory);
        }

        public Builder with(PageCacheTracer pageCacheTracer) {
            return new Builder(this, b -> b.pageCacheTracer = pageCacheTracer);
        }

        public Builder with(RecoveryCleanupWorkCollector recoveryCleanupWorkCollector) {
            return new Builder(this, b -> b.recoveryCleanupWorkCollector = recoveryCleanupWorkCollector);
        }

        public Builder readOnly() {
            return new Builder(this, b -> b.readOnly = true);
        }

        public Builder with(ConstraintRuleAccessor constraintSemantics) {
            return new Builder(this, b -> b.constraintSemantics = constraintSemantics);
        }

        public Builder withMultiWritesAllowed() {
            return new Builder(this, b -> b.allowMultiWrites = true);
        }

        public Builder with(IndexConfigCompleter indexConfigCompleter) {
            return new Builder(this, b -> b.indexConfigCompleter = indexConfigCompleter);
        }

        public Builder with(MemoryTracker memoryTracker) {
            return new Builder(this, b -> b.memoryTracker = memoryTracker);
        }

        public Builder with(CursorAccessPatternTracer cursorAccessPatternTracer) {
            return new Builder(this, b -> b.cursorAccessPatternTracer = cursorAccessPatternTracer);
        }

        public Builder with(InternalLogProvider internalLogProvider) {
            return new Builder(this, b -> b.internalLogProvider = internalLogProvider);
        }

        public Builder with(DatabaseCreationOptions databaseCreationOptions) {
            return new Builder(this, b -> b.databaseCreationOptions = databaseCreationOptions);
        }

        public Builder with(DependencyResolver dependencyResolver) {
            return new Builder(this, b -> b.dependencyResolver = dependencyResolver);
        }

        public Builder with(BaseRecordUnitSizes customBaseRecordUnitSizes) {
            return new Builder(this, b -> b.customBaseRecordUnitSizes = customBaseRecordUnitSizes);
        }

        public Builder with(GBPTreeMetaDataStore.OnCreationHook additionalOnCreationHook) {
            return new Builder(this, b -> b.additionalOnCreationHook = additionalOnCreationHook);
        }

        public Builder with(VectorStoreHolderFactory vectorStoreHolderFactory) {
            return new Builder(this, b -> b.vectorStoreHolderFactory = vectorStoreHolderFactory);
        }

        public Builder with(DatabaseHealth databaseHealth) {
            return new Builder(this, b -> b.databaseHealth = databaseHealth);
        }

        public Builder with(JobScheduler jobScheduler) {
            return new Builder(this, b -> b.jobScheduler = jobScheduler);
        }

        public Builder with(RecoveryStartupChecker recoveryStartupChecker) {
            return new Builder(this, b -> b.recoveryStartupChecker = recoveryStartupChecker);
        }

        public Builder withSingleThreadedApply(boolean singleThreadedApply) {
            return new Builder(this, b -> b.singleThreadedApply = singleThreadedApply);
        }

        @VisibleForTesting
        public Builder withSingleRootDenseStore(boolean singleRootDenseStore) {
            return new Builder(this, b -> b.singleRootDenseStore = singleRootDenseStore);
        }

        /**
         * Maps the x1 store without the page cache preallocating its file, for a writer that reserves its own ranges
         * with {@link BareBoneSingleFileStore.DirectPageWriter#reserve}.
         */
        public Builder withoutX1Preallocation() {
            return new Builder(this, b -> b.preallocateX1 = false);
        }

        public Stores build() throws IOException {
            return new Stores(
                    fs,
                    databaseLayout,
                    pageCache,
                    config,
                    idGeneratorFactory,
                    contextFactory,
                    pageCacheTracer,
                    recoveryCleanupWorkCollector,
                    readOnly,
                    allowMultiWrites,
                    constraintSemantics,
                    indexConfigCompleter,
                    memoryTracker,
                    cursorAccessPatternTracer,
                    internalLogProvider,
                    logMetadataProvider,
                    supportedVersions,
                    dependencyResolver,
                    customBaseRecordUnitSizes,
                    additionalOnCreationHook,
                    vectorStoreHolderFactory,
                    databaseCreationOptions,
                    databaseHealth,
                    jobScheduler,
                    singleThreadedApply,
                    singleRootDenseStore,
                    recoveryStartupChecker,
                    preallocateX1);
        }
    }

    public static Builder blockStores(
            FileSystemAbstraction fs,
            BlockDatabaseLayout databaseLayout,
            PageCache pageCache,
            BlockStoreVersions supportedVersions,
            LogMetadataProvider logMetadataProvider) {
        final var recoveryCleanupWorkCollector = immediate();
        final var config = Config.defaults();
        return new Builder(
                fs,
                databaseLayout,
                pageCache,
                config,
                createIdGeneratorFactory(
                        databaseLayout.getDatabaseName(), fs, recoveryCleanupWorkCollector, PageCacheTracer.NULL),
                CursorContextFactory.NULL_CONTEXT_FACTORY,
                PageCacheTracer.NULL,
                recoveryCleanupWorkCollector,
                false,
                false,
                new StandardConstraintRuleAccessor(),
                (i, indexingBehaviour) -> i,
                EmptyMemoryTracker.INSTANCE,
                NO_TRACING,
                NullLogProvider.getInstance(),
                logMetadataProvider,
                supportedVersions,
                EmptyDependencyResolver.EMPTY_RESOLVER,
                Stores.DEFAULT_RECORD_SIZES,
                GBPTreeMetaDataStore.EMPTY_CREATION_HOOK,
                VectorStoreHolderFactory.FAILING,
                DatabaseCreationOptions.EMPTY_CREATION_OPTIONS,
                null,
                null,
                false,
                false,
                RecoveryStartupChecker.EMPTY_CHECKER);
    }

    public BlockStoreVersion storeVersion() {
        return blockStoreVersion;
    }

    public BlockLayoutVersion layoutVersion() {
        return blockStoreVersion.layoutVersion();
    }

    public LayoutBasedCursorSelector cursorSelector() {
        return layoutVersion().cursorSelector();
    }

    @FunctionalInterface
    public interface XDFromX1Formula {
        int apply(int x1Size);
    }

    /**
     * A "user"-controllable sizing of records in block format.
     * @param nodeRecordUnitSize                  the size of the node data part in X1
     * @param relationshipsRecordUnitSize         the size of the relationships data part in X1
     * @param xdNodeRecordUnitSizeFormula         the XD node record unit size formula
     * @param xdRelationshipRecordUnitSizeFormula the XD relationship record unit size formula
     */
    public record BaseRecordUnitSizes(
            int nodeRecordUnitSize,
            int relationshipsRecordUnitSize,
            XDFromX1Formula xdNodeRecordUnitSizeFormula,
            XDFromX1Formula xdRelationshipRecordUnitSizeFormula) {
        public BaseRecordUnitSizes {
            // Bounded by the X1 data header size fields: 7 bits for node labels/properties, 6 bits for relationships
            checkArgument(
                    nodeRecordUnitSize > 0 && nodeRecordUnitSize <= 128,
                    "Invalid X1 node record units size %d",
                    nodeRecordUnitSize);
            checkArgument(
                    relationshipsRecordUnitSize > 0 && relationshipsRecordUnitSize <= 65,
                    "Invalid X1 relationships record units size %d",
                    relationshipsRecordUnitSize);
        }

        public BaseRecordUnitSizes(int nodeRecordUnitSize, int relationshipsRecordUnitSize) {
            this(
                    nodeRecordUnitSize,
                    relationshipsRecordUnitSize,
                    BaseRecordUnitSizes::defaultXdRecordUnitSize,
                    BaseRecordUnitSizes::defaultXdRecordUnitSize);
        }

        private static int defaultXdRecordUnitSize(int x1RecordUnitSize) {
            return ceilingPowerOfTwo((x1RecordUnitSize - 1) * 2 + 1);
        }
    }

    /**
     * Internal sizing of records calculated from {@link BaseRecordUnitSizes}.
     */
    public static class InternalRecordSizes {
        public final int x1NodeRecordUnitSize;
        public final int x1RelationshipsRecordUnitSize;
        public final int x1NodeDataSizeWithoutXd;
        public final int x1NodeDataSizeWithXd;
        public final int x1RelationshipDataSizeWithoutXd;
        public final int x1RelationshipDataSizeWithXd;
        public final int relationshipTypeBloomFilterNumLongs;
        public final int relationshipTypeBloomFilterSize;

        public final int xdNodeRecordUnitSize;
        public final int xdRelationshipRecordUnitSize;

        InternalRecordSizes(BaseRecordUnitSizes baseRecordUnitSizes) {
            this(
                    baseRecordUnitSizes.nodeRecordUnitSize,
                    baseRecordUnitSizes.relationshipsRecordUnitSize,
                    baseRecordUnitSizes.xdNodeRecordUnitSizeFormula.apply(baseRecordUnitSizes.nodeRecordUnitSize),
                    baseRecordUnitSizes.xdRelationshipRecordUnitSizeFormula.apply(
                            baseRecordUnitSizes.relationshipsRecordUnitSize));
        }

        InternalRecordSizes(
                int x1NodeRecordUnitSize,
                int x1RelationshipsRecordUnitSize,
                int xdNodeRecordUnitSize,
                int xdRelationshipRecordUnitSize) {
            this.x1NodeRecordUnitSize = x1NodeRecordUnitSize;
            this.x1RelationshipsRecordUnitSize = x1RelationshipsRecordUnitSize;
            this.x1NodeDataSizeWithoutXd = NodeFormat.x1NodeDataSizeWithoutXd(x1NodeRecordUnitSize);
            this.x1NodeDataSizeWithXd = NodeFormat.x1NodeDataSizeWithXd(x1NodeRecordUnitSize);
            this.x1RelationshipDataSizeWithoutXd =
                    NodeRelsFormat.x1RelationshipDataSizeWithoutXd(x1RelationshipsRecordUnitSize);
            this.x1RelationshipDataSizeWithXd =
                    NodeRelsFormat.x1RelationshipDataSizeWithXd(x1RelationshipsRecordUnitSize);
            this.relationshipTypeBloomFilterNumLongs =
                    RelationshipTypeBloomFilter.numFilterLongs(x1RelationshipDataSizeWithXd);
            this.relationshipTypeBloomFilterSize = relationshipTypeBloomFilterNumLongs * Long.BYTES;

            this.xdNodeRecordUnitSize = xdNodeRecordUnitSize;
            this.xdRelationshipRecordUnitSize = xdRelationshipRecordUnitSize;
        }
    }

    private static class MetadataStoreNotInitializedException extends IllegalStateException {
        MetadataStoreNotInitializedException() {
            super("Metadata store not properly initialized");
        }
    }
}
