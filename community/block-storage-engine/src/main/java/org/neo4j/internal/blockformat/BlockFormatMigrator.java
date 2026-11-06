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

import static org.neo4j.index.internal.gbptree.RecoveryCleanupWorkCollector.immediate;
import static org.neo4j.internal.blockformat.AbstractVectorStoreHolder.instantiateVectorStoresTree;
import static org.neo4j.io.async.AsyncBlockAccessor.EMPTY_ASYNC_BLOCK_ACCESSOR;
import static org.neo4j.kernel.impl.storemigration.FileOperation.COPY;
import static org.neo4j.kernel.impl.storemigration.FileOperation.MOVE;
import static org.neo4j.kernel.impl.storemigration.StoreMigratorFileOperation.fileOperation;

import java.io.IOException;
import java.nio.file.OpenOption;
import java.nio.file.Path;
import java.security.SecureRandom;
import org.apache.commons.lang3.mutable.MutableBoolean;
import org.eclipse.collections.api.set.ImmutableSet;
import org.neo4j.batchimport.api.IndexImporterFactory;
import org.neo4j.common.EmptyDependencyResolver;
import org.neo4j.configuration.Config;
import org.neo4j.configuration.GraphDatabaseInternalSettings;
import org.neo4j.counts.CountsUpdater;
import org.neo4j.dbms.database.readonly.DatabaseReadOnlyChecker;
import org.neo4j.exceptions.KernelException;
import org.neo4j.internal.blockformat.counts.BlockDegreeUpdater;
import org.neo4j.internal.blockformat.counts.BlockDegreesRebuilder;
import org.neo4j.internal.blockformat.counts.BlockGBPTreeRelationshipDegreesStore;
import org.neo4j.internal.counts.CountsBuilder;
import org.neo4j.internal.counts.GBPTreeCountsStore;
import org.neo4j.internal.counts.GBPTreeGenericCountsStore;
import org.neo4j.internal.helpers.progress.ProgressListener;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.layout.DatabaseLayout;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.io.pagecache.context.CursorContextFactory;
import org.neo4j.io.pagecache.tracing.PageCacheTracer;
import org.neo4j.kernel.KernelVersion;
import org.neo4j.kernel.impl.storemigration.ExistingTargetStrategy;
import org.neo4j.kernel.recovery.RecoveryStartupChecker;
import org.neo4j.logging.internal.LogService;
import org.neo4j.memory.EmptyMemoryTracker;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.storageengine.api.ExternalStoreId;
import org.neo4j.storageengine.api.RelationshipDirection;
import org.neo4j.storageengine.api.StoreId;
import org.neo4j.storageengine.api.StoreVersion;
import org.neo4j.storageengine.migration.AbstractStoreMigrationParticipant;
import org.neo4j.wal.LogTailMetadata;

public class BlockFormatMigrator extends AbstractStoreMigrationParticipant {
    private final Config config;
    private final LogService logService;
    private final FileSystemAbstraction fileSystem;
    private final PageCache pageCache;
    private final PageCacheTracer pageCacheTracer;
    private final CursorContextFactory contextFactory;
    private final MemoryTracker memoryTracker;
    private final BlockStorageEngineFactory storageEngineFactory;
    private final ImmutableSet<OpenOption> openOptions;

    public BlockFormatMigrator(
            FileSystemAbstraction fileSystem,
            PageCache pageCache,
            PageCacheTracer pageCacheTracer,
            Config config,
            LogService logService,
            CursorContextFactory contextFactory,
            MemoryTracker memoryTracker,
            BlockStorageEngineFactory storageEngineFactory) {
        super(STORE_FILES_MIGRATOR_NAME);
        this.fileSystem = fileSystem;
        this.pageCache = pageCache;
        this.config = config;
        this.logService = logService;
        this.pageCacheTracer = pageCacheTracer;
        this.contextFactory = contextFactory;
        this.memoryTracker = memoryTracker;
        this.storageEngineFactory = storageEngineFactory;
        this.openOptions = Stores.openOptions(config, pageCache);
    }

    @Override
    public void migrate(
            DatabaseLayout genericDirectoryLayout,
            DatabaseLayout genericMigrationLayout,
            ProgressListener progressListener,
            StoreVersion genericFromVersion,
            StoreVersion genericToVersion,
            IndexImporterFactory indexImporterFactory,
            LogTailMetadata tailMetadata)
            throws IOException, KernelException {
        var directoryLayout = storageEngineFactory.formatSpecificDatabaseLayout(genericDirectoryLayout);
        var migrationLayout = storageEngineFactory.formatSpecificDatabaseLayout(genericMigrationLayout);
        var fromVersion = (BlockStoreVersion) genericFromVersion;
        var toVersion = (BlockStoreVersion) genericToVersion;

        updateVersionInMetaDataStore(fromVersion, toVersion, directoryLayout, migrationLayout);
    }

    private void updateVersionInMetaDataStore(
            BlockStoreVersion fromVersion,
            BlockStoreVersion toVersion,
            BlockDatabaseLayout directoryLayout,
            BlockDatabaseLayout migrationLayout)
            throws IOException {
        fileOperation(
                COPY,
                fileSystem,
                directoryLayout,
                migrationLayout,
                directoryLayout.metadataStore().allSegments(fileSystem).toArray(Path[]::new),
                false,
                ExistingTargetStrategy.OVERWRITE);
        try (var metadataProvider = storageEngineFactory.transactionMetaDataStore(
                fileSystem,
                migrationLayout,
                config,
                pageCache,
                DatabaseReadOnlyChecker.writable(),
                contextFactory,
                pageCacheTracer)) {
            StoreId oldStoreId = metadataProvider.getStoreId();
            ExternalStoreId externalStoreId = metadataProvider.getExternalStoreId();

            boolean isMigration = toVersion.majorVersion() != fromVersion.majorVersion()
                    || !toVersion.formatName().equals(fromVersion.formatName()); // Only block supported right now
            StoreId newStoreId;
            if (isMigration) {
                newStoreId = new StoreId(
                        oldStoreId.getCreationTime(),
                        // Counts as a new store on migration - random should be updated
                        new SecureRandom().nextLong(),
                        oldStoreId.getStorageEngineName(),
                        toVersion.formatName(),
                        toVersion.majorVersion(),
                        toVersion.minorVersion());
            } else {
                newStoreId = new StoreId(
                        oldStoreId.getCreationTime(),
                        oldStoreId.getRandom(),
                        oldStoreId.getStorageEngineName(),
                        toVersion.formatName(),
                        toVersion.majorVersion(),
                        toVersion.minorVersion());
            }

            metadataProvider.regenerateMetadata(newStoreId, externalStoreId.id(), CursorContext.NULL_CONTEXT);
        }
    }

    @Override
    public void moveMigratedFiles(
            DatabaseLayout genericMigrationLayout,
            DatabaseLayout genericDirectoryLayout,
            StoreVersion genericFromVersion,
            StoreVersion genericToVersion,
            MemoryTracker memoryTracker)
            throws IOException {
        var directoryLayout = storageEngineFactory.formatSpecificDatabaseLayout(genericDirectoryLayout);
        var migrationLayout = storageEngineFactory.formatSpecificDatabaseLayout(genericMigrationLayout);

        var allFiles = storageEngineFactory
                .listStorageFiles(fileSystem, directoryLayout)
                .toArray(Path[]::new);
        // Move the migrated ones into the store directory
        fileOperation(
                MOVE,
                fileSystem,
                migrationLayout,
                directoryLayout,
                allFiles,
                true, // allow to skip non-existent source files
                ExistingTargetStrategy.OVERWRITE);
    }

    @Override
    public void postMigration(
            DatabaseLayout genericDatabaseLayout,
            StoreVersion toVersion,
            long txIdBeforeMigration,
            long txIdAfterMigration)
            throws IOException {
        if (txIdBeforeMigration == txIdAfterMigration) {
            return;
        }

        var databaseLayout = storageEngineFactory.formatSpecificDatabaseLayout(genericDatabaseLayout);

        if (KernelVersion.getLatestVersion(config).isAtLeast(KernelVersion.VERSION_VECTOR_TYPE_INTRODUCED)) {
            initializeVectorStoresMetadata(databaseLayout);
        }

        // Multi-versioned counts and degrees stores don't track transaction ids, so there is nothing to fast-forward.
        if (storageEngineFactory.multiVersioned()) {
            return;
        }

        fastForwardCountStore(databaseLayout, txIdBeforeMigration, txIdAfterMigration);
        fastForwardDegreeStore(databaseLayout, txIdBeforeMigration, txIdAfterMigration);
    }

    private void initializeVectorStoresMetadata(BlockDatabaseLayout databaseLayout) throws IOException {
        // Create and instantiate VectorStores, the underlying GBPTree will be created on Lifecycle::init
        // We will not be opening/creating any VectorStore instances, thus there is no need for an
        // IdGeneratorFactory nor VectorStoreCreator
        try (var vectorStoresTree = instantiateVectorStoresTree(
                        pageCache,
                        fileSystem,
                        databaseLayout.vectorStoresStore(),
                        immediate(),
                        false,
                        openOptions,
                        databaseLayout.getDatabaseName(),
                        contextFactory,
                        pageCacheTracer,
                        EmptyDependencyResolver.EMPTY_RESOLVER);
                var context = contextFactory.create("ensure vector stores store created");
                var fileFlushEvent = pageCacheTracer.beginFileFlush()) {
            vectorStoresTree.checkpoint(fileFlushEvent, EMPTY_ASYNC_BLOCK_ACCESSOR, context);
        }
    }

    private void fastForwardDegreeStore(
            DatabaseLayout databaseLayout, long txIdBeforeMigration, long txIdAfterMigration) throws IOException {
        var degreesUpToDate = new MutableBoolean(true);
        var degreesBuilder = new BlockDegreesRebuilder() {

            @Override
            public void rebuild(BlockDegreeUpdater updater, CursorContext cursorContext, MemoryTracker memoryTracker) {
                degreesUpToDate.setFalse();
            }

            @Override
            public void rebuild(
                    long nodeId,
                    int typeId,
                    RelationshipDirection direction,
                    BlockDegreeUpdater updater,
                    CursorContext cursorContext,
                    MemoryTracker memoryTracker) {}

            @Override
            public long lastCommittedTxId() {
                return txIdBeforeMigration;
            }
        };

        try (var degreesStore = new BlockGBPTreeRelationshipDegreesStore(
                        pageCache,
                        databaseLayout.file(BlockDatabaseFile.RELATIONSHIP_DEGREE_STORE),
                        fileSystem,
                        immediate(),
                        degreesBuilder,
                        false,
                        contextFactory,
                        pageCacheTracer,
                        GBPTreeGenericCountsStore.NO_MONITOR,
                        databaseLayout.getDatabaseName(),
                        config.get(GraphDatabaseInternalSettings.counts_store_max_cached_entries),
                        logService.getInternalLogProvider(),
                        openOptions,
                        RecoveryStartupChecker.EMPTY_CHECKER);
                var context = contextFactory.create("update group degrees store")) {
            degreesStore.start(context, EmptyMemoryTracker.INSTANCE);
            if (degreesUpToDate.isTrue()) {
                for (long txId = txIdBeforeMigration + 1; txId <= txIdAfterMigration; txId++) {
                    degreesStore.updater(txId, true, context).close();
                }
                degreesStore.checkpoint(pageCacheTracer, EMPTY_ASYNC_BLOCK_ACCESSOR, context);
            }
        }
    }

    private void fastForwardCountStore(
            BlockDatabaseLayout databaseLayout, long txIdBeforeMigration, long txIdAfterMigration) throws IOException {
        // Generally this method tries basically to update the lastTxId for the counts stores with the
        // added "upgrade transaction", so that these stores doesn't notice this discrepancy in the next
        // db startup and does a full rebuild, which would end up with the same contents anyway.
        // For each counts store it will:
        // - start it
        // - check that it indeed is in the correct state as the db was before migration
        // - fast-forward its internal txId to that of after the migration
        // Now, if any of the checks turns out to be false it won't check-point the counts store, i.e.
        // leaving it as-is and let it be rebuilt on next db start, but this is an edge case.
        var countsUpToDate = new MutableBoolean(true);
        var countsBuilder = new CountsBuilder() {
            @Override
            public void initialize(CountsUpdater updater, CursorContext cursorContext, MemoryTracker memoryTracker) {
                countsUpToDate.setFalse();
            }

            @Override
            public long lastCommittedTxId() {
                return txIdBeforeMigration;
            }
        };
        try (var countsStore = new GBPTreeCountsStore(
                        pageCache,
                        databaseLayout.countStore(),
                        fileSystem,
                        immediate(),
                        countsBuilder,
                        false,
                        GBPTreeCountsStore.NO_MONITOR,
                        databaseLayout.getDatabaseName(),
                        config.get(GraphDatabaseInternalSettings.counts_store_max_cached_entries),
                        logService.getInternalLogProvider(),
                        contextFactory,
                        pageCacheTracer,
                        openOptions,
                        RecoveryStartupChecker.EMPTY_CHECKER);
                var context = contextFactory.create("update counts store")) {
            countsStore.start(context, memoryTracker);
            if (countsUpToDate.isTrue()) {
                for (long txId = txIdBeforeMigration + 1; txId <= txIdAfterMigration; txId++) {
                    countsStore.updater(txId, true, context).close();
                }
                countsStore.checkpoint(pageCacheTracer, EMPTY_ASYNC_BLOCK_ACCESSOR, context);
            }
        }
    }

    @Override
    public void cleanup(DatabaseLayout migrationLayout) throws IOException {}
}
