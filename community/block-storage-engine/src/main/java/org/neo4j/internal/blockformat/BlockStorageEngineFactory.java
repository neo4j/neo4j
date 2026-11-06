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

import static org.neo4j.collection.Dependencies.dependenciesOf;
import static org.neo4j.index.internal.gbptree.MultiRootGBPTree.NO_MONITOR;
import static org.neo4j.index.internal.gbptree.RecoveryCleanupWorkCollector.immediate;
import static org.neo4j.internal.blockformat.BlockTokenLengthValidator.GQL_COMPLIANT_TOKEN_MAX_LIMIT;
import static org.neo4j.internal.blockformat.metadata.TokenNamePartitioner.numberOfPartitions;
import static org.neo4j.io.pagecache.context.CursorContextFactory.NULL_CONTEXT_FACTORY;

import java.io.IOException;
import java.io.OutputStream;
import java.io.PrintStream;
import java.io.UncheckedIOException;
import java.nio.file.OpenOption;
import java.nio.file.Path;
import java.time.Clock;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.function.Function;
import java.util.function.Supplier;
import org.eclipse.collections.api.set.ImmutableSet;
import org.neo4j.annotations.service.ServiceProvider;
import org.neo4j.batchimport.api.AdditionalInitialIds;
import org.neo4j.batchimport.api.BatchImporter;
import org.neo4j.batchimport.api.BatchImporter.HardwareValidation;
import org.neo4j.batchimport.api.Configuration;
import org.neo4j.batchimport.api.IncrementalBatchImporter;
import org.neo4j.batchimport.api.IndexImporterFactory;
import org.neo4j.batchimport.api.Monitor;
import org.neo4j.batchimport.api.ReadBehaviour;
import org.neo4j.batchimport.api.input.Collector;
import org.neo4j.batchimport.api.input.Input;
import org.neo4j.common.DependencyResolver;
import org.neo4j.common.EmptyDependencyResolver;
import org.neo4j.configuration.Config;
import org.neo4j.consistency.checking.ConsistencyCheckIncompleteException;
import org.neo4j.consistency.checking.ConsistencyCheckMonitor;
import org.neo4j.consistency.checking.ConsistencyFlags;
import org.neo4j.consistency.report.ConsistencySummaryStatistics;
import org.neo4j.dbms.database.readonly.DatabaseReadOnlyChecker;
import org.neo4j.exceptions.UnderlyingStorageException;
import org.neo4j.graphdb.ResourceIterator;
import org.neo4j.index.internal.gbptree.RecoveryCleanupWorkCollector;
import org.neo4j.internal.blockformat.consistency.BlockConsistencyChecker;
import org.neo4j.internal.blockformat.importer.BlockBatchImporter;
import org.neo4j.internal.blockformat.importer.BlockBatchInput;
import org.neo4j.internal.blockformat.importer.BlockIncrementalBatchImporter;
import org.neo4j.internal.blockformat.metadata.GBPTreeMetaDataStore;
import org.neo4j.internal.blockformat.metadata.GBPTreeSchemaStore;
import org.neo4j.internal.blockformat.metadata.GBPTreeSchemaStore.SimpleSchemaRuleLoader;
import org.neo4j.internal.blockformat.metadata.GBPTreeTokenStore;
import org.neo4j.internal.helpers.progress.ProgressMonitorFactory;
import org.neo4j.internal.id.DefaultIdGeneratorFactory;
import org.neo4j.internal.id.IdGeneratorFactory;
import org.neo4j.internal.id.ScanOnOpenReadOnlyIdGeneratorFactory;
import org.neo4j.internal.kernel.api.exceptions.schema.MalformedSchemaRuleException;
import org.neo4j.internal.schema.IndexConfigCompleter;
import org.neo4j.internal.schema.SchemaRule;
import org.neo4j.internal.schema.SchemaState;
import org.neo4j.io.IOUtils;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.layout.DatabaseFile;
import org.neo4j.io.layout.DatabaseLayout;
import org.neo4j.io.layout.Neo4jLayout;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.io.pagecache.context.CursorContextFactory;
import org.neo4j.io.pagecache.impl.muninn.StoreFile;
import org.neo4j.io.pagecache.impl.muninn.VersionStorage;
import org.neo4j.io.pagecache.prefetch.PagePrefetcher;
import org.neo4j.io.pagecache.tracing.PageCacheTracer;
import org.neo4j.kernel.DatabaseCreationOptions;
import org.neo4j.kernel.KernelVersion;
import org.neo4j.kernel.KernelVersionProvider;
import org.neo4j.kernel.api.index.IndexProvidersAccess;
import org.neo4j.kernel.database.DatabaseIdFactory;
import org.neo4j.kernel.impl.api.index.IndexProviderMap;
import org.neo4j.kernel.impl.locking.LockManager;
import org.neo4j.kernel.impl.locking.LockMonitor;
import org.neo4j.kernel.impl.locking.forseti.ForsetiLockManager;
import org.neo4j.lock.LockService;
import org.neo4j.lock.ResourceType;
import org.neo4j.logging.InternalLog;
import org.neo4j.logging.InternalLogProvider;
import org.neo4j.logging.internal.LogService;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.monitoring.DatabaseHealth;
import org.neo4j.monitoring.ExceptionHandlerService;
import org.neo4j.scheduler.JobScheduler;
import org.neo4j.storageengine.DefaultRecoveryBehavior;
import org.neo4j.storageengine.OperationMode;
import org.neo4j.storageengine.VectorStoreCreator;
import org.neo4j.storageengine.api.CommandReaderFactory;
import org.neo4j.storageengine.api.ConstraintRuleAccessor;
import org.neo4j.storageengine.api.LogFilesInitializer;
import org.neo4j.storageengine.api.LogMetadataProvider;
import org.neo4j.storageengine.api.LogMetadataProviderImpl;
import org.neo4j.storageengine.api.MetadataProvider;
import org.neo4j.storageengine.api.RecoveryBehavior;
import org.neo4j.storageengine.api.SchemaRule44;
import org.neo4j.storageengine.api.StorageEngine;
import org.neo4j.storageengine.api.StorageEngineFactory;
import org.neo4j.storageengine.api.StorageFilesState;
import org.neo4j.storageengine.api.StoreFormatLimits;
import org.neo4j.storageengine.api.StoreId;
import org.neo4j.storageengine.api.StoreVersion;
import org.neo4j.storageengine.api.StoreVersionCheck;
import org.neo4j.storageengine.api.StoreVersionIdentifier;
import org.neo4j.storageengine.migration.SchemaRuleMigrationAccessExtended;
import org.neo4j.storageengine.migration.StoreMigrationParticipant;
import org.neo4j.time.SystemNanoClock;
import org.neo4j.token.CreatingTokenHolder;
import org.neo4j.token.ReadOnlyTokenCreator;
import org.neo4j.token.RegisteringCreatingTokenHolder;
import org.neo4j.token.TokenCreator;
import org.neo4j.token.TokenHolders;
import org.neo4j.token.api.NamedToken;
import org.neo4j.token.api.TokenHolder;
import org.neo4j.token.api.TokenType;
import org.neo4j.values.DefaultElementIdMapperV1;
import org.neo4j.values.ElementIdMapper;
import org.neo4j.wal.LogTailLogVersionsMetadata;
import org.neo4j.wal.LogTailMetadata;
import org.neo4j.wal.LogTailMetadataFactory;

@ServiceProvider
public class BlockStorageEngineFactory implements StorageEngineFactory {
    public static final String NAME = "block";
    public static final byte ID = 2;

    @Override
    public String name() {
        return NAME;
    }

    @Override
    public byte id() {
        return ID;
    }

    @Override
    public StoreVersionCheck versionCheck(
            FileSystemAbstraction fs,
            DatabaseLayout databaseLayout,
            Config config,
            PageCache pageCache,
            LogService logService,
            CursorContextFactory contextFactory) {
        return new LayoutVersionCheck(
                fs,
                pageCache,
                formatSpecificDatabaseLayout(databaseLayout),
                config,
                supportedStoreVersions(),
                contextFactory);
    }

    public BlockStoreVersions supportedStoreVersions() {
        return BlockStoreVersions.INSTANCE;
    }

    @Override
    public Optional<? extends StoreVersion> versionInformation(StoreVersionIdentifier storeVersionIdentifier) {
        return supportedStoreVersions().findStoreVersion(storeVersionIdentifier);
    }

    @Override
    public List<StoreMigrationParticipant> migrationParticipants(
            FileSystemAbstraction fs,
            Config config,
            PageCache pageCache,
            JobScheduler jobScheduler,
            LogService logService,
            MemoryTracker memoryTracker,
            PageCacheTracer pageCacheTracer,
            CursorContextFactory contextFactory,
            boolean forceBtreeIndexesToRange,
            long maxOffHeapMemory) {
        return List.of(new BlockFormatMigrator(
                fs, pageCache, pageCacheTracer, config, logService, contextFactory, memoryTracker, this));
    }

    @Override
    public StorageEngine instantiate(
            FileSystemAbstraction fs,
            Clock clock,
            DatabaseLayout databaseLayout,
            Config config,
            PageCache pageCache,
            TokenHolders tokenHolders,
            SchemaState schemaState,
            ConstraintRuleAccessor constraintSemantics,
            IndexConfigCompleter indexConfigCompleter,
            LockService lockService,
            IdGeneratorFactory idGeneratorFactory,
            DatabaseHealth databaseHealth,
            JobScheduler jobScheduler,
            InternalLogProvider internalLogProvider,
            InternalLogProvider userLogProvider,
            RecoveryCleanupWorkCollector recoveryCleanupWorkCollector,
            LogMetadataProvider logMetadataProvider,
            MemoryTracker memoryTracker,
            CursorContextFactory contextFactory,
            PageCacheTracer pageCacheTracer,
            VersionStorage versionStorage,
            PagePrefetcher pagePrefetcher,
            DependencyResolver databaseDependencies,
            ExceptionHandlerService exceptionHandlerService,
            OperationMode mode,
            VectorStoreCreator vectorStoreCreator,
            DatabaseCreationOptions databaseCreationOptions,
            boolean singleThreadedApply)
            throws IOException {
        return new BlockStorageEngine(
                fs,
                clock,
                formatSpecificDatabaseLayout(databaseLayout),
                config,
                pageCache,
                tokenHolders,
                schemaState,
                constraintSemantics,
                indexConfigCompleter,
                idGeneratorFactory,
                databaseHealth,
                jobScheduler,
                internalLogProvider,
                recoveryCleanupWorkCollector,
                contextFactory,
                pageCacheTracer,
                CursorAccessPatternTracer.decidedByFeatureToggle(),
                memoryTracker,
                logMetadataProvider,
                supportedStoreVersions(),
                pagePrefetcher,
                databaseDependencies,
                builder -> builder.withSingleThreadedApply(singleThreadedApply),
                exceptionHandlerService,
                VectorStoreHolderFactory.with(mode, vectorStoreCreator),
                multiVersioned(),
                databaseCreationOptions);
    }

    @Override
    public List<Path> listStorageFiles(FileSystemAbstraction fileSystem, DatabaseLayout databaseLayout)
            throws IOException {
        BlockDatabaseLayout formatSpecificDatabaseLayout = formatSpecificDatabaseLayout(databaseLayout);
        if (!fileSystem.fileExists(formatSpecificDatabaseLayout.pathForExistsMarker())) {
            throw new IOException("No storage present at " + databaseLayout + " on " + fileSystem);
        }

        List<Path> files = new ArrayList<>();
        Arrays.stream(BlockDatabaseFile.values())
                .flatMap(formatSpecificDatabaseLayout::allFiles)
                .flatMap(storePath -> storePath.allSegments(fileSystem).stream())
                .filter(fileSystem::fileExists)
                .forEach(files::add);

        Path vectorsDirectory = formatSpecificDatabaseLayout.vectorStoresDirectory();
        if (fileSystem.fileExists(vectorsDirectory)) {
            Path[] vectorFiles = fileSystem.listFiles(vectorsDirectory);
            if (vectorFiles != null) {
                files.addAll(Arrays.asList(vectorFiles));
            }
        }
        return files;
    }

    @Override
    public boolean storageExists(FileSystemAbstraction fileSystem, DatabaseLayout databaseLayout) {
        return fileSystem.fileExists(
                formatSpecificDatabaseLayout(databaseLayout).pathForExistsMarker());
    }

    @Override
    public Set<String> supportedFormats(boolean includeDevelopmentFormats) {
        return Set.of(BlockStoreVersion.DEFAULT_NAME);
    }

    @Override
    public boolean isDeprecated(String formatName) {
        if (!supportedFormats(true).contains(formatName)) {
            throw new IllegalArgumentException("Format '" + formatName + "' is not supported by engine");
        }
        return false;
    }

    @Override
    public StoreFormatLimits limitsForFormat(String formatName) throws IllegalStateException {
        if (!supportedFormats(true).contains(formatName)) {
            throw new IllegalArgumentException("Format '" + formatName + "' is not supported by engine");
        }
        return BlockLimitations.LIMITS;
    }

    @Override
    public MetadataProvider transactionMetaDataStore(
            FileSystemAbstraction fs,
            DatabaseLayout databaseLayout,
            Config config,
            PageCache pageCache,
            DatabaseReadOnlyChecker readOnlyChecker,
            CursorContextFactory contextFactory,
            PageCacheTracer pageCacheTracer) {
        return openStandaloneMetaDataStore(
                databaseLayout,
                pageCache,
                fs,
                contextFactory,
                pageCacheTracer,
                readOnlyChecker.isReadOnly(),
                Stores.openOptions(config, pageCache));
    }

    @Override
    public StoreId retrieveStoreId(
            FileSystemAbstraction fs, DatabaseLayout databaseLayout, PageCache pageCache, CursorContext cursorContext)
            throws IOException {
        // TODO PageCacheTracer should be passed in to this method
        try (var metaDataStore = openStandaloneMetaDataStore(
                databaseLayout,
                pageCache,
                fs,
                NULL_CONTEXT_FACTORY,
                PageCacheTracer.NULL,
                true,
                BlockOpenOptions.DEFAULT_OPEN_OPTIONS)) {
            return metaDataStore.getStoreId();
        }
    }

    @Override
    public Optional<UUID> databaseIdUuid(
            FileSystemAbstraction fs, DatabaseLayout databaseLayout, PageCache pageCache, CursorContext cursorContext) {
        try (GBPTreeMetaDataStore metaDataStore = openStandaloneMetaDataStore(
                databaseLayout,
                pageCache,
                fs,
                NULL_CONTEXT_FACTORY,
                PageCacheTracer.NULL,
                true,
                BlockOpenOptions.DEFAULT_OPEN_OPTIONS)) {
            return metaDataStore.getDatabaseIdUuid(cursorContext);
        } catch (IOException e) {
            return Optional.empty();
        }
    }

    @Override
    public List<SchemaRule44> load44SchemaRules(
            FileSystemAbstraction fs,
            PageCache pageCache,
            PageCacheTracer pageCacheTracer,
            Config config,
            DatabaseLayout databaseLayout,
            CursorContextFactory contextFactory,
            LogTailLogVersionsMetadata logTailMetadata,
            MemoryTracker memoryTracker) {
        return Collections.emptyList();
    }

    @Override
    public StorageFilesState checkStoreFileState(
            FileSystemAbstraction fs,
            DatabaseLayout databaseLayout,
            PageCache pageCache,
            KernelVersionProvider kernelVersionProvider,
            boolean isDirty) {
        final BlockDatabaseLayout blockLayout = formatSpecificDatabaseLayout(databaseLayout);

        boolean missingRecoverableFiles = false;

        // check non-recoverable files

        final List<StoreFile> missingUnrecoverableStoreFiles = new ArrayList<>();
        for (final DatabaseFile databaseFile : BlockDatabaseFile.values()) {
            if (!blockLayout.isRecoverableStore(databaseFile)
                    && databaseFile != BlockDatabaseFile.VECTORS_STORES_STORE
                    && databaseFile != BlockDatabaseFile.ONTOLOGY_STORE) {
                StoreFile storeFile = blockLayout.file(databaseFile);
                if (!storeFile.exists(fs)) {
                    missingUnrecoverableStoreFiles.add(storeFile);
                }
                final Optional<StoreFile> idFile = blockLayout.idFile(databaseFile);
                missingRecoverableFiles = missingRecoverableFiles
                        || (idFile.isPresent() && !idFile.get().exists(fs));
            }
        }

        // check maybe-recoverable files
        if (!isDirty) {
            final boolean expectedVectorStores =
                    kernelVersionProvider.kernelVersion().isAtLeast(KernelVersion.VERSION_VECTOR_TYPE_INTRODUCED);
            var vectorStoresFile = blockLayout.file(BlockDatabaseFile.VECTORS_STORES_STORE);
            final Optional<StoreFile> vectorStoresIdFile = blockLayout.idFile(BlockDatabaseFile.VECTORS_STORES_STORE);

            if (expectedVectorStores) {
                if (!vectorStoresFile.exists(fs)) {
                    missingUnrecoverableStoreFiles.add(vectorStoresFile);
                }

                missingRecoverableFiles = missingRecoverableFiles
                        || vectorStoresIdFile.isPresent()
                                && !vectorStoresIdFile.get().exists(fs);
            }

            if (vectorStoresFile.exists(fs)) {
                try (final CursorContext cursorContext =
                                CursorContextFactory.NULL_CONTEXT_FACTORY.create("read vector stores");
                        final ResourceIterator<VectorFile> vectorFilesIterator = VectorFilesIterator.standaloneOrEmpty(
                                fs, blockLayout, databaseLayout.getDatabaseName(), pageCache, cursorContext)) {
                    while (vectorFilesIterator.hasNext()) {
                        final VectorFile vectorFile = vectorFilesIterator.next();
                        StoreFile vectorStoreFile = blockLayout.file(vectorFile);
                        final Optional<StoreFile> idFile = blockLayout.idFile(vectorFile);

                        if (!vectorStoreFile.exists(fs)) {
                            missingUnrecoverableStoreFiles.add(vectorStoreFile);
                        }
                        missingRecoverableFiles = missingRecoverableFiles
                                || idFile.isPresent() && !idFile.get().exists(fs);
                    }
                }
            }
        }

        if (!missingUnrecoverableStoreFiles.isEmpty()) {
            return StorageFilesState.unrecoverableState(missingUnrecoverableStoreFiles);
        }

        if (missingRecoverableFiles) {
            return StorageFilesState.recoverableState();
        }

        return StorageFilesState.recoveredState();
    }

    @Override
    public List<SchemaRule> loadSchemaRules(
            FileSystemAbstraction fs,
            PageCache pageCache,
            PageCacheTracer pageCacheTracer,
            Config config,
            DatabaseLayout databaseLayout,
            boolean lenient,
            Function<SchemaRule, SchemaRule> schemaRuleMigration,
            CursorContextFactory contextFactory,
            MemoryTracker memoryTracker) {
        final var tokenHolders = loadReadOnlyTokens(
                fs, databaseLayout, config, pageCache, pageCacheTracer, lenient, contextFactory, memoryTracker);
        try (var cursorContext = contextFactory.create("Load schema rules");
                var schemaStore = Stores.openSchemaStore(
                        fs,
                        formatSpecificDatabaseLayout(databaseLayout),
                        pageCache,
                        pageCacheTracer,
                        config,
                        tokenHolders,
                        contextFactory,
                        EmptyDependencyResolver.EMPTY_RESOLVER)) {
            final var loader = new SimpleSchemaRuleLoader();
            schemaStore.loadRulesWith(loader, v -> new GBPTreeSchemaStore.EntryVisitor(v, true), cursorContext);
            final var schemaRules = loader.loadedRules();
            final var validRules = schemaRules.stream()
                    .filter(rule -> !(rule instanceof GBPTreeSchemaStore.MalformedSchemaRule))
                    .toList();
            if (!lenient && schemaRules.size() != validRules.size()) {
                throw new IllegalStateException(
                        "%d malformed schema rule(s) were found".formatted(schemaRules.size() - validRules.size()));
            }

            return validRules;
        } catch (IOException ex) {
            throw new UncheckedIOException(ex);
        } catch (MalformedSchemaRuleException ex) {
            // should not throw due to ignoring malformed rules
            throw new IllegalStateException(ex);
        }
    }

    @Override
    public CommandReaderFactory commandReaderFactory() {
        return BlockCommandReaderFactory.INSTANCE;
    }

    @Override
    public BlockDatabaseLayout databaseLayout(Neo4jLayout neo4jLayout, String databaseName) {
        return BlockDatabaseLayout.of(neo4jLayout, databaseName);
    }

    @Override
    public BlockDatabaseLayout formatSpecificDatabaseLayout(DatabaseLayout plainLayout) {
        if (plainLayout != null && BlockDatabaseLayout.class.equals(plainLayout.getClass())) {
            return (BlockDatabaseLayout) plainLayout; // Do not accidentally return layouts of subclasses to blockformat
        } else {
            return databaseLayout(plainLayout.getNeo4jLayout(), plainLayout.getDatabaseName());
        }
    }

    @Override
    public TokenHolders loadReadOnlyTokens(
            FileSystemAbstraction fs,
            DatabaseLayout layout,
            Config config,
            PageCache pageCache,
            PageCacheTracer pageCacheTracer,
            boolean lenient,
            CursorContextFactory contextFactory,
            MemoryTracker memoryTracker) {
        GBPTreeTokenStore propertyKeysTokenStore = null;
        GBPTreeTokenStore relationshipTypesTokenStore = null;
        GBPTreeTokenStore labelsTokenStore = null;
        try (var cursorContext = contextFactory.create("loadReadOnlyTokens")) {
            var databaseLayout = formatSpecificDatabaseLayout(layout);
            var databaseName = databaseLayout.getDatabaseName();
            var idGeneratorFactory = new ScanOnOpenReadOnlyIdGeneratorFactory();
            var recoveryCleanupWorkCollector = immediate();
            ImmutableSet<OpenOption> openOptions = Stores.openOptions(config, pageCache);
            propertyKeysTokenStore = new GBPTreeTokenStore(
                    databaseName,
                    pageCache,
                    fs,
                    databaseLayout.propertyKeyTokenStore(),
                    config,
                    idGeneratorFactory,
                    BlockStoreIdType.PROPERTY_KEY_TOKEN,
                    Integer.MAX_VALUE,
                    recoveryCleanupWorkCollector,
                    true,
                    contextFactory,
                    pageCacheTracer,
                    openOptions,
                    memoryTracker,
                    TokenType.PROPERTY_KEY,
                    EmptyDependencyResolver.EMPTY_RESOLVER);
            relationshipTypesTokenStore = new GBPTreeTokenStore(
                    databaseName,
                    pageCache,
                    fs,
                    databaseLayout.relationshipTypeTokenStore(),
                    config,
                    idGeneratorFactory,
                    BlockStoreIdType.RELATIONSHIP_TYPE_TOKEN,
                    Integer.MAX_VALUE,
                    recoveryCleanupWorkCollector,
                    true,
                    contextFactory,
                    pageCacheTracer,
                    openOptions,
                    memoryTracker,
                    TokenType.RELATIONSHIP_TYPE,
                    EmptyDependencyResolver.EMPTY_RESOLVER);
            labelsTokenStore = new GBPTreeTokenStore(
                    databaseName,
                    pageCache,
                    fs,
                    databaseLayout.labelTokenStore(),
                    config,
                    idGeneratorFactory,
                    BlockStoreIdType.LABEL_TOKEN,
                    Integer.MAX_VALUE,
                    recoveryCleanupWorkCollector,
                    true,
                    contextFactory,
                    pageCacheTracer,
                    openOptions,
                    memoryTracker,
                    TokenType.LABEL,
                    EmptyDependencyResolver.EMPTY_RESOLVER);
            var propertyKeys = new CreatingTokenHolder(ReadOnlyTokenCreator.READ_ONLY, TokenHolder.TYPE_PROPERTY_KEY);
            var labels = new CreatingTokenHolder(ReadOnlyTokenCreator.READ_ONLY, TokenHolder.TYPE_LABEL);
            var relationshipTypes =
                    new CreatingTokenHolder(ReadOnlyTokenCreator.READ_ONLY, TokenHolder.TYPE_RELATIONSHIP_TYPE);

            propertyKeys.setInitialTokens(propertyKeysTokenStore.loadTokens(lenient, cursorContext));
            labels.setInitialTokens(labelsTokenStore.loadTokens(lenient, cursorContext));
            relationshipTypes.setInitialTokens(relationshipTypesTokenStore.loadTokens(lenient, cursorContext));
            return new TokenHolders(propertyKeys, labels, relationshipTypes);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        } finally {
            IOUtils.closeAllUnchecked(propertyKeysTokenStore, labelsTokenStore, relationshipTypesTokenStore);
        }
    }

    @Override
    public SchemaRuleMigrationAccessExtended schemaRuleMigrationAccess(
            FileSystemAbstraction fs,
            PageCache pageCache,
            PageCacheTracer pageCacheTracer,
            Config config,
            DatabaseLayout databaseLayout,
            CursorContextFactory contextFactory,
            MemoryTracker memoryTracker,
            LogTailMetadata logTail)
            throws IOException {
        DefaultIdGeneratorFactory idGeneratorFactory =
                new DefaultIdGeneratorFactory(fs, immediate(), pageCacheTracer, databaseLayout.getDatabaseName());
        final Stores.Builder builder = Stores.blockStores(
                        fs,
                        formatSpecificDatabaseLayout(databaseLayout),
                        pageCache,
                        supportedStoreVersions(),
                        new LogMetadataProviderImpl(logTail))
                .with(config)
                .with(pageCacheTracer)
                .with(idGeneratorFactory)
                .with(dependenciesOf(VersionStorage.EMPTY_STORAGE))
                .with(contextFactory);

        final Stores stores = builder.build();
        stores.start();
        try {
            // Token holders that create the tokens asked for if they don't already have them
            KernelVersion kernelVersion = logTail.kernelVersion();
            TokenHolders dstTokenHolders = new TokenHolders(
                    new RegisteringCreatingTokenHolder(
                            getTokenCreator(stores.propertyKeyTokenStore, kernelVersion, contextFactory),
                            TokenHolder.TYPE_PROPERTY_KEY),
                    new RegisteringCreatingTokenHolder(
                            getTokenCreator(stores.labelTokenStore, kernelVersion, contextFactory),
                            TokenHolder.TYPE_LABEL),
                    new RegisteringCreatingTokenHolder(
                            getTokenCreator(stores.relationshipTypeTokenStore, kernelVersion, contextFactory),
                            TokenHolder.TYPE_RELATIONSHIP_TYPE));
            var cursorContext = contextFactory.create("createMigrationTargetSchemaRuleAccess");
            dstTokenHolders
                    .propertyKeyTokens()
                    .setInitialTokens(stores.propertyKeyTokenStore.loadTokens(cursorContext));
            dstTokenHolders.labelTokens().setInitialTokens(stores.labelTokenStore.loadTokens(cursorContext));
            dstTokenHolders
                    .relationshipTypeTokens()
                    .setInitialTokens(stores.relationshipTypeTokenStore.loadTokens(cursorContext));

            return new SchemaRuleMigrationAccessImplExtended(
                    stores, kernelVersion, pageCache, pageCacheTracer, cursorContext, dstTokenHolders);
        } catch (Throwable e) {
            stores.close();
            throw e;
        }
    }

    private static TokenCreator getTokenCreator(
            GBPTreeTokenStore store, KernelVersion kernelVersion, CursorContextFactory contextFactory) {
        return (name, internal) -> {
            try (var cursorContext = contextFactory.create("createMigrationTargetSchemaRuleAccess")) {
                BlockTokenLengthValidator.validateLength(name, store.tokenType, kernelVersion);
                int id = Math.toIntExact(store.idGenerator()
                        .nextConsecutiveIdRange(numberOfPartitions(name), 0, cursorContext)
                        .id());
                final NamedToken namedToken = new NamedToken(name, id, internal);
                store.writeToken(namedToken, cursorContext);
                return id;
            } catch (IOException e) {
                throw new UnderlyingStorageException(e);
            }
        };
    }

    @Override
    public BatchImporter batchImporter(
            DatabaseLayout databaseLayout,
            FileSystemAbstraction fileSystem,
            boolean overwriteExistingDatabases,
            PageCacheTracer pageCacheTracer,
            Configuration config,
            LogService logService,
            PrintStream progressOutput,
            boolean verboseProgressOutput,
            AdditionalInitialIds additionalInitialIds,
            LogTailMetadataFactory logTailMetadataFactory,
            Config dbConfig,
            Monitor monitor,
            JobScheduler jobScheduler,
            Collector badCollector,
            LogFilesInitializer logFilesInitializer,
            IndexImporterFactory indexImporterFactory,
            MemoryTracker memoryTracker,
            CursorContextFactory contextFactory,
            Supplier<IndexProvidersAccess> indexProvidersAccess,
            int numShards,
            DatabaseCreationOptions databaseCreationOptions,
            HardwareValidation hardwareValidation) {
        var blockLayout = formatSpecificDatabaseLayout(databaseLayout);
        return new BlockBatchImporter(
                blockLayout,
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
                additionalInitialIds,
                supportedStoreVersions(),
                monitor,
                indexProvidersAccess,
                databaseCreationOptions,
                hardwareValidation);
    }

    @Override
    public Input asBatchImporterInput(
            DatabaseLayout databaseLayout,
            FileSystemAbstraction fileSystem,
            PageCache pageCache,
            PageCacheTracer pageCacheTracer,
            Config config,
            MemoryTracker memoryTracker,
            ReadBehaviour readBehaviour,
            boolean compactNodeIdSpace,
            CursorContextFactory contextFactory,
            LogTailMetadata logTailMetadata) {
        var blockLayout = formatSpecificDatabaseLayout(databaseLayout);
        try {
            // Input closes stores
            var stores = Stores.blockStores(
                            fileSystem,
                            blockLayout,
                            pageCache,
                            supportedStoreVersions(),
                            new LogMetadataProviderImpl(logTailMetadata))
                    .with(config)
                    .readOnly()
                    .with(pageCacheTracer)
                    .with(memoryTracker)
                    .with(dependenciesOf(VersionStorage.EMPTY_STORAGE))
                    .build();
            stores.init();
            stores.start();
            return new BlockBatchInput(
                    stores, readBehaviour, compactNodeIdSpace, memoryTracker, contextFactory, 0, false, false);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    public IncrementalBatchImporter incrementalBatchImporter(
            DatabaseLayout databaseLayout,
            FileSystemAbstraction fileSystem,
            PageCacheTracer pageCacheTracer,
            Configuration config,
            LogService logService,
            PrintStream progressOutput,
            boolean verboseProgressOutput,
            LogTailMetadataFactory logTailMetadataFactory,
            Config dbConfig,
            Monitor monitor,
            JobScheduler jobScheduler,
            Collector badCollector,
            LogFilesInitializer logFilesInitializer,
            IndexImporterFactory indexImporterFactory,
            MemoryTracker memoryTracker,
            CursorContextFactory contextFactory,
            Supplier<IndexProvidersAccess> indexProvidersAccess,
            int numShards) {
        return new BlockIncrementalBatchImporter(
                formatSpecificDatabaseLayout(databaseLayout),
                fileSystem,
                pageCacheTracer,
                config,
                logService,
                progressOutput,
                verboseProgressOutput,
                () -> logTailMetadataFactory.getLogTailMetadata(dbConfig, databaseLayout, this),
                dbConfig,
                jobScheduler,
                badCollector,
                logFilesInitializer,
                indexImporterFactory,
                contextFactory,
                indexProvidersAccess,
                supportedStoreVersions(),
                this,
                memoryTracker,
                false);
    }

    @Override
    public boolean supportsVectorData() {
        return true;
    }

    @Override
    public LockManager createLockManager(Config config, SystemNanoClock clock, LockMonitor lockMonitor) {
        return new ForsetiLockManager(config, clock, lockMonitor, ResourceType.values());
    }

    @Override
    public long optimalAvailableConsistencyCheckerMemory(
            FileSystemAbstraction fs, DatabaseLayout layout, Config config, PageCache pageCache) {
        return 0;
    }

    @Override
    public void consistencyCheck(
            FileSystemAbstraction fileSystem,
            DatabaseLayout layout,
            Config config,
            PageCache pageCache,
            IndexProviderMap indexProviders,
            InternalLog reportLog,
            InternalLog verboseLog,
            ConsistencySummaryStatistics summary,
            int numberOfThreads,
            long maxOffHeapCachingMemory,
            OutputStream progressOutput,
            boolean verbose,
            ConsistencyFlags flags,
            CursorContextFactory contextFactory,
            PageCacheTracer pageCacheTracer,
            LogTailMetadata logTailMetadata,
            MemoryTracker memoryTracker,
            ConsistencyCheckMonitor monitor)
            throws ConsistencyCheckIncompleteException {
        consistencyCheck(
                fileSystem,
                layout,
                config,
                pageCache,
                indexProviders,
                reportLog,
                summary,
                BlockConsistencyChecker.configuration().withNumberOfThreads(numberOfThreads),
                progressOutput,
                flags,
                contextFactory,
                pageCacheTracer,
                logTailMetadata,
                memoryTracker,
                monitor);
    }

    public void consistencyCheck(
            FileSystemAbstraction fileSystem,
            DatabaseLayout layout,
            Config config,
            PageCache pageCache,
            IndexProviderMap indexProviders,
            InternalLog reportLog,
            ConsistencySummaryStatistics summary,
            BlockConsistencyChecker.Configuration configuration,
            OutputStream progressOutput,
            ConsistencyFlags flags,
            CursorContextFactory contextFactory,
            PageCacheTracer pageCacheTracer,
            LogTailMetadata logTailMetadata,
            MemoryTracker memoryTracker,
            ConsistencyCheckMonitor monitor)
            throws ConsistencyCheckIncompleteException {
        var recoveryCleanupWorkCollector = RecoveryCleanupWorkCollector.ignore();
        var idGeneratorFactory = new DefaultIdGeneratorFactory(
                fileSystem, recoveryCleanupWorkCollector, pageCacheTracer, layout.getDatabaseName());
        var blockStores = Stores.blockStores(
                        fileSystem,
                        formatSpecificDatabaseLayout(layout),
                        pageCache,
                        supportedStoreVersions(),
                        new LogMetadataProviderImpl(logTailMetadata))
                .with(config)
                .with(idGeneratorFactory)
                .with(contextFactory)
                .with(recoveryCleanupWorkCollector)
                .readOnly()
                .with(dependenciesOf(VersionStorage.EMPTY_STORAGE));

        var elementIdMapper = makeElementIdMapper(fileSystem, layout, pageCache, contextFactory);

        var progressMonitorFactory = progressOutput != null
                ? ProgressMonitorFactory.textual(progressOutput, true, 10, 5, 20)
                : ProgressMonitorFactory.NONE;
        try (var stores = blockStores.build()) {
            var tokenHolders = loadReadOnlyTokens(
                    fileSystem, layout, config, pageCache, pageCacheTracer, true, contextFactory, memoryTracker);
            stores.start();
            try (var checker = new BlockConsistencyChecker(
                    flags,
                    config,
                    stores,
                    idGeneratorFactory,
                    tokenHolders,
                    elementIdMapper,
                    indexProviders,
                    configuration,
                    reportLog,
                    summary,
                    progressMonitorFactory,
                    progressOutput,
                    contextFactory,
                    memoryTracker,
                    monitor)) {
                checker.check();
            } catch (RuntimeException e) {
                throw new ConsistencyCheckIncompleteException(e);
            }
        } catch (IOException | UncheckedIOException e) {
            throw new ConsistencyCheckIncompleteException(e);
        } catch (RuntimeException e) {
            summary.update(BlockConsistencyChecker.InconsistencyType.UNEXPECTED_EXCEPTION.name(), 1, 0);
            reportLog.error("Failed to open database files, likely due to corruption.", e);
        }
    }

    @Override
    public boolean multiVersioned() {
        return false;
    }

    @Override
    public ImmutableSet<OpenOption> getStoreOpenOptions(
            FileSystemAbstraction fs, PageCache pageCache, DatabaseLayout layout, CursorContextFactory contextFactory) {
        try (var metaDataStore = openStandaloneMetaDataStore(
                layout,
                pageCache,
                fs,
                contextFactory,
                PageCacheTracer.NULL,
                true,
                BlockOpenOptions.DEFAULT_OPEN_OPTIONS)) {
            return Stores.selectOpenOptionsFromStoreOrConfig(
                    Stores.openOptions(Config.defaults(), pageCache), metaDataStore);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    public RecoveryBehavior recoveryBehavior(
            FileSystemAbstraction fs, PageCache pageCache, DatabaseLayout layout, CursorContextFactory contextFactory) {
        return new DefaultRecoveryBehavior(false);
    }

    @Override
    public boolean fitsWithinStoreFormatLimits(
            StoreFormatLimits formatLimits,
            DatabaseLayout databaseLayout,
            FileSystemAbstraction fs,
            PageCache pageCache,
            Config config)
            throws IOException {
        return BlockLimitations.checkWithinStoreFormatLimits(
                formatLimits, formatSpecificDatabaseLayout(databaseLayout), fs, pageCache, config, multiVersioned());
    }

    @Override
    public int tokenLengthLimit() {
        return GQL_COMPLIANT_TOKEN_MAX_LIMIT;
    }

    protected GBPTreeMetaDataStore openStandaloneMetaDataStore(
            DatabaseLayout databaseLayout,
            PageCache pageCache,
            FileSystemAbstraction fileSystem,
            CursorContextFactory contextFactory,
            PageCacheTracer pageCacheTracer,
            boolean readOnly,
            ImmutableSet<OpenOption> openOptions) {
        return new GBPTreeMetaDataStore(
                databaseLayout.getDatabaseName(),
                pageCache,
                fileSystem,
                formatSpecificDatabaseLayout(databaseLayout).metadataStore(),
                readOnly,
                contextFactory,
                pageCacheTracer,
                openOptions,
                true,
                EmptyDependencyResolver.EMPTY_RESOLVER,
                () -> {
                    throw new IllegalStateException("Expected store to exist");
                },
                GBPTreeMetaDataStore.EMPTY_CREATION_HOOK,
                NO_MONITOR);
    }

    private ElementIdMapper makeElementIdMapper(
            FileSystemAbstraction fileSystem,
            DatabaseLayout layout,
            PageCache pageCache,
            CursorContextFactory contextFactory) {
        try (var ctx = contextFactory.create("readUUID")) {
            return databaseIdUuid(fileSystem, layout, pageCache, ctx)
                    .map(uuid -> (ElementIdMapper)
                            new DefaultElementIdMapperV1(DatabaseIdFactory.from(layout.getDatabaseName(), uuid)))
                    .orElse(ElementIdMapper.PLACEHOLDER);
        }
    }
}
