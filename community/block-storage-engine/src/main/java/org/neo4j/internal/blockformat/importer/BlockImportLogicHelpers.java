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

import static org.neo4j.configuration.GraphDatabaseInternalSettings.index_populator_block_size;
import static org.neo4j.configuration.GraphDatabaseInternalSettings.strictly_prioritize_id_freelist;
import static org.neo4j.internal.blockformat.importer.ImporterSchemaManager.createSchemaTokens;
import static org.neo4j.internal.schema.SchemaDescriptors.forAnyEntityTokens;
import static org.neo4j.internal.schema.SchemaNameUtil.generateName;

import java.io.Closeable;
import java.io.IOException;
import java.io.PrintStream;
import java.io.UncheckedIOException;
import java.nio.file.DirectoryNotEmptyException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.IntFunction;
import java.util.function.Predicate;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;
import org.apache.commons.lang3.mutable.MutableLong;
import org.apache.commons.lang3.mutable.MutableObject;
import org.eclipse.collections.impl.list.mutable.FastList;
import org.neo4j.batchimport.api.Configuration;
import org.neo4j.batchimport.api.IndexConfig;
import org.neo4j.batchimport.api.InputIterator;
import org.neo4j.batchimport.api.input.Collector;
import org.neo4j.batchimport.api.input.Estimates;
import org.neo4j.batchimport.api.input.Input;
import org.neo4j.batchimport.api.input.InputChunk;
import org.neo4j.collection.Dependencies;
import org.neo4j.common.EntityType;
import org.neo4j.configuration.Config;
import org.neo4j.configuration.GraphDatabaseSettings;
import org.neo4j.function.ThrowingFunction;
import org.neo4j.importer.SchemaCommandSource;
import org.neo4j.importer.SchemaCommandSource.DeferredSchemaCommands;
import org.neo4j.importer.SchemaCommandSource.DeferredSchemaCommands.Adaptor;
import org.neo4j.importer.SchemaCommandSource.ResolvedSchemaCommands;
import org.neo4j.internal.batchimport.OtherAffectedSchemaMonitors;
import org.neo4j.internal.batchimport.OtherAffectedSchemaMonitors.NodeLabelChecker;
import org.neo4j.internal.batchimport.PopulationWorkJobScheduler;
import org.neo4j.internal.batchimport.cache.MemoryStatsVisitor;
import org.neo4j.internal.batchimport.cache.idmapping.IdMapper;
import org.neo4j.internal.blockformat.BigPropertyValueRecord;
import org.neo4j.internal.blockformat.BlockByteBuffer;
import org.neo4j.internal.blockformat.BlockCachedStoreCursors;
import org.neo4j.internal.blockformat.BlockDatabaseLayout;
import org.neo4j.internal.blockformat.BlockFormatVersion;
import org.neo4j.internal.blockformat.BlockLimitations;
import org.neo4j.internal.blockformat.BlockStoreVersions;
import org.neo4j.internal.blockformat.BufferFullException;
import org.neo4j.internal.blockformat.DirectVectorStoreCreator;
import org.neo4j.internal.blockformat.GraphUpdates.VersionCustomizations;
import org.neo4j.internal.blockformat.MutableProperties;
import org.neo4j.internal.blockformat.NonInlineStorageContext;
import org.neo4j.internal.blockformat.ParallelUtils;
import org.neo4j.internal.blockformat.Stores;
import org.neo4j.internal.blockformat.TrackedReusableBlockByteBuffer;
import org.neo4j.internal.blockformat.VectorPropertyValueRecord;
import org.neo4j.internal.blockformat.VectorStoreHolderFactory;
import org.neo4j.internal.blockformat.WorkSyncRegisteringIdGeneratorFactory;
import org.neo4j.internal.blockformat.X1XdCommand;
import org.neo4j.internal.blockformat.X1XdCommand.HugeEntityProperty;
import org.neo4j.internal.blockformat.importer.BlockBatchImporterLogic.BatchingTokens;
import org.neo4j.internal.blockformat.importer.ImporterSchemaManager.SchemaResults;
import org.neo4j.internal.blockformat.importer.ImporterSchemaManager.SchemaRuleIdAllocation;
import org.neo4j.internal.blockformat.importer.ImporterSchemaManager.SchemaUpdates;
import org.neo4j.internal.blockformat.importer.PropertiesEncoder.EncodedProperties;
import org.neo4j.internal.blockformat.importer.RelationshipsIRWriter.RelationshipsIRWriterFactory;
import org.neo4j.internal.helpers.collection.Iterators;
import org.neo4j.internal.helpers.progress.ProgressListener;
import org.neo4j.internal.id.IdSequenceProvider;
import org.neo4j.internal.schema.AllIndexProviderDescriptors;
import org.neo4j.internal.schema.ConstraintDescriptor;
import org.neo4j.internal.schema.IndexDescriptor;
import org.neo4j.internal.schema.IndexPrototype;
import org.neo4j.internal.schema.IndexType;
import org.neo4j.internal.schema.SchemaCache;
import org.neo4j.internal.schema.SchemaCommand;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.fs.FileSystemUtils;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.io.pagecache.context.CursorContextFactory;
import org.neo4j.io.pagecache.impl.muninn.StoreFile;
import org.neo4j.io.pagecache.impl.muninn.VersionStorage;
import org.neo4j.io.pagecache.tracing.PageCacheTracer;
import org.neo4j.kernel.DatabaseCreationOptions;
import org.neo4j.kernel.KernelVersion;
import org.neo4j.kernel.api.index.IndexPopulator;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.scheduler.JobScheduler;
import org.neo4j.storageengine.api.LogMetadataProvider;
import org.neo4j.storageengine.api.cursor.StoreCursors;
import org.neo4j.storageengine.util.IdGeneratorUpdatesWorkSync;
import org.neo4j.token.CreatingTokenHolder;
import org.neo4j.token.RegisteringCreatingTokenHolder;
import org.neo4j.token.TokenCreator;
import org.neo4j.token.TokenHolders;
import org.neo4j.wal.files.LogFilesMatcher;

public class BlockImportLogicHelpers {
    static boolean hasTxData(FileSystemAbstraction fileSystem, BlockDatabaseLayout databaseLayout) {
        return new LogFilesMatcher(fileSystem, databaseLayout.getTransactionLogsDirectory()).hasAnyLogFiles();
    }

    static boolean hasDatabaseData(FileSystemAbstraction fileSystem, BlockDatabaseLayout databaseLayout) {
        try {
            if (!FileSystemUtils.isEmptyOrNonExistingDirectory(fileSystem, databaseLayout.databaseDirectory())) {
                StoreFile x1StoreFile = databaseLayout.sharedX1Store();
                return x1StoreFile.exists(fileSystem) && x1StoreFile.size(fileSystem) > 0;
            }
        } catch (IOException e) {
            // could not check database files
        }

        return false;
    }

    /**
     * Creates the temporary area needed for {@code NumberArrayFactories}, among other things.
     */
    public static Path createTemporaryArea(
            FileSystemAbstraction fileSystem, Configuration importConfiguration, Path databaseDirectory) {
        Path temporaryArea = importConfiguration.tempDirectory(databaseDirectory);
        try {
            fileSystem.mkdirs(temporaryArea);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return temporaryArea;
    }

    static void assertDatabaseIsNonExistent(FileSystemAbstraction fileSystem, BlockDatabaseLayout databaseLayout)
            throws DirectoryNotEmptyException {
        if (hasTxData(fileSystem, databaseLayout) || hasDatabaseData(fileSystem, databaseLayout)) {
            throw new DirectoryNotEmptyException(
                    databaseLayout.databaseDirectory() + " already contains data, cannot do import here");
        }
    }

    static long relationshipProgressTotal(Estimates estimates) {
        // Each relationship is sorted and then applied
        // Each relationship is written on both ends (except loops)
        return estimates.numberOfRelationships() * 4;
    }

    /**
     * Opens and starts the block {@link Stores} for the import-applying phases, with the id generators registered with
     * the returned {@link IdGeneratorUpdatesWorkSync} so the command applier can batch id-generator updates.
     */
    public static ImportStoresContext openStores(
            FileSystemAbstraction fileSystem,
            BlockDatabaseLayout databaseLayout,
            PageCache pageCache,
            BlockStoreVersions supportedVersions,
            LogMetadataProvider logMetadataProvider,
            CursorContextFactory contextFactory,
            PageCacheTracer pageCacheTracer,
            Config dbConfig,
            DatabaseCreationOptions databaseCreationOptions,
            JobScheduler jobScheduler)
            throws IOException {
        IdGeneratorUpdatesWorkSync idUpdatesWorkSync = new IdGeneratorUpdatesWorkSync(true);
        var idGeneratorFactory = new WorkSyncRegisteringIdGeneratorFactory(
                new BlockImportIdGeneratorFactory(fileSystem, pageCacheTracer, databaseLayout.getDatabaseName()),
                idUpdatesWorkSync);

        // For lambda capture below
        var storesWrapper = new MutableObject<Stores>();
        var stores = Stores.blockStores(fileSystem, databaseLayout, pageCache, supportedVersions, logMetadataProvider)
                .with(VectorStoreHolderFactory.defaultWith(
                        DirectVectorStoreCreator.of(() -> storesWrapper.get().vectorStores)))
                .with(contextFactory)
                .with(idGeneratorFactory)
                .withMultiWritesAllowed()
                .with(Dependencies.dependenciesOf(VersionStorage.EMPTY_STORAGE))
                .with(Config.newBuilder()
                        .fromConfig(dbConfig)
                        .set(strictly_prioritize_id_freelist, false)
                        .build())
                .with(databaseCreationOptions)
                .with(jobScheduler)
                .build();
        storesWrapper.setValue(stores);
        stores.start();
        return new ImportStoresContext(stores, idUpdatesWorkSync, pageCache);
    }

    public record ImportStoresContext(Stores stores, IdGeneratorUpdatesWorkSync idUpdatesWorkSync, PageCache pageCache)
            implements Closeable {
        @Override
        public void close() {
            stores.close();
        }
    }

    static void writeRelationships(
            InputIterator relationships,
            RelationshipsIRWriterFactory irWriterFactory,
            ProgressListener progress,
            int progressIncrementPerRelationship,
            IdMapper idMapper,
            BatchingTokens relationshipTypeTokens,
            BatchingTokens propertyTokens,
            Collector badCollector,
            Configuration importConfiguration)
            throws IOException {
        List<Callable<Void>> tasks = new ArrayList<>();
        for (int i = 0; i < importConfiguration.maxNumberOfWorkerThreads(); i++) {
            int workerId = i;
            Callable<Void> task = () -> {
                try (var writer = new IntermediaryRelationshipFormatConverter(
                                workerId,
                                irWriterFactory,
                                idMapper,
                                relationshipTypeTokens,
                                propertyTokens,
                                badCollector,
                                importConfiguration);
                        InputChunk chunk = relationships.newChunk();
                        ProgressListener localProgress = progress.threadLocalReporter()) {
                    while (relationships.next(chunk)) {
                        while (chunk.next(writer)) {
                            localProgress.add(progressIncrementPerRelationship);
                        }
                    }
                }
                return null;
            };
            tasks.add(task);
        }
        ParallelUtils.runAllTasks("Convert to interim.format", tasks);
    }

    static long calculateIdMapperOffHeapMemory(IdMapper idMapper, long numberOfNodes) {
        MutableLong idMapperMemory = new MutableLong();
        idMapper.memoryEstimation(numberOfNodes).acceptMemoryStatsVisitor(new MemoryStatsVisitor() {
            @Override
            public void offHeapUsage(long bytes) {
                idMapperMemory.setValue(bytes);
            }
        });
        return idMapperMemory.longValue();
    }

    static IndexDescriptor lookupIndexDescriptor(
            EntityType entityType, Stores stores, KernelVersion kernelVersion, CursorContext cursorContext)
            throws IOException {
        var prototype = IndexPrototype.forSchema(forAnyEntityTokens(entityType))
                .withIndexType(IndexType.LOOKUP)
                .withIndexProvider(AllIndexProviderDescriptors.TOKEN_DESCRIPTOR);
        var indexName = generateName(prototype);
        var indexId = stores.schemaStore.idGenerator().nextId(cursorContext);
        var indexDescriptor = prototype.withName(indexName).materialise(indexId);
        stores.schemaStore.writeRule(indexDescriptor, kernelVersion, cursorContext);
        stores.schemaCache.addSchemaRule(indexDescriptor);
        return indexDescriptor;
    }

    /**
     * @return {@code true} if there's any index except the LOOKUP indexes, or a constraint or index that
     * isn't excluded from population.
     */
    static boolean needsSchemaMonitoring(
            SchemaCache schemaCache, EntityType entityType, Predicate<IndexDescriptor> excludedIndexes) {
        if (StreamSupport.stream(schemaCache.indexes().spliterator(), false)
                .anyMatch(index -> index.schema().entityType() == entityType
                        && index.getIndexType() != IndexType.LOOKUP
                        && !excludedIndexes.test(index))) {
            return true;
        }
        return StreamSupport.stream(schemaCache.constraints().spliterator(), false)
                .anyMatch(constraint -> {
                    if (!constraint.isIndexBackedConstraint()) {
                        return true;
                    }
                    var indexBackedConstraint = constraint.asIndexBackedConstraint();
                    if (!indexBackedConstraint.hasOwnedIndexId()) {
                        return false;
                    }
                    var owningIndex = schemaCache.getIndex(indexBackedConstraint.ownedIndexId());
                    return owningIndex != null && !excludedIndexes.test(owningIndex);
                });
    }

    static OtherAffectedSchemaMonitors instantiateOtherAffectedSchemaMonitors(
            FileSystemAbstraction fileSystem,
            BlockBatchImporterLogic.IndexingContext indexing,
            EntityType entityType,
            JobScheduler jobScheduler,
            Configuration importConfiguration,
            Config dbConfig,
            Predicate<IndexDescriptor> excludedIndexes,
            IndexPopulator.Configuration indexPopulatorConfiguration,
            IntFunction<NodeLabelChecker> nodeLabelCheckerFactory) {
        return new OtherAffectedSchemaMonitors(
                fileSystem,
                indexing.indexProviders,
                indexing.tempIndexProviders,
                indexing.schemaCache,
                indexing.tokenHolders,
                entityType,
                indexing.openOptions,
                new PopulationWorkJobScheduler(jobScheduler, indexing.layout),
                i -> i,
                i -> i,
                importConfiguration,
                indexing.indexStatisticsStore,
                indexing.indexingBehaviour,
                false,
                excludedIndexes,
                dbConfig,
                indexPopulatorConfiguration,
                nodeLabelCheckerFactory);
    }

    static IndexPopulator.Configuration calculateIndexPopulationConfiguration(
            SchemaCache schemaCache,
            EntityType entityType,
            Configuration importConfiguration,
            int numberOfWorkers,
            Config dbConfig,
            PrintStream progressOutput,
            boolean verboseProgressOutput) {
        long numEntityIndexes = Iterators.count(Iterators.filter(
                index -> index.schema().entityType() == entityType,
                schemaCache.indexes().iterator()));
        long numShards = importConfiguration.indexPopulationBufferCountAmplification();
        long maxNumBuffers = numEntityIndexes * numberOfWorkers * numShards;
        long blockSize = dbConfig.get(index_populator_block_size);
        long maxHeapMemory = Runtime.getRuntime().maxMemory();
        long maxMemoryUsage = maxNumBuffers * blockSize * 6;
        long memoryUsage = maxMemoryUsage;
        int threadSharingFactor = 1;
        while (memoryUsage > maxHeapMemory / 3D && threadSharingFactor < numberOfWorkers) {
            threadSharingFactor =
                    threadSharingFactor > numberOfWorkers * 0.5 ? numberOfWorkers : threadSharingFactor + 1;
            memoryUsage = maxMemoryUsage / threadSharingFactor;
        }
        if (threadSharingFactor > 1 && verboseProgressOutput) {
            progressOutput.println("Index population sharing buffers by factor: " + threadSharingFactor);
        }
        return new IndexPopulator.Configuration(threadSharingFactor);
    }

    static SchemaUpdates createSchemaUpdates(
            List<SchemaCommand> schemaCommands,
            SchemaCache schemaCache,
            Estimates estimates,
            PrintStream progressOutput) {
        return ImporterSchemaManager.createSchemaUpdates(
                schemaCommands,
                type -> schemaCache.indexesForSchema(forAnyEntityTokens(type)).hasNext(),
                name -> schemaCache.indexForName(name) != null,
                name -> schemaCache.constraintForName(name) != null,
                estimates.numberOfNodes(),
                estimates.numberOfRelationships(),
                progressOutput);
    }

    static SchemaUpdates createSchemaUpdatesAndTokens(
            List<SchemaCommand> schemaCommands,
            SchemaCache schemaCache,
            BatchingTokens labelTokens,
            BatchingTokens relationshipTypeTokens,
            BatchingTokens propertyTokens,
            Estimates estimates,
            PrintStream progressOutput) {
        var schemaUpdates = createSchemaUpdates(schemaCommands, schemaCache, estimates, progressOutput);
        if (!schemaUpdates.hasChanges()) {
            return schemaUpdates;
        }

        var schemaTokens = schemaUpdates.schemaTokens();
        if (!schemaTokens.isEmpty()) {
            createSchemaTokens(
                    labelTokens.newClient(),
                    relationshipTypeTokens.newClient(),
                    propertyTokens.newClient(),
                    schemaTokens);
        }

        return schemaUpdates;
    }

    static SchemaResults executeSchemaCommands(
            Stores stores,
            SchemaUpdates schemaUpdates,
            IndexConfig indexConfig,
            ThrowingFunction<TokenHolders, ImporterSchemaManager, IOException> schemaManagerSupplier,
            SchemaRuleIdAllocation schemaRuleIdAllocation,
            PrintStream progressOutput,
            boolean failOnErrors,
            CursorContextFactory contextFactory)
            throws IOException {
        try (var schemaContext = contextFactory.create("Building schema")) {
            try (var schemaManager = schemaManagerSupplier.apply(stores.loadTokens(schemaContext))) {
                final var schemaResults = schemaManager.update(
                        schemaUpdates,
                        index -> !indexConfig.isExcludedFromPopulating(index),
                        schemaRuleIdAllocation,
                        progressOutput,
                        schemaContext);
                if (failOnErrors && schemaResults.hasErrors()) {
                    throw new IOException(
                            "Unable to complete all the CREATE/DROP commands successfully: " + schemaResults);
                }

                return schemaResults;
            }
        }
    }

    public static List<SchemaCommand> assertResolvedSchemaCommands(SchemaCommandSource src) {
        return switch (src) {
            case SchemaCommandSource.DeferredSchemaCommands ignored ->
                throw new IllegalStateException("requires resolved schema commands");
            case ResolvedSchemaCommands resolved -> resolved.commands();
        };
    }

    public static List<SchemaCommand> resolvedSchemaCommandsForEmptyStore(SchemaCommandSource src) {
        var resolved =
                switch (src) {
                    case ResolvedSchemaCommands r -> r;
                    case DeferredSchemaCommands deferred -> {
                        var adaptor = new Adaptor() {
                            @Override
                            public Iterator<ConstraintDescriptor> getAllConstraints() {
                                return Collections.emptyIterator();
                            }

                            @Override
                            public IndexDescriptor getIndexForName(String name) {
                                return null;
                            }
                        };
                        yield deferred.resolve(adaptor, scratchTokenHolders());
                    }
                };
        return flattenAnyPotentialGraphTypeConstraints(resolved.commands());
    }

    public static List<SchemaCommand> flattenAnyPotentialGraphTypeConstraints(List<SchemaCommand> commands) {
        return commands.stream()
                .flatMap(command -> {
                    if (command instanceof SchemaCommand.GraphType gt) {
                        return Stream.concat(gt.addedConstraints().stream(), gt.droppedConstraints().stream());
                    } else {
                        return Stream.of(command);
                    }
                })
                .toList();
    }

    public static Input inputWithResolveSchemaCommands(
            Input input, Stores stores, CursorContextFactory contextFactory, MemoryTracker memoryTracker) {
        final var resolved = resolvedSchemaCommands(
                input.schemaCommandSource(),
                stores.schemaCache,
                BlockImportLogicHelpers.scratchTokenHolders(contextFactory, memoryTracker, stores));
        return new Input.Delegate(input) {
            @Override
            public SchemaCommandSource schemaCommandSource() {
                return resolved;
            }
        };
    }

    public static List<SchemaCommand> resolveAndFlattenSchemaCommands(
            Input input, Stores stores, CursorContextFactory contextFactory, MemoryTracker memoryTracker) {
        var commands = assertResolvedSchemaCommands(resolvedSchemaCommands(
                input.schemaCommandSource(),
                stores.schemaCache,
                BlockImportLogicHelpers.scratchTokenHolders(contextFactory, memoryTracker, stores)));
        return flattenAnyPotentialGraphTypeConstraints(commands);
    }

    public static ResolvedSchemaCommands resolvedSchemaCommands(
            SchemaCommandSource src, SchemaCache schemaCache, TokenHolders tokenHolders) {
        return switch (src) {
            case ResolvedSchemaCommands resolved -> resolved;
            case SchemaCommandSource.DeferredSchemaCommands deferred -> {
                SchemaCommandSource.DeferredSchemaCommands.Adaptor adaptor =
                        new SchemaCommandSource.DeferredSchemaCommands.Adaptor() {
                            @Override
                            public Iterator<ConstraintDescriptor> getAllConstraints() {
                                return schemaCache.constraints().iterator();
                            }

                            @Override
                            public IndexDescriptor getIndexForName(String name) {
                                return schemaCache.indexForName(name);
                            }
                        };
                yield deferred.resolve(adaptor, tokenHolders);
            }
        };
    }

    public static TokenHolders scratchTokenHolders() {
        // When we parse Graph Types, there is a code path that writes tokens. This is used to create a constraint name,
        // in case the user has not provided this - possibly rejecting the constraint if it is conflicting.
        // In the case we actually decide to keep the constraint, the tokens are recreated when executing the
        // SchemaCommands.
        return new TokenHolders(
                new RegisteringCreatingTokenHolder(newScratchIdAllocator(), CreatingTokenHolder.TYPE_PROPERTY_KEY),
                new RegisteringCreatingTokenHolder(newScratchIdAllocator(), CreatingTokenHolder.TYPE_LABEL),
                new RegisteringCreatingTokenHolder(
                        newScratchIdAllocator(), CreatingTokenHolder.TYPE_RELATIONSHIP_TYPE));
    }

    public static TokenHolders scratchTokenHolders(
            CursorContextFactory contextFactory, MemoryTracker memoryTracker, Stores stores) {
        var scratch = scratchTokenHolders();

        try (var ctx = contextFactory.create("loading scratch tokens");
                var storeCursors = new BlockCachedStoreCursors(stores, ctx)) {
            scratch.setInitialTokens(stores, storeCursors, memoryTracker);
        }

        return scratch;
    }

    private static TokenCreator newScratchIdAllocator() {
        var counter = new AtomicInteger(0);
        return (name, internal) -> Integer.MAX_VALUE - counter.incrementAndGet();
    }

    public static long estimateRelationshipTempDataSize(Estimates estimates, boolean singleRange) {
        long estimatedRelationshipPropertiesSize = estimates.sizeOfRelationshipProperties();
        long estimatedNumberOfRelationships = estimates.numberOfRelationships();
        int estimatedTempDataSizePerRelationship = BatchCollector.estimateTempDataSizePerRelationship(singleRange);
        int propertySizeMultiplier = singleRange ? 1 : 2;
        return (estimatedTempDataSizePerRelationship * estimatedNumberOfRelationships)
                + estimatedRelationshipPropertiesSize * propertySizeMultiplier;
    }

    static EncodedProperties encodeProperties(
            Stores stores,
            BlockFormatVersion version,
            VersionCustomizations versionCustomizations,
            IdUpdates idUpdates,
            IdSequenceProvider<?> idSequenceProvider,
            BlockByteBuffer propertiesBuffer,
            long relationshipId,
            MutableProperties mutableProperties,
            MemoryTracker memoryTracker,
            CursorContext cursorContext,
            StoreCursors storeCursors,
            TrackedReusableBlockByteBuffer reusedBuffer)
            throws IOException {
        var bigPropertyValueRecords = FastList.<BigPropertyValueRecord>newList();
        var vectorValueRecords = FastList.<VectorPropertyValueRecord>newList();
        var context = NonInlineStorageContext.creations(
                stores.bigPropertyValueStore,
                bigPropertyValueRecords::add,
                stores.vectorStores,
                vectorValueRecords::add);

        propertiesBuffer.clear();
        boolean offloaded = false;
        try {
            mutableProperties.create(
                    propertiesBuffer, context, memoryTracker, cursorContext, idSequenceProvider, versionCustomizations);
            if (propertiesBuffer.position() > BlockLimitations.MAX_COLOCATED_RELATIONSHIP_PROPERTIES_DATA_BYTE_SIZE) {
                offloaded = true;
            }
        } catch (BufferFullException e) {
            offloaded = true;
        }
        if (offloaded) {
            propertiesBuffer.clear();
            bigPropertyValueRecords.clear();
            vectorValueRecords.clear();
            var hugeRelationshipProperties = FastList.<X1XdCommand.HugeEntityProperty>newList();
            mutableProperties.moveToHuge(
                    null,
                    context,
                    (key, before, after) ->
                            hugeRelationshipProperties.add(new HugeEntityProperty(relationshipId, key, before, after)),
                    ignore -> {},
                    ignore1 -> {},
                    memoryTracker,
                    false,
                    cursorContext,
                    idSequenceProvider,
                    versionCustomizations,
                    storeCursors,
                    reusedBuffer);
            stores.hugeEntityStore.createHugeProperties(relationshipId, EntityType.RELATIONSHIP, cursorContext);
            try (var updater = stores.hugeEntityStore.updater(version, cursorContext)) {
                for (var property : hugeRelationshipProperties) {
                    updater.setProperty(
                            relationshipId,
                            EntityType.RELATIONSHIP,
                            property.key(),
                            BlockByteBuffer.wrap(property.afterValue()));
                }
            }
        }
        propertiesBuffer.flip();

        // write to respective non-inline stores
        if (!bigPropertyValueRecords.isEmpty()) {
            var store = stores.bigPropertyValueStore;
            try (var cursor = store.openWriteCursor(cursorContext)) {
                store.write(cursor, bigPropertyValueRecords, stores.layoutVersion(), version, idUpdates, cursorContext);
            }
        }
        for (var record : vectorValueRecords) {
            var writer = stores.vectorStores.writerFor(record.idType());
            try (var cursor = writer.openWriteCursor(cursorContext)) {
                writer.write(cursor, record, stores.layoutVersion(), version, idUpdates, cursorContext, memoryTracker);
            }
        }

        return new EncodedProperties(propertiesBuffer, offloaded);
    }

    static Path instrumentationDir(Configuration importConfiguration, Config dbConfig) {
        Path contextDir = importConfiguration.contextDirectory();
        return contextDir == null ? dbConfig.get(GraphDatabaseSettings.logs_directory) : contextDir;
    }
}
