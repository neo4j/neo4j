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
package org.neo4j.kernel.api.impl.schema.fulltext;

import static org.apache.commons.lang3.StringUtils.defaultIfEmpty;
import static org.neo4j.kernel.api.impl.schema.fulltext.FulltextIndexSettings.createPropertyNames;
import static org.neo4j.kernel.api.impl.schema.fulltext.FulltextIndexSettings.isEventuallyConsistent;
import static org.neo4j.kernel.api.impl.schema.fulltext.FulltextIndexSettingsKeys.ANALYZER;

import java.io.IOException;
import java.nio.file.OpenOption;
import java.util.Objects;
import java.util.Optional;
import java.util.stream.Stream;
import org.apache.commons.lang3.StringUtils;
import org.apache.lucene.analysis.Analyzer;
import org.eclipse.collections.api.set.ImmutableSet;
import org.neo4j.common.TokenNameLookup;
import org.neo4j.configuration.Config;
import org.neo4j.configuration.FulltextSettings;
import org.neo4j.dbms.database.readonly.DatabaseReadOnlyChecker;
import org.neo4j.exceptions.CypherExecutionException;
import org.neo4j.exceptions.InternalException;
import org.neo4j.exceptions.InvalidArgumentException;
import org.neo4j.graphdb.WriteOperationsNotAllowedException;
import org.neo4j.graphdb.schema.AnalyzerProvider;
import org.neo4j.internal.helpers.Exceptions;
import org.neo4j.internal.kernel.api.InternalIndexState;
import org.neo4j.internal.kernel.api.exceptions.PropertyKeyIdNotFoundKernelException;
import org.neo4j.internal.schema.IndexCapability;
import org.neo4j.internal.schema.IndexConfig;
import org.neo4j.internal.schema.IndexDescriptor;
import org.neo4j.internal.schema.IndexPrototype;
import org.neo4j.internal.schema.IndexProviderDescriptor;
import org.neo4j.internal.schema.IndexRef;
import org.neo4j.internal.schema.IndexType;
import org.neo4j.internal.schema.StorageEngineIndexingBehaviour;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.memory.ByteBufferFactory;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.io.pagecache.context.CursorContextFactory;
import org.neo4j.io.pagecache.tracing.PageCacheTracer;
import org.neo4j.kernel.KernelVersion;
import org.neo4j.kernel.api.impl.index.DatabaseIndex;
import org.neo4j.kernel.api.impl.index.LuceneMinimalIndexAccessor;
import org.neo4j.kernel.api.impl.index.MinimalDatabaseIndex;
import org.neo4j.kernel.api.impl.index.SchemaIndexMigrator;
import org.neo4j.kernel.api.impl.index.lucene.LuceneMetricReporter;
import org.neo4j.kernel.api.impl.index.lucene.LuceneMetricsMonitor;
import org.neo4j.kernel.api.impl.index.lucene.LuceneMetricsMonitor.IndexMetricKey;
import org.neo4j.kernel.api.impl.index.storage.DirectoryFactory;
import org.neo4j.kernel.api.impl.index.storage.IndexStorageFactory;
import org.neo4j.kernel.api.impl.index.storage.PartitionedIndexStorage;
import org.neo4j.kernel.api.impl.schema.AbstractLuceneIndexProvider;
import org.neo4j.kernel.api.index.IndexAccessor;
import org.neo4j.kernel.api.index.IndexDirectoryStructure;
import org.neo4j.kernel.api.index.IndexPopulator;
import org.neo4j.kernel.api.index.IndexProvider;
import org.neo4j.kernel.api.index.MinimalIndexAccessor;
import org.neo4j.kernel.api.index.ValueIndexReader;
import org.neo4j.kernel.impl.api.index.IndexSamplingConfig;
import org.neo4j.kernel.impl.index.schema.IndexUpdateIgnoreStrategy;
import org.neo4j.logging.InternalLog;
import org.neo4j.logging.InternalLogProvider;
import org.neo4j.logging.LogProvider;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.monitoring.Monitors;
import org.neo4j.scheduler.JobScheduler;
import org.neo4j.service.Services;
import org.neo4j.storageengine.api.StorageEngineFactory;
import org.neo4j.storageengine.migration.StoreMigrationParticipant;
import org.neo4j.token.TokenHolders;
import org.neo4j.token.api.NamedToken;
import org.neo4j.token.api.TokenHolder;
import org.neo4j.token.api.TokenNotFoundException;
import org.neo4j.values.ElementIdMapper;
import org.neo4j.values.storable.TextValue;
import org.neo4j.values.storable.Value;
import org.neo4j.values.storable.ValueCategory;
import org.neo4j.values.storable.ValueGroup;
import org.neo4j.values.storable.Values;

public class FulltextIndexProvider extends IndexProvider {
    public static final IndexUpdateIgnoreStrategy UPDATE_IGNORE_STRATEGY = values -> {
        for (Value value : values) {
            if (value != null
                    && (value.valueGroup().category() == ValueCategory.TEXT
                            || value.valueGroup().category() == ValueCategory.TEXT_ARRAY)) {
                return false;
            }
        }
        return true;
    };

    private final FileSystemAbstraction fileSystem;
    private final Config config;
    private final TokenHolders tokenHolders;
    private final String defaultAnalyzerName;
    private final boolean defaultEventuallyConsistentSetting;
    private final DatabaseReadOnlyChecker readOnlyChecker;
    private final JobScheduler scheduler;
    private final LogProvider logProvider;
    private final InternalLog log;
    private final IndexUpdateSink indexUpdateSink;
    private final IndexStorageFactory indexStorageFactory;
    private final LuceneMetricsMonitor metricsMonitor;

    public FulltextIndexProvider(
            IndexProviderDescriptor descriptor,
            KernelVersion kernelVersion,
            IndexDirectoryStructure.Factory directoryStructureFactory,
            FileSystemAbstraction fileSystem,
            Config config,
            TokenHolders tokenHolders,
            DirectoryFactory directoryFactory,
            DatabaseReadOnlyChecker readOnlyChecker,
            JobScheduler scheduler,
            InternalLogProvider logProvider,
            Monitors monitors) {
        super(kernelVersion, descriptor, directoryStructureFactory);
        this.fileSystem = fileSystem;
        this.config = config;
        this.tokenHolders = tokenHolders;
        this.readOnlyChecker = readOnlyChecker;
        this.scheduler = scheduler;
        this.logProvider = logProvider;
        this.log = logProvider.getLog(getClass());
        this.metricsMonitor = monitors.newMonitor(LuceneMetricsMonitor.class);

        defaultAnalyzerName = config.get(FulltextSettings.fulltext_default_analyzer);
        defaultEventuallyConsistentSetting = config.get(FulltextSettings.eventually_consistent);
        indexUpdateSink = new IndexUpdateSink(
                scheduler, config.get(FulltextSettings.eventually_consistent_index_update_queue_max_length));
        indexStorageFactory = buildIndexStorageFactory(fileSystem, directoryFactory, directoryStructure());
    }

    private static IndexStorageFactory buildIndexStorageFactory(
            FileSystemAbstraction fileSystem, DirectoryFactory directoryFactory, IndexDirectoryStructure structure) {
        return new IndexStorageFactory(directoryFactory, fileSystem, structure);
    }

    private PartitionedIndexStorage getIndexStorage(long indexId) {
        return indexStorageFactory.indexStorageOf(indexId);
    }

    @Override
    public void shutdown() throws Exception {
        // Closing the index storage factory also closes all Lucene Directory instances.
        // This has to be done at shutdown, which happens after all of the index accessors have been closed, and thus
        // committed any pent up changes.
        indexStorageFactory.close();
    }

    @Override
    public IndexDescriptor completeConfiguration(
            IndexDescriptor index, StorageEngineIndexingBehaviour indexingBehaviour) {
        IndexConfig indexConfig = index.getIndexConfig();
        indexConfig = addMissingDefaultIndexConfig(indexConfig);
        index = index.withIndexConfig(indexConfig);
        if (index.getCapability().equals(IndexCapability.NO_CAPABILITY)) {
            index = index.withIndexCapability(getCapability(index));
        }
        return index;
    }

    private static IndexCapability getCapability(IndexDescriptor index) {
        return new FulltextIndexCapability(isEventuallyConsistent(index));
    }

    @Override
    public String getPopulationFailure(
            IndexDescriptor descriptor, CursorContext cursorContext, ImmutableSet<OpenOption> openOptions) {
        return defaultIfEmpty(getIndexStorage(descriptor.getId()).getStoredIndexFailure(), StringUtils.EMPTY);
    }

    @Override
    public InternalIndexState getInitialState(
            IndexDescriptor index, CursorContext cursorContext, ImmutableSet<OpenOption> openOptions) {
        PartitionedIndexStorage indexStorage = getIndexStorage(index.getId());
        try {
            fileSystem.mkdirs(indexStorage.getIndexFailureFile().getParent());
            fileSystem.mkdirs(indexStorage.getIndexFolder());
        } catch (IOException ex) {
            ex.addSuppressed(ex);
            log.warn(
                    "Failed to create the index folder structure. The exception was added as a suppressed  exception.",
                    ex);
            return InternalIndexState.FAILED;
        }
        String failure = indexStorage.getStoredIndexFailure();
        if (failure != null) {
            return InternalIndexState.FAILED;
        }

        // Verify that the index configuration is still valid.
        // For instance, that it doesn't refer to an analyzer that has since been removed.
        try {
            validateIndexRef(index);
        } catch (Exception e) {
            try {
                indexStorage.storeIndexFailure(Exceptions.stringify(e));
            } catch (IOException ex) {
                ex.addSuppressed(e);
                log.warn("Failed to persist index failure. Index failure added as suppressed exception.", ex);
            }
            return InternalIndexState.FAILED;
        }

        try {
            return AbstractLuceneIndexProvider.indexIsOnline(indexStorage, index, config, logProvider)
                    ? InternalIndexState.ONLINE
                    : InternalIndexState.POPULATING;
        } catch (IOException e) {
            return InternalIndexState.POPULATING;
        }
    }

    @Override
    public MinimalIndexAccessor getMinimalIndexAccessor(IndexDescriptor descriptor, boolean forRebuildDuringRecovery) {
        PartitionedIndexStorage indexStorage = getIndexStorage(descriptor.getId());
        DatabaseIndex<ValueIndexReader> index =
                new MinimalDatabaseIndex<>(indexStorage, descriptor, config, logProvider);
        log.debug("Creating dropper for fulltext schema index: %s", descriptor);
        return new LuceneMinimalIndexAccessor<>(descriptor, index, isReadOnly());
    }

    private boolean isReadOnly() {
        return readOnlyChecker.isReadOnly();
    }

    @Override
    public IndexPopulator getPopulator(
            IndexDescriptor descriptor,
            IndexSamplingConfig samplingConfig,
            ByteBufferFactory bufferFactory,
            MemoryTracker memoryTracker,
            TokenNameLookup tokenNameLookup,
            ElementIdMapper elementIdMapper,
            ImmutableSet<OpenOption> openOptions,
            StorageEngineIndexingBehaviour indexingBehaviour,
            IndexPopulator.Configuration configuration) {
        if (isReadOnly()) {
            throw WriteOperationsNotAllowedException.noWriteOperationAllowed();
        }
        try {
            PartitionedIndexStorage indexStorage = getIndexStorage(descriptor.getId());
            Analyzer analyzer = FulltextIndexAnalyzerLoader.INSTANCE.createAnalyzer(descriptor, tokenNameLookup);
            String[] propertyNames = createPropertyNames(descriptor, tokenNameLookup);
            LuceneMetricReporter metricReporter = new LuceneMetricReporter(
                    metricsMonitor, new IndexMetricKey(descriptor.getIndexType(), descriptor.getName()));
            DatabaseIndex<FulltextIndexReader> fulltextIndex = FulltextIndexBuilder.create(
                            descriptor,
                            config,
                            readOnlyChecker,
                            tokenHolders.propertyKeyTokens(),
                            analyzer,
                            propertyNames,
                            logProvider,
                            metricReporter)
                    .withFileSystem(fileSystem)
                    .withIndexStorage(indexStorage)
                    .withPopulatingMode(true)
                    .build();
            log.debug("Creating populator for fulltext schema index: %s", descriptor);
            return new FulltextIndexPopulator(descriptor, fulltextIndex, propertyNames, UPDATE_IGNORE_STRATEGY);
        } catch (Exception e) {
            PartitionedIndexStorage indexStorage = getIndexStorage(descriptor.getId());
            MinimalDatabaseIndex<FulltextIndexReader> index =
                    new MinimalDatabaseIndex<>(indexStorage, descriptor, config, logProvider);
            log.debug("Creating failed index populator for fulltext schema index: %s", descriptor, e);
            return new FailedFulltextIndexPopulator(descriptor, index, e);
        }
    }

    @Override
    public IndexAccessor getOnlineAccessor(
            IndexDescriptor index,
            IndexSamplingConfig samplingConfig,
            TokenNameLookup tokenNameLookup,
            ElementIdMapper elementIdMapper,
            ImmutableSet<OpenOption> openOptions,
            boolean readOnly,
            StorageEngineIndexingBehaviour indexingBehaviour)
            throws IOException {
        PartitionedIndexStorage indexStorage = getIndexStorage(index.getId());
        Analyzer analyzer = FulltextIndexAnalyzerLoader.INSTANCE.createAnalyzer(index, tokenHolders);
        String[] propertyNames = createPropertyNames(index, tokenHolders);
        LuceneMetricReporter metricReporter =
                new LuceneMetricReporter(metricsMonitor, new IndexMetricKey(index.getIndexType(), index.getName()));
        FulltextIndexBuilder fulltextIndexBuilder = FulltextIndexBuilder.create(
                        index,
                        config,
                        readOnlyChecker,
                        tokenHolders.propertyKeyTokens(),
                        analyzer,
                        propertyNames,
                        logProvider,
                        metricReporter)
                .withFileSystem(fileSystem)
                .withIndexStorage(indexStorage)
                .withPopulatingMode(false);
        if (isEventuallyConsistent(index)) {
            fulltextIndexBuilder = fulltextIndexBuilder.withIndexUpdateSink(indexUpdateSink);
        }
        if (readOnly) {
            fulltextIndexBuilder = fulltextIndexBuilder.permanentlyReadOnly();
        }
        DatabaseIndex<FulltextIndexReader> fulltextIndex = fulltextIndexBuilder.build();
        fulltextIndex.open();

        FulltextIndexAccessor accessor = new FulltextIndexAccessor(
                indexUpdateSink, fulltextIndex, index, propertyNames, UPDATE_IGNORE_STRATEGY, config, scheduler);
        log.debug("Created online accessor for fulltext schema index %s: %s", index, accessor);
        return accessor;
    }

    @Override
    public StoreMigrationParticipant storeMigrationParticipant(
            FileSystemAbstraction fs,
            PageCache pageCache,
            PageCacheTracer pageCacheTracer,
            StorageEngineFactory storageEngineFactory,
            CursorContextFactory contextFactory) {
        return new SchemaIndexMigrator(
                getProviderDescriptor().name(),
                fs,
                pageCache,
                pageCacheTracer,
                this.directoryStructure(),
                storageEngineFactory,
                contextFactory);
    }

    @Override
    public IndexPrototype validatePrototype(IndexPrototype prototype) {
        validateIndexRef(prototype);
        return prototype;
    }

    @Override
    public IndexType getIndexType() {
        return IndexType.FULLTEXT;
    }

    private void validateIndexRef(IndexRef<?> ref) {
        String providerName = getProviderDescriptor().name();
        if (ref.getIndexType() != IndexType.FULLTEXT) {
            throw InvalidArgumentException.invalidIndexInput(
                    ref.getIndexType().toString(),
                    providerName,
                    "The '" + providerName + "' index provider only supports FULLTEXT index types: " + ref);
        }
        if (!ref.schema().isSemanticSearchSchemaDescriptor()) {
            throw InvalidArgumentException.invalidIndexInput(
                    ref.schema().toString(),
                    providerName,
                    "The " + ref.schema() + " index schema is not a full-text index schema, "
                            + "which it is required to be for the '" + providerName
                            + "' index provider to be able to create an index.");
        }
        Value value = ref.getIndexConfig().get(ANALYZER);
        if (value != null) {
            if (value.valueGroup() == ValueGroup.TEXT) {
                String analyzerName = ((TextValue) value).stringValue();
                Optional<AnalyzerProvider> analyzerProvider = listAvailableAnalyzers()
                        .filter(analyzer -> analyzer.getName().equals(analyzerName))
                        .findFirst();
                if (analyzerProvider.isPresent()) {
                    // Verify that the analyzer provider works.
                    try (Analyzer analyzer = analyzerProvider.get().createAnalyzer()) {
                        Objects.requireNonNull(
                                analyzer, "The '" + analyzerName + "' analyzer returned a 'null' analyzer.");
                    } catch (Throwable t) {
                        throw InternalException.internalError(
                                "Fail to create full-text analyzer",
                                "Fail to create full-text analyzer: '" + analyzerName
                                        + "'. Please make sure its compatible with underlying version of Neo4j.",
                                t);
                    }
                } else {
                    throw InvalidArgumentException.noSuchFullTextAnalyzer(
                            analyzerName,
                            listAvailableAnalyzers()
                                    .map(AnalyzerProvider::getName)
                                    .toList());
                }
            } else {
                throw InvalidArgumentException.expectedString(
                        "Wrong index setting value type for fulltext analyzer: '" + value.prettyPrint() + "'.",
                        value.prettyPrint(),
                        value.getTypeName());
            }
        }

        TokenHolder propertyKeyTokens = tokenHolders.propertyKeyTokens();
        for (int propertyId : ref.schema().getPropertyIds()) {
            try {
                NamedToken token = propertyKeyTokens.getTokenById(propertyId);
                if (token.name().equals(LuceneFulltextDocumentStructure.FIELD_ENTITY_ID)) {
                    throw InternalException.internalError(
                            "Unable to index property",
                            "Unable to index the property, the name is reserved for internal use "
                                    + LuceneFulltextDocumentStructure.FIELD_ENTITY_ID);
                }
            } catch (TokenNotFoundException e) {
                throw CypherExecutionException.wrapError(
                        PropertyKeyIdNotFoundKernelException.propertyKeyIdNotFound(propertyId, e));
            }
        }
    }

    private IndexConfig addMissingDefaultIndexConfig(IndexConfig indexConfig) {
        indexConfig = indexConfig.withIfAbsent(ANALYZER, Values.stringValue(defaultAnalyzerName));
        indexConfig = indexConfig.withIfAbsent(
                FulltextIndexSettingsKeys.EVENTUALLY_CONSISTENT,
                Values.booleanValue(defaultEventuallyConsistentSetting));
        return indexConfig;
    }

    public void awaitRefresh() {
        indexUpdateSink.awaitUpdateApplication();
    }

    public static Stream<AnalyzerProvider> listAvailableAnalyzers() {
        return Services.loadAll(AnalyzerProvider.class).stream();
    }
}
