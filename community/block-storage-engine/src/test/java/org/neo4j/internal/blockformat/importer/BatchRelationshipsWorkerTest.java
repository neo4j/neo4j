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

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.neo4j.batchimport.api.input.Collector.STRICT;
import static org.neo4j.configuration.GraphDatabaseSettings.DEFAULT_DATABASE_NAME;
import static org.neo4j.internal.batchimport.SchemaMonitors.NO_SCHEMA;
import static org.neo4j.internal.batchimport.cache.idmapping.IdMappers.actual;
import static org.neo4j.internal.batchimport.input.DataGeneratorInput.bareboneNodeHeader;
import static org.neo4j.internal.batchimport.input.DataGeneratorInput.bareboneRelationshipHeader;
import static org.neo4j.internal.batchimport.input.DataGeneratorInput.data;
import static org.neo4j.internal.blockformat.StoreTestUtilities.blockStoresForLatestKernelVersion;
import static org.neo4j.internal.blockformat.importer.BatchCollector.Configuration.DEFAULT_SORTER_SIZE_SWITCH_FACTOR;
import static org.neo4j.internal.helpers.progress.ProgressListener.NONE;
import static org.neo4j.internal.helpers.progress.ProgressMonitorFactory.NO_INDICATOR_LISTENER;
import static org.neo4j.io.ByteUnit.kibiBytes;
import static org.neo4j.io.pagecache.context.CursorContext.NULL_CONTEXT;
import static org.neo4j.io.pagecache.context.CursorContextFactory.NULL_CONTEXT_FACTORY;
import static org.neo4j.memory.EmptyMemoryTracker.INSTANCE;
import static org.neo4j.token.api.TokenConstants.NO_TOKEN;
import static org.neo4j.values.storable.RandomValues.DEFAULT_CONFIGURATION;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.ThreadLocalRandom;
import org.eclipse.collections.api.factory.Sets;
import org.eclipse.collections.api.factory.primitive.IntSets;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.neo4j.batchimport.api.Configuration;
import org.neo4j.batchimport.api.DetailedProgressReportBase;
import org.neo4j.batchimport.api.IndexImporter;
import org.neo4j.batchimport.api.InputIterator;
import org.neo4j.batchimport.api.input.Collector;
import org.neo4j.batchimport.api.input.Group;
import org.neo4j.batchimport.api.input.IdType;
import org.neo4j.batchimport.api.input.Input;
import org.neo4j.common.Subject;
import org.neo4j.configuration.Config;
import org.neo4j.csv.reader.Extractors;
import org.neo4j.importer.SchemaCommandSource.ResolvedSchemaCommands;
import org.neo4j.internal.batchimport.BackgroundFlusher;
import org.neo4j.internal.batchimport.SchemaMonitor;
import org.neo4j.internal.batchimport.cache.NumberArrayFactories;
import org.neo4j.internal.batchimport.cache.idmapping.IdMapper;
import org.neo4j.internal.batchimport.input.DataGeneratorInput;
import org.neo4j.internal.batchimport.input.Groups;
import org.neo4j.internal.blockformat.BlockCachedStoreCursors;
import org.neo4j.internal.blockformat.BlockCommandReaderFactory;
import org.neo4j.internal.blockformat.BlockCommandSerialization;
import org.neo4j.internal.blockformat.BlockConstants;
import org.neo4j.internal.blockformat.BlockDatabaseLayout;
import org.neo4j.internal.blockformat.BlockFormatVersion;
import org.neo4j.internal.blockformat.BlockLayoutVersion_V1;
import org.neo4j.internal.blockformat.BlockTransactionApplier;
import org.neo4j.internal.blockformat.CommitSerializationBuffers;
import org.neo4j.internal.blockformat.StoreTestUtilities;
import org.neo4j.internal.blockformat.Stores;
import org.neo4j.internal.blockformat.Tombstones;
import org.neo4j.internal.blockformat.id.BlockTransactionIdSequenceProvider;
import org.neo4j.internal.blockformat.importer.BatchRelationshipsWorker.RelationshipEntityVisitor;
import org.neo4j.internal.helpers.progress.ProgressListener;
import org.neo4j.io.layout.Neo4jLayout;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.kernel.KernelVersion;
import org.neo4j.kernel.lifecycle.LifeSupport;
import org.neo4j.logging.internal.NullLogService;
import org.neo4j.memory.EmptyMemoryTracker;
import org.neo4j.storageengine.api.CountsDelta;
import org.neo4j.storageengine.api.EagerValueIndexEntryUpdate;
import org.neo4j.storageengine.api.IndexEntryUpdate;
import org.neo4j.storageengine.api.IndexUpdateListener;
import org.neo4j.storageengine.api.IndexUpdatesListener;
import org.neo4j.storageengine.api.StorageCommand;
import org.neo4j.storageengine.api.TransactionApplicationMode;
import org.neo4j.storageengine.util.IdGeneratorUpdatesWorkSync;
import org.neo4j.storageengine.util.IdUpdateListener;
import org.neo4j.test.Race;
import org.neo4j.test.RandomSupport;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.RandomSupportExtension;
import org.neo4j.test.extension.pagecache.PageCacheExtension;
import org.neo4j.test.utils.TestDirectory;
import org.neo4j.token.api.TokenConstants;

@RandomSupportExtension
@PageCacheExtension
class BatchRelationshipsWorkerTest {
    private static final String TEST_SOURCE = "data.csv";
    private static final long TEST_LINE = 44;

    @Inject
    private PageCache pageCache;

    @Inject
    private TestDirectory directory;

    @Inject
    private RandomSupport random;

    private final long highNodeId = 1_000;
    private final LifeSupport life = new LifeSupport();
    private final int numberOfWorkers = Runtime.getRuntime().availableProcessors();
    private Stores stores;
    private BackgroundFlusher backgroundFlusher;
    private KernelVersion kernelVersion;
    private BlockBatchImporterLogic.BatchingTokens propertyKeyTokens;
    private BlockBatchImporterLogic.BatchingTokens typeTokens;
    private RelationshipsToImportLater relationshipsToImportLater;
    private IdGeneratorUpdatesWorkSync idGeneratorWorkSync;
    private BlockBatchImporterLogic.BatchingCounts counts;
    private BlockCommandSerialization serialization;
    private BlockFormatVersion formatVersion;
    private BlockBatchImporterLogic.SingleIdAllocator mappedRelationshipIdAllocator;
    private BlockTransactionIdSequenceProvider idSequenceProvider;
    private final DetailedProgressReportBase detailedProgressReport = new DetailedProgressReportBase(0, 0, false);

    void start(NodeIdRange nodeIdRange) throws IOException {
        var layout = BlockDatabaseLayout.of(Neo4jLayout.of(directory.homePath()), DEFAULT_DATABASE_NAME);
        stores = life.add(blockStoresForLatestKernelVersion(directory.getFileSystem(), layout, pageCache)
                .build());
        idSequenceProvider = new BlockTransactionIdSequenceProvider(stores.idGeneratorSupplier);
        backgroundFlusher = new BackgroundFlusher(pageCache, 100, false);
        kernelVersion = KernelVersion.getLatestVersion(Config.defaults());
        propertyKeyTokens = new BlockBatchImporterLogic.BatchingTokens(
                stores.propertyKeyTokenStore, kernelVersion, NULL_CONTEXT_FACTORY);
        typeTokens = new BlockBatchImporterLogic.BatchingTokens(
                stores.relationshipTypeTokenStore, kernelVersion, NULL_CONTEXT_FACTORY);
        serialization = BlockCommandReaderFactory.INSTANCE.get(kernelVersion);
        relationshipsToImportLater = new RelationshipsToImportLater(
                directory.getFileSystem(),
                directory.file("laters"),
                serialization.versionCustomizations(),
                nodeIdRange,
                (int) kibiBytes(100),
                EmptyMemoryTracker.INSTANCE);
        idGeneratorWorkSync = new IdGeneratorUpdatesWorkSync(true);
        idGeneratorWorkSync.add(stores.dynamicRelationshipStore.idGenerator());
        idGeneratorWorkSync.add(stores.relationshipIdMapStore.idGenerator());
        counts = new BlockBatchImporterLogic.BatchingCounts(stores, NULL_CONTEXT);
        formatVersion = BlockLayoutVersion_V1.INSTANCE.latestSupportedVersion(kernelVersion);
        mappedRelationshipIdAllocator =
                new BlockBatchImporterLogic.SingleIdAllocator(stores.relationshipIdMapStore.idGenerator());
        life.start();
    }

    @AfterEach
    void stop() {
        backgroundFlusher.close();
        life.shutdown();
    }

    @Test
    void shouldHandleConcurrentMidRegisterApply() throws Exception {
        // given
        var nodeIdRange = NodeIdRange.fromNumRanges(highNodeId, 1);
        start(nodeIdRange);
        int nodeCount = 4;
        createNodes(nodeCount);
        try (var collector = collector(nodeIdRange);
                var input = input(nodeCount, 100_000)) {
            collector.initializeRange(0);
            // when
            runRelationshipWorkers(collector, nodeIdRange, input);
            collector.endRange();

            // then what we're really asserting is that no ID generator problems occur, see this test
            // stresses mid-register apply a lot and if locking around ID updates isn't correct handled
            // it's very likely to show here.
        }
        counts.close();

        StoreTestUtilities.assertGraphConsistent(stores);
    }

    @Test
    void shouldCallSchemaMonitor() throws IOException {
        // given
        var nodeIdRange = NodeIdRange.fromNumRanges(highNodeId, 1);
        start(nodeIdRange);
        var captor = new CapturingSchemaMonitor();
        IdMapper idMapper = mock(IdMapper.class);
        IdMapper.Getter idMapperGetter = mock(IdMapper.Getter.class);
        when(idMapper.newGetter(anyInt())).thenReturn(idMapperGetter);
        when(idMapperGetter.get(any(Object.class), any(Group.class))).thenReturn(1L);
        when(idMapperGetter.get(any(Object[].class), any(Group[].class))).thenAnswer(invocation -> {
            Object[] inputIds = invocation.getArgument(0);
            long[] ids = new long[inputIds.length];
            Arrays.fill(ids, 1L);
            return ids;
        });
        try (var relationshipEntity = new RelationshipEntityVisitor(
                0,
                stores,
                NULL_CONTEXT_FACTORY,
                propertyKeyTokens,
                typeTokens,
                relationshipsToImportLater,
                INSTANCE,
                mappedRelationshipIdAllocator,
                idMapper,
                NONE,
                mock(BatchCollector.Sorter.class),
                captor,
                nodeIdRange.range(0),
                Collector.EMPTY,
                detailedProgressReport,
                mock(BatchRelationshipsWorker.RelationshipDataApplier.class),
                Configuration.DEFAULT)) {

            // when
            relationshipEntity.type(1);
            relationshipEntity.endOfEntity();
        }

        // then
        assertThat(captor.entity.entityTokens).isEqualTo(IntSets.immutable.of(1));
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void shouldDetectNullLongStartOrEndId(boolean nullStartNode) throws IOException {
        // given
        var collector = mock(Collector.class);
        var nodeIdRange = NodeIdRange.fromNumRanges(10, 1);
        start(nodeIdRange);
        try (var relationshipEntity = new BatchRelationshipsWorker.RelationshipEntityVisitor(
                0,
                stores,
                NULL_CONTEXT_FACTORY,
                propertyKeyTokens,
                typeTokens,
                relationshipsToImportLater,
                INSTANCE,
                mappedRelationshipIdAllocator,
                mock(IdMapper.class),
                NONE,
                mock(BatchCollector.Sorter.class),
                SchemaMonitor.NO_MONITOR,
                NodeIdRange.fromNumRanges(10, 1).range(0),
                collector,
                detailedProgressReport,
                mock(BatchRelationshipsWorker.RelationshipDataApplier.class),
                Configuration.DEFAULT)) {

            // when
            relationshipEntity.type(1);
            relationshipEntity.startId(nullStartNode ? BlockConstants.NULL : 0L);
            relationshipEntity.endId(nullStartNode ? 0 : BlockConstants.NULL);
            relationshipEntity.sourceDescription(TEST_SOURCE);
            relationshipEntity.lineNumber(TEST_LINE);
            relationshipEntity.endOfEntity();
            relationshipEntity.flush();

            // then
            verify(collector)
                    .collectBadRelationship(any(), any(), any(), any(), any(), any(), eq(TEST_SOURCE), eq(TEST_LINE));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void shouldDetectNullLongStartOrEndIdForMixedStyle(boolean nullStartNode) throws IOException {
        // given
        var collector = mock(Collector.class);
        var nodeIdRange = NodeIdRange.fromNumRanges(10, 1);
        var idMapper = mock(IdMapper.class);
        var idMapperGetter = mock(IdMapper.Getter.class);
        when(idMapper.newGetter(anyInt())).thenReturn(idMapperGetter);
        when(idMapperGetter.get(any(Object[].class), any(Group[].class)))
                .thenAnswer(invocation -> new long[invocation.getArgument(0, Object[].class).length]);
        start(nodeIdRange);
        try (var relationshipEntity = new BatchRelationshipsWorker.RelationshipEntityVisitor(
                0,
                stores,
                NULL_CONTEXT_FACTORY,
                propertyKeyTokens,
                typeTokens,
                relationshipsToImportLater,
                INSTANCE,
                mappedRelationshipIdAllocator,
                idMapper,
                NONE,
                mock(BatchCollector.Sorter.class),
                SchemaMonitor.NO_MONITOR,
                NodeIdRange.fromNumRanges(10, 1).range(0),
                collector,
                detailedProgressReport,
                mock(BatchRelationshipsWorker.RelationshipDataApplier.class),
                Configuration.DEFAULT)) {

            // when
            relationshipEntity.type(1);
            relationshipEntity.startId(nullStartNode ? BlockConstants.NULL : 0L);
            relationshipEntity.endId(nullStartNode ? 0 : BlockConstants.NULL);
            relationshipEntity.sourceDescription(TEST_SOURCE);
            relationshipEntity.lineNumber(TEST_LINE);
            relationshipEntity.endOfEntity();

            relationshipEntity.type("T");
            relationshipEntity.startId("a", mock(Group.class));
            relationshipEntity.endId("b", mock(Group.class));
            relationshipEntity.endOfEntity();

            relationshipEntity.flush();

            // then
            verify(collector)
                    .collectBadRelationship(any(), any(), any(), any(), any(), any(), eq(TEST_SOURCE), eq(TEST_LINE));
        }
    }

    @Test
    void shouldDetectNullIntType() throws IOException {
        // given
        var collector = mock(Collector.class);
        var nodeIdRange = NodeIdRange.fromNumRanges(10, 1);
        start(nodeIdRange);
        try (var relationshipEntity = new BatchRelationshipsWorker.RelationshipEntityVisitor(
                0,
                stores,
                NULL_CONTEXT_FACTORY,
                propertyKeyTokens,
                typeTokens,
                relationshipsToImportLater,
                INSTANCE,
                mappedRelationshipIdAllocator,
                mock(IdMapper.class),
                NONE,
                mock(BatchCollector.Sorter.class),
                SchemaMonitor.NO_MONITOR,
                NodeIdRange.fromNumRanges(10, 1).range(0),
                collector,
                detailedProgressReport,
                mock(BatchRelationshipsWorker.RelationshipDataApplier.class),
                Configuration.DEFAULT)) {

            // when
            relationshipEntity.type(NO_TOKEN);
            relationshipEntity.startId(0);
            relationshipEntity.endId(1);
            relationshipEntity.sourceDescription(TEST_SOURCE);
            relationshipEntity.lineNumber(TEST_LINE);
            relationshipEntity.endOfEntity();
            relationshipEntity.flush();

            // then
            verify(collector)
                    .collectBadRelationship(any(), any(), any(), any(), any(), any(), eq(TEST_SOURCE), eq(TEST_LINE));
        }
    }

    @Test
    void shouldDetectNoTypeGiven() throws IOException {
        // given
        var collector = mock(Collector.class);
        var nodeIdRange = NodeIdRange.fromNumRanges(10, 1);
        start(nodeIdRange);
        try (var relationshipEntity = new BatchRelationshipsWorker.RelationshipEntityVisitor(
                0,
                stores,
                NULL_CONTEXT_FACTORY,
                propertyKeyTokens,
                typeTokens,
                relationshipsToImportLater,
                INSTANCE,
                mappedRelationshipIdAllocator,
                mock(IdMapper.class),
                NONE,
                mock(BatchCollector.Sorter.class),
                SchemaMonitor.NO_MONITOR,
                NodeIdRange.fromNumRanges(10, 1).range(0),
                collector,
                detailedProgressReport,
                mock(BatchRelationshipsWorker.RelationshipDataApplier.class),
                Configuration.DEFAULT)) {

            // when
            relationshipEntity.startId(0);
            relationshipEntity.endId(1);
            relationshipEntity.sourceDescription(TEST_SOURCE);
            relationshipEntity.lineNumber(TEST_LINE);
            relationshipEntity.endOfEntity();
            relationshipEntity.flush();

            // then
            verify(collector)
                    .collectBadRelationship(any(), any(), any(), any(), any(), any(), eq(TEST_SOURCE), eq(TEST_LINE));
        }
    }

    private void createNodes(int count) throws Exception {
        var buffers = new CommitSerializationBuffers(stores);
        try (var cursors = new BlockCachedStoreCursors(stores, NULL_CONTEXT);
                var applier = new BlockTransactionApplier(
                        stores,
                        kernelVersion,
                        null,
                        new IndexUpdateListener.Adapter(),
                        stores.loadTokens(NULL_CONTEXT),
                        TransactionApplicationMode.EXTERNAL,
                        ctx -> IdUpdateListener.DIRECT,
                        ctx -> mock(IndexUpdatesListener.class),
                        NULL_CONTEXT,
                        cursors,
                        INSTANCE,
                        null,
                        null,
                        Subject.AUTH_DISABLED,
                        false)) {
            var graphUpdates = serialization.instantiateGraphUpdates(
                    stores, buffers, Tombstones.NONE, INSTANCE, NULL_CONTEXT, cursors, idSequenceProvider, false);
            for (int i = 0; i < count; i++) {
                graphUpdates.create(stores.x1Store.idGenerator().nextId(NULL_CONTEXT));
            }
            List<StorageCommand> commands = new ArrayList<>();
            graphUpdates.extractUpdates(commands::add);
            for (var command : commands) {
                applier.visit(command);
            }
            var countsUpdates = new CountsDelta();
            countsUpdates.incrementNodeCount(TokenConstants.ANY_LABEL, count);
            counts.flush(countsUpdates);
            graphUpdates.close();
        }
    }

    private void runRelationshipWorkers(BatchCollector collector, NodeIdRange nodeIdRange, Input input)
            throws IOException {
        try (var relationships = input.relationships(STRICT).iterator()) {
            var race = new Race();
            for (int i = 0; i < numberOfWorkers; i++) {
                var worker = worker(i, collector, nodeIdRange, relationships);
                race.addContestant(Race.throwing(worker::call), 1);
            }
            race.goUnchecked();
        }
    }

    private Input input(int nodeCount, int relationshipCount) {
        var groups = new Groups();
        var group = groups.getOrCreate(null);
        var extractors = new Extractors();
        var idType = IdType.INTEGER;
        return new DataGeneratorInput(
                data(nodeCount, relationshipCount).withRelationshipTypeCount(200),
                idType,
                random.seed(),
                DEFAULT_CONFIGURATION,
                bareboneNodeHeader(idType, group, extractors),
                bareboneRelationshipHeader(idType, group, extractors),
                groups,
                ResolvedSchemaCommands.of());
    }

    private BatchRelationshipsWorker worker(
            int workerId, BatchCollector collector, NodeIdRange nodeIdRange, InputIterator input) {
        return new BatchRelationshipsWorker(
                workerId,
                actual(),
                mappedRelationshipIdAllocator,
                collector,
                propertyKeyTokens,
                typeTokens,
                stores,
                input,
                NULL_CONTEXT_FACTORY,
                STRICT,
                NONE,
                INSTANCE,
                NO_SCHEMA,
                nodeIdRange.range(0),
                relationshipsToImportLater,
                detailedProgressReport,
                this::dataApplier,
                new Configuration.Overridden(Configuration.DEFAULT) {
                    @Override
                    public boolean updateAllMatchingRelationships() {
                        return true;
                    }
                });
    }

    private BatchRelationshipsWorker.DataApplier dataApplier(
            int workerId, ProgressListener progress, SchemaMonitor schema) {
        return new BatchRelationshipsWorker.DataApplier(
                stores,
                serialization,
                formatVersion,
                new CommandApplierFactory(stores, kernelVersion),
                idGeneratorWorkSync,
                IndexImporter.EMPTY_IMPORTER,
                counts,
                INSTANCE,
                schema,
                NULL_CONTEXT_FACTORY,
                true,
                progress) {
            @Override
            protected void endBatch() throws Exception {
                // This sleep here heavily increases the chance of observing concurrency issues
                // if the proper locking and concurrency management isn't working properly.
                try {
                    Thread.sleep(ThreadLocalRandom.current().nextInt(100));
                } catch (InterruptedException e) {
                    throw new RuntimeException(e);
                }
                super.endBatch();
            }
        };
    }

    private BatchCollector collector(NodeIdRange nodeIdRange) throws IOException {
        return new BatchCollector(
                directory.getFileSystem(),
                pageCache,
                new BatchCollector.Configuration(
                        numberOfWorkers, directory.directory("temp"), 100, DEFAULT_SORTER_SIZE_SWITCH_FACTOR),
                NullLogService.getInstance(),
                highNodeId,
                Sets.immutable.empty(),
                nodeIdRange,
                NumberArrayFactories.OFF_HEAP,
                r -> () -> {},
                backgroundFlusher,
                new NodeApplyLocking.NodeApplyLocker(highNodeId, 10),
                new WrappedExternalProgressMonitor(
                        NO_INDICATOR_LISTENER, ImportPerformanceInstrumentation.NO_INSTRUMENTATION),
                false);
    }

    private static class CapturingSchemaMonitor implements SchemaMonitor {
        private SchemaMonitor.Entity entity;

        @Override
        public boolean handle(
                Entity entity,
                ExistingPropertyKeysLookup existingPropertyKeysLookup,
                ViolationVisitor violationVisitor,
                UniquenessIndexUpdatesListener uniquenessIndexUpdatesListener) {
            this.entity = entity;
            return true;
        }

        @Override
        public void indexUpdate(IndexEntryUpdate indexUpdate) {}

        @Override
        public boolean directIndexUpdate(IndexEntryUpdate indexUpdate) {
            return true;
        }

        @Override
        public boolean checkUniqueness(EagerValueIndexEntryUpdate[] checks) {
            return true;
        }

        @Override
        public void close() {}
    }
}
