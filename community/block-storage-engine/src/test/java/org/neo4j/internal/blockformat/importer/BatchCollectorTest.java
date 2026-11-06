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

import static org.apache.commons.lang3.ArrayUtils.EMPTY_BYTE_ARRAY;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.fail;
import static org.eclipse.collections.impl.block.factory.primitive.IntPredicates.alwaysFalse;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.neo4j.index.internal.gbptree.RecoveryCleanupWorkCollector.immediate;
import static org.neo4j.internal.batchimport.cache.NumberArrayFactories.OFF_HEAP;
import static org.neo4j.internal.blockformat.BlockConstants.NULL;
import static org.neo4j.internal.blockformat.GraphUpdates.VersionCustomizations.SUPPORT_EVERYTHING;
import static org.neo4j.internal.blockformat.StoreTestUtilities.LATEST_LAYOUT_VERSION;
import static org.neo4j.internal.blockformat.importer.BatchCollector.Configuration;
import static org.neo4j.internal.blockformat.importer.BatchCollector.Configuration.DEFAULT_SORTER_SIZE_SWITCH_FACTOR;
import static org.neo4j.internal.blockformat.importer.BatchCollector.Sorter.ALLOW;
import static org.neo4j.internal.blockformat.importer.ImportPerformanceInstrumentation.NO_INSTRUMENTATION;
import static org.neo4j.internal.blockformat.importer.NodeRangeData.MAX_COUNTER_VALUE;
import static org.neo4j.internal.helpers.progress.ProgressListener.NONE;
import static org.neo4j.internal.helpers.progress.ProgressMonitorFactory.NO_INDICATOR_LISTENER;
import static org.neo4j.io.ByteUnit.kibiBytes;
import static org.neo4j.io.pagecache.PageCache.PAGE_SIZE;
import static org.neo4j.io.pagecache.context.CursorContext.NULL_CONTEXT;
import static org.neo4j.io.pagecache.context.CursorContextFactory.NULL_CONTEXT_FACTORY;
import static org.neo4j.test.Race.throwing;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.OpenOption;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.Function;
import java.util.stream.Stream;
import org.apache.commons.lang3.mutable.MutableBoolean;
import org.apache.commons.lang3.mutable.MutableInt;
import org.eclipse.collections.api.IntIterable;
import org.eclipse.collections.api.factory.Sets;
import org.eclipse.collections.api.factory.primitive.LongSets;
import org.eclipse.collections.api.iterator.LongIterator;
import org.eclipse.collections.api.set.ImmutableSet;
import org.eclipse.collections.api.set.primitive.MutableLongSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.neo4j.batchimport.api.DetailedProgressReportBase;
import org.neo4j.batchimport.api.IndexImporter;
import org.neo4j.batchimport.api.InputIterator;
import org.neo4j.batchimport.api.input.ApplicationMode;
import org.neo4j.batchimport.api.input.Collector;
import org.neo4j.configuration.Config;
import org.neo4j.configuration.GraphDatabaseSettings;
import org.neo4j.function.ThrowingBiConsumer;
import org.neo4j.internal.batchimport.BackgroundFlusher;
import org.neo4j.internal.batchimport.GeneratingInputIterator;
import org.neo4j.internal.batchimport.SchemaMonitor;
import org.neo4j.internal.batchimport.SchemaMonitors;
import org.neo4j.internal.batchimport.cache.idmapping.IdMappers;
import org.neo4j.internal.batchimport.input.InputEntity;
import org.neo4j.internal.blockformat.BlockByteBuffer;
import org.neo4j.internal.blockformat.BlockCommandReaderFactory;
import org.neo4j.internal.blockformat.BlockCommandSerialization;
import org.neo4j.internal.blockformat.BlockDatabaseLayout;
import org.neo4j.internal.blockformat.BlockFormatVersion;
import org.neo4j.internal.blockformat.BlockStoreVersions;
import org.neo4j.internal.blockformat.RelationshipId;
import org.neo4j.internal.blockformat.RelationshipTypeBloomFilter;
import org.neo4j.internal.blockformat.Stores;
import org.neo4j.internal.blockformat.WorkSyncRegisteringIdGeneratorFactory;
import org.neo4j.internal.blockformat.importer.BatchCollector.RelationshipIterator;
import org.neo4j.internal.blockformat.importer.BatchCollector.Sorter;
import org.neo4j.internal.blockformat.importer.BatchRelationshipsWorker.RelationshipDataApplier;
import org.neo4j.internal.helpers.progress.ProgressListener;
import org.neo4j.internal.id.DefaultIdGeneratorFactory;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.layout.Neo4jLayout;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.io.pagecache.tracing.PageCacheTracer;
import org.neo4j.kernel.impl.transaction.SimpleMetaDataProvider;
import org.neo4j.logging.internal.NullLogService;
import org.neo4j.memory.EmptyMemoryTracker;
import org.neo4j.storageengine.api.LogMetadataProvider;
import org.neo4j.storageengine.api.StorageProperty;
import org.neo4j.storageengine.util.IdGeneratorUpdatesWorkSync;
import org.neo4j.test.Race;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.pagecache.PageCacheExtension;
import org.neo4j.test.scheduler.ThreadPoolJobScheduler;
import org.neo4j.test.utils.TestDirectory;
import org.neo4j.values.storable.Values;

@PageCacheExtension
public class BatchCollectorTest {
    private static final PropertiesEncoder NO_PROPERTIES = properties(EMPTY_BYTE_ARRAY);
    private static final Function<CursorContext, Long> NO_MAPPED_ID = cc -> {
        throw new IllegalStateException("Should not need to create mapped relationship ID");
    };

    @Inject
    private FileSystemAbstraction fs;

    @Inject
    private TestDirectory directory;

    @Inject
    private PageCache pageCache;

    private Path temp;
    private ThreadPoolJobScheduler jobScheduler;
    private BlockDatabaseLayout layout;
    private SimpleMetaDataProvider logMetadataProvider;
    private IdGeneratorUpdatesWorkSync idGeneratorUpdatesWorkSync;
    private WorkSyncRegisteringIdGeneratorFactory idGeneratorFactory;

    @BeforeEach
    void startPageCache() {
        jobScheduler = new ThreadPoolJobScheduler();
        temp = directory.directory("temp");
        layout = BlockDatabaseLayout.of(
                Neo4jLayout.of(directory.homePath()), GraphDatabaseSettings.DEFAULT_DATABASE_NAME);
        logMetadataProvider = new SimpleMetaDataProvider();
        idGeneratorUpdatesWorkSync = new IdGeneratorUpdatesWorkSync();
        idGeneratorFactory = new WorkSyncRegisteringIdGeneratorFactory(
                new DefaultIdGeneratorFactory(fs, immediate(), PageCacheTracer.NULL, "db"), idGeneratorUpdatesWorkSync);
    }

    @AfterEach
    void stopPageCache() {
        jobScheduler.close();
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 5, 9})
    void shouldProcessOneSmallBatch(int numberOfWorkers) throws IOException {
        // given less than one batch of input, one worker
        final var rels = new Rel[] {
            new Rel(1, 0, 7), new Rel(2, 0, 7), new Rel(3, 0, 7),
        };

        // when
        var result = runRelationshipImport(rels, numberOfWorkers, rels.length * 2, MAX_COUNTER_VALUE, 1);

        // then
        result.assertAllRelationshipsProcessed(rels);
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 5, 9})
    void shouldProcessOneDenseBatch(int numberOfWorkers) throws IOException {
        // given a lot of relationships connecting to the same node, making it dense
        final var numberOfRels = 1001;
        final var rels = new Rel[numberOfRels];
        for (var i = 0; i < rels.length; i++) {
            rels[i] = new Rel(1, i, 666);
        }

        // when
        var result = runRelationshipImport(rels, numberOfWorkers, rels.length, MAX_COUNTER_VALUE, 1);

        // then
        result.assertAllRelationshipsProcessed(rels);
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 5, 9})
    void shouldProcessMultipleBatches(int numberOfWorkers) throws IOException {
        // given a lot of relationships connecting to the same node, making it dense
        final var rels = new Rel[1001];
        for (var i = 0; i < rels.length; i++) {
            rels[i] = new Rel(i, rels.length + i, i);
        }

        // when
        var result = runRelationshipImport(rels, numberOfWorkers, rels.length, MAX_COUNTER_VALUE, 1);

        // then
        result.assertAllRelationshipsProcessed(rels);
    }

    @ParameterizedTest
    @MethodSource("multiBatchPermutations")
    void shouldProcessMultipleBatchesInManyGenerations(
            int numberOfWorkers,
            int numberOfNodes,
            int batchSize,
            int maxRelationshipsPerNodeBatchSize,
            int numberOfRanges)
            throws IOException {
        final var rels = new Rel[2001];
        for (var i = 0; i < rels.length; i++) {
            rels[i] = new Rel(i % numberOfNodes, (i + rels.length) % numberOfNodes, i % 4);
        }

        var result = runRelationshipImport(
                rels, numberOfWorkers, batchSize, maxRelationshipsPerNodeBatchSize, numberOfRanges);

        // then
        result.assertAllRelationshipsProcessed(rels);
    }

    @ParameterizedTest
    @MethodSource("registerRelationshipParameters")
    void allocatesLocalIds(NodeIdRange nodeIdRange, long sourceNodeId, long targetNodeId) throws IOException {
        withSorter(
                (sorter, range) -> {
                    var type = 7;
                    var outgoing = true;
                    var mappedId = 1L;
                    var maxEffectiveLocalId = Integer.min(
                            RelationshipId.LocalScheme.get(sourceNodeId, type, outgoing)
                                    .maxLocalId(),
                            MAX_COUNTER_VALUE);
                    var numberOfLocalIds = 0;

                    // Exhaust local relationship ID on the sourceNodeId side
                    for (var i = 0; i < maxEffectiveLocalId; i++) {
                        var writer = mock(RelationshipsToImportLater.Writer.class);
                        long relationshipId = registerRelationship(
                                sorter, sourceNodeId, targetNodeId, type, cc -> mappedId, range, writer);
                        long expectedOwner = range.covers(sourceNodeId) ? sourceNodeId : targetNodeId;
                        assertLocalRelationshipId(relationshipId, expectedOwner, i);
                        numberOfLocalIds++;
                        if (!range.covers(sourceNodeId) || !range.covers(targetNodeId)) {
                            verify(writer)
                                    .writeFinal(
                                            eq(ApplicationMode.CREATE),
                                            eq(sourceNodeId),
                                            eq(targetNodeId),
                                            eq(type),
                                            eq(relationshipId),
                                            any(),
                                            eq(false));
                        } else {
                            verifyNoInteractions(writer);
                        }
                    }

                    // After that assert that the other side is selected as source of local relationship IDs
                    assertThat(numberOfLocalIds).isGreaterThanOrEqualTo(255);
                    for (var i = 0; i < 5; i++) {
                        var writer = mock(RelationshipsToImportLater.Writer.class);
                        long relationshipId = registerRelationship(
                                sorter, sourceNodeId, targetNodeId, type, cc -> mappedId, range, writer);
                        long expectedOwner = range.covers(sourceNodeId) ? targetNodeId : sourceNodeId;
                        assertLocalRelationshipId(relationshipId, expectedOwner, i);
                        if (!range.covers(sourceNodeId) || !range.covers(targetNodeId)) {
                            verify(writer)
                                    .writeFinal(
                                            eq(ApplicationMode.CREATE),
                                            eq(sourceNodeId),
                                            eq(targetNodeId),
                                            eq(type),
                                            eq(relationshipId),
                                            any(),
                                            eq(false));
                        } else {
                            verifyNoInteractions(writer);
                        }
                    }

                    // Creating a loop on a node that has its local relationship IDs exhausted creates a mapped ID
                    if (range.covers(sourceNodeId)) {
                        long relationshipId = registerRelationship(
                                sorter, sourceNodeId, sourceNodeId, type, cc -> mappedId, range, null);
                        assertThat(RelationshipId.isMapped(relationshipId)).isTrue();
                    }
                },
                nodeIdRange.range(0),
                nodeIdRange);
    }

    @ParameterizedTest
    @MethodSource("registerRelationshipParameters")
    void allocateLocalIdsBetweenTwoNodes(NodeIdRange nodeIdRange, long sourceNodeId, long targetNodeId)
            throws IOException {
        withSorter(
                (sorter, range) -> {
                    var type = 7;

                    // First fills up ids local to source node
                    var maxOutgoing = Integer.min(
                            RelationshipId.LocalScheme.get(sourceNodeId, type, true)
                                    .maxLocalId(),
                            MAX_COUNTER_VALUE);
                    for (var i = 0; i < maxOutgoing; i++) {
                        var writer = mock(RelationshipsToImportLater.Writer.class);
                        long relationshipId = registerRelationship(
                                sorter, sourceNodeId, targetNodeId, type, NO_MAPPED_ID, range, writer);
                        long expectedOwner = range.covers(sourceNodeId) ? sourceNodeId : targetNodeId;
                        assertLocalRelationshipId(relationshipId, expectedOwner, i);
                        if (!range.covers(targetNodeId) || !range.covers(sourceNodeId)) {
                            verify(writer)
                                    .writeFinal(
                                            eq(ApplicationMode.CREATE),
                                            eq(sourceNodeId),
                                            eq(targetNodeId),
                                            eq(type),
                                            eq(relationshipId),
                                            any(),
                                            eq(false));
                        } else {
                            verifyNoInteractions(writer);
                        }
                    }
                    // Then fills up ids local to target node
                    var maxIncoming = Integer.min(
                            RelationshipId.LocalScheme.get(targetNodeId, type, false)
                                    .maxLocalId(),
                            MAX_COUNTER_VALUE);
                    for (var i = 0; i < maxIncoming; i++) {
                        var writer = mock(RelationshipsToImportLater.Writer.class);
                        long relationshipId = registerRelationship(
                                sorter, sourceNodeId, targetNodeId, type, NO_MAPPED_ID, range, writer);
                        long expectedOwner = range.covers(sourceNodeId) ? targetNodeId : sourceNodeId;
                        assertLocalRelationshipId(relationshipId, expectedOwner, i);
                        if (!range.covers(targetNodeId) || !range.covers(sourceNodeId)) {
                            verify(writer)
                                    .writeFinal(
                                            eq(ApplicationMode.CREATE),
                                            eq(sourceNodeId),
                                            eq(targetNodeId),
                                            eq(type),
                                            eq(relationshipId),
                                            any(),
                                            eq(false));
                        } else {
                            verifyNoInteractions(writer);
                        }
                    }
                    // Then forced to use mapped ids
                    for (var i = 0; i <= 100; i++) {
                        long expectedMappedId = i;
                        var writer = mock(RelationshipsToImportLater.Writer.class);
                        long relationshipId = registerRelationship(
                                sorter, sourceNodeId, targetNodeId, type, cc -> expectedMappedId, range, writer);
                        assertThat(RelationshipId.isMapped(relationshipId)).isTrue();
                        assertThat(relationshipId).isEqualTo(expectedMappedId);
                        if (!range.covers(targetNodeId) || !range.covers(sourceNodeId)) {
                            verify(writer)
                                    .writeFinal(
                                            eq(ApplicationMode.CREATE),
                                            eq(sourceNodeId),
                                            eq(targetNodeId),
                                            eq(type),
                                            eq(relationshipId),
                                            any(),
                                            eq(false));
                        } else {
                            verifyNoInteractions(writer);
                        }
                    }
                },
                nodeIdRange.range(0),
                nodeIdRange);
    }

    @ParameterizedTest
    @MethodSource("registerRelationshipParameters")
    void allocateLocalIdsForDifferentTypes(NodeIdRange nodeIdRange, long sourceNodeId, long targetNodeId)
            throws IOException {
        withSorter(
                (sorter, range) -> {
                    var type = 7;

                    // First fills up ids local to source node and type T
                    var maxLocalId = Integer.min(
                            RelationshipId.LocalScheme.get(sourceNodeId, type, true)
                                    .maxLocalId(),
                            MAX_COUNTER_VALUE);
                    for (var i = 0; i < maxLocalId; i++) {
                        var writer = mock(RelationshipsToImportLater.Writer.class);
                        long relationshipId = registerRelationship(
                                sorter, sourceNodeId, targetNodeId, type, NO_MAPPED_ID, range, writer);
                        long expectedOwner = range.covers(sourceNodeId) ? sourceNodeId : targetNodeId;
                        assertLocalRelationshipId(relationshipId, expectedOwner, i);
                        if (!range.covers(targetNodeId) || !range.covers(sourceNodeId)) {
                            verify(writer)
                                    .writeFinal(
                                            eq(ApplicationMode.CREATE),
                                            eq(sourceNodeId),
                                            eq(targetNodeId),
                                            eq(type),
                                            eq(relationshipId),
                                            any(),
                                            eq(false));
                        } else {
                            verifyNoInteractions(writer);
                        }
                    }
                    // Then fills up ids local to source node and type T+1
                    for (var i = 0; i < maxLocalId; i++) {
                        var writer = mock(RelationshipsToImportLater.Writer.class);
                        long relationshipId = registerRelationship(
                                sorter, sourceNodeId, targetNodeId, type + 1, NO_MAPPED_ID, range, writer);
                        long expectedOwner = range.covers(sourceNodeId) ? sourceNodeId : targetNodeId;
                        assertLocalRelationshipId(relationshipId, expectedOwner, i);
                        if (!range.covers(targetNodeId) || !range.covers(sourceNodeId)) {
                            verify(writer)
                                    .writeFinal(
                                            eq(ApplicationMode.CREATE),
                                            eq(sourceNodeId),
                                            eq(targetNodeId),
                                            eq(type + 1),
                                            eq(relationshipId),
                                            any(),
                                            eq(false));
                        } else {
                            verifyNoInteractions(writer);
                        }
                    }
                },
                nodeIdRange.range(0),
                nodeIdRange);
    }

    @Test
    void shouldHandleVeryLargePropertyBuffer() throws Exception {
        // given
        var layout = BlockDatabaseLayout.of(Neo4jLayout.of(directory.homePath()), "db");
        var logMetadataProvider = new SimpleMetaDataProvider();
        var nodeIdRange = NodeIdRange.fromNumRanges(10, 1);
        var idGeneratorUpdatesWorkSync = new IdGeneratorUpdatesWorkSync();
        var idGeneratorFactory = new WorkSyncRegisteringIdGeneratorFactory(
                new DefaultIdGeneratorFactory(fs, immediate(), PageCacheTracer.NULL, "db"), idGeneratorUpdatesWorkSync);
        try (var stores = Stores.blockStores(fs, layout, pageCache, BlockStoreVersions.INSTANCE, logMetadataProvider)
                        .with(idGeneratorFactory)
                        .build();
                var collector = new BatchCollector(
                        fs,
                        pageCache,
                        new Configuration(1, temp, 10, DEFAULT_SORTER_SIZE_SWITCH_FACTOR),
                        NullLogService.getInstance(),
                        10,
                        Sets.immutable.empty(),
                        nodeIdRange,
                        OFF_HEAP,
                        X1Warmer.EMPTY,
                        new BackgroundFlusher(pageCache, 1_000, false),
                        NodeApplyLocking.EMPTY,
                        new WrappedExternalProgressMonitor(NO_INDICATOR_LISTENER, NO_INSTRUMENTATION),
                        false)) {
            stores.start();
            collector.initializeRange(0);
            var expectedPropertiesBuffer = new byte[50_000];
            for (int i = 0; i < expectedPropertiesBuffer.length; i++) {
                expectedPropertiesBuffer[i] = (byte) i;
            }
            var kernelVersion = logMetadataProvider.kernelVersion();
            var counts = new BlockBatchImporterLogic.BatchingCounts(stores, NULL_CONTEXT);
            var applierHasSeenRelationships = new MutableBoolean(false);
            var applier =
                    new BatchRelationshipsWorker.DataApplier(
                            stores,
                            BlockCommandReaderFactory.INSTANCE.get(kernelVersion),
                            LATEST_LAYOUT_VERSION.latestSupportedVersion(kernelVersion),
                            new CommandApplierFactory(stores, kernelVersion),
                            idGeneratorUpdatesWorkSync,
                            IndexImporter.EMPTY_IMPORTER,
                            counts,
                            EmptyMemoryTracker.INSTANCE,
                            SchemaMonitor.NO_MONITOR,
                            NULL_CONTEXT_FACTORY,
                            true,
                            NONE) {
                        @Override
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
                            applierHasSeenRelationships.setTrue();
                            assertThat(properties).isEqualTo(expectedPropertiesBuffer);
                        }
                    };

            // when
            var input = new GeneratingInputIterator<>(
                    1,
                    1,
                    batch -> batch,
                    (state, visitor, id) -> {
                        visitor.type(0);
                        visitor.startId(1);
                        visitor.endId(2);
                        visitor.properties(ByteBuffer.wrap(expectedPropertiesBuffer), false);
                    },
                    0) {};
            var worker = new BatchRelationshipsWorker(
                    0,
                    IdMappers.actual(),
                    new BlockBatchImporterLogic.SingleIdAllocator(stores.relationshipIdMapStore.idGenerator()),
                    collector,
                    new BlockBatchImporterLogic.BatchingTokens(
                            stores.propertyKeyTokenStore, kernelVersion, NULL_CONTEXT_FACTORY),
                    new BlockBatchImporterLogic.BatchingTokens(
                            stores.relationshipTypeTokenStore, kernelVersion, NULL_CONTEXT_FACTORY),
                    stores,
                    input,
                    NULL_CONTEXT_FACTORY,
                    Collector.STRICT,
                    NONE,
                    EmptyMemoryTracker.INSTANCE,
                    SchemaMonitors.NO_SCHEMA,
                    nodeIdRange.range(0),
                    null,
                    new DetailedProgressReportBase(0, 0, false),
                    (workerId, progress, monitor) -> applier,
                    org.neo4j.batchimport.api.Configuration.DEFAULT);
            worker.call();

            // then
            assertThat(applierHasSeenRelationships.isTrue()).isTrue();
        }
    }

    private static Stream<Arguments> multiBatchPermutations() {
        List<Arguments> result = new ArrayList<>();
        for (int numberOfWorkers : new int[] {1, 4}) {
            for (int numberOfNodes : new int[] {2, 200}) {
                // the only batch size used in prod is 64,
                // see org.neo4j.internal.blockformat.importer.BlockBatchImporterLogic.collectRelationshipsConfiguration
                for (int batchSize : new int[] {64, 100}) {
                    for (int maxRelationshipsPerNodeBatchSize : new int[] {4, MAX_COUNTER_VALUE}) {
                        for (int numberOfRanges : new int[] {1, 10}) {
                            result.add(Arguments.of(
                                    numberOfWorkers,
                                    numberOfNodes,
                                    batchSize,
                                    maxRelationshipsPerNodeBatchSize,
                                    numberOfRanges));
                        }
                    }
                }
            }
        }
        return result.stream();
    }

    /**
     * Having a slight delay after installing a relationship pointer exercises a race with reaching
     * max count for a node so that a mid-register apply happens while other threads are still writing
     * their relationships in the chain that is to be applied.
     */
    private NodeRangeData randomlySlowNodeRangeData(NodeIdRange nodeIdRange, int maxRelationshipsPerNodeBatchSize) {
        return new NodeRangeData(OFF_HEAP, nodeIdRange, maxRelationshipsPerNodeBatchSize) {
            @Override
            long writeRelationshipPointer(long nodeId, long pointer) {
                var result = super.writeRelationshipPointer(nodeId, pointer);
                try {
                    if (ThreadLocalRandom.current().nextFloat() < 0.1) {
                        Thread.sleep(ThreadLocalRandom.current().nextInt(1, 3));
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new RuntimeException(e);
                }
                return result;
            }
        };
    }

    private static class TestApplier implements BatchCollector.Sorter.Applier {
        @Override
        public void applyBatch(RelationshipIterator relationships, NodeApplyLocking nodeLocking) {}

        @Override
        public void flush(boolean forcedAndBlocking) {}

        @Override
        public void close() {}
    }

    private CapturingAppliers runRelationshipImport(
            Rel[] rels, int numberOfWorkers, int batchSize, int maxRelationshipsPerNodeBatchSize, int numberOfRanges)
            throws IOException {
        long highNodeId = Arrays.stream(rels)
                        .mapToLong(r -> Math.max(r.start, r.end))
                        .max()
                        .orElseThrow()
                + 1;
        var nodeIdRange = NodeIdRange.fromNumRanges(highNodeId, numberOfRanges);
        numberOfRanges = nodeIdRange.numRanges();
        var input = input(batchSize, rels);

        RelationshipsToImportLater relationshipsToImportLater = null;
        if (numberOfRanges > 1) {
            relationshipsToImportLater = new RelationshipsToImportLater(
                    fs,
                    directory.file("laters"),
                    SUPPORT_EVERYTHING,
                    nodeIdRange,
                    (int) kibiBytes(100),
                    EmptyMemoryTracker.INSTANCE);
            try (var writer = relationshipsToImportLater.newWriter();
                    var chunk = input.newChunk()) {
                while (input.next(chunk)) {
                    var entity = new InputEntity();
                    while (chunk.next(entity)) {
                        writer.writeInitial(
                                entity.applicationMode,
                                entity.longStartId,
                                entity.longEndId,
                                entity.intType,
                                NULL,
                                entity.properties.stream()
                                        .map(p ->
                                                new EntitiesToImportLater.InputProperty(p.keyId(), p.asValue(), false))
                                        .toList());
                    }
                }
            }
        }

        var locking = new NodeApplyLocking.NodeApplyLocker(highNodeId, 10);
        try (var stores = openStores();
                var counts = new BlockBatchImporterLogic.BatchingCounts(stores, NULL_CONTEXT)) {
            var mappedRelationshipIdAllocator =
                    new BlockBatchImporterLogic.SingleIdAllocator(stores.relationshipIdMapStore.idGenerator());
            var propertyTokensRepository = new BlockBatchImporterLogic.BatchingTokens(
                    stores.propertyKeyTokenStore, logMetadataProvider.kernelVersion(), NULL_CONTEXT_FACTORY);
            var typeTokensRepository = new BlockBatchImporterLogic.BatchingTokens(
                    stores.relationshipTypeTokenStore, logMetadataProvider.kernelVersion(), NULL_CONTEXT_FACTORY);
            var capturedAppliers =
                    new CapturingAppliers(stores, logMetadataProvider, idGeneratorUpdatesWorkSync, counts);
            try (var collector = new BatchCollector(
                    fs,
                    pageCache,
                    new Configuration(numberOfWorkers, temp, 64, 0.001),
                    NullLogService.getInstance(),
                    highNodeId,
                    Sets.immutable.empty(),
                    nodeIdRange,
                    OFF_HEAP,
                    X1Warmer.EMPTY,
                    new BackgroundFlusher(pageCache, 1_000, false),
                    locking,
                    new WrappedExternalProgressMonitor(NO_INDICATOR_LISTENER, NO_INSTRUMENTATION),
                    false,
                    randomlySlowNodeRangeData(nodeIdRange, maxRelationshipsPerNodeBatchSize),
                    maxRelationshipsPerNodeBatchSize)) {
                for (int rangeId = 0; rangeId < numberOfRanges; rangeId++) {
                    collector.initializeRange(rangeId);
                    runWorkers(
                            collector,
                            numberOfWorkers,
                            stores,
                            mappedRelationshipIdAllocator,
                            propertyTokensRepository,
                            typeTokensRepository,
                            numberOfRanges > 1 ? relationshipsToImportLater.read(rangeId) : input,
                            nodeIdRange.range(rangeId),
                            relationshipsToImportLater,
                            capturedAppliers);
                    collector.endRange();
                }
                var t = collector.error();
                if (t != null) {
                    throw new RuntimeException(t);
                }
            }
            return capturedAppliers;
        }
    }

    private Stores openStores() throws IOException {
        Stores stores = Stores.blockStores(fs, layout, pageCache, BlockStoreVersions.INSTANCE, logMetadataProvider)
                .with(idGeneratorFactory)
                .build();
        stores.start();
        return stores;
    }

    private void runWorkers(
            BatchCollector collector,
            int numberOfWorkers,
            Stores stores,
            BlockBatchImporterLogic.SingleIdAllocator mappedRelationshipIdAllocator,
            BlockBatchImporterLogic.BatchingTokens propertyTokensRepository,
            BlockBatchImporterLogic.BatchingTokens typeTokensRepository,
            InputIterator input,
            NodeIdRange.Range range,
            RelationshipsToImportLater relationshipsToImportLater,
            CapturingAppliers capturedAppliers) {
        var race = new Race();
        for (int i = 0; i < numberOfWorkers; i++) {
            int workerId = i;
            race.addContestant(throwing(() -> {
                var worker = new BatchRelationshipsWorker(
                        workerId,
                        IdMappers.actual(),
                        mappedRelationshipIdAllocator,
                        collector,
                        propertyTokensRepository,
                        typeTokensRepository,
                        stores,
                        input,
                        NULL_CONTEXT_FACTORY,
                        Collector.STRICT,
                        NONE,
                        EmptyMemoryTracker.INSTANCE,
                        SchemaMonitors.NO_SCHEMA,
                        range,
                        relationshipsToImportLater,
                        new DetailedProgressReportBase(0, 0, false),
                        capturedAppliers,
                        org.neo4j.batchimport.api.Configuration.DEFAULT);
                worker.call();
            }));
        }
        race.goUnchecked();
    }

    private static class CapturingAppliers implements BatchRelationshipsWorker.RelationshipDataApplierFactory {
        private final Stores stores;
        private final BlockCommandSerialization serialization;
        private final BlockFormatVersion version;
        private final CommandApplierFactory commandApplierFactory;
        private final IdGeneratorUpdatesWorkSync idGeneratorUpdatesWorkSync;
        private final BlockBatchImporterLogic.BatchingCounts counts;
        private final List<CapturingApplier> appliers = Collections.synchronizedList(new ArrayList<>());

        public CapturingAppliers(
                Stores stores,
                LogMetadataProvider logMetadataProvider,
                IdGeneratorUpdatesWorkSync idGeneratorUpdatesWorkSync,
                BlockBatchImporterLogic.BatchingCounts counts) {
            this.stores = stores;
            var kernelVersion = logMetadataProvider.kernelVersion();
            this.serialization = BlockCommandReaderFactory.INSTANCE.get(kernelVersion);
            this.version = stores.layoutVersion().latestSupportedVersion(kernelVersion);
            this.commandApplierFactory = new CommandApplierFactory(stores, kernelVersion);
            this.idGeneratorUpdatesWorkSync = idGeneratorUpdatesWorkSync;
            this.counts = counts;
        }

        @Override
        public RelationshipDataApplier newApplier(
                int workerId, ProgressListener progressListener, SchemaMonitor schemaMonitor) {
            var capturingApplier = new CapturingApplier(new BatchRelationshipsWorker.DataApplier(
                    stores,
                    serialization,
                    version,
                    commandApplierFactory,
                    idGeneratorUpdatesWorkSync,
                    IndexImporter.EMPTY_IMPORTER,
                    counts,
                    EmptyMemoryTracker.INSTANCE,
                    SchemaMonitor.NO_MONITOR,
                    NULL_CONTEXT_FACTORY,
                    true,
                    NONE));
            appliers.add(capturingApplier);
            return capturingApplier;
        }

        List<Rel> appliedRelationshipsAsRels() {
            // Ensure we've seen both sides of all relationships, i.e. store the "outgoing" POV of the rels in this map
            Map<AppliedRel, MutableInt> otherSideExpectancy = new HashMap<>();
            MutableLongSet seenRelationshipIds = LongSets.mutable.empty();
            List<Rel> result = appliers.stream()
                    .flatMap(a -> a.appliedRelationships.stream())
                    .filter(a -> {
                        otherSideExpectancy
                                .computeIfAbsent(a.asOutgoing(), r -> new MutableInt())
                                .add(a.isLoop() ? 2 : 1);
                        if (a.outgoing && !seenRelationshipIds.add(a.relationshipId())) {
                            fail("Relationship ID %s already seen", a.relationshipId());
                        }
                        return a.outgoing;
                    })
                    .map(appliedRel -> new Rel(appliedRel.nodeId, appliedRel.otherNodeId, appliedRel.type))
                    .sorted()
                    .toList();
            assertThat(otherSideExpectancy.size()).isEqualTo(result.size());
            otherSideExpectancy.forEach((appliedRel, expectancy) ->
                    assertThat(expectancy.intValue()).isEqualTo(2));
            return result;
        }

        void assertAllRelationshipsProcessed(Rel[] rels) {
            assertThat(appliedRelationshipsAsRels())
                    .isEqualTo(Arrays.stream(rels).sorted().toList());
        }
    }

    private static class CapturingApplier implements RelationshipDataApplier {
        private final RelationshipDataApplier delegate;
        private final List<AppliedRel> appliedRelationships = new ArrayList<>();

        CapturingApplier(RelationshipDataApplier delegate) {
            this.delegate = delegate;
        }

        @Override
        public void apply(BatchCollector.RelationshipBatch batch) throws Exception {
            delegate.apply(new CapturingRelationshipBatch(batch, appliedRelationships));
        }

        @Override
        public LongIterator identifyRelationships(
                long startId, int type, long endId, List<StorageProperty> identifyingProperties) {
            return delegate.identifyRelationships(startId, type, endId, identifyingProperties);
        }

        @Override
        public void applyBatch(RelationshipIterator relationships, NodeApplyLocking nodeLocking) throws IOException {
            delegate.applyBatch(new CapturingRelationshipIterator(relationships, appliedRelationships), nodeLocking);
        }

        @Override
        public void flush(boolean forcedAndBlocking) throws IOException {
            delegate.flush(forcedAndBlocking);
        }

        @Override
        public void clear() {
            delegate.clear();
        }

        @Override
        public void setEncodedProperties(EncodedProperties encodedProperties) {
            delegate.setEncodedProperties(encodedProperties);
        }

        @Override
        public void setProperty(StorageProperty property) {
            delegate.setProperty(property);
        }

        @Override
        public EncodedProperties encodeProperties(long startNodeId, long relationshipId) throws IOException {
            return delegate.encodeProperties(startNodeId, relationshipId);
        }

        @Override
        public void close() throws IOException {
            delegate.close();
        }
    }

    private static class CapturingRelationshipBatch implements BatchCollector.RelationshipBatch {
        private final BatchCollector.RelationshipBatch delegate;
        private final List<AppliedRel> appliedRelationships;

        public CapturingRelationshipBatch(
                BatchCollector.RelationshipBatch delegate, List<AppliedRel> appliedRelationships) {
            this.delegate = delegate;
            this.appliedRelationships = appliedRelationships;
        }

        @Override
        public boolean nextNode() {
            return delegate.nextNode();
        }

        @Override
        public RelationshipIterator relationships() {
            return new CapturingRelationshipIterator(delegate.relationships(), appliedRelationships);
        }
    }

    private static class CapturingRelationshipIterator implements RelationshipIterator {
        private final RelationshipIterator delegate;
        private final List<AppliedRel> appliedRelationships;

        CapturingRelationshipIterator(RelationshipIterator delegate, List<AppliedRel> appliedRelationships) {
            this.delegate = delegate;
            this.appliedRelationships = appliedRelationships;
        }

        @Override
        public boolean next() throws IOException {
            if (delegate.next()) {
                appliedRelationships.add(new AppliedRel(
                        delegate.nodeId(),
                        delegate.otherNodeId(),
                        delegate.type(),
                        delegate.outgoing(),
                        delegate.relationshipId(),
                        delegate.properties()));
                return true;
            }
            return false;
        }

        @Override
        public long relationshipId() {
            return delegate.relationshipId();
        }

        @Override
        public long nodeId() {
            return delegate.nodeId();
        }

        @Override
        public long otherNodeId() {
            return delegate.otherNodeId();
        }

        @Override
        public int type() {
            return delegate.type();
        }

        @Override
        public boolean outgoing() {
            return delegate.outgoing();
        }

        @Override
        public byte[] properties() {
            return delegate.properties();
        }

        @Override
        public boolean propertiesOffloaded() {
            return delegate.propertiesOffloaded();
        }

        @Override
        public ApplicationMode mode() {
            return delegate.mode();
        }
    }

    private static Stream<Arguments> registerRelationshipParameters() {
        List<Arguments> permutations = new ArrayList<>();
        for (var startNodeIsLower : new boolean[] {true, false}) {
            for (int numRanges = 1; numRanges <= 2; numRanges++) {
                long startNode = startNodeIsLower ? 2L : 7L;
                long endNode = startNodeIsLower ? 7L : 2L;
                permutations.add(Arguments.of(NodeIdRange.fromNumRangesUnchecked(10, numRanges), startNode, endNode));
            }
        }
        return permutations.stream();
    }

    private static void assertLocalRelationshipId(long relationshipId, long nodeId, int localId) {
        assertThat(RelationshipId.isMapped(relationshipId)).isFalse();
        var decoded = RelationshipId.LocalScheme.decode(relationshipId);
        assertThat(decoded.localId(relationshipId)).isEqualTo(localId);
        assertThat(decoded.nodeId(relationshipId)).isEqualTo(nodeId);
    }

    private static long registerRelationship(
            Sorter sorter,
            long sourceNodeId,
            long targetNodeId,
            int type,
            Function<CursorContext, Long> mappedRelationshipIdAllocator,
            NodeIdRange.Range nodeIdRange,
            RelationshipsToImportLater.Writer relationshipToImportLaterWriter)
            throws IOException {
        long relationshipId = sorter.allocateRelationshipId(
                NULL_CONTEXT, mappedRelationshipIdAllocator, NULL, sourceNodeId, targetNodeId, type, nodeIdRange);
        sorter.registerRelationship(
                ApplicationMode.CREATE,
                relationshipId,
                sourceNodeId,
                targetNodeId,
                type,
                NO_PROPERTIES,
                new TestApplier(),
                NONE,
                ALLOW,
                nodeIdRange,
                relationshipToImportLaterWriter);
        return relationshipId;
    }

    private static PropertiesEncoder properties(byte[] encodedProperties) {
        return new PropertiesEncoder() {
            @Override
            public void clear() {}

            @Override
            public void setEncodedProperties(EncodedProperties encodedProperties) {}

            @Override
            public void setProperty(StorageProperty property) {}

            @Override
            public EncodedProperties encodeProperties(long startNodeId, long relationshipId) {
                return new PropertiesEncoder.EncodedProperties(BlockByteBuffer.wrap(encodedProperties), false);
            }
        };
    }

    private void withSorter(
            ThrowingBiConsumer<Sorter, NodeIdRange.Range, IOException> test,
            NodeIdRange.Range range,
            NodeIdRange nodeIdRange)
            throws IOException {
        var cursorContext = CursorContext.NULL_CONTEXT;
        var log = NullLogService.getInstance().getUserLog(this.getClass());
        ImmutableSet<OpenOption> temporaryFileMapOptions =
                BatchCollector.temporaryFileMapOptions(Stores.openOptions(Config.defaults(), pageCache));
        try (var nodeRangeData = new NodeRangeData(OFF_HEAP, nodeIdRange);
                var nodeRelationshipData = new NodeRelationshipData(
                        pageCache,
                        temp,
                        PAGE_SIZE,
                        NodeRelationshipData.longArraySupplier(OFF_HEAP, nodeIdRange, EmptyMemoryTracker.INSTANCE),
                        true);
                var sorterWork = new BatchCollector.SorterWork(
                        fs,
                        pageCache,
                        temp,
                        nodeRelationshipData,
                        new PessimisticNodeApplyLocking(1_000),
                        nodeRangeData,
                        temporaryFileMapOptions,
                        cursorContext)) {
            var sorter = new BatchCollector.Sorter(
                    new ImportError(log), MAX_COUNTER_VALUE, pageCache.pagePayloadSize(temporaryFileMapOptions));
            nodeRangeData.setRange(range);
            nodeRelationshipData.cacheRange(range);
            sorter.bind(sorterWork, cursorContext, new Sorter.Applier() {
                @Override
                public void applyBatch(RelationshipIterator relationships, NodeApplyLocking nodeLocking) {}

                @Override
                public void flush(boolean forcedAndBlocking) {}

                @Override
                public void close() {}
            });
            try {
                test.accept(sorter, range);
            } finally {
                sorter.unbind();
            }
        }
    }

    record Rel(long start, long end, int type) implements Comparable<Rel> {
        @Override
        public int compareTo(Rel other) {
            var res = Long.compare(start, other.start);
            if (res != 0) {
                return res;
            }
            res = Long.compare(end, other.end);
            if (res != 0) {
                return res;
            }
            return Integer.compare(type, other.type);
        }
    }

    private static class PessimisticNodeApplyLocking implements NodeApplyLocking {
        private final NodeLocks nodeLocks;

        PessimisticNodeApplyLocking(long highNodeId) {
            this.nodeLocks = new NodeLocks(highNodeId);
        }

        @Override
        public void lockNode(long nodeId) {
            nodeLocks.lock(nodeId);
        }

        @Override
        public void unlockNode(long nodeId) {
            nodeLocks.unlock(nodeId);
        }

        @Override
        public LockChecker checker(long nodeId) {
            return new DenseAwareLockChecker(nodeLocks, nodeId, alwaysFalse());
        }

        @Override
        public void updateDenseTypeInformation(long nodeId, RelationshipTypeBloomFilter relationshipTypeBloomFilter) {
            throw new UnsupportedOperationException();
        }
    }

    private record AppliedRel(
            long nodeId, long otherNodeId, int type, boolean outgoing, long relationshipId, byte[] properties) {
        AppliedRel asOutgoing() {
            return outgoing ? this : new AppliedRel(otherNodeId, nodeId, type, true, relationshipId, properties);
        }

        boolean isLoop() {
            return nodeId == otherNodeId;
        }

        @Override
        public String toString() {
            return "AppliedRel{" + "nodeId="
                    + nodeId + ", otherNodeId="
                    + otherNodeId + ", type="
                    + type + ", outgoing="
                    + outgoing + ", relationshipId="
                    + relationshipId + ", properties="
                    + Arrays.toString(properties) + '}';
        }

        @Override
        public boolean equals(Object o) {
            if (!(o instanceof AppliedRel that)) return false;
            return type == that.type
                    && nodeId == that.nodeId
                    && otherNodeId == that.otherNodeId
                    && outgoing == that.outgoing
                    && relationshipId == that.relationshipId
                    && Objects.deepEquals(properties, that.properties);
        }

        @Override
        public int hashCode() {
            return Objects.hash(nodeId, otherNodeId, type, outgoing, relationshipId, Arrays.hashCode(properties));
        }
    }

    private static GeneratingInputIterator<Long> input(int batchSize, Rel[] rels) {
        return new GeneratingInputIterator<>(
                rels.length,
                batchSize,
                batch -> batch,
                (batch, visitor, index) -> {
                    var rel = rels[(int) index];
                    visitor.startId(rel.start());
                    visitor.endId(rel.end());
                    visitor.type(rel.type());
                    visitor.applicationMode(ApplicationMode.CREATE);
                    visitor.property(0, Values.longValue(index), false);
                },
                0);
    }
}
