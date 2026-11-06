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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatNoException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.neo4j.common.Subject.AUTH_DISABLED;
import static org.neo4j.internal.blockformat.BlockStoreIdType.X1;
import static org.neo4j.internal.blockformat.BlockStoreIdType.XD_NODE;
import static org.neo4j.internal.blockformat.StoreTestUtilities.blockStoresForLatestKernelVersion;
import static org.neo4j.io.pagecache.context.CursorContext.NULL_CONTEXT;
import static org.neo4j.io.pagecache.context.FixedVersionContextSupplier.EMPTY_CONTEXT_SUPPLIER;
import static org.neo4j.memory.EmptyMemoryTracker.INSTANCE;
import static org.neo4j.storageengine.AppendIndexProvider.UNKNOWN_APPEND_INDEX;
import static org.neo4j.storageengine.api.TransactionApplicationMode.EXTERNAL;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.commons.lang3.tuple.Triple;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.neo4j.configuration.Config;
import org.neo4j.configuration.GraphDatabaseInternalSettings;
import org.neo4j.function.ThrowingConsumer;
import org.neo4j.graphdb.Vector;
import org.neo4j.internal.id.IdGenerator;
import org.neo4j.internal.id.IdType;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.io.pagecache.context.CursorContextFactory;
import org.neo4j.io.pagecache.tracing.DefaultPageCacheTracer;
import org.neo4j.kernel.KernelVersion;
import org.neo4j.kernel.lifecycle.LifeSupport;
import org.neo4j.storageengine.api.LogMetadataProvider;
import org.neo4j.storageengine.api.LogMetadataProviderImpl;
import org.neo4j.storageengine.api.TransactionApplicationMode;
import org.neo4j.storageengine.api.TransactionIdStore;
import org.neo4j.storageengine.util.IdGeneratorUpdatesWorkSync;
import org.neo4j.test.LatestVersions;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.pagecache.EphemeralPageCacheExtension;
import org.neo4j.test.utils.TestDirectory;
import org.neo4j.util.concurrent.AsyncApply;
import org.neo4j.wal.EmptyLogTailMetadata;
import org.neo4j.wal.entry.LogFormat;

@EphemeralPageCacheExtension
class BlockTransactionApplierTest {
    @Inject
    private FileSystemAbstraction fs;

    @Inject
    private TestDirectory directory;

    @Inject
    private PageCache pageCache;

    private final LifeSupport life = new LifeSupport();
    private LogMetadataProvider metadataCache;
    private Stores stores;
    private RecordingIdGeneratorWorkSync idUpdates;
    private final AtomicLong nextTxId = new AtomicLong(TransactionIdStore.BASE_TX_ID);
    private BlockCachedStoreCursors storeCursors;
    private ZeroRelationshipDegreesLatches zeroRelationshipDegreesLatches;

    @BeforeEach
    void setUp() throws IOException {
        final var logtailMetadata = new EmptyLogTailMetadata(Config.defaults());
        metadataCache = spy(new LogMetadataProviderImpl(logtailMetadata));
        var idGeneratorFactory = BlockStorageEngineForTest.makeDefaultIdFactory(fs);
        stores = life.add(blockStoresForLatestKernelVersion(
                        fs, BlockDatabaseLayout.ofFlat(directory.directory("store")), pageCache, metadataCache)
                .with(idGeneratorFactory)
                .build());
        storeCursors = new BlockCachedStoreCursors(stores, NULL_CONTEXT);
        life.start();
        idUpdates = new RecordingIdGeneratorWorkSync();

        idGeneratorFactory.visit(idUpdates::add);
        zeroRelationshipDegreesLatches = new ZeroRelationshipDegreesLatches();
    }

    @AfterEach
    void tearDown() {
        life.shutdown();
        storeCursors.close();
    }

    @Test
    void shouldUpdateIdGeneratorOnCreatedX1Record() throws Exception {
        // given
        long nodeId = 0;

        // when
        try (BlockTransactionApplier applier = applier()) {
            applier.handle(commandForCreate(nodeId));
        }

        // then
        assertThat(idUpdates.hasEvent(X1, nodeId, true)).isTrue();
    }

    @Test
    void shouldUpdateIdGeneratorOnCreatedDynamicNodeRecord() throws Exception {
        // given
        long id = 0;

        // when
        try (BlockTransactionApplier applier = applier()) {
            var command = commandForCreate(999);
            command.setXD(null, usedDynamicRecord(stores.dynamicNodeStore, id));
            applier.handle(command);
        }

        // then
        assertThat(idUpdates.hasEvent(XD_NODE, id, true)).isTrue();
    }

    @Test
    void shouldUpdateIdGeneratorOnDeletedX1Record() throws Exception {
        // given
        long nodeId = 0;
        preState(applier -> applier.handle(commandForCreate(nodeId)));

        // when
        try (BlockTransactionApplier applier = applier()) {
            applier.handle(commandForDelete(nodeId));
        }

        // then
        assertThat(idUpdates.hasEvent(X1, nodeId, false)).isTrue();
    }

    @Test
    void shouldUpdateIdGeneratorOnDeletedDynamicRecord() throws Exception {
        // given
        long nodeId = 0;
        long id = 99;
        preState(applier -> {
            var command = commandForCreate(nodeId);
            command.setXD(null, usedDynamicRecord(stores.dynamicNodeStore, id));
            applier.handle(command);
        });

        // when
        try (BlockTransactionApplier applier = applier()) {
            var command = commandForDelete(nodeId);
            command.setXD(usedDynamicRecord(stores.dynamicNodeStore, id), null);
            applier.handle(command);
        }

        // then
        assertThat(idUpdates.hasEvent(XD_NODE, id, false)).isTrue();
    }

    @Test
    void shouldNotUpdateIdGeneratorOnUpdatedX1Record() throws Exception {
        // given
        long nodeId = 0;
        preState(applier -> applier.handle(commandForCreate(nodeId)));

        // when
        try (BlockTransactionApplier applier = applier()) {
            var command = commandForUpdate(nodeId);
            command.setX1(null, new byte[5]);
            applier.handle(command);
        }

        // then
        assertThat(idUpdates.hasEvent(X1, nodeId)).isFalse();
    }

    @Test
    void shouldNotUpdateIdGeneratorOnUpdatedXDRecord() throws Exception {
        // given
        long nodeId = 0;
        long xdId = 100;
        var xdRecord = usedDynamicRecord(stores.dynamicNodeStore, xdId);
        preState(applier -> {
            var command = commandForCreate(nodeId);
            command.setXD(null, xdRecord);
            applier.handle(command);
        });

        // when
        try (BlockTransactionApplier applier = applier()) {
            var command = commandForUpdate(nodeId);
            command.setXD(xdRecord, xdRecord);
            applier.handle(command);
        }

        // then
        assertThat(idUpdates.hasEvent(XD_NODE, xdRecord.id)).isFalse();
    }

    @Test
    void shouldUnpinX1AfterGhostWrite() throws Exception {
        long nodeId = 0;
        preState(applier -> applier.handle(commandForCreate(nodeId)));
        var serialization = BlockCommandReaderFactory.INSTANCE.get(metadataCache.kernelVersion());
        var ghostWrite = new BlockCommand.GhostWrite(serialization, stores.x1Store.idPage(nodeId));
        var cursorContext =
                new CursorContextFactory(new DefaultPageCacheTracer(), EMPTY_CONTEXT_SUPPLIER).create("ghost");
        var cursorTracer = cursorContext.getCursorTracer();

        try (var applier = applier(EXTERNAL, cursorContext)) {
            long pinsBefore = cursorTracer.pins();
            long heldBefore = pinsBefore - cursorTracer.unpins();
            applier.handle(ghostWrite);
            assertThat(cursorTracer.pins()).isGreaterThan(pinsBefore);
            assertThat(cursorTracer.pins() - cursorTracer.unpins()).isEqualTo(heldBefore);
        }
    }

    @Test
    void shouldUpdateKernelVersion() throws Exception {
        // given  kernel version has not been explicitly set since creation
        verify(metadataCache, never()).setKernelVersion(any());

        // given  an upgrade command
        final var from = metadataCache.kernelVersion();
        final var to = LatestVersions.LATEST_KERNEL_VERSION;
        var serialization = BlockCommandReaderFactory.INSTANCE.get(from);
        final var upgrade = new BlockCommand.UpgradeCommand(serialization, from, to, LatestVersions.LATEST_LOG_FORMAT);

        try (final var applier = applier()) {
            // when   processed
            applier.handle(upgrade);
        }

        // then   kernel version set, and only the once
        verify(metadataCache, times(1)).setKernelVersion(to);
    }

    @Test
    void updatingKernelVersionShouldAllowCreatingVectors() throws Exception {
        final var previousKernelVersion = KernelVersion.precedingVersion(KernelVersion.VERSION_VECTOR_TYPE_INTRODUCED);
        final var config = Config.newBuilder()
                // Pre vector-support
                .set(GraphDatabaseInternalSettings.latest_kernel_version, previousKernelVersion.version())
                .build();
        final var logTailMetadata = new EmptyLogTailMetadata(config);
        metadataCache = spy(new LogMetadataProviderImpl(logTailMetadata));
        final var idGeneratorFactory = BlockStorageEngineForTest.makeDefaultIdFactory(fs);
        stores = Stores.blockStores(
                        fs,
                        BlockDatabaseLayout.ofFlat(directory.directory("store")),
                        pageCache,
                        BlockStoreVersions.INSTANCE,
                        metadataCache)
                .with(VectorStoreHolderFactory.defaultWith(DirectVectorStoreCreator.of(() -> stores.vectorStores)))
                .with(idGeneratorFactory)
                .build();
        life.add(stores);

        // given kernel version has not been explicitly set since creation
        verify(metadataCache, never()).setKernelVersion(any());

        // then cannot create vector store pre-upgrade
        assertThatThrownBy(() -> stores.vectorStores.getOrCreateNew(Vector.CoordinateType.INTEGER8, 222))
                .isInstanceOf(UnsupportedOperationException.class);

        // given an upgrade command
        final var from = metadataCache.kernelVersion();
        final var to = KernelVersion.VERSION_VECTOR_TYPE_INTRODUCED;
        final var serialization = BlockCommandReaderFactory.INSTANCE.get(from);
        final var upgrade = new BlockCommand.UpgradeCommand(serialization, from, to, LogFormat.fromKernelVersion(to));

        try (final var applier = applier()) {
            // when   processed
            applier.handle(upgrade);
        }

        // Upgrade enables the creation of vector stores
        // then can create vector store post-upgrade
        assertThatNoException()
                .isThrownBy(() -> stores.vectorStores.getOrCreateNew(Vector.CoordinateType.INTEGER8, 222));
    }

    NodeCommand commandForCreate(long nodeId) {
        var command = new NodeCommand(
                BlockCommandReaderFactory.INSTANCE.get(metadataCache.kernelVersion()),
                nodeId,
                BlockCommand.Mode.CREATE,
                INSTANCE);
        // X1 is required when creating node
        command.setX1(null, new byte[10]);
        return command;
    }

    NodeCommand commandForUpdate(long nodeId) {
        return new NodeCommand(
                BlockCommandReaderFactory.INSTANCE.get(metadataCache.kernelVersion()),
                nodeId,
                BlockCommand.Mode.UPDATE,
                INSTANCE);
    }

    NodeCommand commandForDelete(long nodeId) {
        return new NodeCommand(
                BlockCommandReaderFactory.INSTANCE.get(metadataCache.kernelVersion()),
                nodeId,
                BlockCommand.Mode.DELETE,
                INSTANCE);
    }

    private void preState(ThrowingConsumer<BlockTransactionApplier, IOException> state) throws Exception {
        try (BlockTransactionApplier applier = applier()) {
            state.accept(applier);
        }
        idUpdates.clearEvents();
    }

    private DynamicRecord usedDynamicRecord(DynamicStore store, long id) {
        DynamicRecord record = store.newRecord();
        record.inUse = true;
        record.id = id;
        record.idSize = 1;
        record.data.position(123).flip();
        return record;
    }

    @Test
    void shouldWriteAfterValueOfOntologyCommand() throws Exception {
        var serialization = BlockCommandReaderFactory.INSTANCE.get(KernelVersion.GLORIOUS_FUTURE);
        try (BlockTransactionApplier applier = applier()) {
            applier.handle(new BlockCommand.OntologyCommand(serialization, null, "after"));
        }
        assertThat(stores.ontology.get()).isEqualTo("after");

        try (BlockTransactionApplier applier = applier()) {
            applier.handle(new BlockCommand.OntologyCommand(serialization, "after", null));
        }
        assertThat(stores.ontology.get()).isNull();
        assertThat(fs.getFileSize(stores.databaseLayout.ontologyStore().baseSegment()))
                .isZero();
    }

    @Test
    void shouldWriteBeforeValueOfOntologyCommandOnReverseStep() throws Exception {
        var serialization = BlockCommandReaderFactory.INSTANCE.get(KernelVersion.GLORIOUS_FUTURE);
        stores.ontology.write("after");

        try (BlockTransactionApplier applier = applier(TransactionApplicationMode.REVERSE_RECOVERY)) {
            applier.handle(new BlockCommand.OntologyCommand(serialization, "before", "after"));
        }

        assertThat(stores.ontology.get()).isEqualTo("before");
    }

    private BlockTransactionApplier applier() {
        return applier(EXTERNAL);
    }

    private BlockTransactionApplier applier(TransactionApplicationMode mode) {
        return applier(mode, NULL_CONTEXT);
    }

    private BlockTransactionApplier applier(TransactionApplicationMode mode, CursorContext cursorContext) {
        BlockTransactionApplier applier = new BlockTransactionApplier(
                stores,
                metadataCache.kernelVersion(),
                null,
                null,
                null,
                mode,
                context -> idUpdates.newBatch(context, false),
                null,
                cursorContext,
                storeCursors,
                INSTANCE,
                zeroRelationshipDegreesLatches,
                metadataCache,
                AUTH_DISABLED,
                false);
        applier.beginTx(nextTxId.incrementAndGet(), UNKNOWN_APPEND_INDEX, true);
        return applier;
    }

    private static class RecordingIdGeneratorWorkSync extends IdGeneratorUpdatesWorkSync {
        private final List<Triple<IdType, Long, Boolean>> events = new ArrayList<>();

        @Override
        public Batch newBatch(CursorContext contextFactory, boolean bridgeOnDelete) {
            Batch actual = super.newBatch(contextFactory, bridgeOnDelete);
            return new Batch(contextFactory, bridgeOnDelete) {
                @Override
                public void markIdAsUsed(IdGenerator idGenerator, long id, int size, CursorContext cursorContext) {
                    actual.markIdAsUsed(idGenerator, id, size, cursorContext);
                    events.add(Triple.of(idGenerator.idType(), id, true));
                }

                @Override
                public void markIdAsUnused(IdGenerator idGenerator, long id, int size, CursorContext cursorContext) {
                    actual.markIdAsUnused(idGenerator, id, size, cursorContext);
                    events.add(Triple.of(idGenerator.idType(), id, false));
                }

                @Override
                public AsyncApply applyAsync() {
                    return actual.applyAsync();
                }

                @Override
                public void apply() throws ExecutionException {
                    actual.apply();
                }

                @Override
                public void close() throws Exception {
                    actual.close();
                }
            };
        }

        void clearEvents() {
            events.clear();
        }

        boolean hasEvent(IdType idType, long id) {
            return hasEvent(idType, id, true) || hasEvent(idType, id, false);
        }

        boolean hasEvent(IdType idType, long id, boolean used) {
            return events.stream().anyMatch(e -> e.getLeft() == idType && e.getMiddle() == id && e.getRight() == used);
        }
    }
}
