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

import static java.lang.Math.toIntExact;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.neo4j.index.internal.gbptree.RecoveryCleanupWorkCollector.immediate;
import static org.neo4j.internal.blockformat.RebuildMonitor.bitsInCommon;
import static org.neo4j.internal.blockformat.StoreTestUtilities.DEFAULT_INTERNAL_RECORD_SIZES;
import static org.neo4j.io.async.AsyncBlockAccessor.EMPTY_ASYNC_BLOCK_ACCESSOR;
import static org.neo4j.io.layout.DatabaseFile.ID_FILE_SUFFIX;
import static org.neo4j.io.pagecache.context.CursorContext.NULL_CONTEXT;
import static org.neo4j.io.pagecache.context.CursorContextFactory.NULL_CONTEXT_FACTORY;
import static org.neo4j.kernel.lifecycle.LifecycleAdapter.onShutdown;
import static org.neo4j.storageengine.util.IdUpdateListener.DIRECT;
import static org.neo4j.test.Race.throwing;

import java.io.IOException;
import java.nio.file.OpenOption;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.Comparator;
import java.util.List;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.eclipse.collections.api.map.primitive.MutableLongObjectMap;
import org.eclipse.collections.impl.factory.primitive.LongObjectMaps;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.neo4j.configuration.Config;
import org.neo4j.internal.id.BufferingIdGeneratorFactory;
import org.neo4j.internal.id.DefaultIdGeneratorFactory;
import org.neo4j.internal.id.IdController;
import org.neo4j.io.pagecache.PageCacheOpenOptions;
import org.neo4j.io.pagecache.PageCursor;
import org.neo4j.io.pagecache.impl.muninn.StoreFile;
import org.neo4j.io.pagecache.tracing.DatabaseFlushEvent;
import org.neo4j.io.pagecache.tracing.PageCacheTracer;
import org.neo4j.memory.EmptyMemoryTracker;
import org.neo4j.storageengine.util.IdGeneratorUpdatesWorkSync;
import org.neo4j.storageengine.util.IdUpdateListener;
import org.neo4j.test.Race;

class DynamicStoreTest {
    abstract static class DynamicStoreTestBase extends BareBoneSingleFileStoreTestBase {
        DynamicStoreTestBase(OpenOption... openOptions) {
            super(openOptions);
        }

        private DynamicStore store;
        private BufferingIdGeneratorFactory idGeneratorFactory;
        private BlockCachedStoreCursors storeCursors;
        private RebuildMonitor rebuildMonitor;

        @BeforeEach
        void openStore() throws IOException {
            // Use the buffering id generator factory with "always true" snapshot condition to be able to free the
            // deleted IDs asap
            idGeneratorFactory = new BufferingIdGeneratorFactory(new DefaultIdGeneratorFactory(
                    directory.getFileSystem(), immediate(), PageCacheTracer.NULL, "my db"));
            idGeneratorFactory.initialize(
                    directory.getFileSystem(),
                    new StoreFile(directory.file("buffer")),
                    Config.defaults(),
                    () -> new IdController.TransactionSnapshot(10, 0, 0),
                    new IdController.VisibilityHorizonVisibilityBoundary() {
                        @Override
                        public long oldestCleanupHorizon() {
                            return 9;
                        }

                        @Override
                        public long oldestVisibilityHorizon() {
                            return 9;
                        }
                    },
                    snapshot -> true,
                    EmptyMemoryTracker.INSTANCE);
            rebuildMonitor = new RebuildMonitor();
            store = life.add(DynamicStore.create(
                    "my db",
                    new StoreFile(directory.file(STORE_FILE_NAME)),
                    pageCache,
                    idGeneratorFactory,
                    BlockStoreIdType.XD_NODE,
                    false,
                    DEFAULT_INTERNAL_RECORD_SIZES.xdNodeRecordUnitSize,
                    Integer.MAX_VALUE,
                    NULL_CONTEXT_FACTORY,
                    config,
                    rebuildMonitor,
                    BlockCursorTypes.XD_NODE_CURSOR,
                    Stores.openOptions(config, pageCache)));
            // reserved bytes when it's fixed
            storeCursors = new BlockCachedStoreCursors(t -> store, NULL_CONTEXT);
            life.add(idGeneratorFactory);
            life.add(onShutdown(storeCursors::close));
        }

        @AfterEach
        void closeStore() {
            life.remove(idGeneratorFactory);
            life.remove(store);
        }

        @Test
        void shouldWriteAndReadRecordWithOneUnit() throws IOException {
            // given
            DynamicRecord record = allocateRecordWithRandomData(1, 1, random.random());

            // when
            write(record, IdUpdateListener.IGNORE);

            // then
            assertThat(read(storeCursors, record.id)).isEqualTo(record);
        }

        @Test
        void shouldWriteAndReadRecordWithMultipleUnits() throws IOException {
            // given
            DynamicRecord record = allocateRecordWithRandomData(2, store.maxIdSize(), random.random());

            // when
            write(record, IdUpdateListener.IGNORE);

            // then
            assertThat(read(storeCursors, record.id)).isEqualTo(record);
        }

        @Test
        void shouldWriteAndReadRecordsConcurrently() throws Throwable {
            // given
            Race race = new Race().withEndCondition(() -> false);
            int threads = 4;
            List<MutableLongObjectMap<DynamicRecord>> usedRecords = new ArrayList<>();
            for (int i = 0; i < threads; i++) {
                usedRecords.add(LongObjectMaps.mutable.empty());
            }

            // when
            IdGeneratorUpdatesWorkSync idUpdates = new IdGeneratorUpdatesWorkSync();
            idUpdates.add(store.idGenerator());
            race.addContestants(
                    threads,
                    t -> throwing(new Race.ThrowingRunnable() {
                        private final Random rng = new Random(random.seed() + t);

                        @Override
                        public void run() throws Throwable {
                            try (BlockCachedStoreCursors storeCursors =
                                            new BlockCachedStoreCursors(t -> store, NULL_CONTEXT);
                                    IdGeneratorUpdatesWorkSync.Batch idUpdatesBatch =
                                            idUpdates.newBatch(NULL_CONTEXT, false)) {
                                if (rng.nextInt(4) == 0) {
                                    // delete
                                    long[] keys = usedRecords.get(t).keySet().toArray();
                                    if (keys.length > 0) {
                                        long id = keys[rng.nextInt(keys.length)];
                                        DynamicRecord record =
                                                usedRecords.get(t).remove(id);
                                        record.inUse = false;
                                        write(record, idUpdatesBatch);
                                    }
                                } else {
                                    // write
                                    DynamicRecord record = allocateRecordWithRandomData(1, store.maxIdSize(), rng);
                                    write(record, idUpdatesBatch);
                                    assertThat(read(storeCursors, record.id)).isEqualTo(record);
                                    usedRecords.get(t).put(record.id, record);
                                }
                            }
                        }
                    }),
                    10_000);
            Race.Async completion = race.goAsync();
            // Do ID generator maintenance while waiting so that IDs gets freed continuously
            boolean completed = false;
            do {
                try {
                    completion.await(10, TimeUnit.MILLISECONDS);
                    completed = true;
                } catch (TimeoutException e) {
                    // still running
                }
            } while (!completed);

            // then
            BitSet idUnitsInUse = new BitSet();
            for (MutableLongObjectMap<DynamicRecord> usedRecordsForThread : usedRecords) {
                usedRecordsForThread.forEachValue(record -> {
                    // Check IDs
                    for (int i = 0; i < record.idSize; i++) {
                        int id = toIntExact(record.id + i);
                        assertThat(idUnitsInUse.get(id)).isFalse();
                        idUnitsInUse.set(id);
                    }

                    // Check content
                    assertThat(read(storeCursors, record.id)).isEqualTo(record);
                });
            }
        }

        @Test
        void shouldRebuildIdGenerator() throws IOException {
            // given
            BitSet expectedUsed = new BitSet();
            BitSet expectedUnused = new BitSet();
            try (PageCursor cursor = store.openWriteCursor(NULL_CONTEXT)) {
                int rounds = 10;
                for (int i = 0; i < rounds; i++) {
                    DynamicRecord record = allocateRecordWithRandomData(1, store.maxIdSize(), random.random());
                    store.write(cursor, record, DIRECT, NULL_CONTEXT);
                    if (random.nextInt(5) == 0) {
                        record.inUse = false;
                        store.write(cursor, record, DIRECT, NULL_CONTEXT);
                    }
                    BitSet bitSet = record.inUse ? expectedUsed : expectedUnused;
                    for (int s = 0; s < record.idSize; s++) {
                        bitSet.set((int) (record.id + s));
                    }
                }
            }
            store.checkpoint(DatabaseFlushEvent.NULL, EMPTY_ASYNC_BLOCK_ACCESSOR, NULL_CONTEXT);

            // Clear trailing unused from expected
            int id = Math.max(expectedUnused.size(), expectedUsed.size());
            while (!expectedUsed.get(id)) {
                expectedUnused.clear(id);
                id--;
            }

            // when
            closeStore();
            directory.getFileSystem().deleteFile(directory.file(STORE_FILE_NAME + ID_FILE_SUFFIX));
            openStore();

            // then
            // at least the skipped ones should be on the freelist
            assertThat(bitsInCommon(rebuildMonitor.foundFreeIds, expectedUnused))
                    .isGreaterThanOrEqualTo(expectedUnused.cardinality());
            // none of the used should be on the freelist
            assertThat(bitsInCommon(rebuildMonitor.foundFreeIds, expectedUsed)).isEqualTo(0);
        }

        @Test
        void recordsWrittenStraightToTheFileReadBackThroughThePageCache() throws IOException {
            assertThat(store.canWriteDirectly(fileSystem)).isTrue();
            List<DynamicRecord> records = recordsSpanningMorePagesThanOneBatch();
            try (PageCursor cursor = store.openDirectWriteCursor(fileSystem)) {
                for (DynamicRecord record : records) {
                    store.write(cursor, record, IdUpdateListener.IGNORE, NULL_CONTEXT);
                }
            }
            for (DynamicRecord record : records) {
                assertThat(read(storeCursors, record.id)).isEqualTo(record);
            }
        }

        @Test
        void aWriterOfALowerRangeFinishingLastReadsBackThroughThePageCache() throws IOException {
            List<DynamicRecord> records = recordsSpanningMorePagesThanOneBatch();
            long splitPage = records.get(records.size() / 2).id / store.recordUnitsPerPage();
            try (PageCursor lower = store.openDirectWriteCursor(fileSystem)) {
                try (PageCursor upper = store.openDirectWriteCursor(fileSystem)) {
                    for (DynamicRecord record : records) {
                        if (record.id / store.recordUnitsPerPage() > splitPage) {
                            store.write(upper, record, IdUpdateListener.IGNORE, NULL_CONTEXT);
                        }
                    }
                }
                for (DynamicRecord record : records) {
                    if (record.id / store.recordUnitsPerPage() <= splitPage) {
                        store.write(lower, record, IdUpdateListener.IGNORE, NULL_CONTEXT);
                    }
                }
            }
            for (DynamicRecord record : records) {
                assertThat(read(storeCursors, record.id)).isEqualTo(record);
            }
        }

        @Test
        void aStoreWhosePagesReserveBytesIsNotWrittenDirectly() throws IOException {
            DynamicStore multiVersioned = life.add(DynamicStore.create(
                    "my db",
                    new StoreFile(directory.file("multi-versioned")),
                    pageCache,
                    idGeneratorFactory,
                    BlockStoreIdType.XD_RELATIONSHIP,
                    false,
                    DEFAULT_INTERNAL_RECORD_SIZES.xdRelationshipRecordUnitSize,
                    Integer.MAX_VALUE,
                    NULL_CONTEXT_FACTORY,
                    config,
                    new RebuildMonitor(),
                    BlockCursorTypes.XD_RELATIONSHIPS_CURSOR,
                    Stores.openOptions(config, pageCache).newWith(PageCacheOpenOptions.MULTI_VERSIONED)));
            try {
                assertThat(multiVersioned.canWriteDirectly(fileSystem)).isFalse();
                assertThatThrownBy(() -> multiVersioned.openDirectWriteCursor(fileSystem))
                        .isInstanceOf(IOException.class)
                        .hasMessageContaining("reserves");
            } finally {
                life.remove(multiVersioned);
            }
        }

        @Test
        void aDirectWriteCursorRefusesToGoBackToAPageItHasLeft() throws IOException {
            try (PageCursor cursor = store.openDirectWriteCursor(fileSystem)) {
                assertThat(cursor.next(3)).isTrue();
                assertThat(cursor.next(4)).isTrue();
                assertThatThrownBy(() -> cursor.next(3)).isInstanceOf(IllegalStateException.class);
            }
        }

        @Test
        void aDirectWriteCursorMustBePositionedBeforeMovingToTheNextPage() throws IOException {
            try (PageCursor cursor = store.openDirectWriteCursor(fileSystem)) {
                assertThatThrownBy(cursor::next).isInstanceOf(IllegalStateException.class);
                assertThat(cursor.next(3)).isTrue();
                assertThat(cursor.next()).isTrue();
                assertThat(cursor.getCurrentPageId()).isEqualTo(4);
            }
        }

        @Test
        void rewritesTheOwnerOfARecordInPlace() throws IOException {
            byte[] data = new byte[32];
            random.nextBytes(data);
            BlockByteBuffer buffer = store.allocateMaxWriteBuffer();
            buffer.put(data).flip();
            DynamicRecord record = store.allocate(buffer, null, NULL_CONTEXT);
            write(record, IdUpdateListener.IGNORE);

            long owner = 0x1234_5678_9ABCL;
            try (PageCursor cursor = store.openWriteCursor(NULL_CONTEXT)) {
                store.rewriteOwnerId(cursor, record.id, 2, owner);
            }

            BlockByteBuffer read = read(storeCursors, record.id).data;
            byte[] expected = data.clone();
            for (int i = 0; i < 6; i++) {
                expected[2 + i] = (byte) (owner >>> (8 * i));
            }
            byte[] actual = new byte[data.length];
            read.position(0);
            read.get(actual);
            assertThat(actual).isEqualTo(expected);
        }

        private List<DynamicRecord> recordsSpanningMorePagesThanOneBatch() {
            List<DynamicRecord> records = new ArrayList<>();
            long units = 0;
            while (units < 300L * store.recordUnitsPerPage()) {
                DynamicRecord record = allocateRecordWithRandomData(1, store.maxIdSize(), random.random());
                records.add(record);
                units += record.idSize;
            }
            records.sort(Comparator.comparingLong(DynamicRecord::id));
            return records;
        }

        private DynamicRecord read(BlockCachedStoreCursors storeCursors, long id) {
            // Take the opportunity to read using both read methods
            DynamicRecord record1 = store.newRecord();
            store.read(storeCursors, record1, id);
            DynamicRecord record2 = store.read(storeCursors, id);
            if (record2 == null) {
                assertThat(record1.inUse).isFalse();
            } else {
                assertThat(record1.data).isEqualTo(record2.data);
            }
            return record1;
        }

        private void write(DynamicRecord record, IdUpdateListener idUpdateListener) throws IOException {
            try (PageCursor cursor = store.openWriteCursor(NULL_CONTEXT)) {
                store.write(cursor, record, idUpdateListener, NULL_CONTEXT);
            }
        }

        private DynamicRecord allocateRecordWithRandomData(int minIdSize, int maxIdSize, Random random) {
            BlockByteBuffer buffer = store.allocateMaxWriteBuffer();
            int minDataSize = Math.max(store.dataSize(minIdSize - 1), 1); // at least one byte
            int maxDataSize = store.dataSize(maxIdSize);
            int dataSize = random.nextInt(maxDataSize - minDataSize) + minDataSize;
            byte[] data = new byte[dataSize];
            random.nextBytes(data);
            buffer.put(data).flip();
            DynamicRecord record = store.allocate(buffer, null, NULL_CONTEXT);
            // Since the allocated record may have a slightly different idSize than the buffer, set the limit to the
            // actual idSize to ease comparison
            record.data.limit(store.dataSize(record.idSize));
            return record;
        }
    }

    @Nested
    class Default extends DynamicStoreTestBase {}

    @Nested
    class DefaultMultiVersioned extends DynamicStoreTestBase {
        DefaultMultiVersioned() {
            super(PageCacheOpenOptions.MULTI_VERSIONED);
        }
    }
}
