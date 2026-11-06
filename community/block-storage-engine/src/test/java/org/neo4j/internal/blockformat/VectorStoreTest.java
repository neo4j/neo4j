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
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.neo4j.common.EntityType.ENTITY_TYPES;
import static org.neo4j.index.internal.gbptree.RecoveryCleanupWorkCollector.immediate;
import static org.neo4j.internal.blockformat.RebuildMonitor.bitsInCommon;
import static org.neo4j.io.async.AsyncBlockAccessor.EMPTY_ASYNC_BLOCK_ACCESSOR;
import static org.neo4j.io.layout.DatabaseFile.ID_FILE_SUFFIX;
import static org.neo4j.io.pagecache.context.CursorContext.NULL_CONTEXT;
import static org.neo4j.kernel.lifecycle.LifecycleAdapter.onShutdown;
import static org.neo4j.storageengine.util.IdUpdateListener.DIRECT;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.file.OpenOption;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.LinkedList;
import java.util.List;
import java.util.Set;
import java.util.stream.Stream;
import org.eclipse.collections.api.list.primitive.LongList;
import org.eclipse.collections.api.list.primitive.MutableLongList;
import org.eclipse.collections.impl.list.mutable.primitive.LongArrayList;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.neo4j.common.EntityType;
import org.neo4j.function.ThrowingBiConsumer;
import org.neo4j.graphdb.Vector;
import org.neo4j.internal.blockformat.BigPropertyValueStoreTest.BigPropertyValueStoreTestBase.IdUpdateTracker;
import org.neo4j.internal.helpers.progress.ProgressMonitorFactory;
import org.neo4j.internal.id.DefaultIdGeneratorFactory;
import org.neo4j.internal.id.FreeIds;
import org.neo4j.internal.id.IdGeneratorFactory;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.pagecache.CursorException;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.io.pagecache.PageCacheOpenOptions;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.io.pagecache.context.CursorContextFactory;
import org.neo4j.io.pagecache.impl.muninn.StoreFile;
import org.neo4j.io.pagecache.tracing.DatabaseFlushEvent;
import org.neo4j.io.pagecache.tracing.PageCacheTracer;
import org.neo4j.kernel.lifecycle.LifeSupport;
import org.neo4j.memory.EmptyMemoryTracker;
import org.neo4j.storageengine.util.IdUpdateListener;
import org.neo4j.values.storable.VectorValue;

class VectorStoreTest {
    abstract static class VectorStoreTestBase extends BareBoneSingleFileStoreTestBase {

        private final Vector.CoordinateType coordinateType;
        private final int dimensions;
        private final int expectedRecordUnitSize;
        protected VectorStore store;
        private IdGeneratorFactory idGeneratorFactory;
        private final RebuildMonitor rebuildMonitor;
        private StoreFile storeFile;
        private BlockCachedStoreCursors storeCursors;

        VectorStoreTestBase(
                Vector.CoordinateType coordinateType,
                int dimensions,
                int expectedRecordUnitSize,
                OpenOption... openOptions) {
            super(openOptions);
            this.rebuildMonitor = new RebuildMonitor();
            this.coordinateType = coordinateType;
            this.dimensions = dimensions;
            this.expectedRecordUnitSize = expectedRecordUnitSize;
        }

        @BeforeEach
        void startStore() throws IOException {
            idGeneratorFactory = new DefaultIdGeneratorFactory(
                    fileSystem, immediate(), false, PageCacheTracer.NULL, "my db", true, true, null);
            store = instantiateStore(life, rebuildMonitor);
            storeCursors = storeCursors(life);
        }

        private BlockCachedStoreCursors storeCursors(LifeSupport life) {
            BlockCachedStoreCursors storeCursors = new BlockCachedStoreCursors(t -> store, NULL_CONTEXT);
            life.add(onShutdown(storeCursors::close));
            return storeCursors;
        }

        @Test
        void recordUnitSizeIsCalculatedCorrectly() {
            assertThat(store.recordUnitSize()).isEqualTo(expectedRecordUnitSize);
        }

        @ParameterizedTest
        @ValueSource(longs = {0, 1, 2, 1024, 1365})
        void shouldWriteAndReadSingleRecordData(long id) throws IOException {
            // given
            var idUpdateTracker = new IdUpdateTracker();
            store.idGenerator().setHighId(id);
            long ownerId = random.nextLong(10_000_000);
            EntityType ownerType = random.among(ENTITY_TYPES);
            byte[] data = random.nextBytes(store.recordUnitDataSize());

            // when
            final var toWrite = allocate(ownerId, ownerType, data);
            try (var cursor = store.openWriteCursor(NULL_CONTEXT)) {
                store.write(
                        cursor,
                        toWrite,
                        layoutVersion,
                        version,
                        idUpdateTracker,
                        NULL_CONTEXT,
                        EmptyMemoryTracker.INSTANCE);
            }

            // then
            final var read = store.read(id, ownerId, ownerType, EmptyMemoryTracker.INSTANCE, storeCursors);
            // Compare elements independently, since we don't want to assert that the buffers position is equal
            assertThat(read.id()).isEqualTo(toWrite.id());
            assertThat(read.specificFormatVersion()).isEqualTo(version.versionByte);
            assertThat(read.buffer().array()).isEqualTo(toWrite.buffer().array());

            assertThat(store.inUse(id, storeCursors)).isTrue();
            assertThat(idUpdateTracker.used.contains(id)).isTrue();

            // and then
            final var isValid = store.validate(id, ownerId, ownerType, storeCursors);
            assertThat(isValid).isTrue();
        }

        @ParameterizedTest
        @ValueSource(longs = {0, 1, 2, 1024, 1365})
        void shouldRewriteTheOwnerInPlace(long id) throws IOException {
            store.idGenerator().setHighId(id);
            long ownerId = random.nextLong(10_000_000);
            long newOwnerId = ownerId + 1 + random.nextLong(10_000_000);
            EntityType ownerType = random.among(ENTITY_TYPES);
            byte[] data = random.nextBytes(store.recordUnitDataSize());
            var toWrite = allocate(ownerId, ownerType, data);
            try (var cursor = store.openWriteCursor(NULL_CONTEXT)) {
                store.write(
                        cursor,
                        toWrite,
                        layoutVersion,
                        version,
                        new IdUpdateTracker(),
                        NULL_CONTEXT,
                        EmptyMemoryTracker.INSTANCE);
            }

            try (var cursor = store.openWriteCursor(NULL_CONTEXT)) {
                store.rewriteOwner(cursor, id, newOwnerId);
            }

            assertThat(store.validate(id, newOwnerId, ownerType, storeCursors)).isTrue();
            assertThat(store.validate(id, ownerId, ownerType, storeCursors)).isFalse();
            var read = store.read(id, newOwnerId, ownerType, EmptyMemoryTracker.INSTANCE, storeCursors);
            assertThat(read.buffer().array()).isEqualTo(toWrite.buffer().array());
        }

        @ParameterizedTest
        @ValueSource(longs = {0, 1, 2, 1024, 1365})
        void shouldFailToReadOnOwnerTypeMismatch(long id) throws IOException {
            // given
            var idUpdateTracker = new IdUpdateTracker();
            store.idGenerator().setHighId(id);
            long ownerId = random.nextLong(10_000_000);
            byte[] data = random.nextBytes(store.recordUnitDataSize());

            // when
            final var toWrite = allocate(ownerId, EntityType.NODE, data);
            try (var cursor = store.openWriteCursor(NULL_CONTEXT)) {
                store.write(
                        cursor,
                        toWrite,
                        layoutVersion,
                        version,
                        idUpdateTracker,
                        NULL_CONTEXT,
                        EmptyMemoryTracker.INSTANCE);
            }

            // then
            assertThatThrownBy(() ->
                            store.read(id, ownerId, EntityType.RELATIONSHIP, EmptyMemoryTracker.INSTANCE, storeCursors))
                    .isInstanceOf(CursorException.class)
                    .hasMessageContaining(
                            "%d has a different owner type. Expected: RELATIONSHIP but was: NODE".formatted(id));

            // and then
            final var isValid = store.validate(id, ownerId, EntityType.RELATIONSHIP, storeCursors);
            assertThat(isValid).isFalse();
        }

        @ParameterizedTest
        @ValueSource(longs = {0, 1, 2, 1024, 1365})
        void shouldFailToReadOnOwnerIDMismatch(long id) throws IOException {
            // given
            var idUpdateTracker = new IdUpdateTracker();
            store.idGenerator().setHighId(id);
            EntityType ownerType = random.among(ENTITY_TYPES);
            byte[] data = random.nextBytes(store.recordUnitDataSize());

            // when
            final var toWrite = allocate(44, ownerType, data);
            try (var cursor = store.openWriteCursor(NULL_CONTEXT)) {
                store.write(
                        cursor,
                        toWrite,
                        layoutVersion,
                        version,
                        idUpdateTracker,
                        NULL_CONTEXT,
                        EmptyMemoryTracker.INSTANCE);
            }

            // then
            assertThatThrownBy(() -> store.read(id, 42, ownerType, EmptyMemoryTracker.INSTANCE, storeCursors))
                    .isInstanceOf(CursorException.class)
                    .hasMessageContaining("%d has a different owner ID. Expected: 42 but was: 44".formatted(id));

            // and then
            final var isValid = store.validate(id, 42, ownerType, storeCursors);
            assertThat(isValid).isFalse();
        }

        @ParameterizedTest
        @ValueSource(longs = {0, 1, 2, 1024, 1365})
        void shouldFailToReadInvalidID(long id) throws IOException {
            // given
            EntityType ownerType = random.among(ENTITY_TYPES);

            // then
            var result = store.read(id, 42, ownerType, EmptyMemoryTracker.INSTANCE, storeCursors);
            assertThat(result).isNull();

            // and then
            assertThatThrownBy(() -> store.validate(id, 42, ownerType, storeCursors))
                    .isInstanceOf(IOException.class)
                    .hasMessage("Unable to position the cursor for %d", id);
        }

        @ParameterizedTest
        @ValueSource(longs = {0, 1, 2, 1024, 1365})
        void shouldDeleteValue(long id) throws IOException {
            // given
            var idUpdateTracker = new IdUpdateTracker();
            store.idGenerator().setHighId(id);
            long ownerId = random.nextLong(10_000_000);
            EntityType ownerType = random.among(ENTITY_TYPES);
            byte[] data = random.nextBytes(store.recordUnitDataSize());
            final var toWrite = allocate(ownerId, ownerType, data);

            try (var cursor = store.openWriteCursor(NULL_CONTEXT)) {
                store.write(
                        cursor,
                        toWrite,
                        layoutVersion,
                        version,
                        idUpdateTracker,
                        NULL_CONTEXT,
                        EmptyMemoryTracker.INSTANCE);

                // when
                store.delete(toWrite.id(), idUpdateTracker, CursorContext.NULL_CONTEXT, cursor);
            }

            // then
            // We should still be able to read the value.
            final var read = store.read(id, ownerId, ownerType, EmptyMemoryTracker.INSTANCE, storeCursors);
            // Compare elements independently, since we don't want to assert that the buffers position is equal
            assertThat(read.id()).isEqualTo(toWrite.id());
            assertThat(read.specificFormatVersion()).isEqualTo(version.versionByte);
            assertThat(read.buffer().array()).isEqualTo(toWrite.buffer().array());

            assertThat(store.inUse(id, storeCursors)).isFalse();
            assertThat(idUpdateTracker.unused.contains(id)).isTrue();

            // isValid should be false for deleted values
            final var isValid = store.validate(id, ownerId, ownerType, storeCursors);
            assertThat(isValid).isFalse();
        }

        @ParameterizedTest
        @ValueSource(booleans = {true, false})
        void shouldScanHeadersInPartitions(boolean partitioned) throws IOException {
            int numIds = random.nextInt(800, 1200);

            record Invocation(long id, long ownerId, BlockFormatVersion version, EntityType ownerType, boolean inUse) {}
            List<Invocation> expectedInvocations = new LinkedList<>();

            // given
            for (int id = 0; id < numIds; id++) {
                long ownerId = random.nextLong(10_000_000);
                EntityType ownerType = random.among(ENTITY_TYPES);
                byte[] data = random.nextBytes(store.recordUnitDataSize());
                final var record = allocate(ownerId, ownerType, data);

                try (var cursor = store.openWriteCursor(NULL_CONTEXT)) {
                    store.write(
                            cursor,
                            record,
                            layoutVersion,
                            version,
                            IdUpdateListener.DIRECT,
                            NULL_CONTEXT,
                            EmptyMemoryTracker.INSTANCE);

                    if (random.nextBoolean()) {
                        expectedInvocations.add(new Invocation(id, ownerId, version, ownerType, true));
                    } else {
                        store.delete(record.id(), IdUpdateListener.DIRECT, NULL_CONTEXT, cursor);
                        expectedInvocations.add(new Invocation(id, BlockConstants.NULL, null, null, false));
                    }
                }
            }

            VectorStore.VectorStoreHeaderVisitor visitor = (idType, id, ownerId, version, ownerType, inUse) -> {
                // then
                assertThat(idType).isEqualTo(store.idType());
                if (expectedInvocations.isEmpty()) {
                    // scanHeaders goes to the end of the last page, but we expect only unused records.
                    assertThat(inUse).isFalse();
                    assertThat(ownerId).isEqualTo(BlockConstants.NULL);
                    assertThat(version).isNull();
                    assertThat(ownerType).isNull();
                } else {
                    var invocation = expectedInvocations.removeFirst();
                    assertThat(invocation.id).isEqualTo(id);
                    assertThat(invocation.ownerId).isEqualTo(ownerId);
                    assertThat(invocation.version).isEqualTo(version);
                    assertThat(invocation.ownerType).isEqualTo(ownerType);
                    assertThat(invocation.inUse).isEqualTo(inUse);
                }
            };

            // when
            if (partitioned) {
                List<long[]> partitions = new ArrayList<>();
                int roughNumPartitions = random.nextInt(10, 20);
                long roughNumIdsPerPartition = store.getHighId() / roughNumPartitions;
                for (long id = 0; id < store.getHighId(); ) {
                    long variance = (long) (roughNumIdsPerPartition * ((random.nextFloat() * 0.2) - 0.1));
                    long to = Math.min(id + roughNumIdsPerPartition + variance, store.getHighId());
                    partitions.add(new long[] {id, to});
                    id = to;
                }
                for (long[] partition : partitions) {
                    store.scanHeaders(NULL_CONTEXT, EmptyMemoryTracker.INSTANCE, visitor, partition[0], partition[1]);
                }
            } else {
                store.scanHeaders(NULL_CONTEXT, EmptyMemoryTracker.INSTANCE, visitor);
            }
            // and then
            assertThat(expectedInvocations).isEmpty();
        }

        @Test
        void shouldRebuildIdGenerator() throws IOException {
            // given
            MutableLongList used = new LongArrayList();
            MutableLongList free = new LongArrayList();

            int numIds = 1_000;

            var idUpdateTracker = new IdUpdateTracker();

            // when
            for (int i = 0; i < numIds; i++) {
                long ownerId = random.nextLong(10_000_000);
                EntityType ownerType = random.among(ENTITY_TYPES);
                byte[] data = random.nextBytes(store.recordUnitDataSize());
                final var record = allocate(ownerId, ownerType, data);

                try (var cursor = store.openWriteCursor(NULL_CONTEXT)) {
                    if (random.nextBoolean()) {
                        store.write(
                                cursor,
                                record,
                                layoutVersion,
                                version,
                                idUpdateTracker,
                                NULL_CONTEXT,
                                EmptyMemoryTracker.INSTANCE);
                        used.add(record.id());
                    } else {
                        store.write(
                                cursor,
                                record,
                                layoutVersion,
                                version,
                                idUpdateTracker,
                                NULL_CONTEXT,
                                EmptyMemoryTracker.INSTANCE);
                        store.delete(record.id(), idUpdateTracker, NULL_CONTEXT, cursor);
                        free.add(record.id());
                    }
                }
            }

            BitSet expectedUsed = new BitSet();
            used.forEach(value -> expectedUsed.set((int) value));
            BitSet expectedFree = new BitSet();
            // We do not expect to see elements greater than lastUsed, so filter the free list.
            free.select(v -> v < used.getLast()).forEach(value -> expectedFree.set((int) value));

            // when
            store.checkpoint(DatabaseFlushEvent.NULL, EMPTY_ASYNC_BLOCK_ACCESSOR, NULL_CONTEXT);
            life.remove(store);
            fileSystem.deleteFile(directory.file(STORE_FILE_NAME + ID_FILE_SUFFIX));
            startStore();

            // then
            assertThat(rebuildMonitor.rebuildRequired).isTrue();
            assertThat(bitsInCommon(rebuildMonitor.foundFreeIds, expectedFree)).isEqualTo(expectedFree.cardinality());
            // none of the used should be on the freelist
            assertThat(bitsInCommon(rebuildMonitor.foundFreeIds, expectedUsed)).isEqualTo(0);
        }

        @Test
        void idScanningShouldReportProgressStartedAndCompleted() throws IOException {
            int numIds = 1_000;

            var idUpdateTracker = new IdUpdateTracker();

            // when
            for (int i = 0; i < numIds; i++) {
                long ownerId = random.nextLong(10_000_000);
                EntityType ownerType = random.among(ENTITY_TYPES);
                byte[] data = random.nextBytes(store.recordUnitDataSize());
                final var record = allocate(ownerId, ownerType, data);

                try (var cursor = store.openWriteCursor(NULL_CONTEXT)) {
                    if (random.nextBoolean()) {
                        store.write(
                                cursor,
                                record,
                                layoutVersion,
                                version,
                                idUpdateTracker,
                                NULL_CONTEXT,
                                EmptyMemoryTracker.INSTANCE);
                    } else {
                        store.write(
                                cursor,
                                record,
                                layoutVersion,
                                version,
                                idUpdateTracker,
                                NULL_CONTEXT,
                                EmptyMemoryTracker.INSTANCE);
                        store.delete(record.id(), idUpdateTracker, NULL_CONTEXT, cursor);
                    }
                }
            }

            var os = new ByteArrayOutputStream(10_000);
            FreeIds freeIds = store.freeIdsForRebuild(NULL_CONTEXT, ProgressMonitorFactory.textual(os));

            freeIds.accept((id, other) -> {});

            assertThat(os.toString())
                    .contains("Rebuild ID generator" /* start */, ".................... 100%" /* end */);
        }

        @Test
        void testContainsVectorData() throws IOException {
            // then
            assertThat(store.containsVectorData()).isFalse();

            // given
            final var record0 = allocate(
                    random.nextLong(10_000_000),
                    random.among(ENTITY_TYPES),
                    random.nextBytes(store.recordUnitDataSize()));
            try (var cursor = store.openWriteCursor(NULL_CONTEXT)) {
                // when
                store.write(cursor, record0, layoutVersion, version, DIRECT, NULL_CONTEXT, EmptyMemoryTracker.INSTANCE);
                // then
                assertThat(store.containsVectorData()).isTrue();

                // when
                store.delete(record0.id(), DIRECT, NULL_CONTEXT, cursor);
                // then
                assertThat(store.containsVectorData()).isFalse();

                // given
                final var record1 = allocate(
                        random.nextLong(10_000_000),
                        random.among(ENTITY_TYPES),
                        random.nextBytes(store.recordUnitDataSize()));
                final var record2 = allocate(
                        random.nextLong(10_000_000),
                        random.among(ENTITY_TYPES),
                        random.nextBytes(store.recordUnitDataSize()));
                // when
                store.write(cursor, record1, layoutVersion, version, DIRECT, NULL_CONTEXT, EmptyMemoryTracker.INSTANCE);
                store.write(cursor, record2, layoutVersion, version, DIRECT, NULL_CONTEXT, EmptyMemoryTracker.INSTANCE);
                // then
                assertThat(store.containsVectorData()).isTrue();

                // when
                store.delete(record1.id(), DIRECT, NULL_CONTEXT, cursor);
                // then
                assertThat(store.containsVectorData()).isTrue();

                // when
                store.delete(record2.id(), DIRECT, NULL_CONTEXT, cursor);
            }
            // then
            assertThat(store.containsVectorData()).isFalse();
        }

        @ParameterizedTest
        @MethodSource
        void idScanningShouldWorkDespiteMischief(Mischief mischief) throws IOException {
            int numIds = 1_000;

            var idUpdateTracker = new IdUpdateTracker();

            // when
            for (int i = 0; i < numIds; i++) {
                long ownerId = random.nextLong(10_000_000);
                EntityType ownerType = random.among(ENTITY_TYPES);
                byte[] data = random.nextBytes(store.recordUnitDataSize());
                final var record = allocate(ownerId, ownerType, data);

                try (var cursor = store.openWriteCursor(NULL_CONTEXT)) {
                    if (random.nextBoolean()) {
                        store.write(
                                cursor,
                                record,
                                layoutVersion,
                                version,
                                idUpdateTracker,
                                NULL_CONTEXT,
                                EmptyMemoryTracker.INSTANCE);
                    } else {
                        store.write(
                                cursor,
                                record,
                                layoutVersion,
                                version,
                                idUpdateTracker,
                                NULL_CONTEXT,
                                EmptyMemoryTracker.INSTANCE);
                        store.delete(record.id(), idUpdateTracker, NULL_CONTEXT, cursor);
                    }
                }
            }

            life.remove(store);
            mischief.action.accept(storeFile.baseSegment(), fileSystem);
            startStore();
            FreeIds freeIds = store.freeIdsForRebuild(NULL_CONTEXT, ProgressMonitorFactory.NONE);

            var highId = freeIds.accept((id, other) -> {});
            assertThat(highId).isEqualTo(-1);
        }

        record Mischief(String description, ThrowingBiConsumer<Path, FileSystemAbstraction, IOException> action) {}

        public static Stream<Mischief> idScanningShouldWorkDespiteMischief() {
            return Stream.of(
                    new Mischief("empty store", (pth, fs) -> fs.truncate(pth, 0)),
                    new Mischief("missing store", (pth, fs) -> fs.delete(pth)));
        }

        record BoundaryCondition(List<Boolean> pageHasRecord) {
            static BoundaryCondition of(Boolean... pageHasRecord) {
                return new BoundaryCondition(List.of(pageHasRecord));
            }

            @Override
            public String toString() {
                /* Show representation of the pages */
                StringBuilder s = new StringBuilder();
                for (var p : pageHasRecord) {
                    s.append(p ? "|-x--" : "|----");
                }
                s.append("|");
                return s.toString();
            }
        }

        record Result(long highestId, LongList free) {}

        Result expectationsOf(BoundaryCondition bc) throws IOException {
            MutableLongList unused = new LongArrayList();
            var idUpdateTracker = new IdUpdateTracker();

            MutableLongList writableIds = new LongArrayList();
            /* Determine which id to write to. */
            for (long i = 0; store.idPage(i) < bc.pageHasRecord.size(); i++) {
                if (bc.pageHasRecord.get((int) store.idPage(i))) {
                    writableIds.add(i);
                }
            }
            /* To make things interesting  , choose the penultimate element if possible. */
            long highestWrittenId =
                    switch (writableIds.size()) {
                        case 0 -> -1;
                        case 1 -> writableIds.get(0);
                        default -> writableIds.get(writableIds.size() - 1);
                    };

            /* Write N pages of entries */
            for (long i = 0; store.idPage(i) < bc.pageHasRecord.size(); i++) {
                long ownerId = random.nextLong(10_000_000);
                EntityType ownerType = random.among(ENTITY_TYPES);
                byte[] data = random.nextBytes(store.recordUnitDataSize());
                final var record = allocate(ownerId, ownerType, data);

                try (var cursor = store.openWriteCursor(NULL_CONTEXT)) {
                    store.write(
                            cursor,
                            record,
                            layoutVersion,
                            version,
                            idUpdateTracker,
                            NULL_CONTEXT,
                            EmptyMemoryTracker.INSTANCE);
                    if (i != highestWrittenId) {
                        /* Otherwise unused */
                        store.delete(record.id(), idUpdateTracker, NULL_CONTEXT, cursor);
                        unused.add(record.id());
                    }
                }
            }
            /* Truncate the list to the highest used id. */
            return new Result(highestWrittenId, unused.select(v -> v < highestWrittenId));
        }

        @ParameterizedTest
        @MethodSource
        void boundaryConditions(BoundaryCondition bc) throws IOException {
            // given
            var expected = expectationsOf(bc);

            // when
            FreeIds freeIds = store.freeIdsForRebuild(NULL_CONTEXT, ProgressMonitorFactory.NONE);
            MutableLongList actualFreeIds = new LongArrayList();
            long actualHighestUsedId = freeIds.accept((id, numberOfIds) -> actualFreeIds.add(id));
            var actual = new Result(actualHighestUsedId, actualFreeIds);

            // then
            assertThat(actual).isEqualTo(expected);
        }

        static Stream<BoundaryCondition> boundaryConditions() {
            return Stream.of(
                    // Cartesian product of {boolean}
                    BoundaryCondition.of(false),
                    BoundaryCondition.of(true),
                    // Cartesian product of {boolean, boolean}
                    BoundaryCondition.of(false, false),
                    BoundaryCondition.of(true, false),
                    BoundaryCondition.of(false, true),
                    BoundaryCondition.of(true, true),
                    // Cartesian product of {boolean, boolean, boolean}
                    BoundaryCondition.of(false, false, false),
                    BoundaryCondition.of(true, false, false),
                    BoundaryCondition.of(false, true, false),
                    BoundaryCondition.of(false, false, true),
                    BoundaryCondition.of(true, true, false),
                    BoundaryCondition.of(true, false, true),
                    BoundaryCondition.of(false, true, true),
                    BoundaryCondition.of(true, true, true));
        }

        private VectorStore instantiateStore(LifeSupport life, BareBoneSingleFileStore.Monitor monitor)
                throws IOException {
            storeFile = new StoreFile(directory.file(STORE_FILE_NAME));
            fileSystem.open(storeFile.baseSegment(), Set.of(StandardOpenOption.WRITE, StandardOpenOption.CREATE));
            VectorStore vectorStore = VectorStore.open(
                    coordinateType,
                    dimensions,
                    "my db",
                    storeFile,
                    pageCache,
                    idGeneratorFactory,
                    false,
                    CursorContextFactory.NULL_CONTEXT_FACTORY,
                    config,
                    monitor,
                    openOptions,
                    StoreTestUtilities.LATEST_LAYOUT_VERSION);
            return life.add(vectorStore);
        }

        private VectorPropertyValueRecord allocate(long ownerId, EntityType ownerType, byte... data) {
            return store.allocate(
                    ownerId, ownerType, BlockByteBuffer.wrap(data), null, NULL_CONTEXT, EmptyMemoryTracker.INSTANCE);
        }
    }

    abstract static class OpenOptionsSpecifier {
        private final OpenOption[] openOptions;

        OpenOptionsSpecifier(OpenOption... openOptions) {
            this.openOptions = openOptions;
        }

        @Nested
        class Int8Dimension1VectorStoreTest extends VectorStoreTestBase {
            Int8Dimension1VectorStoreTest() {
                super(Vector.CoordinateType.INTEGER8, 1, 10, OpenOptionsSpecifier.this.openOptions);
            }
        }

        @Nested
        class Int8Dimension1024VectorStoreTest extends VectorStoreTestBase {
            Int8Dimension1024VectorStoreTest() {
                super(Vector.CoordinateType.INTEGER8, 1024, 1033, OpenOptionsSpecifier.this.openOptions);
            }
        }

        // Each record exactly one page. Note that we don't support that many dimensions, actually.
        @Nested
        class Int8Dimension8183VectorStoreTest extends VectorStoreTestBase {
            Int8Dimension8183VectorStoreTest() {
                super(Vector.CoordinateType.INTEGER8, 8183, PageCache.PAGE_SIZE, OpenOptionsSpecifier.this.openOptions);
            }
        }

        // Each record slightly larger than a page
        @Nested
        class Int16Dimension4092VectorStoreTest extends VectorStoreTestBase {
            Int16Dimension4092VectorStoreTest() {
                super(
                        Vector.CoordinateType.INTEGER16,
                        4092,
                        PageCache.PAGE_SIZE + 1,
                        OpenOptionsSpecifier.this.openOptions);
            }
        }

        // Each record slightly smaller than a page
        @Nested
        class Int16Dimension4091VectorStoreTest extends VectorStoreTestBase {
            Int16Dimension4091VectorStoreTest() {
                super(
                        Vector.CoordinateType.INTEGER16,
                        4091,
                        PageCache.PAGE_SIZE - 1,
                        OpenOptionsSpecifier.this.openOptions);
            }
        }

        // Each record slightly smaller than a page, but more than 1 byte difference
        @Nested
        class Int16Dimension4090VectorStoreTest extends VectorStoreTestBase {
            Int16Dimension4090VectorStoreTest() {
                super(
                        Vector.CoordinateType.INTEGER16,
                        4090,
                        PageCache.PAGE_SIZE - 3,
                        OpenOptionsSpecifier.this.openOptions);
            }
        }

        // Each record smaller than a page by the number of reserved bytes that could be used by MVCC
        @Nested
        class Int8Dimension8167VectorStoreTest extends VectorStoreTestBase {
            Int8Dimension8167VectorStoreTest() {
                super(
                        Vector.CoordinateType.INTEGER8,
                        8167,
                        PageCache.PAGE_SIZE - PageCache.RESERVED_BYTES,
                        OpenOptionsSpecifier.this.openOptions);
            }
        }

        // Each record smaller than a page by slightly more than the number of reserved bytes that could be used by MVCC
        @Nested
        class Int16Dimension4083VectorStoreTest extends VectorStoreTestBase {
            Int16Dimension4083VectorStoreTest() {
                super(
                        Vector.CoordinateType.INTEGER16,
                        4083,
                        PageCache.PAGE_SIZE - PageCache.RESERVED_BYTES - 1,
                        OpenOptionsSpecifier.this.openOptions);
            }
        }

        // Biggest allowed record. Each record is slightly larger than 4 pages.
        @Nested
        class Int64Dimension4096VectorStoreTest extends VectorStoreTestBase {
            Int64Dimension4096VectorStoreTest() {
                super(
                        Vector.CoordinateType.INTEGER64,
                        VectorValue.MAX_VECTOR_DIMENSIONS,
                        32777,
                        OpenOptionsSpecifier.this.openOptions);
            }
        }
    }

    @Nested
    class NormalTest extends OpenOptionsSpecifier {}

    @Nested
    class MultiVersionTest extends OpenOptionsSpecifier {
        MultiVersionTest() {
            super(PageCacheOpenOptions.MULTI_VERSIONED);
        }
    }
}
