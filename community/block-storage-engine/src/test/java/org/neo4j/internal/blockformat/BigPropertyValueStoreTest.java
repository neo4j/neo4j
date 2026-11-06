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

import static org.apache.commons.lang3.ArrayUtils.contains;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.fail;
import static org.eclipse.collections.impl.tuple.primitive.PrimitiveTuples.pair;
import static org.neo4j.common.EntityType.ENTITY_TYPES;
import static org.neo4j.index.internal.gbptree.RecoveryCleanupWorkCollector.immediate;
import static org.neo4j.internal.blockformat.BareBoneSingleFileStore.NO_MONITOR;
import static org.neo4j.internal.blockformat.BlockByteBuffer.wrap;
import static org.neo4j.internal.blockformat.BlockConstants.NULL;
import static org.neo4j.internal.blockformat.GraphUpdates.VersionCustomizations.SUPPORT_EVERYTHING;
import static org.neo4j.internal.blockformat.PageCursorUtil.checkPageCursorAfterInteraction;
import static org.neo4j.internal.blockformat.RebuildMonitor.bitsInCommon;
import static org.neo4j.io.async.AsyncBlockAccessor.EMPTY_ASYNC_BLOCK_ACCESSOR;
import static org.neo4j.io.layout.DatabaseFile.ID_FILE_SUFFIX;
import static org.neo4j.io.pagecache.context.CursorContext.NULL_CONTEXT;
import static org.neo4j.io.pagecache.context.OldestVisibilityHorizonFactory.EMPTY_OLDEST_HORIZON_FACTORY;
import static org.neo4j.kernel.lifecycle.LifecycleAdapter.onShutdown;
import static org.neo4j.memory.EmptyMemoryTracker.INSTANCE;
import static org.neo4j.storageengine.util.IdUpdateListener.DIRECT;
import static org.neo4j.storageengine.util.IdUpdateListener.IGNORE;
import static org.neo4j.test.Race.throwing;

import java.io.IOException;
import java.nio.file.OpenOption;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.LongSupplier;
import java.util.function.Supplier;
import org.apache.commons.lang3.mutable.MutableBoolean;
import org.apache.commons.lang3.mutable.MutableLong;
import org.eclipse.collections.api.factory.Maps;
import org.eclipse.collections.api.iterator.MutableLongIterator;
import org.eclipse.collections.api.map.MutableMap;
import org.eclipse.collections.api.map.primitive.MutableLongObjectMap;
import org.eclipse.collections.api.tuple.primitive.LongIntPair;
import org.eclipse.collections.impl.factory.primitive.LongObjectMaps;
import org.eclipse.collections.impl.set.mutable.primitive.LongHashSet;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.neo4j.common.EntityType;
import org.neo4j.internal.blockformat.BigPropertyValueRecord.BigPropertyValueRecords;
import org.neo4j.internal.blockformat.BigPropertyValueStore.RecordChainVisitor;
import org.neo4j.internal.helpers.collection.Iterables;
import org.neo4j.internal.id.DefaultIdGeneratorFactory;
import org.neo4j.internal.id.IdGenerator;
import org.neo4j.internal.id.IdGeneratorFactory;
import org.neo4j.internal.id.IdSequence;
import org.neo4j.io.pagecache.CursorException;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.io.pagecache.PageCacheOpenOptions;
import org.neo4j.io.pagecache.PageCursor;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.io.pagecache.context.CursorContextFactory;
import org.neo4j.io.pagecache.impl.muninn.StoreFile;
import org.neo4j.io.pagecache.tracing.DatabaseFlushEvent;
import org.neo4j.io.pagecache.tracing.PageCacheTracer;
import org.neo4j.kernel.lifecycle.LifeSupport;
import org.neo4j.kernel.lifecycle.Lifespan;
import org.neo4j.storageengine.api.cursor.StoreCursors;
import org.neo4j.storageengine.util.IdUpdateListener;
import org.neo4j.test.Race;
import org.neo4j.values.storable.ValueType;

class BigPropertyValueStoreTest {
    private static final IdUpdateListener DIRECT_WITH_FREE = new IdUpdateListener() {
        @Override
        public void close() {
            // no-op
        }

        @Override
        public void markIdAsUsed(IdGenerator idGenerator, long id, int size, CursorContext cursorContext) {
            DIRECT.markIdAsUsed(idGenerator, id, size, cursorContext);
        }

        @Override
        public void markIdAsUnused(IdGenerator idGenerator, long id, int size, CursorContext cursorContext) {
            try (var marker = idGenerator.transactionalMarker(cursorContext)) {
                marker.markDeletedAndFree(id, size);
            }
        }
    };

    abstract static class BigPropertyValueStoreTestBase extends BareBoneSingleFileStoreTestBase {
        private BigPropertyValueStore store;
        private IdGeneratorFactory idGeneratorFactory;
        private BlockCachedStoreCursors storeCursors;

        BigPropertyValueStoreTestBase(OpenOption... openOptions) {
            super(openOptions);
        }

        @BeforeEach
        void startStore() throws IOException {
            idGeneratorFactory = new DefaultIdGeneratorFactory(
                    fileSystem, immediate(), false, PageCacheTracer.NULL, "my db", true, true, null);
            store = instantiateStore(life);
            storeCursors = storeCursors(life);
        }

        @Test
        void shouldWriteAndReadSingleRecordData() throws IOException {
            // given
            byte[] data = random.nextBytes(store.recordUnitDataSize() / 2);

            // when
            var records = allocateAndWrite(store, storeCursors, data);
            long id = records.id();

            // then
            readAndVerify(store, storeCursors, data, id);
            verifyChainToBigBuffer(records, data);
            assertThat(store.fragmentationDegree(storeCursors).fragmentationDegree())
                    .isEqualTo(0);
        }

        @Test
        void shouldWriteAndReadThreeRecordData() throws IOException {
            // given
            byte[] data = random.nextBytes((int) (store.recordUnitDataSize() * 2.3));

            // when
            var records = allocateAndWrite(store, storeCursors, data);
            long id = records.id();

            // then
            readAndVerify(store, storeCursors, data, id);
            verifyChainToBigBuffer(records, data);
            assertThat(store.fragmentationDegree(storeCursors).fragmentationDegree())
                    .isEqualTo(0);
        }

        @Test
        void shouldWriteAndReadArbitraryData() throws IOException {
            byte[][] datas = new byte[100][];
            List<BigPropertyValueRecords> chains = new ArrayList<>();
            for (int i = 0; i < datas.length; i++) {
                byte[] data = datas[i] = randomData();
                chains.add(allocateAndWrite(store, storeCursors, data));
            }

            for (int i = 0; i < datas.length; i++) {
                readAndVerify(store, storeCursors, datas[i], chains.get(i).id());
                verifyChainToBigBuffer(chains.get(i), datas[i]);
            }
        }

        @Test
        void shouldWriteAndValidate() throws IOException {
            // given
            long ownerId = random.nextLong(10_000_000);
            EntityType ownerType = random.among(ENTITY_TYPES);
            byte[] data = random.nextBytes(store.recordUnitDataSize() / 2);

            // when
            var records = allocateAndWrite(ownerId, ownerType, store, storeCursors, data);
            long id = records.id();

            // then
            byte maskForFirstDataByte = 0;
            byte valueForFirstDataByte = 0;
            assertThat(store.validate(
                            ownerId, ownerType, storeCursors, id, maskForFirstDataByte, valueForFirstDataByte))
                    .isTrue();
        }

        @Test
        void rewritesTheOwnerOfAChainInPlace() throws IOException {
            for (int units : new int[] {1, 3}) {
                long ownerId = random.nextLong(10_000);
                EntityType ownerType = random.among(ENTITY_TYPES);
                byte[] data = random.nextBytes(store.recordUnitDataSize() * units - 1);
                long id = allocateAndWrite(ownerId, ownerType, store, storeCursors, data)
                        .id();
                long newOwnerId = findDifferentTokenForOwnerId(ownerId, ownerType);

                try (PageCursor cursor = store.openWriteCursor(NULL_CONTEXT)) {
                    store.rewriteOwner(cursor, id, newOwnerId, ownerType);
                }

                assertThat(store.validate(newOwnerId, ownerType, storeCursors, id, (byte) 0, (byte) 0))
                        .as("%d unit(s)", units)
                        .isTrue();
                assertThat(store.validate(ownerId, ownerType, storeCursors, id, (byte) 0, (byte) 0))
                        .as("%d unit(s)", units)
                        .isFalse();
            }
        }

        @Test
        void rewritesANarrowerOwnerIntoTheWidthTheChainWasWrittenWith() throws IOException {
            for (int units : new int[] {1, 3}) {
                long placeholderOwnerId = 1L << 33;
                long ownerId = random.nextLong(10_000);
                byte[] data = random.nextBytes(store.recordUnitDataSize() * units - 1);
                long id = allocateAndWrite(placeholderOwnerId, EntityType.NODE, store, storeCursors, data)
                        .id();

                try (PageCursor cursor = store.openWriteCursor(NULL_CONTEXT)) {
                    store.rewriteOwner(cursor, id, ownerId, EntityType.NODE);
                }

                assertThat(store.validate(ownerId, EntityType.NODE, storeCursors, id, (byte) 0, (byte) 0))
                        .as("%d unit(s)", units)
                        .isTrue();
                assertThat(store.validate(placeholderOwnerId, EntityType.NODE, storeCursors, id, (byte) 0, (byte) 0))
                        .as("%d unit(s)", units)
                        .isFalse();
                var read = store.read(
                        new TrackedReusableBlockByteBuffer(INSTANCE), ownerId, EntityType.NODE, storeCursors, id);
                assertThat(asByteArray(read)).as("%d unit(s)", units).isEqualTo(data);
            }
        }

        @Test
        void refusesAnOwnerTheRecordCannotHold() throws IOException {
            long id = allocateAndWrite(1, EntityType.NODE, store, storeCursors, random.nextBytes(8))
                    .id();
            try (PageCursor cursor = store.openWriteCursor(NULL_CONTEXT)) {
                assertThatThrownBy(() -> store.rewriteOwner(cursor, id, 1L << 40, EntityType.NODE))
                        .isInstanceOf(IllegalArgumentException.class)
                        .hasMessageContaining("wider");
                assertThatThrownBy(() -> store.rewriteOwner(cursor, id, 2, EntityType.RELATIONSHIP))
                        .isInstanceOf(IllegalArgumentException.class)
                        .hasMessageContaining("owned by a");
            }
            assertThat(store.validate(1, EntityType.NODE, storeCursors, id, (byte) 0, (byte) 0))
                    .isTrue();
        }

        static long findDifferentTokenForOwnerId(long ownerId, EntityType ownerType) {
            var ownerToken = BigPropertyValueStore.toOwnerToken(ownerId, ownerType);
            var badOwnerId = ownerId + 1;
            while (BigPropertyValueStore.toOwnerToken(badOwnerId, ownerType) == ownerToken) {
                badOwnerId++;
            }
            return badOwnerId;
        }

        @Test
        void validateShouldDetectOwnerIdMismatchForNodeType() throws IOException {
            // given
            long ownerId = random.nextLong(10_000);
            byte[] data = random.nextBytes(store.recordUnitDataSize() / 2);
            var ownerType = EntityType.NODE;

            // when
            var records = allocateAndWrite(ownerId, ownerType, store, storeCursors, data);
            long id = records.id();
            // Find an id that will generate a different token.
            long badOwnerId = findDifferentTokenForOwnerId(ownerId, ownerType);

            // then
            byte maskForFirstDataByte = 0;
            byte valueForFirstDataByte = 0;
            assertThat(store.validate(
                            badOwnerId, ownerType, storeCursors, id, maskForFirstDataByte, valueForFirstDataByte))
                    .isFalse();
        }

        @Test
        void validateShouldDetectOwnerIdMismatchForRelationshipType() throws IOException {
            // given
            long ownerId = random.nextLong(10_000);
            byte[] data = random.nextBytes(store.recordUnitDataSize() / 2);
            var ownerType = EntityType.RELATIONSHIP;

            // when
            var records = allocateAndWrite(ownerId, ownerType, store, storeCursors, data);
            long id = records.id();
            // Find an id that will generate a different token.
            long badOwnerId = findDifferentTokenForOwnerId(ownerId, ownerType);

            // then
            byte maskForFirstDataByte = 0;
            byte valueForFirstDataByte = 0;
            assertThat(store.validate(
                            badOwnerId, ownerType, storeCursors, id, maskForFirstDataByte, valueForFirstDataByte))
                    .isFalse();
        }

        @Test
        void validateShouldDetectOwnerTypeMismatch() throws IOException {
            // given
            long ownerId = random.nextLong(10_000);
            byte[] data = random.nextBytes(store.recordUnitDataSize() / 2);
            var ownerType = EntityType.NODE;

            // when
            var records = allocateAndWrite(ownerId, ownerType, store, storeCursors, data);
            long id = records.id();

            // then
            byte maskForFirstDataByte = 0;
            byte valueForFirstDataByte = 0;
            assertThat(store.validate(
                            ownerId,
                            EntityType.RELATIONSHIP,
                            storeCursors,
                            id,
                            maskForFirstDataByte,
                            valueForFirstDataByte))
                    .isFalse();
        }

        @Test
        void validateShouldDetectMatchOnFirstByte() throws IOException {
            // given
            long ownerId = random.nextLong(10_000);
            var data = new byte[] {1, 2, 3, 4, 5, 6, 7, 8, 9, 10};
            var ownerType = EntityType.NODE;

            // when
            var records = allocateAndWrite(ownerId, ownerType, store, storeCursors, data);
            long id = records.id();

            // then
            byte maskForFirstDataByte = 0b11;
            byte valueForFirstDataByte = 1;
            assertThat(store.validate(
                            ownerId, ownerType, storeCursors, id, maskForFirstDataByte, valueForFirstDataByte))
                    .isTrue();
        }

        @Test
        void validateShouldDetectMismatchOnFirstByte() throws IOException {
            // given
            long ownerId = random.nextLong(10_000);
            var data = new byte[] {1, 2, 3, 4, 5, 6, 7, 8, 9, 10};
            var ownerType = EntityType.NODE;

            // when
            var records = allocateAndWrite(ownerId, ownerType, store, storeCursors, data);
            long id = records.id();

            // then
            byte maskForFirstDataByte = 2;
            byte valueForFirstDataByte = 1;
            assertThat(store.validate(
                            ownerId, ownerType, storeCursors, id, maskForFirstDataByte, valueForFirstDataByte))
                    .isFalse();
        }

        @Test
        void shouldWriteAndReadThreeRecordDetails() throws IOException {
            // given
            long ownerId = random.nextLong(10_000_000);
            EntityType ownerType = random.among(ENTITY_TYPES);
            byte[] data = random.nextBytes((int) (store.recordUnitDataSize() * 2.3));

            // when
            var records = allocateAndWrite(ownerId, ownerType, store, storeCursors, data);
            long id = records.id();

            // then
            byte maskForFirstDataByte = 0;
            byte valueForFirstDataByte = 0;
            assertThat(store.validate(
                            ownerId, ownerType, storeCursors, id, maskForFirstDataByte, valueForFirstDataByte))
                    .isTrue();
        }

        @Test
        void shouldThrowOnValidatingRecordChainWhereFirstRecordIsNotStartRecord() throws IOException {
            // given
            byte[] data = random.nextBytes((int) (store.recordUnitDataSize() * 2.3));

            // when
            var records = allocateAndWrite(store, storeCursors, data);
            final var id = records.id();
            clearFirstFlagFromHeaderOf(id);

            byte maskForFirstDataByte = 0;
            byte valueForFirstDataByte = 0;
            assertThatThrownBy(() -> store.validate(
                            0, EntityType.NODE, storeCursors, id, maskForFirstDataByte, valueForFirstDataByte))
                    .isInstanceOf(CursorException.class)
                    .hasMessageContaining(id + " was expected to be first in chain, but wasn't");
        }

        // TODO: Tests that verify type bit mask and owner

        @Test
        void shouldThrowOnReadingDetailsWhereFirstRecordIsNotStartRecord() throws IOException {
            // given
            byte[] data = random.nextBytes((int) (store.recordUnitDataSize() * 2.3));

            // when
            var records = allocateAndWrite(store, storeCursors, data);
            long id = records.id();
            clearFirstFlagFromHeaderOf(id);

            assertThatThrownBy(() -> store.visitRecordChain(
                            storeCursors,
                            id,
                            false,
                            (record, nextId) -> fail("should not reach the visitor"),
                            INSTANCE))
                    .rootCause()
                    .isInstanceOf(CursorException.class)
                    .hasMessageContaining(id + " was expected to be first in chain, but wasn't");
        }

        @Test
        void shouldWriteAndReadConcurrently() throws IOException {
            // given
            Race race = new Race();
            List<MutableLongObjectMap<byte[]>> expectedData = new ArrayList<>();
            for (int i = 0; i < 4; i++) {
                expectedData.add(LongObjectMaps.mutable.empty());
            }

            // when
            race.addContestants(
                    expectedData.size(),
                    i -> throwing(() -> {
                        byte[] data;
                        BigPropertyValueRecords records;
                        try (BlockCachedStoreCursors storeCursors =
                                new BlockCachedStoreCursors(t -> store, NULL_CONTEXT)) {
                            data = randomData(ThreadLocalRandom.current());
                            records = allocateAndWrite(store, storeCursors, data);
                        }
                        expectedData.get(i).put(records.id(), data);
                    }),
                    100);
            race.goUnchecked();

            // then
            for (MutableLongObjectMap<byte[]> expected : expectedData) {
                MutableLongIterator positions = expected.keySet().longIterator();
                while (positions.hasNext()) {
                    long position = positions.next();
                    readAndVerify(store, storeCursors, expected.get(position), position);
                }
            }
        }

        @Disabled(
                "Doesn't quite work right now because of the pessimistic num records calculation which will leave some allocated IDs unused")
        @Test
        void shouldRememberWhereToWriteAfterRestart() throws IOException {
            // given
            byte[] firstProp = "A B C D E F G H I J K L M N O P Q R S T U V W X Y Z".getBytes();
            byte[] secondProp = randomData(ThreadLocalRandom.current());
            byte[] thirdProp = "1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 19 20".getBytes();

            // when
            long firstPropertyPointer = writeDataAndShutDown(firstProp);
            long secondPropertyPointer = writeDataAndShutDown(secondProp);
            long thirdPropertyPointer = writeDataAndShutDown(thirdProp);

            // then
            assertThat(readDataAndShutDown(firstPropertyPointer)).isEqualTo(firstProp);
            assertThat(readDataAndShutDown(secondPropertyPointer)).isEqualTo(secondProp);
            assertThat(readDataAndShutDown(thirdPropertyPointer)).isEqualTo(thirdProp);

            assertThat(secondPropertyPointer)
                    .as("Pointers are not overlapping")
                    .isGreaterThanOrEqualTo(firstPropertyPointer);
            assertThat(thirdPropertyPointer)
                    .as("Pointers are not overlapping")
                    .isGreaterThanOrEqualTo(secondPropertyPointer);
        }

        @Test
        void shouldDeleteValues() throws IOException {
            // given
            long[] firstIds = new long[10];
            for (int i = 0; i < firstIds.length; i++) {
                byte[] data = randomData();
                var records = allocateAndWrite(store, storeCursors, data);
                firstIds[i] = records.id();
            }

            // when
            int indexToRemove = random.nextInt(firstIds.length);
            var idUpdateTracker = new IdUpdateTracker();
            deleteBigValue(store, storeCursors, firstIds[indexToRemove], idUpdateTracker);

            // then
            for (int i = 0; i < firstIds.length; i++) {
                boolean expectedToExist = i != indexToRemove;
                BlockByteBuffer readData = read(store, storeCursors, firstIds[i]);
                // Should have released the id if it has been deleted
                assertThat(idUpdateTracker.unused.contains(firstIds[i])).isEqualTo(!expectedToExist);
                // Since reads always succeeds we should have a buffer here even when deleted.
                // The in-use flag should not be set for the deleted big property but we can not see that from here.
                assertThat(readData).isNotNull();
            }
        }

        @Test
        void shouldRebuildIdGenerator() throws IOException {
            life.remove(store);

            // given
            BitSet expectedUsed = new BitSet();
            BitSet expectedUnused = new BitSet();
            try (Lifespan life = new Lifespan()) {
                BigPropertyValueStore store = instantiateStore(life);
                try (PageCursor cursor = store.openWriteCursor(NULL_CONTEXT)) {
                    int rounds = 10;
                    for (int i = 0; i < rounds; i++) {
                        byte[] data = randomData();
                        Iterable<BigPropertyValueRecord> records =
                                store.allocate(0, EntityType.NODE, wrap(data), NULL_CONTEXT, INSTANCE);
                        store.write(cursor, records, layoutVersion, version, DIRECT, NULL_CONTEXT);
                        BitSet bitSet = expectedUsed;
                        if (random.nextInt(5) == 0) {
                            store.delete(cursor, records, DIRECT, NULL_CONTEXT);
                            bitSet = expectedUnused;
                        }
                        for (BigPropertyValueRecord record : records) {
                            for (int s = 0; s < record.idSize(); s++) {
                                bitSet.set((int) (record.id() + s));
                            }
                        }
                    }
                }
                store.checkpoint(DatabaseFlushEvent.NULL, EMPTY_ASYNC_BLOCK_ACCESSOR, NULL_CONTEXT);
            }

            // Clear trailing unused from expected
            int id = Math.max(expectedUnused.size(), expectedUsed.size());
            while (!expectedUsed.get(id)) {
                expectedUnused.clear(id);
                id--;
            }

            // when
            directory.getFileSystem().deleteFile(directory.file(STORE_FILE_NAME + ID_FILE_SUFFIX));
            try (Lifespan life = new Lifespan()) {
                RebuildMonitor rebuildMonitor = new RebuildMonitor();
                instantiateStore(life, false, rebuildMonitor);

                // then
                assertThat(rebuildMonitor.rebuildRequired).isTrue();
                // at least the skipped ones should be on the freelist
                assertThat(bitsInCommon(rebuildMonitor.foundFreeIds, expectedUnused))
                        .isGreaterThanOrEqualTo(expectedUnused.cardinality());
                // none of the used should be on the freelist
                assertThat(bitsInCommon(rebuildMonitor.foundFreeIds, expectedUsed))
                        .isEqualTo(0);
            }
        }

        @Test
        void shouldReturnNullBufferOnReadingUnusedStartRecord() throws IOException {
            // given
            assertThat(read(store, storeCursors, 0)).isNull();
        }

        @Test
        void shouldReturnBufferOnReadingDeletedStartRecord() throws IOException {
            // given
            var idUpdateTracker = new IdUpdateTracker();

            long id;
            try (PageCursor cursor = store.openWriteCursor(NULL_CONTEXT)) {
                var records =
                        store.allocate(0, EntityType.RELATIONSHIP, wrap(random.nextBytes(100)), NULL_CONTEXT, INSTANCE);

                assertThat(records).hasSize(1);
                store.write(cursor, records, layoutVersion, version, DIRECT, NULL_CONTEXT);

                // Delete
                var record = records.iterator().next();
                id = record.id();
                store.delete(cursor, id, record.idSize(), idUpdateTracker, NULL_CONTEXT);
            }

            // when/then
            // Data is preserved to be able to read data consistent
            assertThat(read(store, storeCursors, id)).isNotNull();
            // Should have released the id
            assertThat(idUpdateTracker.unused.contains(id)).isTrue();
        }

        @Test
        void shouldReadThroughRecordWithUnusedMidChain() throws IOException {
            // given
            BigPropertyValueRecords records;
            long startId;
            byte[] data = random.nextBytes(30_000);
            try (PageCursor cursor = store.openWriteCursor(NULL_CONTEXT)) {
                records = store.allocate(10, EntityType.NODE, wrap(data), NULL_CONTEXT, INSTANCE);
                startId = records.id();
                store.write(cursor, records, layoutVersion, version, DIRECT, NULL_CONTEXT);

                // when removing the second id
                var secondRecord = records.records().get(1);
                store.delete(cursor, secondRecord.id(), secondRecord.idSize(), DIRECT, NULL_CONTEXT);
            }

            // then
            assertThat(read(store, storeCursors, startId)).isEqualTo(wrap(data));
        }

        @Test
        void shouldReadRecordChainWhileItsBeingConcurrentlyDeleted() throws IOException {
            // given
            byte[] writtenData = random.nextBytes(30_000);
            BigPropertyValueRecords records = allocateAndWrite(store, storeCursors, writtenData);
            long firstId = records.id();

            // when
            AtomicBoolean writeCompleted = new AtomicBoolean();
            Race race = new Race().withEndCondition(writeCompleted::get).withRandomStartDelays();
            // writer
            race.addContestant(throwing(() -> {
                deleteBigValue(store, storeCursors(life), firstId, IGNORE);
                writeCompleted.set(true);
            }));
            // readers
            race.addContestants(3, throwing(() -> {
                BlockByteBuffer readData = read(store, storeCursors(life), firstId);
                assertThat(readData).isEqualTo(wrap(writtenData));
            }));
            race.goUnchecked();
        }

        @Test
        void shouldThrowOnReadingWhereFirstRecordIsNotStartRecord() throws IOException {
            // given
            byte[] writtenData = random.nextBytes(30_000);
            BigPropertyValueRecords records = allocateAndWrite(store, storeCursors, writtenData);
            BigPropertyValueRecord secondRecord = records.records().get(1);

            // when
            assertThatThrownBy(() -> read(store, storeCursors, secondRecord.id()))
                    .isInstanceOf(CursorException.class);
        }

        @Test
        void shouldReadMultiRecordDeletedValue() throws IOException {
            // given
            long ownerId = random.nextLong(1L << 50);
            EntityType ownerType = random.among(ENTITY_TYPES);
            BlockByteBuffer writtenData = wrap(random.nextBytes(30_000));
            BigPropertyValueRecords records = store.allocate(ownerId, ownerType, writtenData, NULL_CONTEXT, INSTANCE);
            try (PageCursor cursor = store.openWriteCursor(NULL_CONTEXT)) {
                store.write(cursor, records, layoutVersion, version, DIRECT, NULL_CONTEXT);

                // when
                store.delete(cursor, records, DIRECT, NULL_CONTEXT);
            }

            // then
            writtenData.clear();
            BlockByteBuffer readData = store.read(
                    new TrackedReusableBlockByteBuffer(INSTANCE), ownerId, ownerType, storeCursors, records.id());
            assertThat(readData).isEqualTo(writtenData);
        }

        @Test
        void visitAllRecordChains() throws IOException {
            visitAllRecordChains(42, -1);
        }

        @Test
        void visitAllRecordChainsFirstBlocksDeleted() throws IOException {
            visitAllRecordChains(5, 0);
        }

        @Test
        void visitAllRecordChainsLastBlocksDeleted() throws IOException {
            visitAllRecordChains(5, 4);
        }

        @Test
        void visitAllRecordChainsIntermediateBlocksDeleted() throws IOException {
            visitAllRecordChains(5, 2);
        }

        @Test
        void visitAllRecordChainsWithInterspersedChain() throws IOException {
            /*
            [a][a][a][a][ ][ ][ ][ ][ ][ ][ ][ ]  created a, size 4
            [a][a][a][a][b][b][b][ ][ ][ ][ ][ ]  create b, size 3
            [ ][ ][ ][ ][b][b][b][ ][ ][ ][ ][ ]  delete a
            [c][ ][ ][ ][b][b][b][c][ ][ ][ ][ ]  now add c, size 2 to create an interspersed chain
            [c][d][ ][ ][b][b][b][c][d][ ][ ][ ]  now add d, size 2 to create an interspersed chain
              => ensure that b,c,d are still read
              page skipping for the IDs is due to the combination of 'strictly_prioritize_id_freelist' and
              cacheCapacity in IndexedIdGenerator
             */
            final var chains = Maps.mutable.<RecordOwner, Iterable<BigPropertyValueRecord>>empty();
            buildRecordChains(chains, 1, -1, recordData(4));
            final var toDelete = Iterables.single(chains.values());
            chains.clear();

            buildRecordChains(chains, 1, -1, recordData(3));

            try (var cursor = store.openWriteCursor(NULL_CONTEXT)) {
                store.delete(cursor, toDelete, DIRECT, NULL_CONTEXT);
            }

            store.checkpoint(DatabaseFlushEvent.NULL, EMPTY_ASYNC_BLOCK_ACCESSOR, NULL_CONTEXT);
            buildRecordChains(chains, 1, -1, recordData(2));

            store.checkpoint(DatabaseFlushEvent.NULL, EMPTY_ASYNC_BLOCK_ACCESSOR, NULL_CONTEXT);
            buildRecordChains(chains, 1, -1, recordData(2));

            verifyRecordChains(chains);
        }

        @Test
        void shouldVisitAllRecordChainsContainingMultiPageValues() {
            // given
            var race = new Race();
            var expectedRecords = new HashSet<LongIntPair>();
            race.addContestants(
                    4,
                    throwing(() -> {
                        var rng = ThreadLocalRandom.current();
                        var localRecords = new HashSet<LongIntPair>();
                        for (var i = 0; i < 100; i++) {
                            var data = wrap(randomData(rng, recordDataSize(rng.nextInt(1, 4))));
                            var allocated = store.allocate(1, EntityType.NODE, data, NULL_CONTEXT, INSTANCE);
                            try (var cursor = store.openWriteCursor(NULL_CONTEXT)) {
                                store.write(cursor, allocated, layoutVersion, version, DIRECT, NULL_CONTEXT);
                            }
                            for (var record : allocated) {
                                localRecords.add(pair(record.id(), record.idSize()));
                            }
                        }
                        synchronized (expectedRecords) {
                            expectedRecords.addAll(localRecords);
                        }
                    }),
                    1);
            race.goUnchecked();

            var visitedRecords = new HashSet<LongIntPair>();
            store.visitAllRecordChains(
                    storeCursors, false, (record, nextId) -> visitedRecords.add(pair(record.id(), record.idSize())));
            assertThat(visitedRecords).isEqualTo(expectedRecords);
        }

        @Test
        void shouldReuseBufferIfWithinCapacity() throws IOException {
            // given
            var nodeId = 1L;
            var data1 = random.nextBytes(200);
            var data2 = random.nextBytes(180);
            var value1 = writeDataToStore(store, nodeId, EntityType.NODE, data1);
            var value2 = writeDataToStore(store, nodeId, EntityType.NODE, data2);

            // when
            var reusedBuffer = new TrackedReusableBlockByteBuffer(INSTANCE);
            var readDataBuffer1 = store.read(reusedBuffer, nodeId, EntityType.NODE, storeCursors, value1.id());
            var readData1 = asByteArray(readDataBuffer1);
            var readDataBuffer2 = store.read(reusedBuffer, nodeId, EntityType.NODE, storeCursors, value2.id());
            var readData2 = asByteArray(readDataBuffer2);

            // when
            assertThat(readDataBuffer2).isSameAs(readDataBuffer1);
            assertThat(readData1).isEqualTo(data1);
            assertThat(readData2).isEqualTo(data2);
        }

        @Test
        void shouldAllocateNewBufferIfBeyondCapacity() throws IOException {
            // given
            var nodeId = 1L;
            var data1 = random.nextBytes(200);
            var data2 = random.nextBytes(280);
            var value1 = writeDataToStore(store, nodeId, EntityType.NODE, data1);
            var value2 = writeDataToStore(store, nodeId, EntityType.NODE, data2);

            // when
            var reusedBuffer = new TrackedReusableBlockByteBuffer(INSTANCE);
            var readDataBuffer1 = store.read(reusedBuffer, nodeId, EntityType.NODE, storeCursors, value1.id());
            var readData1 = asByteArray(readDataBuffer1);
            var readDataBuffer2 = store.read(reusedBuffer, nodeId, EntityType.NODE, storeCursors, value2.id());
            var readData2 = asByteArray(readDataBuffer2);

            // when
            assertThat(readDataBuffer2).isNotSameAs(readDataBuffer1);
            assertThat(readData1).isEqualTo(data1);
            assertThat(readData2).isEqualTo(data2);
        }

        @ParameterizedTest
        @ValueSource(ints = {1, 4, 128, 512})
        void shouldNotAllocateHugeArrayDirectly(int chainLength) throws IOException {
            // Given
            final var chains = Maps.mutable.<RecordOwner, Iterable<BigPropertyValueRecord>>empty();
            buildRecordChains(chains, 1, -1, recordData(chainLength), () -> 1_000_000, () -> EntityType.NODE);
            RecordOwner owner = chains.keysView().getAny();
            Iterable<BigPropertyValueRecord> records = chains.get(owner);
            BigPropertyValueRecord firstInChainRecord = records.iterator().next();
            BlockByteBuffer buffer = firstInChainRecord.buffer();

            // When
            // Corrupt data by changing header to say property is very big
            byte header = buffer.get(0);
            byte modifiedHeader = (byte) (header & 0xCF | 0x30);
            buffer.put(0, modifiedHeader);
            try (var cursor = store.openWriteCursor(NULL_CONTEXT)) {
                store.write(cursor, records, layoutVersion, version, DIRECT, NULL_CONTEXT);
            }

            // Then
            var reusedBuffer = new TrackedReusableBlockByteBuffer(INSTANCE);
            assertThatThrownBy(
                            () -> store.read(reusedBuffer, NULL, owner.type(), storeCursors, firstInChainRecord.id()))
                    .hasMessageContainingAll("marked as being last in chain", "bytes left to read");

            assertThat(reusedBuffer.buffer(0).capacity())
                    .isLessThanOrEqualTo(Math.max(
                                    chainLength,
                                    BigPropertyValueStore.DEFENSIVE_INITIAL_READ_BUFFER_ALLOCATION_MAX_PAGES)
                            * PageCache.PAGE_SIZE);
        }

        @Test
        void shouldReadLargePropertyWhenForcedToGrow() throws IOException {
            byte[] data = random.nextBytes(1000 * PageCache.PAGE_SIZE); // About 8M
            var records = writeDataToStore(store, 1, EntityType.NODE, data);

            var reusedBuffer = new TrackedReusableBlockByteBuffer(INSTANCE);
            var buffer = reusedBuffer.buffer(110 * PageCache.PAGE_SIZE);
            var readData = store.read(reusedBuffer, 1, EntityType.NODE, storeCursors, records.id());

            // Assert we have a new grown buffer, but original one holds some read data (we used it)
            BlockByteBuffer grownBuffer = reusedBuffer.grow(0);
            assertThat(grownBuffer).isNotSameAs(buffer);
            assertThat(asByteArray(readData)).isEqualTo(data);
            assertThat(buffer.get(0)).isEqualTo(data[0]);
        }

        @Test
        void shouldOnlyAllocateIdSizesPresentInSlotSizes() {
            // given
            for (int dataSize = 1; dataSize < 10_000; dataSize++) {
                var data = random.nextBytes(dataSize);
                var records = store.allocate(1, EntityType.NODE, wrap(data), NULL_CONTEXT, INSTANCE);
                records.forEach(record ->
                        assertThat(contains(store.slotSizes(), record.idSize())).isTrue());
            }
        }

        @Test
        void shouldVisitAllRecordChainsInAPartition() throws IOException {
            // given
            MutableMap<RecordOwner, Iterable<BigPropertyValueRecord>> chains = Maps.mutable.empty();
            MutableLong nextOwner = new MutableLong();
            for (int i = 0; i < 10; i++) {
                int numRecords = random.nextInt(10, 100);
                buildRecordChains(
                        chains,
                        numRecords,
                        random.nextInt(numRecords),
                        () -> random.nextBytes(random.nextInt(10, (int) (recordDataSize(1) * 1.2))),
                        nextOwner::getAndIncrement,
                        () -> EntityType.NODE);
            }
            long highId = store.getHighId();
            List<long[]> partitions = new ArrayList<>();
            for (long id = 0; id < highId; ) {
                long numPagesInPartition = random.nextInt(1, 10);
                long to = Math.min(highId, id + numPagesInPartition * store.recordUnitsPerPage());
                partitions.add(new long[] {id, to});
                id = to;
            }

            // when
            RecordChainVisitor visitor = new RecordChainVisitor() {
                private boolean firstRecordInChain;
                private long ownerToken;
                private EntityType ownerType;
                private final Set<BigPropertyValueRecord> expectedChain = new HashSet<>();

                @Override
                public void ownerToken(
                        long ownerToken, EntityType ownerType, boolean inUse, byte externalType, boolean isArray) {
                    this.ownerToken = ownerToken;
                    this.ownerType = ownerType;
                    this.firstRecordInChain = true;
                }

                @Override
                public void accept(BigPropertyValueRecord record, long nextId) {
                    if (firstRecordInChain) {
                        firstRecordInChain = false;
                        assertThat(expectedChain).isEmpty();
                        Iterable<BigPropertyValueRecord> chain = chains.remove(new RecordOwner(ownerToken, ownerType));
                        chain.forEach(r -> expectedChain.add(dataless(r)));
                    }
                    assertThat(expectedChain.remove(record)).isTrue();
                }

                private BigPropertyValueRecord dataless(BigPropertyValueRecord record) {
                    return new BigPropertyValueRecord(
                            record.id(), record.idSize(), record.specificFormatVersion(), null);
                }
            };
            for (long[] partition : partitions) {
                store.visitAllRecordChains(storeCursors, false, visitor, partition[0], partition[1]);
            }

            // then
            assertThat(chains.isEmpty()).isTrue();
        }

        @ParameterizedTest
        @ValueSource(ints = {100, 500, 1_000, 4_000, 10_000})
        void shouldHandleSplittingSmallRecordIntoSmaller(int size) throws IOException {
            // given
            byte[] data = random.nextBytes(size);
            long owner = random.nextLong(1L << 50);
            EntityType ownerType = random.among(ENTITY_TYPES);
            IdSequence idSequence = new IdSequence() {
                private boolean first = true;

                @Override
                public long nextId(CursorContext cursorContext) {
                    throw new UnsupportedOperationException();
                }

                @Override
                public ConsecutiveId nextConsecutiveIdRange(
                        int requestedNumberOfIds, int flags, CursorContext cursorContext) {
                    var actual = idGeneratorFactory
                            .get(BlockStoreIdType.BIG_PROPERTY_VALUE)
                            .nextConsecutiveIdRange(requestedNumberOfIds, flags, cursorContext);
                    int numberOfIds = actual.numberOfIds();
                    if (first || (numberOfIds > 1 && random.nextBoolean())) {
                        first = false;
                        int reduction = numberOfIds == 2 ? 1 : random.nextInt(1, numberOfIds - 1);

                        // Reduce the numberOfIds enough to at least get to the next slot size
                        int reducedNumberOfIds;
                        do {
                            reducedNumberOfIds = store.nearestHigherSlotSize(numberOfIds - reduction++);
                        } while (reducedNumberOfIds == numberOfIds);
                        return new ConsecutiveId(actual.id(), reducedNumberOfIds);
                    }
                    return actual;
                }
            };

            // when
            var allocation = allocateAndWrite(owner, ownerType, store, storeCursors, data, () -> idSequence);

            // then
            assertThat(allocation.records().size()).isGreaterThan(1);
            assertThat(store.fragmentationDegree(storeCursors).fragmentationDegree())
                    .isGreaterThan(0);
            assertThat(read(store, storeCursors, allocation.id())).isEqualTo(wrap(data));
            var chainLength = new RecordChainLengthVisitor();
            store.visitRecordChain(storeCursors, allocation.id(), false, chainLength, INSTANCE);
            assertThat(chainLength.length()).isEqualTo(allocation.records().size());
        }

        @ParameterizedTest
        @ValueSource(booleans = {true, false})
        void shouldFavorReuseOverColocationInBadReuseScenario(boolean preAllocate) throws IOException {
            // given
            long prevHighestWritten = 0;
            int rounds = 100;
            int initialSize = 100;
            int growthPerRound = 35;
            if (preAllocate) {
                prevHighestWritten = createDeleteRecords(initialSize + rounds * growthPerRound);
            }

            // when/then
            for (int i = 0; i < rounds; i++) {
                int dataSize = initialSize + i * growthPerRound;
                long newHighestWritten = createDeleteRecords(dataSize);
                if (preAllocate) {
                    assertThat(newHighestWritten).isEqualTo(prevHighestWritten);
                } else if (i > 0) {
                    assertThat(newHighestWritten - prevHighestWritten).isLessThan(200);
                }
                prevHighestWritten = newHighestWritten;
            }
        }

        @ParameterizedTest
        @EnumSource(ValueType.class)
        void shouldIncludeValueTypeWhenVisitingRecords(ValueType valueType) throws IOException {
            // given
            long ownerId = 123;
            var format = new PropertyValueFormat(ownerId, EntityType.NODE, SUPPORT_EVERYTHING);
            var value = random.nextValue();
            int worstCaseSize = Math.toIntExact(format.worstCaseSize(value));
            var buffer = BlockByteBuffer.allocate(worstCaseSize);
            format.prepare(buffer);
            value.writeTo(format);
            buffer.flip();
            int expectedTypeBits = PropertyValueFormat.readTypeBits(buffer.duplicate());
            byte expectedExternalType = PropertyValueFormat.externalType(expectedTypeBits);
            boolean expectedIsArray = PropertyValueFormat.isArrayType(expectedTypeBits);
            var records = store.allocate(ownerId, EntityType.NODE, buffer, NULL_CONTEXT, INSTANCE);
            try (var cursor = store.openWriteCursor(NULL_CONTEXT)) {
                store.write(cursor, records, layoutVersion, version, DIRECT, NULL_CONTEXT);
            }

            // when
            var ownerTokenVisited = new MutableBoolean();
            store.visitRecordChain(
                    storeCursors,
                    records.id(),
                    false,
                    new RecordChainVisitor() {
                        @Override
                        public void ownerToken(
                                long ownerToken,
                                EntityType ownerType,
                                boolean inUse,
                                byte externalType,
                                boolean isArray) {
                            assertThat(ownerToken).isEqualTo(ownerId);
                            assertThat(ownerType).isEqualTo(EntityType.NODE);
                            assertThat(inUse).isTrue();
                            assertThat(externalType).isEqualTo(expectedExternalType);
                            assertThat(isArray).isEqualTo(expectedIsArray);
                            ownerTokenVisited.setTrue();
                        }

                        @Override
                        public void accept(BigPropertyValueRecord record, long nextId) {}
                    },
                    INSTANCE);

            // then
            assertThat(ownerTokenVisited.get()).isTrue();
        }

        private long createDeleteRecords(int dataSize) throws IOException {
            var records = new BigPropertyValueRecords[100];
            try (var cursor = store.openWriteCursor(NULL_CONTEXT)) {
                for (int j = 0; j < records.length; j++) {
                    var data = random.nextBytes(dataSize);
                    records[j] = store.allocate(1, EntityType.NODE, wrap(data), NULL_CONTEXT, INSTANCE);
                    store.write(cursor, records[j], layoutVersion, version, DIRECT, NULL_CONTEXT);
                }
            }

            long prevHighestWritten = store.idGenerator().getHighestWritten();

            // delete
            try (var cursor = store.openWriteCursor(NULL_CONTEXT)) {
                for (var record : records) {
                    store.delete(cursor, record, DIRECT_WITH_FREE, NULL_CONTEXT);
                }
            }
            store.idGenerator().maintenance(NULL_CONTEXT, EMPTY_OLDEST_HORIZON_FACTORY);
            return prevHighestWritten;
        }

        private Supplier<byte[]> recordData(int pageMultiples) {
            return () -> random.nextBytes(recordDataSize(pageMultiples));
        }

        private int recordDataSize(int pageMultiples) {
            return store.recordUnitDataSize() * store.recordUnitsPerPage * pageMultiples;
        }

        private void visitAllRecordChains(int numberOfRecords, int blockToDelete) throws IOException {
            final var chains = Maps.mutable.<RecordOwner, Iterable<BigPropertyValueRecord>>empty();
            buildRecordChains(chains, numberOfRecords, blockToDelete, () -> random.nextBytes(30_000));
            verifyRecordChains(chains);
        }

        private void verifyRecordChains(Map<RecordOwner, Iterable<BigPropertyValueRecord>> allRecords) {
            store.visitAllRecordChains(storeCursors, false, new RecordChainVisitor() {
                private long lastMaxId = NULL;
                private int expectedSize = 0;

                @Override
                public void ownerToken(
                        long ownerId, EntityType ownerType, boolean inUse, byte externalType, boolean isArray) {
                    final var recordsBlock = allRecords.remove(new RecordOwner(ownerId, ownerType));
                    assertThat(recordsBlock).isNotNull();
                    lastMaxId = NULL;
                    expectedSize = (int) Iterables.count(recordsBlock);
                }

                @Override
                public void accept(BigPropertyValueRecord record, long nextId) {
                    assertThat(--expectedSize).isGreaterThanOrEqualTo(0);
                    assertThat(record.buffer()).isNull();

                    final var id = record.id();

                    lastMaxId = Math.max(lastMaxId, id + record.idSize());
                }
            });

            assertThat(allRecords).isEmpty();
        }

        private void buildRecordChains(
                Map<RecordOwner, Iterable<BigPropertyValueRecord>> chains,
                int numberOfChains,
                int chainToDelete,
                Supplier<byte[]> dataSupplier)
                throws IOException {
            buildRecordChains(
                    chains,
                    numberOfChains,
                    chainToDelete,
                    dataSupplier,
                    () -> random.nextLong(1, 1000),
                    () -> random.among(ENTITY_TYPES));
        }

        private void buildRecordChains(
                Map<RecordOwner, Iterable<BigPropertyValueRecord>> chains,
                int numberOfChains,
                int chainToDelete,
                Supplier<byte[]> dataSupplier,
                LongSupplier ownerIdSupplier,
                Supplier<EntityType> ownerTypeSupplier)
                throws IOException {
            BigPropertyValueRecords toDelete = null;

            var pos = 0;
            do {
                final var ownerId = ownerIdSupplier.getAsLong();
                final var ownerType = ownerTypeSupplier.get();
                final var ownerToken = BigPropertyValueStore.toOwnerToken(ownerId, ownerType);
                final var recordOwner = new RecordOwner(ownerToken, ownerType);
                if (chains.containsKey(recordOwner)) {
                    continue;
                }

                final var data = dataSupplier.get();
                final var valueRecords = writeDataToStore(store, ownerId, ownerType, data);
                if (pos == chainToDelete) {
                    toDelete = valueRecords;
                } else {
                    chains.put(recordOwner, valueRecords);
                }

                pos++;
            } while (pos < numberOfChains);

            if (toDelete != null) {
                try (var cursor = store.openWriteCursor(NULL_CONTEXT)) {
                    store.delete(cursor, toDelete, DIRECT, NULL_CONTEXT);
                }
            }
        }

        private void deleteBigValue(
                BigPropertyValueStore store,
                BlockCachedStoreCursors storeCursors,
                long firstId,
                IdUpdateListener idUpdateListener)
                throws IOException {
            List<BigPropertyValueRecord> records = new ArrayList<>();
            store.visitRecordChain(storeCursors, firstId, false, (record, nextId) -> records.add(record), INSTANCE);
            try (PageCursor cursor = store.openWriteCursor(NULL_CONTEXT)) {
                store.delete(cursor, records, idUpdateListener, NULL_CONTEXT);
            }
        }

        private long writeDataAndShutDown(byte[] data) throws IOException {
            try (Lifespan life = new Lifespan()) {
                BigPropertyValueStore store = instantiateStore(life);
                var records = allocateAndWrite(store, storeCursors(life), data);
                long pointer = records.id();
                store.checkpoint(DatabaseFlushEvent.NULL, EMPTY_ASYNC_BLOCK_ACCESSOR, NULL_CONTEXT);
                return pointer;
            }
        }

        private BigPropertyValueRecords allocateAndWrite(
                BigPropertyValueStore store, BlockCachedStoreCursors storeCursors, byte[] data) throws IOException {
            long ownerId = random.nextLong(10_000_000);
            EntityType ownerType = random.among(ENTITY_TYPES);
            return allocateAndWrite(ownerId, ownerType, store, storeCursors, data);
        }

        private BigPropertyValueRecords allocateAndWrite(
                long ownerId,
                EntityType ownerType,
                BigPropertyValueStore store,
                BlockCachedStoreCursors storeCursors,
                byte[] data)
                throws IOException {
            return allocateAndWrite(ownerId, ownerType, store, storeCursors, data, store::idGenerator);
        }

        private BigPropertyValueRecords allocateAndWrite(
                long ownerId,
                EntityType ownerType,
                BigPropertyValueStore store,
                BlockCachedStoreCursors storeCursors,
                byte[] data,
                Supplier<IdSequence> idSequenceProvider)
                throws IOException {
            BigPropertyValueRecords records = writeDataToStore(store, ownerId, ownerType, data, idSequenceProvider);
            long id = records.id();
            var readData =
                    store.read(new TrackedReusableBlockByteBuffer(INSTANCE), ownerId, ownerType, storeCursors, id);
            assertThat(readData).isEqualTo(wrap(data));
            // Do an additional test of visitRecordChainId while we have all the records anyway
            List<BigPropertyValueRecord> visitedRecords = new ArrayList<>();
            store.visitRecordChain(
                    storeCursors,
                    id,
                    false,
                    new RecordChainVisitor() {
                        @Override
                        public void ownerToken(
                                long oId, EntityType oType, boolean inUse, byte externalType, boolean isArray) {
                            assertThat(BigPropertyValueStore.isOwnerValid(ownerId, ownerType, oId, oType))
                                    .isTrue();
                        }

                        @Override
                        public void accept(BigPropertyValueRecord record, long nextId) {
                            visitedRecords.add(record);
                        }
                    },
                    INSTANCE);
            assertThat(records).containsAll(visitedRecords);
            return records;
        }

        private BigPropertyValueRecords writeDataToStore(
                BigPropertyValueStore store, long ownerId, EntityType ownerType, byte[] data) throws IOException {
            return writeDataToStore(store, ownerId, ownerType, data, store::idGenerator);
        }

        private BigPropertyValueRecords writeDataToStore(
                BigPropertyValueStore store,
                long ownerId,
                EntityType ownerType,
                byte[] data,
                Supplier<IdSequence> idSequenceProvider)
                throws IOException {
            final var records =
                    store.allocate(ownerId, ownerType, wrap(data), idSequenceProvider, NULL_CONTEXT, INSTANCE);

            // Take the opportunity to assert that the 'read' method that does the inverse of allocate
            // does the right thing.
            final var merged = BigPropertyValueStore.read(
                    records.iterator().next(),
                    id -> records.records().stream()
                            .filter(record -> record.id() == id)
                            .findFirst()
                            .orElseThrow());
            assertThat(asByteArray(merged)).isEqualTo(data);

            try (var cursor = store.openWriteCursor(NULL_CONTEXT)) {
                store.write(cursor, records, layoutVersion, version, DIRECT, NULL_CONTEXT);
            }
            return records;
        }

        private static byte[] asByteArray(BlockByteBuffer buffer) {
            var bytes = new byte[buffer.remaining()];
            buffer.duplicate().get(bytes);
            return bytes;
        }

        private void clearFirstFlagFromHeaderOf(long id) throws IOException {
            try (var cursor = store.openWriteCursorAtId(id, NULL_CONTEXT)) {
                do {
                    cursor.getByte(); // version|in use
                    cursor.getByte(); // id size
                    cursor.mark();
                    final var header = cursor.getByte();
                    cursor.setOffsetToMark();
                    // clear out the first marker
                    cursor.putByte((byte) (header & (header ^ BigPropertyValueStore.HEADER_MARK_FIRST)));
                } while (cursor.shouldRetry());
                checkPageCursorAfterInteraction(cursor, id);
            }
        }

        private byte[] readDataAndShutDown(long pointer) throws IOException {
            try (Lifespan life = new Lifespan()) {
                BigPropertyValueStore store = instantiateStore(life, true, NO_MONITOR);
                return read(store, storeCursors(life), pointer).array();
            }
        }

        private void readAndVerify(
                BigPropertyValueStore store, BlockCachedStoreCursors storeCursors, byte[] expectedData, long id)
                throws IOException {
            BlockByteBuffer readBuffer = read(store, storeCursors, id);
            byte[] readData = new byte[readBuffer.remaining()];
            readBuffer.get(readData);
            assertThat(readData).isEqualTo(expectedData);
        }

        private void verifyChainToBigBuffer(Iterable<BigPropertyValueRecord> records, byte[] expectedData) {
            BlockByteBuffer bigBuffer = BigPropertyValueStore.chainToBigBuffer(records);
            assertThat(bigBuffer).isEqualTo(wrap(expectedData));
        }

        private BigPropertyValueStore instantiateStore(LifeSupport life) throws IOException {
            return instantiateStore(life, false, NO_MONITOR);
        }

        private BigPropertyValueStore instantiateStore(
                LifeSupport life, boolean readOnly, BareBoneSingleFileStore.Monitor monitor) throws IOException {
            BigPropertyValueStore store = BigPropertyValueStore.create(
                    "my db",
                    new StoreFile(directory.file(STORE_FILE_NAME)),
                    pageCache,
                    idGeneratorFactory,
                    readOnly,
                    CursorContextFactory.NULL_CONTEXT_FACTORY,
                    config,
                    monitor,
                    openOptions,
                    ctx -> null,
                    StoreTestUtilities.LATEST_LAYOUT_VERSION);
            return life.add(store);
        }

        private BlockCachedStoreCursors storeCursors(LifeSupport life) {
            BlockCachedStoreCursors storeCursors = new BlockCachedStoreCursors(t -> store, NULL_CONTEXT);
            life.add(onShutdown(storeCursors::close));
            return storeCursors;
        }

        private static BlockByteBuffer read(BigPropertyValueStore store, StoreCursors storeCursors, long startId)
                throws IOException {
            return store.read(new TrackedReusableBlockByteBuffer(INSTANCE), NULL, null, storeCursors, startId);
        }

        static class IdUpdateTracker implements IdUpdateListener {
            final LongHashSet unused = new LongHashSet();
            final LongHashSet used = new LongHashSet();

            @Override
            public void markIdAsUsed(IdGenerator idGenerator, long id, int size, CursorContext cursorContext) {
                used.add(id);
            }

            @Override
            public void markIdAsUnused(IdGenerator idGenerator, long id, int size, CursorContext cursorContext) {
                unused.add(id);
            }

            @Override
            public void close() {}
        }
    }

    @Nested
    class Default extends BigPropertyValueStoreTestBase {}

    @Nested
    class DefaultMultiVersioned extends BigPropertyValueStoreTestBase {
        DefaultMultiVersioned() {
            super(PageCacheOpenOptions.MULTI_VERSIONED);
        }
    }

    private record RecordOwner(long ownerId, EntityType type) {}

    private static class RecordChainLengthVisitor implements RecordChainVisitor {
        private int length = 0;

        @Override
        public void accept(BigPropertyValueRecord record, long nextId) {
            length++;
        }

        int length() {
            return length;
        }
    }
}
