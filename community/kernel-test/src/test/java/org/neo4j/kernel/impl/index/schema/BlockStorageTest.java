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
package org.neo4j.kernel.impl.index.schema;

import static java.util.Collections.emptyList;
import static java.util.Collections.singletonList;
import static java.util.Comparator.comparingLong;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.neo4j.io.ByteUnit.kibiBytes;
import static org.neo4j.io.ByteUnit.mebiBytes;
import static org.neo4j.io.memory.ByteBufferFactory.heapBufferFactory;
import static org.neo4j.kernel.impl.index.schema.BlockStorage.Cancellation.NOT_CANCELLABLE;
import static org.neo4j.kernel.impl.index.schema.BlockStorage.MIN_MERGE_READ_BUFFER_SIZE;
import static org.neo4j.kernel.impl.index.schema.BlockStorage.Monitor.NO_MONITOR;
import static org.neo4j.memory.EmptyMemoryTracker.INSTANCE;
import static org.neo4j.test.OtherThreadExecutor.command;
import static org.neo4j.test.Race.throwing;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.commons.lang3.mutable.MutableLong;
import org.eclipse.collections.api.set.primitive.MutableLongSet;
import org.eclipse.collections.impl.factory.primitive.LongSets;
import org.eclipse.collections.impl.set.mutable.primitive.LongHashSet;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.neo4j.index.internal.gbptree.RawBytes;
import org.neo4j.index.internal.gbptree.SimpleByteArrayLayout;
import org.neo4j.index.internal.gbptree.SimpleLongLayout;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.memory.HeapScopedBuffer;
import org.neo4j.memory.LocalMemoryTracker;
import org.neo4j.test.Barrier;
import org.neo4j.test.OtherThreadExecutor;
import org.neo4j.test.Race;
import org.neo4j.test.RandomSupport;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.RandomSupportExtension;
import org.neo4j.test.extension.testdirectory.TestDirectoryExtension;
import org.neo4j.test.utils.TestDirectory;

@TestDirectoryExtension
@RandomSupportExtension
class BlockStorageTest {

    private static final int ENTRY_COUNT = 4;

    @Inject
    TestDirectory directory;

    @Inject
    RandomSupport random;

    private Path file;
    private FileSystemAbstraction fileSystem;
    private SimpleLongLayout layout;

    @BeforeEach
    void setup() {
        file = directory.file("block");
        fileSystem = directory.getFileSystem();
        layout = SimpleLongLayout.longLayout()
                .withFixedSize(random.nextBoolean())
                .withKeyPadding(random.nextInt(10))
                .build();
    }

    @Test
    void shouldCreateAndCloseTheBlockFile() throws IOException {
        // given
        assertFalse(fileSystem.fileExists(file));
        try (BlockStorage<MutableLong, MutableLong> ignored = new BlockStorage<>(
                layout,
                heapBufferFactory(100),
                fileSystem,
                file,
                NO_MONITOR,
                INSTANCE,
                false,
                MIN_MERGE_READ_BUFFER_SIZE)) {
            // then
            assertTrue(fileSystem.fileExists(file));
        }
    }

    @Test
    void shouldAddSingleEntryInLastBlock() throws IOException {
        // given
        TrackingMonitor monitor = new TrackingMonitor();
        int blockSize = 100;
        MutableLong key = new MutableLong(10);
        MutableLong value = new MutableLong(20);
        try (BlockStorage<MutableLong, MutableLong> storage = new BlockStorage<>(
                layout,
                heapBufferFactory(blockSize),
                fileSystem,
                file,
                monitor,
                INSTANCE,
                false,
                MIN_MERGE_READ_BUFFER_SIZE)) {
            // when
            storage.add(key, value);
            storage.doneAdding();

            // then
            assertEquals(1, monitor.blockFlushedCallCount);
            assertEquals(1, monitor.lastKeyCount);
            assertEquals(BlockStorage.BLOCK_HEADER_SIZE + monitor.totalEntrySize, monitor.lastNumberOfBytes);
            assertEquals(blockSize, monitor.lastPositionAfterFlush);
            assertThat(monitor.lastNumberOfBytes).isLessThan(blockSize);
            assertContents(layout, storage, singletonList(singletonList(new BlockEntry<>(key, value))));
        }
    }

    @Test
    void shouldSortAndAddMultipleEntriesInLastBlock() throws IOException {
        // given
        TrackingMonitor monitor = new TrackingMonitor();
        int blockSize = 1_000;
        List<BlockEntry<MutableLong, MutableLong>> expected = new ArrayList<>();
        try (BlockStorage<MutableLong, MutableLong> storage = new BlockStorage<>(
                layout,
                heapBufferFactory(blockSize),
                fileSystem,
                file,
                monitor,
                INSTANCE,
                false,
                MIN_MERGE_READ_BUFFER_SIZE)) {
            // when
            for (int i = 0; i < 10; i++) {
                long keyNumber = random.nextLong(10_000_000);
                MutableLong key = new MutableLong(keyNumber);
                MutableLong value = new MutableLong(i);
                storage.add(key, value);
                expected.add(new BlockEntry<>(key, value));
            }
            storage.doneAdding();

            // then
            sort(expected);
            assertContents(layout, storage, singletonList(expected));
        }
    }

    @Test
    void shouldSortAndAddMultipleEntriesInMultipleBlocks() throws IOException {
        // given
        TrackingMonitor monitor = new TrackingMonitor();
        int blockSize = 1_000;
        try (BlockStorage<MutableLong, MutableLong> storage = new BlockStorage<>(
                layout,
                heapBufferFactory(blockSize),
                fileSystem,
                file,
                monitor,
                INSTANCE,
                false,
                MIN_MERGE_READ_BUFFER_SIZE)) {
            // when
            List<List<BlockEntry<MutableLong, MutableLong>>> expectedBlocks =
                    addACoupleOfBlocksOfEntries(monitor, storage, 3);

            // then
            assertContents(layout, storage, expectedBlocks);
        }
    }

    @Test
    void shouldMergeWhenEmpty() throws IOException {
        // given
        TrackingMonitor monitor = new TrackingMonitor();
        int blockSize = 1_000;
        try (BlockStorage<MutableLong, MutableLong> storage = new BlockStorage<>(
                layout,
                heapBufferFactory(blockSize),
                fileSystem,
                file,
                monitor,
                INSTANCE,
                false,
                MIN_MERGE_READ_BUFFER_SIZE)) {
            // when
            storage.merge(randomMergeFactor(), NOT_CANCELLABLE);

            // then
            assertEquals(0, monitor.mergeIterationCallCount);
            assertContents(layout, storage, emptyList());
        }
    }

    @Test
    void shouldMergeSingleBlock() throws IOException {
        // given
        TrackingMonitor monitor = new TrackingMonitor();
        int blockSize = 1_000;
        try (BlockStorage<MutableLong, MutableLong> storage = new BlockStorage<>(
                layout,
                heapBufferFactory(blockSize),
                fileSystem,
                file,
                monitor,
                INSTANCE,
                false,
                MIN_MERGE_READ_BUFFER_SIZE)) {
            List<List<BlockEntry<MutableLong, MutableLong>>> expectedBlocks = singletonList(addEntries(storage));
            storage.doneAdding();

            // when
            storage.merge(randomMergeFactor(), NOT_CANCELLABLE);

            // then
            assertEquals(0, monitor.mergeIterationCallCount);
            assertContents(layout, storage, expectedBlocks);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void shouldMergeMultipleBlocks(boolean legacyMerge) throws IOException {
        // given
        TrackingMonitor monitor = new TrackingMonitor();
        int blockSize = 1_000;
        try (BlockStorage<MutableLong, MutableLong> storage = new BlockStorage<>(
                layout,
                heapBufferFactory(blockSize),
                fileSystem,
                file,
                monitor,
                INSTANCE,
                legacyMerge,
                MIN_MERGE_READ_BUFFER_SIZE)) {
            int numberOfBlocks = random.nextInt(100) + 2;
            List<List<BlockEntry<MutableLong, MutableLong>>> expectedBlocks =
                    addACoupleOfBlocksOfEntries(monitor, storage, numberOfBlocks);
            storage.doneAdding();

            // when
            storage.merge(randomMergeFactor(), NOT_CANCELLABLE);

            // then
            assertContents(layout, storage, asOneBigBlock(expectedBlocks));
            assertThat(monitor.totalEntriesToMerge).isGreaterThanOrEqualTo(monitor.entryAddedCallCount);
            assertEquals(monitor.totalEntriesToMerge, monitor.entriesMerged);
        }
    }

    @Test
    void shouldOnlyLeaveSingleFileAfterMerge() throws IOException {
        TrackingMonitor monitor = new TrackingMonitor();
        int blockSize = 1_000;
        try (BlockStorage<MutableLong, MutableLong> storage = new BlockStorage<>(
                layout,
                heapBufferFactory(blockSize),
                fileSystem,
                file,
                monitor,
                INSTANCE,
                false,
                MIN_MERGE_READ_BUFFER_SIZE)) {
            int numberOfBlocks = random.nextInt(100) + 2;
            addACoupleOfBlocksOfEntries(monitor, storage, numberOfBlocks);
            storage.doneAdding();

            // when
            storage.merge(2, NOT_CANCELLABLE);

            // then
            Path[] files = fileSystem.listFiles(directory.homePath());
            assertEquals(1, files.length, "Expected only a single file to exist after merge.");
        }
    }

    @Test
    void shouldNotAcceptAddedEntriesAfterDoneAdding() throws IOException {
        // given
        try (BlockStorage<MutableLong, MutableLong> storage = new BlockStorage<>(
                layout,
                heapBufferFactory(100),
                fileSystem,
                file,
                NO_MONITOR,
                INSTANCE,
                false,
                MIN_MERGE_READ_BUFFER_SIZE)) {
            // when
            storage.doneAdding();

            // then
            assertThrows(IllegalStateException.class, () -> storage.add(new MutableLong(0), new MutableLong(1)));
        }
    }

    @Test
    void shouldNotFlushAnythingOnEmptyBufferInDoneAdding() throws IOException {
        // given
        TrackingMonitor monitor = new TrackingMonitor();
        try (BlockStorage<MutableLong, MutableLong> storage = new BlockStorage<>(
                layout,
                heapBufferFactory(100),
                fileSystem,
                file,
                monitor,
                INSTANCE,
                false,
                MIN_MERGE_READ_BUFFER_SIZE)) {
            // when
            storage.doneAdding();

            // then
            assertEquals(0, monitor.blockFlushedCallCount);
        }
    }

    @Test
    void shouldNoticeCancelRequest() throws IOException, ExecutionException, InterruptedException {
        // given
        Barrier.Control barrier = new Barrier.Control();
        TrackingMonitor monitor = new TrackingMonitor() {
            @Override
            public void mergedBlocks(long resultingBlockSize, long resultingEntryCount, long numberOfBlocks) {
                super.mergedBlocks(resultingBlockSize, resultingEntryCount, numberOfBlocks);
                barrier.reached();
            }
        };
        int blocks = 10;
        int mergeFactor = 2;
        MutableLongSet uniqueKeys = new LongHashSet();
        AtomicBoolean cancelled = new AtomicBoolean();
        try (BlockStorage<MutableLong, MutableLong> storage = new BlockStorage<>(
                        layout,
                        heapBufferFactory(100),
                        fileSystem,
                        file,
                        monitor,
                        INSTANCE,
                        false,
                        MIN_MERGE_READ_BUFFER_SIZE);
                OtherThreadExecutor t2 = new OtherThreadExecutor("T2")) {
            while (monitor.blockFlushedCallCount < blocks) {
                storage.add(uniqueKey(uniqueKeys), new MutableLong());
            }
            storage.doneAdding();

            // when starting to merge
            Future<Object> merge = t2.executeDontWait(command(() -> storage.merge(mergeFactor, cancelled::get)));
            barrier.awaitUninterruptibly();
            // one merge iteration have now been done, set the cancellation flag
            cancelled.set(true);
            barrier.release();
            merge.get();
        }

        // then there should not be any more merge iterations done, i.e. merge was cancelled
        assertEquals(1, monitor.mergeIterationCallCount);
    }

    @Test
    void shouldCalculateCorrectNumberOfEntriesToWriteDuringMerge() {
        // when
        long entryCountForOneBlock = BlockStorage.calculateNumberOfEntriesWrittenDuringMerges(100, 1, 2, 1, 1);
        long entryCountForMergeFactorBlocks = BlockStorage.calculateNumberOfEntriesWrittenDuringMerges(100, 4, 4, 1, 1);
        long entryCountForMoreThanMergeFactorBlocks =
                BlockStorage.calculateNumberOfEntriesWrittenDuringMerges(100, 5, 4, 1, 1);
        long entryCountForThreeFactorsMergeFactorBlocks =
                BlockStorage.calculateNumberOfEntriesWrittenDuringMerges(100, 4 * 4 * 4 - 3, 4, 1, 1);

        // then
        assertEquals(0, entryCountForOneBlock);
        assertEquals(100, entryCountForMergeFactorBlocks);
        assertEquals(200, entryCountForMoreThanMergeFactorBlocks);
        assertEquals(300, entryCountForThreeFactorsMergeFactorBlocks);
    }

    @Test
    void shouldMergeMoreBlocksThanMergeFactorInOnePassWithSlicedReadBuffers() throws IOException {
        // given 2 read buffers of 1000 bytes, which fit 2 * (1000 / 64) = 30 read buffers of at least 64 bytes
        TrackingMonitor monitor = new TrackingMonitor();
        int blockSize = 1_000;
        int mergeFactor = 2;
        try (BlockStorage<MutableLong, MutableLong> storage = new BlockStorage<>(
                layout, heapBufferFactory(blockSize), fileSystem, file, monitor, INSTANCE, false, 64)) {
            int numberOfBlocks = random.nextInt(3, 31);
            List<List<BlockEntry<MutableLong, MutableLong>>> expectedBlocks =
                    addACoupleOfBlocksOfEntries(monitor, storage, numberOfBlocks);

            // when
            storage.merge(mergeFactor, NOT_CANCELLABLE);

            // then
            assertContents(layout, storage, asOneBigBlock(expectedBlocks));
            assertEquals(1, monitor.mergeIterationCallCount);
            assertEquals(1, monitor.mergedBlocksCallCount);
            assertEquals(numberOfBlocks, monitor.lastNumberOfBlocksBefore);
            assertEquals(1, monitor.lastNumberOfBlocksAfter);
            assertEquals(monitor.entryAddedCallCount, monitor.totalEntriesToMerge);
            assertEquals(monitor.totalEntriesToMerge, monitor.entriesMerged);
        }
    }

    @Test
    void shouldMergeInMorePassesWhenBlocksDoNotFitTheSmallestReadBuffers() throws IOException {
        // given 2 read buffers of 1000 bytes, which fit at most 30 read buffers of at least 64 bytes
        TrackingMonitor monitor = new TrackingMonitor();
        int blockSize = 1_000;
        int mergeFactor = 2;
        try (BlockStorage<MutableLong, MutableLong> storage = new BlockStorage<>(
                layout, heapBufferFactory(blockSize), fileSystem, file, monitor, INSTANCE, false, 64)) {
            int numberOfBlocks = random.nextInt(31, 200);
            List<List<BlockEntry<MutableLong, MutableLong>>> expectedBlocks =
                    addACoupleOfBlocksOfEntries(monitor, storage, numberOfBlocks);

            // when
            storage.merge(mergeFactor, NOT_CANCELLABLE);

            // then
            assertContents(layout, storage, asOneBigBlock(expectedBlocks));
            assertEquals(2, monitor.mergeIterationCallCount);
            assertEquals(1, monitor.lastNumberOfBlocksAfter);
            assertThat(monitor.lastNumberOfBlocksBefore).isBetween(2L, 7L);
            assertEquals(2 * monitor.entryAddedCallCount, monitor.totalEntriesToMerge);
            assertEquals(monitor.totalEntriesToMerge, monitor.entriesMerged);
        }
    }

    @Test
    void shouldMergeMergeFactorBlocksAtATimeWithTheLegacyMerger() throws IOException {
        TrackingMonitor monitor = new TrackingMonitor();
        int blockSize = 1_000;
        int mergeFactor = 2;
        try (BlockStorage<MutableLong, MutableLong> storage = new BlockStorage<>(
                layout, heapBufferFactory(blockSize), fileSystem, file, monitor, INSTANCE, true, 64)) {
            List<List<BlockEntry<MutableLong, MutableLong>>> expectedBlocks =
                    addACoupleOfBlocksOfEntries(monitor, storage, 8);

            // when
            storage.merge(mergeFactor, NOT_CANCELLABLE);

            // then
            assertContents(layout, storage, asOneBigBlock(expectedBlocks));
            assertEquals(3, monitor.mergeIterationCallCount);
            assertEquals(3 * monitor.entryAddedCallCount, monitor.totalEntriesToMerge);
            assertEquals(monitor.totalEntriesToMerge, monitor.entriesMerged);
        }
    }

    @Test
    void shouldMergeEntriesLargerThanTheSmallestReadBuffer() throws IOException {
        // given entries of 120 bytes and a smallest read buffer of 16 bytes
        layout = SimpleLongLayout.longLayout().withKeyPadding(100).build();
        TrackingMonitor monitor = new TrackingMonitor();
        int blockSize = 1_000;
        int mergeFactor = 2;
        try (BlockStorage<MutableLong, MutableLong> storage = new BlockStorage<>(
                layout, heapBufferFactory(blockSize), fileSystem, file, monitor, INSTANCE, false, 16)) {
            List<List<BlockEntry<MutableLong, MutableLong>>> expectedBlocks =
                    addACoupleOfBlocksOfEntries(monitor, storage, 30);
            assertEquals(120, monitor.lastEntrySize);

            // when
            storage.merge(mergeFactor, NOT_CANCELLABLE);

            // then the read buffers fit an entry, i.e. at most 2 * (1000 / 120) = 16 blocks are merged at a time
            assertContents(layout, storage, asOneBigBlock(expectedBlocks));
            assertEquals(2, monitor.mergeIterationCallCount);
            assertEquals(2 * monitor.entryAddedCallCount, monitor.totalEntriesToMerge);
            assertEquals(monitor.totalEntriesToMerge, monitor.entriesMerged);
        }
    }

    @Test
    void shouldMergeWithReadBuffersThatFitASingleLargeEntry() throws IOException {
        // given entries of 20 bytes, except a single one of 320 bytes somewhere, and a smallest read buffer of 16 bytes
        SimpleByteArrayLayout byteArrayLayout = new SimpleByteArrayLayout();
        TrackingMonitor monitor = new TrackingMonitor();
        int blockSize = 1_000;
        int mergeFactor = 2;
        int numberOfBlocks = 20;
        List<BlockEntry<RawBytes, RawBytes>> expected = new ArrayList<>();
        try (BlockStorage<RawBytes, RawBytes> storage = new BlockStorage<>(
                byteArrayLayout, heapBufferFactory(blockSize), fileSystem, file, monitor, INSTANCE, false, 16)) {
            MutableLongSet uniqueKeys = LongSets.mutable.empty();
            int largeEntryIndex = random.nextInt(numberOfBlocks * blockSize / 20 - 100);
            while (monitor.blockFlushedCallCount < numberOfBlocks - 1) {
                int keySize = expected.size() == largeEntryIndex ? 308 : Long.BYTES;
                RawBytes key = new RawBytes(ByteBuffer.allocate(keySize)
                        .putLong(uniqueKey(uniqueKeys).longValue())
                        .array());
                RawBytes value = new RawBytes(ByteBuffer.allocate(Long.BYTES)
                        .putLong(random.nextLong())
                        .array());
                storage.add(key, value);
                expected.add(new BlockEntry<>(key, value));
            }
            storage.doneAdding();
            assertEquals(numberOfBlocks, monitor.blockFlushedCallCount);

            // when
            storage.merge(mergeFactor, NOT_CANCELLABLE);

            // then the read buffers fit the large entry, i.e. at most 2 * (1000 / 320) = 6 blocks are merged at a time,
            // where 2 * (1000 / 16) = 124 would have merged all blocks in one pass
            expected.sort((e0, e1) -> byteArrayLayout.compare(e0.key(), e1.key()));
            try (BlockReader<RawBytes, RawBytes> reader = storage.reader(false);
                    BlockEntryReader<RawBytes, RawBytes> block =
                            reader.nextBlock(new HeapScopedBuffer(1024, ByteOrder.LITTLE_ENDIAN, INSTANCE))) {
                assertEquals(expected.size(), block.entryCount());
                for (BlockEntry<RawBytes, RawBytes> expectedEntry : expected) {
                    assertTrue(block.next());
                    assertEquals(0, byteArrayLayout.compare(expectedEntry.key(), block.key()));
                    assertEquals(expectedEntry.value(), block.value());
                }
                assertFalse(block.next());
                assertNull(reader.nextBlock(new HeapScopedBuffer(1024, ByteOrder.LITTLE_ENDIAN, INSTANCE)));
            }
            assertEquals(2, monitor.mergeIterationCallCount);
            assertEquals(2 * monitor.entryAddedCallCount, monitor.totalEntriesToMerge);
            assertEquals(monitor.totalEntriesToMerge, monitor.entriesMerged);
        }
    }

    @Test
    void shouldMergeRandomNumberOfBlocksWithRandomReadBufferSizes() throws IOException {
        TrackingMonitor monitor = new TrackingMonitor();
        int blockSize = random.nextInt(200, 2_000);
        int mergeFactor = randomMergeFactor();
        int minReadBufferSize = random.nextInt(1, blockSize + 100);
        try (BlockStorage<MutableLong, MutableLong> storage = new BlockStorage<>(
                layout,
                heapBufferFactory(blockSize),
                fileSystem,
                file,
                monitor,
                INSTANCE,
                random.nextBoolean(),
                minReadBufferSize)) {
            int numberOfBlocks = random.nextInt(100) + 2;
            List<List<BlockEntry<MutableLong, MutableLong>>> expectedBlocks =
                    addACoupleOfBlocksOfEntries(monitor, storage, numberOfBlocks);

            // when
            storage.merge(mergeFactor, NOT_CANCELLABLE);

            // then
            assertContents(layout, storage, asOneBigBlock(expectedBlocks));
            assertThat(monitor.totalEntriesToMerge).isGreaterThanOrEqualTo(monitor.entryAddedCallCount);
            assertEquals(monitor.totalEntriesToMerge, monitor.entriesMerged);
            assertEquals(monitor.totalEntriesToMerge / monitor.entryAddedCallCount, monitor.mergeIterationCallCount);
        }
    }

    @Test
    void shouldReleaseMergeBuffersAfterMerge() throws IOException {
        LocalMemoryTracker memoryTracker = new LocalMemoryTracker();
        TrackingMonitor monitor = new TrackingMonitor();
        int blockSize = 1_000;
        int mergeFactor = 2;
        try (BlockStorage<MutableLong, MutableLong> storage = new BlockStorage<>(
                layout, heapBufferFactory(blockSize), fileSystem, file, monitor, memoryTracker, false, 64)) {
            List<List<BlockEntry<MutableLong, MutableLong>>> expectedBlocks =
                    addACoupleOfBlocksOfEntries(monitor, storage, 20);
            long heapBeforeMerge = memoryTracker.estimatedHeapMemory();

            // when
            storage.merge(mergeFactor, NOT_CANCELLABLE);

            // then the 20 blocks were read with slices of the 2 read buffers, next to the write buffer
            assertEquals(1, monitor.mergeIterationCallCount);
            assertEquals(heapBeforeMerge, memoryTracker.estimatedHeapMemory());
            assertEquals(heapBeforeMerge + (mergeFactor + 1L) * blockSize, memoryTracker.heapHighWaterMark());
            assertContents(layout, storage, asOneBigBlock(expectedBlocks));
        }
    }

    @Test
    void shouldPlanMergeOfFewerBlocksThanMergeFactorWithWholeBuffers() {
        int mebi = (int) mebiBytes(1);
        assertEquals(new BlockStorage.MergePlan(8, mebi), BlockStorage.planMerge(2, 8, mebi, (int) kibiBytes(8)));
        assertEquals(new BlockStorage.MergePlan(8, mebi), BlockStorage.planMerge(8, 8, mebi, (int) kibiBytes(8)));
        // a smallest read buffer as large as the buffers leaves them whole
        assertEquals(new BlockStorage.MergePlan(8, mebi), BlockStorage.planMerge(1_000, 8, mebi, mebi));
        assertEquals(new BlockStorage.MergePlan(8, mebi), BlockStorage.planMerge(1_000, 8, mebi, 2 * mebi));
    }

    @Test
    void shouldPlanMergeOfMoreBlocksThanMergeFactorInOnePass() {
        int mebi = (int) mebiBytes(1);
        int minReadBufferSize = (int) kibiBytes(8);
        for (long blocks : new long[] {9, 14, 211, 880, 1024}) {
            BlockStorage.MergePlan plan = BlockStorage.planMerge(blocks, 8, mebi, minReadBufferSize);
            assertThat(plan.fanIn()).isGreaterThanOrEqualTo((int) blocks);
            assertThat(plan.readBufferSize()).isGreaterThanOrEqualTo(minReadBufferSize);
            assertThat((long) plan.fanIn() * plan.readBufferSize()).isLessThanOrEqualTo(8L * mebi);
            assertEquals(
                    1, BlockStorage.calculateNumberOfEntriesWrittenDuringMerges(1, blocks, 8, mebi, minReadBufferSize));
        }
        assertEquals(
                new BlockStorage.MergePlan(880, mebi / 110), BlockStorage.planMerge(880, 8, mebi, minReadBufferSize));
    }

    @Test
    void shouldPlanMergeOfBlocksThatDoNotFitTheSmallestReadBuffersInMorePasses() {
        int mebi = (int) mebiBytes(1);
        int minReadBufferSize = (int) kibiBytes(8);
        // 8 buffers of 128 slices of 8 KiB fit 1024 blocks, 2000 blocks are merged 1000 at a time
        BlockStorage.MergePlan plan = BlockStorage.planMerge(2_000, 8, mebi, minReadBufferSize);
        assertEquals(new BlockStorage.MergePlan(1_000, mebi / 125), plan);
        assertEquals(
                200, BlockStorage.calculateNumberOfEntriesWrittenDuringMerges(100, 2_000, 8, mebi, minReadBufferSize));
        assertEquals(
                300,
                BlockStorage.calculateNumberOfEntriesWrittenDuringMerges(
                        100, 1024 * 1024 + 1, 8, mebi, minReadBufferSize));
    }

    @Test
    void shouldShareOneBlockStorageWithMultipleThreads() throws IOException {
        try (BlockStorage<MutableLong, MutableLong> storage = new BlockStorage<>(
                layout,
                heapBufferFactory(100),
                fileSystem,
                file,
                NO_MONITOR,
                INSTANCE,
                false,
                MIN_MERGE_READ_BUFFER_SIZE)) {
            // given concurrent additions
            Race addRace = new Race();
            int numContestants = 4;
            List<List<BlockEntry<MutableLong, MutableLong>>> expected =
                    Collections.synchronizedList(new ArrayList<>(numContestants));
            addRace.addContestants(
                    numContestants,
                    contestantId -> throwing(() -> {
                        int count = 1_000;
                        List<BlockEntry<MutableLong, MutableLong>> threadExpected = new ArrayList<>(count);
                        for (int i = 0, dataId = contestantId; i < count; i++, dataId += numContestants) {
                            MutableLong key = new MutableLong(dataId);
                            MutableLong value = new MutableLong(dataId);
                            storage.add(key, value);
                            threadExpected.add(new BlockEntry<>(key, value));
                        }
                        expected.add(threadExpected);
                    }));
            addRace.goUnchecked();
            storage.doneAdding();

            // when
            storage.merge(4, NOT_CANCELLABLE);

            // then
            List<BlockEntry<MutableLong, MutableLong>> mergedExpected = new ArrayList<>();
            for (List<BlockEntry<MutableLong, MutableLong>> threadExpected : expected) {
                mergedExpected.addAll(threadExpected);
            }
            mergedExpected.sort((o1, o2) -> layout.compare(o1.key(), o2.key()));
            assertContents(layout, storage, Collections.singletonList(mergedExpected));
        }
    }

    private static Iterable<List<BlockEntry<MutableLong, MutableLong>>> asOneBigBlock(
            List<List<BlockEntry<MutableLong, MutableLong>>> expectedBlocks) {
        List<BlockEntry<MutableLong, MutableLong>> all = new ArrayList<>();
        for (List<BlockEntry<MutableLong, MutableLong>> expectedBlock : expectedBlocks) {
            all.addAll(expectedBlock);
        }
        sort(all);
        return singletonList(all);
    }

    private int randomMergeFactor() {
        return random.nextInt(2, 8);
    }

    private List<BlockEntry<MutableLong, MutableLong>> addEntries(BlockStorage<MutableLong, MutableLong> storage)
            throws IOException {
        MutableLongSet uniqueKeys = LongSets.mutable.empty();
        List<BlockEntry<MutableLong, MutableLong>> entries = new ArrayList<>();
        for (int i = 0; i < ENTRY_COUNT; i++) {
            MutableLong key = uniqueKey(uniqueKeys);
            MutableLong value = new MutableLong(random.nextLong(10_000_000));
            storage.add(key, value);
            entries.add(new BlockEntry<>(key, value));
        }
        sort(entries);
        return entries;
    }

    private List<List<BlockEntry<MutableLong, MutableLong>>> addACoupleOfBlocksOfEntries(
            TrackingMonitor monitor, BlockStorage<MutableLong, MutableLong> storage, int numberOfBlocks)
            throws IOException {
        assert numberOfBlocks != 1;

        MutableLongSet uniqueKeys = LongSets.mutable.empty();
        List<List<BlockEntry<MutableLong, MutableLong>>> expected = new ArrayList<>();
        List<BlockEntry<MutableLong, MutableLong>> currentExpected = new ArrayList<>();
        long currentBlock = 0;
        while (monitor.blockFlushedCallCount < numberOfBlocks - 1) {
            MutableLong key = uniqueKey(uniqueKeys);
            MutableLong value = new MutableLong(random.nextLong(10_000_000));

            storage.add(key, value);
            if (monitor.blockFlushedCallCount > currentBlock) {
                sort(currentExpected);
                expected.add(currentExpected);
                currentExpected = new ArrayList<>();
                currentBlock = monitor.blockFlushedCallCount;
            }
            currentExpected.add(new BlockEntry<>(key, value));
        }
        storage.doneAdding();
        if (!currentExpected.isEmpty()) {
            expected.add(currentExpected);
        }
        return expected;
    }

    private MutableLong uniqueKey(MutableLongSet uniqueKeys) {
        MutableLong key;
        do {
            key = new MutableLong(random.nextLong(10_000_000));
        } while (!uniqueKeys.add(key.longValue()));
        return key;
    }

    private static void sort(List<BlockEntry<MutableLong, MutableLong>> entries) {
        entries.sort(comparingLong(p -> p.key().longValue()));
    }

    private static void assertContents(
            SimpleLongLayout layout,
            BlockStorage<MutableLong, MutableLong> storage,
            Iterable<List<BlockEntry<MutableLong, MutableLong>>> expectedBlocks)
            throws IOException {
        try (BlockReader<MutableLong, MutableLong> reader = storage.reader(false)) {
            for (List<BlockEntry<MutableLong, MutableLong>> expectedBlock : expectedBlocks) {
                try (BlockEntryReader<MutableLong, MutableLong> block =
                        reader.nextBlock(new HeapScopedBuffer(1024, ByteOrder.LITTLE_ENDIAN, INSTANCE))) {
                    assertNotNull(block);
                    assertEquals(expectedBlock.size(), block.entryCount());
                    for (BlockEntry<MutableLong, MutableLong> expectedEntry : expectedBlock) {
                        assertTrue(block.next());
                        assertEquals(0, layout.compare(expectedEntry.key(), block.key()));
                        assertEquals(expectedEntry.value(), block.value());
                    }
                }
            }
        }
    }

    private static class TrackingMonitor extends BlockStorage.Monitor.Adapter {
        // For entryAdded
        long entryAddedCallCount;
        int lastEntrySize;
        long totalEntrySize;

        // For blockFlushed
        int blockFlushedCallCount;
        long lastKeyCount;
        int lastNumberOfBytes;
        long lastPositionAfterFlush;

        // For mergeIteration
        int mergeIterationCallCount;
        int mergedBlocksCallCount;
        long lastNumberOfBlocksBefore;
        long lastNumberOfBlocksAfter;

        // For mergeStarted
        long totalEntriesToMerge;
        long entriesMerged;

        @Override
        public void entryAdded(int entrySize) {
            entryAddedCallCount++;
            lastEntrySize = entrySize;
            totalEntrySize += entrySize;
        }

        @Override
        public void blockFlushed(long keyCount, int numberOfBytes, long positionAfterFlush) {
            blockFlushedCallCount++;
            lastKeyCount = keyCount;
            lastNumberOfBytes = numberOfBytes;
            lastPositionAfterFlush = positionAfterFlush;
        }

        @Override
        public void mergeIterationFinished(long numberOfBlocksBefore, long numberOfBlocksAfter) {
            mergeIterationCallCount++;
            lastNumberOfBlocksBefore = numberOfBlocksBefore;
            lastNumberOfBlocksAfter = numberOfBlocksAfter;
        }

        @Override
        public void mergedBlocks(long resultingBlockSize, long resultingEntryCount, long numberOfBlocks) {
            mergedBlocksCallCount++;
        }

        @Override
        public void mergeStarted(long entryCount, long totalEntriesToWriteDuringMerge) {
            this.totalEntriesToMerge = totalEntriesToWriteDuringMerge;
        }

        @Override
        public void entriesMerged(int entries) {
            entriesMerged += entries;
        }
    }
}
