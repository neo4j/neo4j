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

import static java.lang.Math.ceilDiv;
import static org.neo4j.io.ByteUnit.kibiBytes;
import static org.neo4j.kernel.impl.index.schema.BlockStorage.Cancellation.NOT_CANCELLABLE;

import java.io.Closeable;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.Collection;
import java.util.Comparator;
import java.util.function.IntConsumer;
import org.eclipse.collections.api.list.MutableList;
import org.eclipse.collections.impl.factory.Lists;
import org.neo4j.index.internal.gbptree.Layout;
import org.neo4j.io.IOUtils;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.fs.ReadAheadChannel;
import org.neo4j.io.fs.StoreChannel;
import org.neo4j.io.memory.ByteBufferFactory;
import org.neo4j.io.memory.ByteBufferFactory.Allocator;
import org.neo4j.io.memory.ScopedBuffer;
import org.neo4j.io.pagecache.ByteArrayPageCursor;
import org.neo4j.io.pagecache.PageCursor;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.util.Preconditions;

/**
 * Transforms an unordered stream of key-value pairs ({@link BlockEntry}) to an ordered one. It does so in two phases:
 * 1. ADD: Entries are added through {@link #add(KEY, VALUE)}. Those entries are buffered in memory until there are enough of them to fill up a Block.
 * At that point they are sorted and flushed out to a file. This file will eventually contain multiple Blocks that each contain many entries in sorted order.
 * When there are no more entries to add {@link #doneAdding()} is called and the last Block is flushed to file.
 * 2. MERGE: By calling {@link #merge(int, Cancellation)} (after {@link #doneAdding()} has been called) the multiple Blocks are merge joined into a new file
 * resulting in larger blocks of sorted entries. Those larger blocks are then merge joined back to the original file. Merging continues in this ping pong
 * fashion until there is only a single large block in the resulting file. The entries are now ready to be read in sorted order,
 * call {@link #reader(boolean)}.
 */
class BlockStorage<KEY, VALUE> implements Closeable {
    static final int BLOCK_HEADER_SIZE = Long.BYTES // blockSize
            + Long.BYTES; // entryCount
    static final int MIN_MERGE_READ_BUFFER_SIZE = (int) kibiBytes(8);

    private final Layout<KEY, VALUE> layout;
    private final FileSystemAbstraction fs;
    private final MutableList<BlockEntry<KEY, VALUE>> bufferedEntries;
    private final Comparator<BlockEntry<KEY, VALUE>> comparator;
    private final StoreChannel storeChannel;
    private final Monitor monitor;
    private final int blockSize;
    private final MemoryTracker memoryTracker;
    private final ByteBufferFactory bufferFactory;
    private final Path blockFile;
    private final boolean legacyMerge;
    private final int minMergeReadBufferSize;
    private final boolean sampleFinalBlock;
    // The samples of the last block written, which are those of the final block once merged into one
    private BlockEntrySamples<KEY> samples;
    private long numberOfBlocksInCurrentFile;
    private int maxEntrySize;
    private int currentBufferSize;
    private boolean doneAdding;
    private long entryCount;

    BlockStorage(
            Layout<KEY, VALUE> layout,
            ByteBufferFactory bufferFactory,
            FileSystemAbstraction fs,
            Path blockFile,
            Monitor monitor,
            MemoryTracker memoryTracker,
            boolean legacyMerge,
            int minMergeReadBufferSize)
            throws IOException {
        this(layout, bufferFactory, fs, blockFile, monitor, memoryTracker, legacyMerge, minMergeReadBufferSize, false);
    }

    /**
     * @param sampleFinalBlock whether to keep {@link BlockEntrySamples} of the single block the entries end up in, so that
     * it can be read in key ranges, see {@link #rangeReader(ByteBuffer, Object, Object)}.
     */
    BlockStorage(
            Layout<KEY, VALUE> layout,
            ByteBufferFactory bufferFactory,
            FileSystemAbstraction fs,
            Path blockFile,
            Monitor monitor,
            MemoryTracker memoryTracker,
            boolean legacyMerge,
            int minMergeReadBufferSize,
            boolean sampleFinalBlock)
            throws IOException {
        this.layout = layout;
        this.sampleFinalBlock = sampleFinalBlock;
        this.minMergeReadBufferSize = minMergeReadBufferSize;
        this.legacyMerge = legacyMerge;
        this.fs = fs;
        this.blockFile = blockFile;
        this.monitor = monitor;
        this.blockSize = bufferFactory.bufferSize();
        this.memoryTracker = memoryTracker;
        this.bufferedEntries = Lists.mutable.empty();
        this.bufferFactory = bufferFactory;
        this.comparator = (e0, e1) -> layout.compare(e0.key(), e1.key());
        this.storeChannel = fs.write(blockFile);
        resetBufferedEntries();
    }

    synchronized void add(KEY key, VALUE value) throws IOException {
        Preconditions.checkState(!doneAdding, "Cannot add more after done adding");
        internalAdd(key, value);
    }

    synchronized void addAll(Collection<BlockEntry<KEY, VALUE>> entries) throws IOException {
        Preconditions.checkState(!doneAdding, "Cannot add more after done adding");
        for (BlockEntry<KEY, VALUE> entry : entries) {
            internalAdd(entry.key(), entry.value());
        }
    }

    private void internalAdd(KEY key, VALUE value) throws IOException {
        int entrySize = BlockEntry.entrySize(layout, key, value);

        if (currentBufferSize + entrySize > blockSize) {
            flushAndResetBufferWithoutSamples();
        }

        bufferedEntries.add(new BlockEntry<>(key, value));
        currentBufferSize += entrySize;
        maxEntrySize = Math.max(maxEntrySize, entrySize);
        monitor.entryAdded(entrySize);
    }

    synchronized void doneAdding() throws IOException {
        if (doneAdding) {
            return;
        }

        if (!bufferedEntries.isEmpty()) {
            flushAndResetBufferWithoutSamples();
        }
        doneAdding = true;
        storeChannel.close();
    }

    private void resetBufferedEntries() {
        bufferedEntries.clear();
        currentBufferSize = BLOCK_HEADER_SIZE;
    }

    private void flushAndResetBufferWithoutSamples() throws IOException {
        bufferedEntries.sortThis(comparator);

        ListBasedBlockEntryCursor<KEY, VALUE> entries = new ListBasedBlockEntryCursor<>(bufferedEntries);
        ByteBuffer byteBuffer = bufferFactory.acquireThreadLocalBuffer(memoryTracker);
        try {
            writeBlock(
                    storeChannel,
                    entries,
                    blockSize,
                    bufferedEntries.size(),
                    NOT_CANCELLABLE,
                    count -> entryCount += count,
                    byteBuffer,
                    null);
        } finally {
            bufferFactory.releaseThreadLocalBuffer();
        }

        // Append to file
        monitor.blockFlushed(bufferedEntries.size(), currentBufferSize, storeChannel.position());
        resetBufferedEntries();
        numberOfBlocksInCurrentFile++;
    }

    /**
     * There are two files: sourceFile and targetFile. Blocks are merged, up to {@link MergePlan#fanIn()} at the time, from source to target.
     * When all blocks from source have been merged into a larger block one merge iteration is done and source and target are flipped.
     * As long as source contain more than a single block more merge iterations are needed and we start over again.
     * When source only contain a single block we are finished and the extra file is deleted and {@link #blockFile} contains the result with a single sorted
     * block.
     * <p>
     * See {@link #performSingleMerge(int, BlockReader, StoreChannel, Cancellation, ByteBuffer[], ByteBuffer, BlockEntrySamples)} for further details.
     *
     * @param mergeFactor number of read buffers of the block size to merge with, which is what bounds the memory used by a merge.
     * With fewer blocks than this every block gets a whole buffer.
     * @param cancellation Injected so that this merge can be cancelled, if an external request to do that comes in.
     * A cancelled merge will leave the same end state file/channel-wise, just not quite completed, which is fine because the merge
     * was cancelled meaning that the result will not be used for anything other than deletion.
     * @throws IOException If something goes wrong when reading from file.
     */
    void merge(int mergeFactor, Cancellation cancellation) throws IOException {
        int bufferSize = bufferFactory.bufferSize();
        int minReadBufferSize = minMergeReadBufferSize();
        monitor.mergeStarted(
                entryCount,
                calculateNumberOfEntriesWrittenDuringMerges(
                        entryCount, numberOfBlocksInCurrentFile, mergeFactor, bufferSize, minReadBufferSize));
        Path sourceFile = blockFile;
        Path tempFile = blockFile.resolveSibling(blockFile.getFileName() + ".b");
        Path targetFile = tempFile;

        try (Allocator mergeBufferAllocator = bufferFactory.newLocalAllocator();
                ScopedBuffer writeBuffer = mergeBufferAllocator.allocate(bufferSize, memoryTracker);
                CompositeScopedBuffer readBuffers =
                        new CompositeScopedBuffer(mergeFactor, bufferSize, mergeBufferAllocator, memoryTracker)) {
            while (numberOfBlocksInCurrentFile > 1) {
                // Perform one complete merge iteration, merging all blocks from source into target.
                // After this step, target will contain fewer blocks than source, but may need another merge iteration.
                MergePlan plan = planMerge(numberOfBlocksInCurrentFile, mergeFactor, bufferSize, minReadBufferSize);
                ByteBuffer[] blockBuffers = readBuffers.slice(plan.readBufferSize());
                boolean finalIteration = plan.fanIn() >= numberOfBlocksInCurrentFile;
                try (BlockReader<KEY, VALUE> reader = reader(sourceFile, false);
                        StoreChannel targetChannel = fs.write(targetFile)) {
                    long blocksMergedSoFar = 0;
                    long blocksInMergedFile = 0;
                    while (!cancellation.cancelled() && blocksMergedSoFar < numberOfBlocksInCurrentFile) {
                        blocksMergedSoFar += performSingleMerge(
                                plan.fanIn(),
                                reader,
                                targetChannel,
                                cancellation,
                                blockBuffers,
                                writeBuffer.getBuffer(),
                                newSamples(finalIteration));
                        blocksInMergedFile++;
                    }
                    numberOfBlocksInCurrentFile = blocksInMergedFile;
                    monitor.mergeIterationFinished(blocksMergedSoFar, blocksInMergedFile);
                }

                // Flip and restore the channels
                Path tmpSourceFile = sourceFile;
                sourceFile = targetFile;
                targetFile = tmpSourceFile;
            }
        } finally {
            if (sourceFile == blockFile) {
                fs.deleteFile(tempFile);
            } else {
                fs.deleteFile(blockFile);
                fs.renameFile(tempFile, blockFile);
            }
        }
        //noinspection resource
        if (sampleFinalBlock
                && numberOfBlocksInCurrentFile == 1
                && finalBlockSamples() == null
                && !cancellation.cancelled()) {
            sampleSingleBlock();
        }
    }

    /**
     * Samples the block of a storage which never needed merging, which is no larger than the block size.
     */
    private void sampleSingleBlock() throws IOException {
        @SuppressWarnings("resource")
        BlockEntrySamples<KEY> blockSamples = newSamples(true);
        if (blockSamples == null) {
            return;
        }

        try (Allocator allocator = bufferFactory.newLocalAllocator();
                ScopedBuffer buffer = allocator.allocate(minMergeReadBufferSize(), memoryTracker);
                BlockReader<KEY, VALUE> reader = reader(false);
                BlockEntryReader<KEY, VALUE> block = reader.nextBlock(buffer)) {
            blockSamples.expectEntries(block.entryCount());
            long position = BLOCK_HEADER_SIZE;
            long ordinal = 0;
            while (block.next()) {
                blockSamples.offer(block.key(), ordinal++, position);
                position += BlockEntry.entrySize(layout, block.key(), block.value());
            }
            blockSamples.completed(block.entryCount());
        }
    }

    private int minMergeReadBufferSize() {
        if (legacyMerge) {
            // The legacy merger scans all its sources for every entry, so it keeps merging mergeFactor blocks at a time
            return bufferFactory.bufferSize();
        }
        // A read buffer has to fit the block header, and one that fits the largest entry reads every entry in one go
        return Math.max(BLOCK_HEADER_SIZE, Math.max(minMergeReadBufferSize, maxEntrySize));
    }

    /**
     * How the blocks of one merge iteration are merged.
     *
     * @param fanIn the maximum number of blocks merged into one block.
     * @param readBufferSize the size of the read buffer of each merged block.
     */
    record MergePlan(int fanIn, int readBufferSize) {}

    /**
     * Plans one merge iteration over {@code numberOfBlocks} blocks, given {@code mergeFactor} read buffers of {@code bufferSize} each.
     */
    static MergePlan planMerge(long numberOfBlocks, int mergeFactor, int bufferSize, int minReadBufferSize) {
        int maxSlicesPerBuffer = Math.max(1, bufferSize / Math.max(1, minReadBufferSize));
        long maxFanIn = (long) mergeFactor * maxSlicesPerBuffer;
        long merges = ceilDiv(Math.max(1, numberOfBlocks), maxFanIn);
        long fanIn = ceilDiv(numberOfBlocks, merges);
        int slicesPerBuffer = (int) Math.max(1, ceilDiv(fanIn, mergeFactor));
        return new MergePlan(mergeFactor * slicesPerBuffer, bufferSize / slicesPerBuffer);
    }

    /**
     * Calculates number of entries that will be written, given an entry count, number of blocks and how they are merged, see
     * {@link #planMerge(long, int, int, int)}.
     * During merge entries are merged and written, potentially multiple times depending on number of blocks and merge factor.
     *
     * @param entryCount number of entries to merge.
     * @param numberOfBlocks number of blocks that these entries exist in.
     * @param mergeFactor the merge factor to use when merging.
     * @param bufferSize the size of each of the {@code mergeFactor} read buffers.
     * @param minReadBufferSize the smallest read buffer a merged block can get.
     * @return number of entries written in total when merging these entries, which exists in the given number of blocks.
     */
    static long calculateNumberOfEntriesWrittenDuringMerges(
            long entryCount, long numberOfBlocks, int mergeFactor, int bufferSize, int minReadBufferSize) {
        int singleMerges = 0;
        long blocks = numberOfBlocks;
        while (blocks > 1) {
            MergePlan plan = planMerge(blocks, mergeFactor, bufferSize, minReadBufferSize);
            blocks = ceilDiv(blocks, plan.fanIn());
            singleMerges++;
        }
        return singleMerges * entryCount;
    }

    /**
     * Merge some number of blocks, how many is decided by fanIn, into a single sorted block. This is done by opening {@link BlockEntryReader} on each
     * block that we want to merge and give them to a {@link MergingBlockEntryReader}. The {@link BlockEntryReader}s are pulled from a {@link BlockReader}
     * that iterate over Blocks in file in sequential order.
     * <p>
     * {@link MergingBlockEntryReader} pull head from each {@link BlockEntryReader} and hand them out in sorted order, making the multiple entry readers look
     * like a single large and sorted entry reader.
     * <p>
     * The large block resulting from the merge is written down to targetChannel by calling
     * {@link #writeBlock(StoreChannel, BlockEntryCursor, long, long, Cancellation, IntConsumer, ByteBuffer, BlockEntrySamples)}.
     *
     * @param fanIn How many blocks to merge at the same time, at most the number of read buffers.
     * @param reader The {@link BlockReader} to pull blocks / {@link BlockEntryReader}s from.
     * @param targetChannel The {@link StoreChannel} to write the merge result to. Result will be appended to current position.
     * @param cancellation Injected so that this merge can be cancelled, if an external request to do that comes in.
     * @param readBuffers buffers for all block readers, one per merged block.
     * @param writeBuffer buffer for writing merged blocks.
     * @return The number of blocks that where merged, most often this will be equal to fanIn but can be less if there are fewer blocks left in source.
     * @throws IOException If something goes wrong when reading from file.
     */
    private int performSingleMerge(
            int fanIn,
            BlockReader<KEY, VALUE> reader,
            StoreChannel targetChannel,
            Cancellation cancellation,
            ByteBuffer[] readBuffers,
            ByteBuffer writeBuffer,
            BlockEntrySamples<KEY> samples)
            throws IOException {
        try (BlockEntryMerger<KEY, VALUE> merger = newBlockEntryMerger()) {
            long blockSize = 0;
            long entryCount = 0;
            int blocksMerged = 0;
            for (int i = 0; i < fanIn; i++) {
                readBuffers[i].clear();
                BlockEntryReader<KEY, VALUE> source = reader.nextBlock(readBuffers[i]);
                if (source != null) {
                    blockSize += source.blockSize();
                    entryCount += source.entryCount();
                    blocksMerged++;
                    merger.addSource(source);
                } else {
                    break;
                }
            }

            writeBuffer.clear();
            writeBlock(
                    targetChannel,
                    merger,
                    blockSize,
                    entryCount,
                    cancellation,
                    monitor::entriesMerged,
                    writeBuffer,
                    samples);
            monitor.mergedBlocks(blockSize, entryCount, blocksMerged);
            return blocksMerged;
        }
    }

    private BlockEntryMerger<KEY, VALUE> newBlockEntryMerger() {
        return legacyMerge ? new LegacyMergingBlockEntryReader<>(layout) : new MergingBlockEntryReader<>(layout);
    }

    private void writeBlock(
            StoreChannel targetChannel,
            BlockEntryCursor<KEY, VALUE> blockEntryCursor,
            long blockSize,
            long entryCount,
            Cancellation cancellation,
            IntConsumer entryCountReporter,
            ByteBuffer byteBuffer,
            BlockEntrySamples<KEY> samples)
            throws IOException {
        writeHeader(byteBuffer, blockSize, entryCount);
        if (samples != null) {
            samples.expectEntries(entryCount);
        }
        long actualDataSize = writeEntries(
                targetChannel, byteBuffer, layout, blockEntryCursor, cancellation, entryCountReporter, samples);
        writeLastEntriesWithPadding(targetChannel, byteBuffer, blockSize - actualDataSize);
        if (samples != null && !cancellation.cancelled()) {
            samples.completed(entryCount);
        }
    }

    /**
     * @return samples to record while writing a block, which replace those of the block written before, or {@code null}
     * if blocks are not sampled or this one will not be the final block.
     */
    private BlockEntrySamples<KEY> newSamples(boolean mayBeFinalBlock) {
        if (!sampleFinalBlock || !mayBeFinalBlock) {
            return null;
        }
        if (samples != null) {
            samples.close();
        }
        samples = new BlockEntrySamples<>(layout, memoryTracker);
        return samples;
    }

    /**
     * @return the samples of the single sorted block this storage has after {@link #merge(int, Cancellation) merging},
     * or {@code null} if it was not sampled or does not have a single complete block.
     */
    BlockEntrySamples<KEY> finalBlockSamples() {
        return numberOfBlocksInCurrentFile == 1 && samples != null && samples.isCompleted() ? samples : null;
    }

    /**
     * Reads the entries of the single sorted block, see {@link #finalBlockSamples()}, which are within a key range. The reading
     * starts at the last sample before the range, from which it skips to the first entry in the range.
     *
     * @param readBuffer the buffer to read the block through.
     * @param fromInclusive the lowest key to read, or {@code null} to read from the first entry.
     * @param toExclusive the key to stop reading before, or {@code null} to read to the last entry.
     */
    BlockEntryCursor<KEY, VALUE> rangeReader(ByteBuffer readBuffer, KEY fromInclusive, KEY toExclusive)
            throws IOException {
        BlockEntrySamples<KEY> finalSamples = finalBlockSamples();
        Preconditions.checkState(finalSamples != null, "Only a sampled single block can be read in ranges");
        long position = BLOCK_HEADER_SIZE;
        long entries = finalSamples.entryCount();
        if (fromInclusive != null) {
            int sample = finalSamples.lastSampleBefore(fromInclusive, layout.newKey());
            if (sample >= 0) {
                position = finalSamples.position(sample);
                entries -= finalSamples.ordinal(sample);
            }
        }
        StoreChannel channel = fs.read(blockFile);
        try {
            channel.position(position);
            PageCursor pageCursor = new ReadableChannelPageCursor(new ReadAheadChannel<>(channel, readBuffer.clear()));
            BlockEntryReader<KEY, VALUE> reader = new BlockEntryReader<>(pageCursor, layout, false, entries);
            return new RangeBlockEntryCursor<>(reader, layout, fromInclusive, toExclusive);
        } catch (Throwable t) {
            IOUtils.closeAllSilently(channel);
            throw t;
        }
    }

    private static void writeHeader(ByteBuffer byteBuffer, long blockSize, long entryCount) {
        byteBuffer.putLong(blockSize);
        byteBuffer.putLong(entryCount);
    }

    private static <KEY, VALUE> long writeEntries(
            StoreChannel targetChannel,
            ByteBuffer byteBuffer,
            Layout<KEY, VALUE> layout,
            BlockEntryCursor<KEY, VALUE> blockEntryCursor,
            Cancellation cancellation,
            IntConsumer entryCountReporter,
            BlockEntrySamples<KEY> samples)
            throws IOException {
        // Loop over block entries
        long actualDataSize = BLOCK_HEADER_SIZE;
        ByteArrayPageCursor pageCursor = new ByteArrayPageCursor(byteBuffer);
        int entryCountToReport = 0;
        long ordinal = 0;
        while (blockEntryCursor.next()) {
            KEY key = blockEntryCursor.key();
            VALUE value = blockEntryCursor.value();
            int entrySize = BlockEntry.entrySize(layout, key, value);
            if (samples != null) {
                samples.offer(key, ordinal++, actualDataSize);
            }
            actualDataSize += entrySize;
            entryCountToReport++;

            if (byteBuffer.remaining() < entrySize) {
                // First check if this merge have been cancelled, if so just break here, it's fine.
                if (cancellation.cancelled()) {
                    break;
                }

                // flush and reset + DON'T PAD!!!
                byteBuffer.flip();
                targetChannel.writeAll(byteBuffer);
                byteBuffer.clear();
                entryCountReporter.accept(entryCountToReport);
                entryCountToReport = 0;
            }

            BlockEntry.write(pageCursor, layout, key, value);
        }
        if (entryCountToReport > 0) {
            entryCountReporter.accept(entryCountToReport);
        }
        return actualDataSize;
    }

    private static void writeLastEntriesWithPadding(StoreChannel channel, ByteBuffer byteBuffer, long padding)
            throws IOException {
        boolean didWrite;
        do {
            int toPadThisTime = (int) Math.min(byteBuffer.remaining(), padding);
            byte[] padArray = new byte[toPadThisTime];
            byteBuffer.put(padArray);
            padding -= toPadThisTime;
            didWrite = byteBuffer.position() > 0;
            if (didWrite) {
                byteBuffer.flip();
                channel.writeAll(byteBuffer);
                byteBuffer.clear();
            }
        } while (didWrite);
    }

    @Override
    public void close() throws IOException {
        IOUtils.closeAll(
                storeChannel,
                () -> {
                    if (samples != null) {
                        samples.close();
                        samples = null;
                    }
                },
                () -> fs.deleteFile(blockFile));
    }

    BlockReader<KEY, VALUE> reader(boolean produceNewKeyAndValueInstances) throws IOException {
        return reader(blockFile, produceNewKeyAndValueInstances);
    }

    private BlockReader<KEY, VALUE> reader(Path file, boolean produceNewKeyAndValueInstances) throws IOException {
        return new BlockReader<>(fs, file, layout, produceNewKeyAndValueInstances);
    }

    public interface Monitor {
        void entryAdded(int entrySize);

        void blockFlushed(long keyCount, int numberOfBytes, long positionAfterFlush);

        /**
         * @param entryCount number of entries there are in this block storage.
         * @param totalEntriesToWriteDuringMerge total entries that will be written, even accounting for that entries may need to be
         * written multiple times back and forth.
         */
        void mergeStarted(long entryCount, long totalEntriesToWriteDuringMerge);

        /**
         * @param entries number of entries merged since last call. The sum of this value from all calls to this method
         * will in the end match the value provided in {@link #mergeStarted(long, long)}.
         */
        void entriesMerged(int entries);

        void mergeIterationFinished(long numberOfBlocksBefore, long numberOfBlocksAfter);

        void mergedBlocks(long resultingBlockSize, long resultingEntryCount, long numberOfBlocks);

        class Adapter implements Monitor {
            @Override
            public void entryAdded(int entrySize) { // no-op
            }

            @Override
            public void blockFlushed(long keyCount, int numberOfBytes, long positionAfterFlush) { // no-op
            }

            @Override
            public void mergeStarted(long entryCount, long totalEntriesToWriteDuringMerge) { // no-op
            }

            @Override
            public void entriesMerged(int entries) { // no-op
            }

            @Override
            public void mergeIterationFinished(long numberOfBlocksBefore, long numberOfBlocksAfter) { // no-op
            }

            @Override
            public void mergedBlocks(long resultingBlockSize, long resultingEntryCount, long numberOfBlocks) { // no-op
            }
        }

        class Delegate implements Monitor {
            private final Monitor actual;

            Delegate(Monitor actual) {
                this.actual = actual;
            }

            @Override
            public void entryAdded(int entrySize) {
                actual.entryAdded(entrySize);
            }

            @Override
            public void blockFlushed(long keyCount, int numberOfBytes, long positionAfterFlush) {
                actual.blockFlushed(keyCount, numberOfBytes, positionAfterFlush);
            }

            @Override
            public void mergeStarted(long entryCount, long totalEntriesToWriteDuringMerge) {
                actual.mergeStarted(entryCount, totalEntriesToWriteDuringMerge);
            }

            @Override
            public void entriesMerged(int entries) {
                actual.entriesMerged(entries);
            }

            @Override
            public void mergeIterationFinished(long numberOfBlocksBefore, long numberOfBlocksAfter) {
                actual.mergeIterationFinished(numberOfBlocksBefore, numberOfBlocksAfter);
            }

            @Override
            public void mergedBlocks(long resultingBlockSize, long resultingEntryCount, long numberOfBlocks) {
                actual.mergedBlocks(resultingBlockSize, resultingEntryCount, numberOfBlocks);
            }
        }

        Monitor NO_MONITOR = new Adapter();
    }

    @FunctionalInterface
    public interface Cancellation {
        Cancellation NOT_CANCELLABLE = () -> false;

        boolean cancelled();
    }

    /**
     * The entries of a sorted cursor which are within a key range, where the cursor may start before the range.
     */
    private static class RangeBlockEntryCursor<KEY, VALUE> implements BlockEntryCursor<KEY, VALUE> {
        private final BlockEntryCursor<KEY, VALUE> entries;
        private final Comparator<KEY> comparator;
        private final KEY toExclusive;
        private KEY fromInclusive;
        private boolean done;

        RangeBlockEntryCursor(
                BlockEntryCursor<KEY, VALUE> entries, Comparator<KEY> comparator, KEY fromInclusive, KEY toExclusive) {
            this.entries = entries;
            this.comparator = comparator;
            this.fromInclusive = fromInclusive;
            this.toExclusive = toExclusive;
        }

        @Override
        public boolean next() throws IOException {
            while (!done && entries.next()) {
                KEY key = entries.key();
                if (fromInclusive != null) {
                    if (comparator.compare(key, fromInclusive) < 0) {
                        continue;
                    }
                    fromInclusive = null;
                }
                if (toExclusive != null && comparator.compare(key, toExclusive) >= 0) {
                    break;
                }
                return true;
            }
            done = true;
            return false;
        }

        @Override
        public KEY key() {
            return entries.key();
        }

        @Override
        public VALUE value() {
            return entries.value();
        }

        @Override
        public void close() throws IOException {
            entries.close();
        }
    }

    private static class CompositeScopedBuffer implements AutoCloseable {
        private final ScopedBuffer[] scopedBuffers;

        CompositeScopedBuffer(int numberOfBuffers, int bufferSize, Allocator allocator, MemoryTracker memoryTracker) {
            scopedBuffers = new ScopedBuffer[numberOfBuffers];
            for (int i = 0; i < scopedBuffers.length; i++) {
                scopedBuffers[i] = allocator.allocate(bufferSize, memoryTracker);
            }
        }

        /**
         * @return the buffers sliced into slices of {@code sliceSize}, which is at most the size of one buffer, in the same byte order.
         */
        ByteBuffer[] slice(int sliceSize) {
            MutableList<ByteBuffer> slices = Lists.mutable.empty();
            for (ScopedBuffer scopedBuffer : scopedBuffers) {
                ByteBuffer buffer = scopedBuffer.getBuffer();
                for (int offset = 0; offset + sliceSize <= buffer.capacity(); offset += sliceSize) {
                    slices.add(buffer.slice(offset, sliceSize).order(buffer.order()));
                }
            }
            return slices.toArray(new ByteBuffer[0]);
        }

        @Override
        public void close() {
            IOUtils.closeAllSilently(scopedBuffers);
        }
    }
}
