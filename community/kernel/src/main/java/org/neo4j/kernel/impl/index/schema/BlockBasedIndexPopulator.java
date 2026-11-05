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

import static org.neo4j.index.internal.gbptree.DataTree.W_BATCHED_SINGLE_THREADED;
import static org.neo4j.index.internal.gbptree.DataTree.W_SORTED_LOAD;
import static org.neo4j.index.internal.gbptree.DataTree.W_SPLIT_KEEP_ALL_LEFT;
import static org.neo4j.internal.helpers.collection.Iterables.first;
import static org.neo4j.io.ByteUnit.kibiBytes;
import static org.neo4j.io.IOUtils.closeAllUnchecked;
import static org.neo4j.io.async.AsyncBlockAccessor.EMPTY_ASYNC_BLOCK_ACCESSOR;
import static org.neo4j.kernel.impl.index.schema.NativeIndexUpdater.initializeKeyFromUpdate;
import static org.neo4j.util.concurrent.Runnables.runAll;

import java.io.Closeable;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.file.OpenOption;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import org.eclipse.collections.api.set.ImmutableSet;
import org.neo4j.common.TokenNameLookup;
import org.neo4j.configuration.Config;
import org.neo4j.configuration.GraphDatabaseInternalSettings;
import org.neo4j.index.internal.gbptree.Seeker;
import org.neo4j.index.internal.gbptree.SortedLoad;
import org.neo4j.index.internal.gbptree.Writer;
import org.neo4j.internal.helpers.Exceptions;
import org.neo4j.internal.kernel.api.PopulationProgress;
import org.neo4j.internal.schema.IndexDescriptor;
import org.neo4j.io.ByteUnit;
import org.neo4j.io.IOUtils;
import org.neo4j.io.memory.ByteBufferFactory;
import org.neo4j.io.memory.ByteBufferFactory.Allocator;
import org.neo4j.io.memory.ScopedBuffer;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.io.pagecache.tracing.FileFlushEvent;
import org.neo4j.kernel.api.exceptions.index.IndexEntryConflictException;
import org.neo4j.kernel.api.index.IndexEntryConflictHandler;
import org.neo4j.kernel.api.index.IndexPopulator;
import org.neo4j.kernel.api.index.IndexSample;
import org.neo4j.kernel.api.index.IndexUpdater;
import org.neo4j.kernel.api.index.IndexValueValidator;
import org.neo4j.kernel.impl.api.index.PhaseTracker;
import org.neo4j.kernel.impl.api.index.updater.DelegatingIndexUpdater;
import org.neo4j.logging.LogProvider;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.scheduler.JobHandle;
import org.neo4j.storageengine.api.IndexEntryUpdate;
import org.neo4j.storageengine.api.UpdateMode;
import org.neo4j.storageengine.api.ValueIndexEntryUpdate;
import org.neo4j.util.Preconditions;
import org.neo4j.values.storable.Value;

/**
 * {@link IndexPopulator} for native indexes that stores scan updates in parallel append-only files. When all scan updates have been collected
 * each file is sorted and then all of them merged together into the resulting index.
 * <p>
 * Note on buffers: basically each thread adding scan updates will make use of a {@link ByteBufferFactory#acquireThreadLocalBuffer(MemoryTracker)}
 * thread-local buffer}.
 * This together with {@link ByteBufferFactory#globalAllocator() a global buffer for external updates} and carefully reused
 * {@link ByteBufferFactory#newLocalAllocator() local buffers} for merging allows memory consumption to stay virtually the same regardless
 * how many indexes are being built concurrently by the same job and regardless of index sizes. Formula for peak number of buffers in use is roughly
 * {@code 10 * numberOfPopulationWorkers} where numberOfPopulationWorkers is currently capped to 8. So given a buffer size of 1 MiB then maximum memory
 * usage for one population job (which can populate multiple index) is ~80 MiB.
 * <p>
 * Regarding block size: as entries gets written to a BlockStorage, they are buffered up to this size, then sorted and written out.
 * Each thread has its own buffer when writing and each thread has {@link #mergeFactor} buffers when merging. With more blocks than
 * {@link #mergeFactor} those buffers are sliced into smaller read buffers, one per block, so that the blocks can be merged in one pass,
 * see {@link BlockStorage#merge(int, BlockStorage.Cancellation)}.
 * The memory usage will be at its biggest during merge and a total memory usage sum can be calculated like so:
 *
 * <pre>
 * blockSize * numberOfPopulationWorkers * {@link #mergeFactor}
 * </pre>
 * <p>
 * where {@link GraphDatabaseInternalSettings#index_population_workers} controls the number of population workers.
 * <p>
 * With {@link GraphDatabaseInternalSettings#index_populator_sorted_load} the tree is built bottom-up from the merged entries. When there are
 * enough of them it is built in contiguous key ranges, see {@link GraphDatabaseInternalSettings#index_populator_sorted_load_ranges}:
 * the final block of every part is sampled while it is written, splitters between values are picked from the samples, and each range
 * merges its slice of every part and builds its run of the tree in a job of its own, see {@link org.neo4j.index.internal.gbptree.SortedLoad}.
 * The read buffers of the parts are then split between the ranges.
 *
 * @param <KEY>
 */
public abstract class BlockBasedIndexPopulator<KEY extends NativeIndexKey<KEY>> extends NativeIndexPopulator<KEY> {
    public static final Monitor NO_MONITOR = new Monitor.Adapter();
    public static final String POPULATION_EXTERNAL_UPDATES_TAG = "BlockBasedIndexPopulator.externalUpdatesFlush";
    // Weights of the three parts of {@link #progress()}: scan, merge and tree build, based on empirically collected
    // values. Callers that reconstruct the same progress split (e.g. offline import) reference these.
    public static final int SCAN_PROGRESS_WEIGHT = 4;
    public static final int MERGE_PROGRESS_WEIGHT = 1;
    public static final int TREE_BUILD_PROGRESS_WEIGHT = 2;
    static final String SORTED_LOAD_RANGE_TAG = "BlockBasedIndexPopulator.sortedLoadRange";
    private static final int MIN_RANGE_READ_BUFFER_SIZE = (int) kibiBytes(32);
    private static final int RANGE_PROGRESS_BATCH = 1024;

    private final boolean archiveFailedIndex;
    private final MemoryTracker memoryTracker;
    /**
     * The number of read buffers of the block size that merging the blocks of one part uses. The buffers are sliced into smaller ones
     * when there are more blocks than that, so that all blocks are merged in one pass unless the slices would get too small,
     * in which case the merge takes several passes, see {@link BlockStorage#merge(int, BlockStorage.Cancellation)}.
     */
    private final int mergeFactor;

    private final boolean legacyPartMerge;
    private final boolean sortedLoad;
    private final int sortedLoadRanges;
    private final long sortedLoadMinRangeSize;
    private final Monitor monitor;
    // written to in a synchronized method when creating new thread-local instances, read from when population completes
    private final List<ThreadLocalBlockStorage> allScanUpdates = new CopyOnWriteArrayList<>();
    private final ThreadLocal<ThreadLocalBlockStorage> scanUpdates;
    private final ByteBufferFactory bufferFactory;
    private IndexUpdateStorage<KEY> externalUpdates;
    // written in a synchronized method when creating new thread-local instances, read when processing external updates
    private volatile boolean scanCompleted;
    private final CloseCancellation cancellation = new CloseCancellation();
    // Will be instantiated right before merging and can be used to neatly await merge to complete
    private volatile CountDownLatch mergeOngoingLatch;
    private IndexSample nonUniqueIndexSample;
    private final AtomicLong numberOfIndexUpdatesSinceSample = new AtomicLong();
    private IndexValueValidator validator;

    private final int threadSharingFactor;
    private ThreadLocalBlockStorage currentThreadSharingBlockStorage;
    private int currentThreadSharingCount;

    // progress state
    private final AtomicLong numberOfAppliedScanUpdates = new AtomicLong();
    private final AtomicLong numberOfAppliedExternalUpdates = new AtomicLong();

    protected final LogProvider logProvider;

    /**
     * @param configuration {@link Configuration#threadSharingFactor()}:  the factor which threads share internal {@link BlockStorage} instances
     * basically. For {@code 1} there's a 1-to-1 mapping from thread to {@link BlockStorage} instance,
     * i.e. no sharing. For e.g. {@code 2} then two threads will share one {@link BlockStorage} instance.
     * This results in fewer resulting files, however when running {@link #scanCompleted(PhaseTracker, PopulationWorkScheduler, IndexEntryConflictHandler, CursorContext)}
     * this factor is reversed so that each file will be logically split into {@code threadSharingFactor}
     * parts and each part treated as if it was a physical part.
     */
    BlockBasedIndexPopulator(
            DatabaseIndexContext databaseIndexContext,
            IndexFiles indexFiles,
            IndexLayout<KEY> layout,
            IndexDescriptor descriptor,
            boolean archiveFailedIndex,
            ByteBufferFactory bufferFactory,
            Config config,
            MemoryTracker memoryTracker,
            Monitor monitor,
            ImmutableSet<OpenOption> openOptions,
            LogProvider logProvider,
            TokenNameLookup tokenNameLookup,
            IndexPopulator.Configuration configuration) {
        super(databaseIndexContext, indexFiles, layout, descriptor, openOptions, tokenNameLookup);
        this.archiveFailedIndex = archiveFailedIndex;
        this.memoryTracker = memoryTracker;
        this.mergeFactor = config.get(GraphDatabaseInternalSettings.index_populator_merge_factor);
        this.legacyPartMerge = config.get(GraphDatabaseInternalSettings.index_populator_legacy_part_merge);
        this.sortedLoad = config.get(GraphDatabaseInternalSettings.index_populator_sorted_load);
        this.sortedLoadRanges = Math.min(
                config.get(GraphDatabaseInternalSettings.index_populator_sorted_load_ranges),
                Runtime.getRuntime().availableProcessors());
        this.sortedLoadMinRangeSize =
                config.get(GraphDatabaseInternalSettings.index_populator_sorted_load_min_range_size);
        this.monitor = monitor;
        this.threadSharingFactor = configuration.threadSharingFactor();
        this.scanUpdates = ThreadLocal.withInitial(this::newThreadLocalBlockStorage);
        this.bufferFactory = bufferFactory;
        this.logProvider = logProvider;
    }

    private synchronized ThreadLocalBlockStorage newThreadLocalBlockStorage() {
        Preconditions.checkState(!cancellation.cancelled(), "Already closed");
        Preconditions.checkState(!scanCompleted, "Scan has already been completed");

        int count = currentThreadSharingCount;
        currentThreadSharingCount = (currentThreadSharingCount + 1) % threadSharingFactor;
        if (count == 0) {
            try {
                int id = allScanUpdates.size();
                ThreadLocalBlockStorage blockStorage = new ThreadLocalBlockStorage(id);
                allScanUpdates.add(blockStorage);
                currentThreadSharingBlockStorage = blockStorage;
                return blockStorage;
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        } else {
            return currentThreadSharingBlockStorage;
        }
    }

    @Override
    public void create() throws IOException {
        if (archiveFailedIndex) {
            indexFiles.archiveIndex();
        }
        super.create();
        Path storeFile = indexFiles.getStoreFile().baseSegment();
        Path externalUpdatesFile = storeFile.resolveSibling(storeFile.getFileName() + ".ext");
        validator = instantiateValueValidator();
        externalUpdates = new IndexUpdateStorage<>(
                fileSystem,
                externalUpdatesFile,
                bufferFactory.globalAllocator(),
                smallerBufferSize(),
                layout,
                memoryTracker);
    }

    protected abstract IndexValueValidator instantiateValueValidator();

    private int smallerBufferSize() {
        int size = bufferFactory.bufferSize() / 2;
        assert size >= tree.keyValueSizeCap()
                : "Expected buffer size >= " + ByteUnit.bytesToString(tree.keyValueSizeCap() * 2L) + " but was "
                        + ByteUnit.bytesToString(size);
        return size;
    }

    @Override
    public void add(Collection<? extends IndexEntryUpdate> updates, CursorContext cursorContext) {
        if (!updates.isEmpty()) {
            BlockStorage<KEY, NullValue> blockStorage = null;
            List<BlockEntry<KEY, NullValue>> entries = new ArrayList<>();
            for (IndexEntryUpdate update : updates) {
                ValueIndexEntryUpdate valueUpdate = (ValueIndexEntryUpdate) update;
                if (ignoreStrategy.ignore(valueUpdate.values())) {
                    continue;
                }

                // Allocate the block storage lazily, so we don't end up with
                // an empty block storage in case all updates in the batch are ignored.
                // Producing an empty block storage is slightly illogical
                // and the code dealing with the block storage is not ready for this option.
                if (blockStorage == null) {
                    blockStorage = scanUpdates.get().blockStorage;
                }
                entries.add(new BlockEntry<>(
                        generateUpdateKey(update.getEntityId(), valueUpdate.values()), NullValue.INSTANCE));
            }
            if (!entries.isEmpty()) {
                try {
                    blockStorage.addAll(entries);
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            }
        }
    }

    private KEY generateUpdateKey(long entityId, Value[] values) {
        validator.validate(entityId, values);
        KEY key = layout.newKey();
        initializeKeyFromUpdate(key, entityId, values);
        return key;
    }

    private synchronized boolean markMergeStarted() {
        scanCompleted = true;
        if (cancellation.cancelled()) {
            return false;
        }
        mergeOngoingLatch = new CountDownLatch(1);
        return true;
    }

    @Override
    public void scanCompleted(
            PhaseTracker phaseTracker,
            PopulationWorkScheduler populationWorkScheduler,
            IndexEntryConflictHandler conflictHandler,
            CursorContext cursorContext)
            throws IndexEntryConflictException {
        if (!markMergeStarted()) {
            // This populator has already been closed, either from an external cancel or drop call.
            // Either way we're not supposed to do this merge.
            return;
        }

        try {
            monitor.scanCompletedStarted();
            phaseTracker.enterPhase(PhaseTracker.Phase.MERGE);
            if (!allScanUpdates.isEmpty()) {
                mergeScanUpdates(populationWorkScheduler);
            }

            externalUpdates.doneAdding();
            // don't merge and sort the external updates

            // Build the tree from the scan updates
            if (cancellation.cancelled()) {
                // Do one additional check before starting to write to the tree
                return;
            }
            phaseTracker.enterPhase(PhaseTracker.Phase.BUILD);
            Path storeFile = indexFiles.getStoreFile().baseSegment();
            Path duplicatesFile = storeFile.resolveSibling(storeFile.getFileName() + ".dup");
            int readBufferSize = smallerBufferSize();
            try (Allocator allocator = bufferFactory.newLocalAllocator();
                    IndexKeyStorage<KEY> indexKeyStorage = new IndexKeyStorage<>(
                            fileSystem, duplicatesFile, allocator, readBufferSize, layout, memoryTracker);
                    ConflictDetectors<KEY> rangeConflictDetectors = new ConflictDetectors<>()) {
                RecordingConflictDetector<KEY> recordingConflictDetector =
                        new RecordingConflictDetector<>(!descriptor.isUnique(), indexKeyStorage, numberOfEntries);
                nonUniqueIndexSample = writeScanUpdatesToTree(
                        populationWorkScheduler,
                        recordingConflictDetector,
                        rangeConflictDetectors,
                        allocator,
                        readBufferSize,
                        cursorContext);

                // Apply the external updates
                phaseTracker.enterPhase(PhaseTracker.Phase.APPLY_EXTERNAL);
                writeExternalUpdatesToTree(recordingConflictDetector, cursorContext);

                // Verify uniqueness
                if (descriptor.isUnique()) {
                    // The ranges are in key order, so their conflicts are too, and before those of the external updates
                    List<RecordingConflictDetector<KEY>> detectors = new ArrayList<>(rangeConflictDetectors.detectors);
                    detectors.add(recordingConflictDetector);
                    verifyUniqueKeys(detectors, conflictHandler, cursorContext);
                }
            }

            // Flush the tree here, but keep its state as populating. This is done so that the "actual"
            // flush-and-mark-online during flip
            // becomes way faster and so the flip lock time is reduced.
            try (FileFlushEvent flushEvent = pageCacheTracer.beginFileFlush()) {
                flushTreeAndMarkAs(BYTE_POPULATING, flushEvent, EMPTY_ASYNC_BLOCK_ACCESSOR, cursorContext);
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Got interrupted, so merge not completed", e);
        } catch (ExecutionException e) {
            // Propagating merge exception from other thread
            Throwable executionException = e.getCause();
            Exceptions.throwIfUnchecked(executionException);
            throw new RuntimeException(executionException);
        } finally {
            monitor.scanCompletedEnded();
            mergeOngoingLatch.countDown();
        }
    }

    private void mergeScanUpdates(PopulationWorkScheduler populationWorkScheduler)
            throws InterruptedException, ExecutionException, IOException {
        List<JobHandle<?>> mergeFutures = new ArrayList<>();
        for (ThreadLocalBlockStorage part : allScanUpdates) {
            BlockStorage<KEY, NullValue> scanUpdates = part.blockStorage;
            // Call doneAdding here so that the buffer it allocates if it needs to flush something will be shared with
            // other indexes
            scanUpdates.doneAdding();
            mergeFutures.add(
                    populationWorkScheduler.schedule(indexName -> "Block merging for '" + indexName + "'", () -> {
                        scanUpdates.merge(mergeFactor, cancellation);
                        return null;
                    }));
        }
        // Wait for merge jobs to finish and let potential exceptions in the merge threads have a chance to propagate
        for (JobHandle<?> mergeFuture : mergeFutures) {
            mergeFuture.get();
        }
    }

    /**
     * We will loop over all external updates once to add them to the tree. This is done without checking any uniqueness.
     * If index is a uniqueness index we will then loop over external updates again and for each ADD or CHANGED update
     * we will verify that those entries are unique in the tree and throw as soon as we find a duplicate.
     *
     * @throws IOException                 If something goes wrong while reading from index.
     * @throws IndexEntryConflictException If a duplicate is found.
     */
    private void writeExternalUpdatesToTree(
            RecordingConflictDetector<KEY> recordingConflictDetector, CursorContext cursorContext)
            throws IOException, IndexEntryConflictException {
        try (CursorContext localContext =
                        cursorContext.createUnboundedReadRelatedContext(POPULATION_EXTERNAL_UPDATES_TAG);
                Writer<KEY, NullValue> writer = tree.writer(W_BATCHED_SINGLE_THREADED, localContext);
                IndexUpdateCursor<KEY> updates = externalUpdates.reader()) {
            while (updates.next() && !cancellation.cancelled()) {
                localContext.getVersionContext().initWrite(updates.version());
                if (updates.addition()) {
                    writeToTree(writer, recordingConflictDetector, updates.key());
                } else {
                    writer.remove(updates.key());
                }
                numberOfAppliedExternalUpdates.incrementAndGet();
                numberOfIndexUpdatesSinceSample.incrementAndGet();
            }
        }
    }

    private void verifyUniqueKeys(
            List<RecordingConflictDetector<KEY>> conflictDetectors,
            IndexEntryConflictHandler conflictHandler,
            CursorContext cursorContext)
            throws IOException, IndexEntryConflictException {
        KEY previous = null;
        for (RecordingConflictDetector<KEY> conflictDetector : conflictDetectors) {
            try (IndexKeyStorage.KeyEntryCursor<KEY> allConflictingKeys = conflictDetector.allConflicts()) {
                previous = verifyUniqueKeys(allConflictingKeys, previous, conflictHandler, cursorContext);
            }
        }
    }

    /**
     * @return the last conflicting key verified, which is {@code previous} if there were none.
     */
    private KEY verifyUniqueKeys(
            IndexKeyStorage.KeyEntryCursor<KEY> allConflictingKeys,
            KEY previous,
            IndexEntryConflictHandler conflictHandler,
            CursorContext cursorContext)
            throws IOException, IndexEntryConflictException {
        while (allConflictingKeys.next() && !cancellation.cancelled()) {
            // A value on k entries is recorded k - 1 times, one after the other since the tree is written in key
            // order, and every one of those seeks all k. Once is enough.
            if (previous != null && layout.compareValue(previous, allConflictingKeys.key()) == 0) {
                continue;
            }
            previous = layout.copyKey(allConflictingKeys.key());
            // An "exact" seek, while ignoring entity IDs has to be done like this,
            // i.e. a small range seek, with the same value, but with entity ID from
            // Long.MIN to Long.MAX.
            // The reason is that setCompareId(false) is not allowed for seeks,
            // as it would not be guaranteed to find all entries.
            KEY from = allConflictingKeys.key();
            from.initialize(Long.MIN_VALUE);
            KEY to = layout.copyKey(from);
            to.initialize(Long.MAX_VALUE);

            try (Seeker<KEY, NullValue> seeker = tree.seek(from, to, cursorContext)) {
                verifyUniqueSeek(seeker, conflictHandler, cursorContext);
            }
        }
        return previous;
    }

    private void verifyUniqueSeek(
            Seeker<KEY, NullValue> seek, IndexEntryConflictHandler conflictHandler, CursorContext cursorContext)
            throws IOException, IndexEntryConflictException {
        if (seek != null) {
            if (seek.next()) {
                KEY firstKey = seek.key();
                long firstEntityId = firstKey.getEntityId();
                while (seek.next()) {
                    KEY otherKey = seek.key();
                    long otherEntityId = otherKey.getEntityId();
                    Value[] values = otherKey.asValues();
                    switch (conflictHandler.indexEntryConflict(firstEntityId, otherEntityId, values)) {
                        case THROW ->
                            throw IndexEntryConflictException.indexEntryConflict(
                                    descriptor.schema(), firstEntityId, otherEntityId, tokenNameLookup, values);
                        case DELETE -> deleteConflict(seek.key(), cursorContext);
                    }
                }
            }
        }
    }

    private void deleteConflict(KEY key, CursorContext cursorContext) throws IOException {
        try (Writer<KEY, NullValue> writer = tree.writer(cursorContext)) {
            writer.remove(key);
        }
    }

    private IndexSample writeScanUpdatesToTree(
            PopulationWorkScheduler populationWorkScheduler,
            RecordingConflictDetector<KEY> recordingConflictDetector,
            ConflictDetectors<KEY> rangeConflictDetectors,
            Allocator allocator,
            int bufferSize,
            CursorContext cursorContext)
            throws IOException, IndexEntryConflictException, InterruptedException, ExecutionException {
        if (allScanUpdates.isEmpty()) {
            return new IndexSample(0, 0, 0);
        }

        List<KEY> splitters = sortedLoadSplitters();
        if (!splitters.isEmpty()) {
            return writeScanUpdatesToTreeInRanges(
                    populationWorkScheduler, splitters, rangeConflictDetectors, allocator, bufferSize, cursorContext);
        }

        // Merge the (sorted) scan updates from all the different threads in pairs until only one stream remain,
        // and direct that stream towards the tree writer (which itself is only single threaded)
        try (CompositeBuffer readBuffers = new CompositeBuffer();
                ScopedBuffer singleBlockScopedBuffer = allocator.allocate((int) kibiBytes(8), memoryTracker)) {
            // Get the initial list of parts
            List<BlockEntryCursor<KEY, NullValue>> parts = new ArrayList<>();
            try {
                for (ThreadLocalBlockStorage part : allScanUpdates) {
                    ScopedBuffer readScopedBuffer = allocator.allocate(bufferSize, memoryTracker);
                    readBuffers.addBuffer(readScopedBuffer);
                    // The legacy merger holds on to the keys it is handed so they have to be new instances, whereas
                    // PartMerger copies them into its recycled batches
                    try (BlockReader<KEY, NullValue> reader = part.blockStorage.reader(legacyPartMerge)) {
                        // reader has a channel open, but only for the purpose of traversing the blocks.
                        // The block keeps the file open after the reader is closed, until the block is closed too
                        parts.add(reader.nextBlock(readScopedBuffer));
                        Preconditions.checkState(
                                reader.nextBlock(singleBlockScopedBuffer) == null,
                                "Final BlockStorage had multiple blocks");
                    }
                }
            } catch (Throwable t) {
                // Only the merger closes the parts, so the ones gathered before a failure are closed here
                IOUtils.closeAllAddingSuppressed(t, parts);
                throw t;
            }

            Comparator<KEY> samplingComparator = descriptor.isUnique() ? null : layout::compareValue;
            if (legacyPartMerge) {
                try (LegacyPartMerger<KEY, NullValue> merger = new LegacyPartMerger<>(
                                populationWorkScheduler,
                                parts,
                                layout,
                                samplingComparator,
                                cancellation,
                                LegacyPartMerger.DEFAULT_BATCH_SIZE);
                        LegacyBlockEntryStreamMerger<KEY, NullValue> allEntries = merger.startMerge()) {
                    return writeMergedEntriesToTree(
                            allEntries, allEntries::buildIndexSample, recordingConflictDetector, cursorContext);
                }
            }
            try (PartMerger<KEY, NullValue> merger = new PartMerger<>(
                            populationWorkScheduler,
                            parts,
                            layout,
                            samplingComparator,
                            cancellation,
                            PartMerger.DEFAULT_BATCH_SIZE);
                    BlockEntryStreamMerger<KEY, NullValue> allEntries = merger.startMerge()) {
                return writeMergedEntriesToTree(
                        allEntries, allEntries::buildIndexSample, recordingConflictDetector, cursorContext);
            }
        }
    }

    /**
     * @return the keys to split the scan updates at, to build the tree from each range between them concurrently, or none
     * to build it from all scan updates at once.
     */
    private List<KEY> sortedLoadSplitters() {
        if (!sampleScanUpdates()) {
            return List.of();
        }
        List<BlockEntrySamples<KEY>> samples = new ArrayList<>();
        long entries = 0;
        for (ThreadLocalBlockStorage part : allScanUpdates) {
            BlockEntrySamples<KEY> partSamples = part.blockStorage.finalBlockSamples();
            if (partSamples == null) {
                return List.of();
            }
            samples.add(partSamples);
            entries += partSamples.entryCount();
        }
        int ranges = (int) Math.min(sortedLoadRanges, entries / sortedLoadMinRangeSize);
        return SortedLoadRanges.splitters(layout, samples, ranges);
    }

    private boolean sampleScanUpdates() {
        return sortedLoad && !legacyPartMerge && sortedLoadRanges > 1;
    }

    /**
     * Builds the tree from contiguous key ranges of the scan updates, one job each, which each merges its range of every
     * part and writes it to its range of the tree. The jobs only wait for their own merge, so they make progress however few
     * threads the scheduler runs them on.
     */
    private IndexSample writeScanUpdatesToTreeInRanges(
            PopulationWorkScheduler populationWorkScheduler,
            List<KEY> splitters,
            ConflictDetectors<KEY> rangeConflictDetectors,
            Allocator allocator,
            int bufferSize,
            CursorContext cursorContext)
            throws IOException, InterruptedException, ExecutionException {
        int ranges = splitters.size() + 1;
        // Each part is read by every range, so the read buffers are split between them
        @SuppressWarnings("MathClampMigration")
        int partBufferSize = Math.max(bufferSize / ranges, Math.min(bufferSize, MIN_RANGE_READ_BUFFER_SIZE));
        Path storeFile = indexFiles.getStoreFile().baseSegment();
        RangeCancellation rangeCancellation = new RangeCancellation(cancellation);
        List<JobHandle<IndexSample>> jobs = new ArrayList<>();
        try (CompositeBuffer readBuffers = new CompositeBuffer();
                SortedLoad<KEY, NullValue> load = tree.sortedLoad(ranges, cursorContext)) {
            try {
                for (int range = 0; range < ranges; range++) {
                    KEY fromInclusive = range == 0 ? null : splitters.get(range - 1);
                    KEY toExclusive = range == ranges - 1 ? null : splitters.get(range);
                    List<ByteBuffer> partBuffers = new ArrayList<>();
                    for (int part = 0; part < allScanUpdates.size(); part++) {
                        ScopedBuffer readBuffer = allocator.allocate(partBufferSize, memoryTracker);
                        readBuffers.addBuffer(readBuffer);
                        partBuffers.add(readBuffer.getBuffer());
                    }
                    Path duplicatesFile = storeFile.resolveSibling(storeFile.getFileName() + ".dup-" + range);
                    RecordingConflictDetector<KEY> conflictDetector =
                            rangeConflictDetectors.add(new RecordingConflictDetector<>(
                                    !descriptor.isUnique(),
                                    new IndexKeyStorage<>(
                                            fileSystem, duplicatesFile, allocator, bufferSize, layout, memoryTracker),
                                    numberOfEntries));
                    int rangeIndex = range;
                    jobs.add(populationWorkScheduler.schedule(
                            indexName ->
                                    "Building key range " + rangeIndex + " of " + ranges + " of '" + indexName + "'",
                            () -> writeRangeToTree(
                                    load,
                                    rangeIndex,
                                    fromInclusive,
                                    toExclusive,
                                    partBuffers,
                                    conflictDetector,
                                    rangeCancellation,
                                    cursorContext)));
                }
            } catch (Throwable t) {
                rangeCancellation.fail();
                throw t;
            } finally {
                // The jobs use the load and the buffers, so all of them have to be done before those are closed
                awaitAll(jobs, rangeCancellation);
            }

            if (!cancellation.cancelled()) {
                load.publish();
            }
            if (descriptor.isUnique()) {
                return null;
            }
            long indexSize = 0;
            long uniqueValues = 0;
            long sampleSize = 0;
            for (JobHandle<IndexSample> job : jobs) {
                IndexSample sample = job.get();
                indexSize += sample.indexSize();
                uniqueValues += sample.uniqueValues();
                sampleSize += sample.sampleSize();
            }
            return new IndexSample(indexSize, uniqueValues, sampleSize);
        }
    }

    /**
     * Waits for all jobs to finish, also after one of them has failed, which cancels the others, or this thread is
     * interrupted.
     *
     * @throws ExecutionException with the first failure, if any job failed.
     */
    private static void awaitAll(List<JobHandle<IndexSample>> jobs, RangeCancellation rangeCancellation)
            throws ExecutionException, InterruptedException {
        Throwable failure = null;
        boolean interrupted = false;
        for (JobHandle<IndexSample> job : jobs) {
            while (true) {
                try {
                    job.get();
                    break;
                } catch (InterruptedException e) {
                    interrupted = true;
                    rangeCancellation.fail();
                } catch (ExecutionException e) {
                    rangeCancellation.fail();
                    failure = Exceptions.chain(failure, e.getCause());
                    break;
                }
            }
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
            throw new InterruptedException("Interrupted while building the tree in key ranges");
        }
        if (failure != null) {
            throw new ExecutionException(failure);
        }
    }

    private IndexSample writeRangeToTree(
            SortedLoad<KEY, NullValue> load,
            int range,
            KEY fromInclusive,
            KEY toExclusive,
            List<ByteBuffer> partBuffers,
            RecordingConflictDetector<KEY> conflictDetector,
            RangeCancellation rangeCancellation,
            CursorContext cursorContext)
            throws IOException, IndexEntryConflictException {
        try (CursorContext rangeContext = cursorContext.createUnboundedReadRelatedContext(SORTED_LOAD_RANGE_TAG);
                MergingBlockEntryReader<KEY, NullValue> entries = new MergingBlockEntryReader<>(layout);
                Writer<KEY, NullValue> writer = load.rangeWriter(range, rangeContext)) {
            for (int part = 0; part < allScanUpdates.size(); part++) {
                entries.addSource(allScanUpdates
                        .get(part)
                        .blockStorage
                        .rangeReader(partBuffers.get(part), fromInclusive, toExclusive));
            }
            boolean sampling = !descriptor.isUnique();
            // The key is copied since the conflict detection changes how it compares, which the merge relies on
            KEY key = layout.newKey();
            KEY previous = layout.newKey();
            boolean hasPrevious = false;
            long sampledValues = 0;
            long uniqueValues = 0;
            int unreported = 0;
            while (!rangeCancellation.cancelled() && entries.next()) {
                layout.copyKey(entries.key(), key);
                if (sampling) {
                    if (!hasPrevious || layout.compareValue(key, previous) != 0) {
                        uniqueValues++;
                    }
                    sampledValues++;
                }
                writeToTree(writer, conflictDetector, key);
                KEY written = key;
                key = previous;
                previous = written;
                hasPrevious = true;
                if (++unreported == RANGE_PROGRESS_BATCH) {
                    numberOfAppliedScanUpdates.addAndGet(unreported);
                    unreported = 0;
                }
            }
            numberOfAppliedScanUpdates.addAndGet(unreported);
            return sampling ? new IndexSample(sampledValues, uniqueValues, sampledValues) : null;
        } catch (Throwable t) {
            rangeCancellation.fail();
            throw t;
        }
    }

    private IndexSample writeMergedEntriesToTree(
            BlockEntryCursor<KEY, NullValue> allEntries,
            Supplier<IndexSample> sampleBuilder,
            RecordingConflictDetector<KEY> recordingConflictDetector,
            CursorContext cursorContext)
            throws IOException, IndexEntryConflictException {
        int flags = W_BATCHED_SINGLE_THREADED | (sortedLoad ? W_SORTED_LOAD : W_SPLIT_KEEP_ALL_LEFT);
        try (Writer<KEY, NullValue> writer = tree.writer(flags, cursorContext)) {
            while (allEntries.next() && !cancellation.cancelled()) {
                writeToTree(writer, recordingConflictDetector, allEntries.key());
                numberOfAppliedScanUpdates.incrementAndGet();
            }
            return descriptor.isUnique() ? null : sampleBuilder.get();
        }
    }

    @Override
    public IndexUpdater newPopulatingUpdater(CursorContext cursorContext) {
        if (scanCompleted) {
            return new AfterScanIndexUpdater(super.newPopulatingUpdater(cursorContext));
        }

        return new ConcurrentUpdatesIndexUpdater(cursorContext);
    }

    private void validateUpdate(ValueIndexEntryUpdate update) {
        if (update.updateMode() != UpdateMode.REMOVED) {
            validator.validate(update.getEntityId(), update.values());
        }
    }

    @Override
    public synchronized void drop() {
        runAll(
                "Failed while trying to drop index",
                this::closeBlockStorage /* Close internal resources */,
                super::drop /* Super drop will close inherited resources */);
    }

    @Override
    public synchronized void close(boolean populationCompletedSuccessfully, CursorContext cursorContext) {
        runAll(
                "Failed while trying to close index",
                this::closeBlockStorage /* Close internal resources */,
                () -> super.close(
                        populationCompletedSuccessfully,
                        cursorContext) /* Super close will close inherited resources */);
    }

    // Always called from synchronized method
    private void closeBlockStorage() {
        // This method may be called while scanCompleted is running. This could be a drop or shutdown(?) which happens
        // when this population
        // is in its final stages. scanCompleted merges things in multiple threads. Those threads will abort when they
        // see that setCancel
        // has been called.
        cancellation.setCancel();

        // If there's a merge concurrently running it will very soon notice the cancel request and abort whatever it's
        // doing as soon as it can.
        // Let's wait for that merge to be fully aborted by simply waiting for the merge latch.
        if (mergeOngoingLatch != null) {
            try {
                // We want to await any ongoing merge because it becomes problematic to close the channels otherwise
                mergeOngoingLatch.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                // We still want to go ahead and try to close things properly, so get by only restoring the interrupt
                // flag on the thread
            }
        }

        List<Closeable> toClose = allScanUpdates.stream()
                .map(local -> local.blockStorage)
                .collect(Collectors.toCollection(ArrayList::new));
        toClose.add(externalUpdates);
        IOUtils.closeAllUnchecked(toClose);
    }

    @Override
    public PopulationProgress progress(PopulationProgress scanProgress) {
        // A general note on scanProgress.getTotal(). Before the scan is completed most progress parts will base their
        // estimates on that value.
        // It is known that it may be slightly higher since it'll be based on store high-id, not the actual count.
        // This is fine, but it creates this small "jump" in the progress in the middle somewhere when it switches from
        // scan to merge.
        // This also exists in the most basic population progress reports, but there it will be less visible since it
        // will jump from
        // some close-to-100 percentage to 100% and ONLINE.

        // This progress report will consist of a couple of smaller parts, weighted differently based on empirically
        // collected values.
        // The weights will not be absolutely correct in all environments, but they don't have to be either, it will
        // just result in some
        // slices of the percentage progression range progressing at slightly different paces. However, progression of
        // progress reporting
        // naturally fluctuates anyway due to data set and I/O etc. so this is not an actual problem.
        PopulationProgress.MultiBuilder builder = PopulationProgress.multiple();

        // Add scan progress (this one weights a bit heavier than the others)
        builder.add(scanProgress, SCAN_PROGRESS_WEIGHT);

        // Add merge progress
        if (!allScanUpdates.isEmpty()) {
            // The parts are merged in parallel so just take the first one and it will represent the whole merge
            // progress.
            // It will be fairly accurate, but slightly off sometimes if other threads gets scheduling problems, i.e. if
            // this part
            // finish far apart from others.
            long completed = 0;
            long total = 0;
            if (scanCompleted) {
                // We know the actual entry count to write during merge since we have been monitoring those values
                ThreadLocalBlockStorage part = first(allScanUpdates);
                completed = part.entriesMerged.get();
                total = part.totalEntriesToMerge;
            }
            builder.add(PopulationProgress.single(completed, total), MERGE_PROGRESS_WEIGHT);
        }

        // Add tree building incl. external updates
        PopulationProgress treeBuildProgress;
        if (allScanUpdates.stream().allMatch(part -> part.mergeStarted)) {
            long entryCount =
                    allScanUpdates.stream().mapToLong(part -> part.count).sum() + externalUpdates.count();
            treeBuildProgress = PopulationProgress.single(
                    numberOfAppliedScanUpdates.get() + numberOfAppliedExternalUpdates.get(), entryCount);
        } else {
            treeBuildProgress = PopulationProgress.NONE;
        }
        builder.add(treeBuildProgress, TREE_BUILD_PROGRESS_WEIGHT);

        return builder.build();
    }

    /**
     * Write key and value to tree and record duplicates if any.
     */
    private void writeToTree(
            Writer<KEY, NullValue> writer, RecordingConflictDetector<KEY> recordingConflictDetector, KEY key)
            throws IndexEntryConflictException {
        recordingConflictDetector.controlConflictDetection(key);
        writer.merge(key, NullValue.INSTANCE, recordingConflictDetector);
        handleMergeConflict(writer, recordingConflictDetector, key);
    }

    /**
     * Will check if recording conflict detector saw a conflict. If it did, that conflict has been recorded and we will verify uniqueness for this
     * value later on. But for now we try and insert conflicting value again but with a relaxed uniqueness constraint. Insert is done with a throwing
     * conflict checker which means it will throw if we see same value AND same id in one key.
     */
    private void handleMergeConflict(
            Writer<KEY, NullValue> writer, RecordingConflictDetector<KEY> recordingConflictDetector, KEY key)
            throws IndexEntryConflictException {
        if (recordingConflictDetector.wasConflicting()) {
            // Report conflict
            KEY copy = layout.newKey();
            layout.copyKey(key, copy);
            recordingConflictDetector.reportConflict(copy);

            // Insert and overwrite with relaxed uniqueness constraint
            recordingConflictDetector.relaxUniqueness(key);
            writer.put(key, NullValue.INSTANCE);
        }
    }

    @Override
    IndexSample buildNonUniqueIndexSample(CursorContext cursorContext) {
        return new IndexSample(
                nonUniqueIndexSample.indexSize(),
                nonUniqueIndexSample.uniqueValues(),
                nonUniqueIndexSample.sampleSize(),
                numberOfIndexUpdatesSinceSample.get());
    }

    /**
     * Keeps track of a {@link BlockStorage} instance as well as monitoring some aspects of it to be able to provide a fairly accurate
     * progress report from {@link BlockBasedIndexPopulator#progress(PopulationProgress)}.
     */
    private class ThreadLocalBlockStorage extends BlockStorage.Monitor.Delegate {
        private final BlockStorage<KEY, NullValue> blockStorage;
        private volatile long count;
        private volatile boolean mergeStarted;
        private volatile long totalEntriesToMerge;
        private final AtomicLong entriesMerged = new AtomicLong();

        ThreadLocalBlockStorage(int id) throws IOException {
            super(monitor);
            Path storeFile = indexFiles.getStoreFile().baseSegment();
            Path blockFile = storeFile.resolveSibling(storeFile.getFileName() + ".scan-" + id);
            this.blockStorage = new BlockStorage<>(
                    layout,
                    bufferFactory,
                    fileSystem,
                    blockFile,
                    this,
                    memoryTracker,
                    legacyPartMerge,
                    BlockStorage.MIN_MERGE_READ_BUFFER_SIZE,
                    sampleScanUpdates());
        }

        @Override
        public void mergeStarted(long entryCount, long totalEntriesToWriteDuringMerge) {
            super.mergeStarted(entryCount, totalEntriesToWriteDuringMerge);
            this.count = entryCount;
            this.totalEntriesToMerge = totalEntriesToWriteDuringMerge;
            this.mergeStarted = true;
        }

        @Override
        public void entriesMerged(int entries) {
            super.entriesMerged(entries);
            entriesMerged.addAndGet(entries);
        }
    }

    private static class CloseCancellation implements BlockStorage.Cancellation {
        private volatile boolean cancelled;

        void setCancel() {
            this.cancelled = true;
        }

        @Override
        public boolean cancelled() {
            return cancelled;
        }
    }

    private static class RecordingConflictDetector<KEY extends NativeIndexKey<KEY>>
            extends ConflictDetectingValueMerger<KEY, KEY> {
        private final IndexKeyStorage<KEY> allConflictingKeys;

        RecordingConflictDetector(
                boolean compareEntityIds, IndexKeyStorage<KEY> indexKeyStorage, LongAdder numberOfEntries) {
            super(compareEntityIds, numberOfEntries);
            allConflictingKeys = indexKeyStorage;
        }

        @Override
        void doReportConflict(long existingNodeId, long addedNodeId, KEY conflictingKey) {
            try {
                allConflictingKeys.add(conflictingKey);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }

        IndexKeyStorage.KeyEntryCursor<KEY> allConflicts() throws IOException {
            allConflictingKeys.doneAdding();
            return allConflictingKeys.reader();
        }

        void relaxUniqueness(KEY key) {
            key.setCompareId(true);
        }
    }

    /**
     * Cancels the jobs building the key ranges when the population is cancelled, or one of them failed.
     */
    private static class RangeCancellation implements BlockStorage.Cancellation {
        private final BlockStorage.Cancellation populationCancellation;
        private volatile boolean failed;

        RangeCancellation(BlockStorage.Cancellation populationCancellation) {
            this.populationCancellation = populationCancellation;
        }

        void fail() {
            failed = true;
        }

        @Override
        public boolean cancelled() {
            return failed || populationCancellation.cancelled();
        }
    }

    private static class ConflictDetectors<KEY extends NativeIndexKey<KEY>> implements AutoCloseable {
        private final List<RecordingConflictDetector<KEY>> detectors = new ArrayList<>();

        RecordingConflictDetector<KEY> add(RecordingConflictDetector<KEY> detector) {
            detectors.add(detector);
            return detector;
        }

        @Override
        public void close() {
            closeAllUnchecked(detectors.stream()
                    .map(detector -> detector.allConflictingKeys)
                    .toList());
        }
    }

    private static class CompositeBuffer implements AutoCloseable {
        private final Collection<AutoCloseable> buffers = new ArrayList<>();

        public void addBuffer(AutoCloseable buffer) {
            buffers.add(buffer);
        }

        @Override
        public void close() {
            closeAllUnchecked(buffers);
        }
    }

    public interface Monitor extends BlockStorage.Monitor {
        void scanCompletedStarted();

        void scanCompletedEnded();

        class Adapter extends BlockStorage.Monitor.Adapter implements Monitor {
            @Override
            public void scanCompletedStarted() {}

            @Override
            public void scanCompletedEnded() {}
        }
    }

    private class AfterScanIndexUpdater extends DelegatingIndexUpdater {
        public AfterScanIndexUpdater(IndexUpdater delegate) {
            super(delegate);
        }

        @Override
        public void process(IndexEntryUpdate update) throws IndexEntryConflictException {
            ValueIndexEntryUpdate valueUpdate = asValueUpdate(update);
            validateUpdate(valueUpdate);
            if (ignoreStrategy.ignore(valueUpdate)) {
                return;
            }
            numberOfIndexUpdatesSinceSample.incrementAndGet();
            super.process(update);
        }
    }

    private class ConcurrentUpdatesIndexUpdater implements IndexUpdater {
        private final CursorContext cursorContext;
        private final KEY key;
        private volatile boolean closed;

        public ConcurrentUpdatesIndexUpdater(CursorContext cursorContext) {
            this.cursorContext = cursorContext;
            this.key = layout.newKey();
        }

        @Override
        public void process(IndexEntryUpdate update) {
            assertOpen();
            try {
                ValueIndexEntryUpdate valueUpdate = asValueUpdate(update);
                validateUpdate(valueUpdate);
                if (ignoreStrategy.ignore(valueUpdate)) {
                    return;
                }
                // A change might just be an add or a remove for indexes not supporting all value types.
                // Let's do any necessary conversion now and store it as the actual update the index needs.
                processExternalUpdate(ignoreStrategy.toEquivalentUpdate(valueUpdate));
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }

        private void processExternalUpdate(ValueIndexEntryUpdate update) throws IOException {
            long entityId = update.getEntityId();
            long version = this.cursorContext.getVersionContext().committingTransactionId();
            initializeKeyFromUpdate(key, entityId, update.values());
            switch (update.updateMode()) {
                case ADDED -> externalUpdates.add(true, key, version);
                case REMOVED -> externalUpdates.add(false, key, version);
                case CHANGED -> {
                    externalUpdates.add(true, key, version);
                    initializeKeyFromUpdate(key, entityId, update.beforeValues());
                    externalUpdates.add(false, key, version);
                }
            }
        }

        @Override
        public void close() {
            closed = true;
        }

        private void assertOpen() {
            if (closed) {
                throw new IllegalStateException("Updater has been closed");
            }
        }
    }
}
