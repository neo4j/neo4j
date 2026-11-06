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

import static java.nio.file.StandardOpenOption.CREATE;
import static java.nio.file.StandardOpenOption.DELETE_ON_CLOSE;
import static java.nio.file.StandardOpenOption.TRUNCATE_EXISTING;
import static org.apache.commons.lang3.ArrayUtils.EMPTY_BYTE_ARRAY;
import static org.neo4j.internal.blockformat.BlockConstants.NULL;
import static org.neo4j.internal.blockformat.Bytes.get6BLong;
import static org.neo4j.internal.blockformat.Bytes.put6BLong;
import static org.neo4j.internal.blockformat.RelationshipId.LocalScheme.decode;
import static org.neo4j.internal.blockformat.RelationshipId.isMapped;
import static org.neo4j.internal.blockformat.importer.ApplicationModeEncoding.decodeApplicationMode;
import static org.neo4j.internal.blockformat.importer.ApplicationModeEncoding.encodeApplicationMode;
import static org.neo4j.internal.blockformat.importer.NodeRangeData.MAX_COUNTER_VALUE;
import static org.neo4j.internal.blockformat.importer.NodeRangeData.countFromRangeData;
import static org.neo4j.internal.blockformat.importer.NodeRangeData.relationshipPointerFromRangeData;
import static org.neo4j.io.IOUtils.closeAll;
import static org.neo4j.io.IOUtils.closeAllUnchecked;
import static org.neo4j.io.pagecache.context.CursorContext.NULL_CONTEXT;

import java.io.Closeable;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.OpenOption;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Function;
import java.util.function.LongPredicate;
import java.util.function.LongSupplier;
import org.eclipse.collections.api.IntIterable;
import org.eclipse.collections.api.factory.primitive.LongSets;
import org.eclipse.collections.api.set.ImmutableSet;
import org.eclipse.collections.api.set.primitive.MutableLongSet;
import org.neo4j.batchimport.api.InputIterator;
import org.neo4j.batchimport.api.input.ApplicationMode;
import org.neo4j.batchimport.api.input.InputChunk;
import org.neo4j.internal.batchimport.BackgroundFlusher;
import org.neo4j.internal.batchimport.cache.NumberArrayFactory;
import org.neo4j.internal.blockformat.BlockByteBuffer;
import org.neo4j.internal.blockformat.RelationshipId;
import org.neo4j.internal.blockformat.VByte;
import org.neo4j.internal.blockformat.importer.PropertiesEncoder.EncodedProperties;
import org.neo4j.internal.helpers.progress.ProgressListener;
import org.neo4j.io.IOUtils;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.fs.StoreChannel;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.io.pagecache.PageCursor;
import org.neo4j.io.pagecache.PagedFile;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.io.pagecache.impl.muninn.StoreFile;
import org.neo4j.logging.internal.LogService;
import org.neo4j.memory.EmptyMemoryTracker;
import org.neo4j.storageengine.api.StorageProperty;
import org.neo4j.util.VisibleForTesting;

/**
 * Collects relationships and groups them by node to be able to apply many relationships for a single node at once.
 * <p>
 * Three page cache files are used for this:
 * <ul>
 *   <li>
 *       A potentially sparse file offset by node id. Each node record keeps a count of number of relationships for the node and
 *       a pointer to the last collected relationship entry. The counter is for estimating when a node turns dense, it will wrap on
 *       occasions and should not be trusted as an actual count.
 *   </li>
 *   <li>
 *       A file consisting of relationship entries where each entry contains node id of the other end of the relationship, the
 *       type of the relationship, direction and a pointer to properties. The entries form a linked list of relationship entries,
 *       so each entry might point to another one. The file containing nodes points to the last entry.
 *       There will be two entries per relationship unless the relationship is a loop.
 *   </li>
 *   <li>
 *       A file containing encoded properties for a relationship, shared between both ends of the relationship.
 *   </li>
 * </ul>
 * <p>
 * The collector is responsible for determining when collected relationships should be applied and coordinates this decision
 * among all worker threads that is sorting and applying.
 */
class BatchCollector implements Closeable {
    /**
     * Configurable variables that affects relationship import.
     *
     * @param numberOfWorkers               Number of worker threads that will be used during import. Important to
     *                                      set this to correct number since it is needed to safely transition
     *                                      between different states.
     * @param temporaryPath                 Path where temporary mapped files will be written.
     * @param applyBatchSize                Number of nodes with relationships that a batch consists of when applying
     *                                      the sorted relationships.
     * @param sorterSizeSwitchFactor        Factor of sorter data size over page cache size, at which to switch
     *                                      internal generation within the currently imported relationship range
     */
    record Configuration(int numberOfWorkers, Path temporaryPath, int applyBatchSize, double sorterSizeSwitchFactor) {
        static double DEFAULT_SORTER_SIZE_SWITCH_FACTOR = 0.35;
    }

    enum Workload {
        SORT,
        APPLY,
        WAIT,
        DONE,
    }

    private enum State {
        INIT,
        SORT, // Next worker will be requested to sort
        DRAIN_SORTERS, // Wait for all workers to complete sorting
        APPLY, // Apply sorted data
        DRAIN_APPLIERS, // Wait for all workers to complete applying
        ERROR, // Worker failed
        DONE, // Everything has been sorted and applied or an error occured
    }

    private static final String DATABASE = "Neo4j$RelsImport";
    private final ImmutableSet<OpenOption> temporaryFileMapOptions;

    private final FileSystemAbstraction fileSystem;
    private final PageCache pageCache;
    private final NodeIdRange nodeIdRange;
    private final BackgroundFlusher pageCacheFlusher;
    private final NodeApplyLocking nodeApplyLocking;
    private final NodeRangeData nodeRangeData;
    private final int maxRelationshipsPerNodeBatchSize;
    private final Configuration configuration;
    private final ImportError error;
    private final NodeRelationshipData nodeLocalRelationshipIdsFile;
    private final Function<NodeIdRange.Range, Closeable> x1WarmerSupplier;
    private final boolean verboseProgressOutput;

    private SorterWork sorterWork;
    private ApplierWork applierWork;
    private State state;
    private Closeable x1Warmer;
    private NodeIdRange.Range currentRange;
    private final int pagePayloadSize;
    private boolean sortedAll;
    private WrappedExternalProgressMonitor wrappedExternalProgressMonitor;

    BatchCollector(
            FileSystemAbstraction fileSystem,
            PageCache pageCache,
            Configuration configuration,
            LogService logService,
            long highNodeId,
            ImmutableSet<OpenOption> openOptions,
            NodeIdRange nodeIdRange,
            NumberArrayFactory numberArrayFactory,
            Function<NodeIdRange.Range, Closeable> x1WarmerSupplier,
            BackgroundFlusher pageCacheFlusher,
            NodeApplyLocking nodeApplyLocking,
            WrappedExternalProgressMonitor wrappedExternalProgressMonitor,
            boolean verboseProgressOutput)
            throws IOException {
        this(
                fileSystem,
                pageCache,
                configuration,
                logService,
                highNodeId,
                openOptions,
                nodeIdRange,
                numberArrayFactory,
                x1WarmerSupplier,
                pageCacheFlusher,
                nodeApplyLocking,
                wrappedExternalProgressMonitor,
                verboseProgressOutput,
                new NodeRangeData(numberArrayFactory, nodeIdRange),
                MAX_COUNTER_VALUE);
    }

    @VisibleForTesting
    BatchCollector(
            FileSystemAbstraction fileSystem,
            PageCache pageCache,
            Configuration configuration,
            LogService logService,
            long highNodeId,
            ImmutableSet<OpenOption> openOptions,
            NodeIdRange nodeIdRange,
            NumberArrayFactory numberArrayFactory,
            Function<NodeIdRange.Range, Closeable> x1WarmerSupplier,
            BackgroundFlusher pageCacheFlusher,
            NodeApplyLocking nodeApplyLocking,
            WrappedExternalProgressMonitor wrappedExternalProgressMonitor,
            boolean verboseProgressOutput,
            NodeRangeData nodeRangeData,
            int maxRelationshipsPerNodeBatchSize)
            throws IOException {
        this.fileSystem = fileSystem;
        this.temporaryFileMapOptions = temporaryFileMapOptions(openOptions);
        this.pageCache = pageCache;
        this.configuration = configuration;
        this.nodeIdRange = nodeIdRange;
        this.pageCacheFlusher = pageCacheFlusher;
        this.nodeApplyLocking = nodeApplyLocking;
        this.verboseProgressOutput = verboseProgressOutput;
        this.nodeRangeData = nodeRangeData;
        this.maxRelationshipsPerNodeBatchSize = maxRelationshipsPerNodeBatchSize;
        this.state = State.INIT;
        this.pagePayloadSize = pageCache.pagePayloadSize(temporaryFileMapOptions);

        this.nodeLocalRelationshipIdsFile = new NodeRelationshipData(
                pageCache,
                configuration.temporaryPath,
                pagePayloadSize,
                NodeRelationshipData.longArraySupplier(numberArrayFactory, nodeIdRange, EmptyMemoryTracker.INSTANCE),
                true);
        this.error = new ImportError(logService.getUserLog(this.getClass()));
        this.x1WarmerSupplier = x1WarmerSupplier;
        this.wrappedExternalProgressMonitor = wrappedExternalProgressMonitor;
    }

    static ImmutableSet<OpenOption> temporaryFileMapOptions(ImmutableSet<OpenOption> openOptions) {
        return openOptions.newWithAll(List.of(CREATE, TRUNCATE_EXISTING, DELETE_ON_CLOSE));
    }

    Sorter newWorkerSorter() {
        return new Sorter(error, maxRelationshipsPerNodeBatchSize, pagePayloadSize);
    }

    RegisteredRelationshipBatch newWorkerApplier() {
        return new RegisteredRelationshipBatch(error, pagePayloadSize);
    }

    void initializeRange(int rangeIndex) throws IOException {
        currentRange = nodeIdRange.range(rangeIndex);
        state = State.INIT;
        nodeLocalRelationshipIdsFile.cacheRange(currentRange);
        nodeRangeData.setRange(currentRange);
        sortedAll = false;
    }

    void endRange() throws IOException {
        nodeLocalRelationshipIdsFile.closeCache();
    }

    synchronized Workload next(
            InputIterator inputs,
            InputChunk inputChunk,
            Sorter workersSorter,
            RegisteredRelationshipBatch workersApplier,
            Sorter.Applier applier,
            ProgressListener progress,
            CursorContext context)
            throws IOException {
        switch (state) {
            case INIT:
                state = State.SORT;
                sorterWork = new SorterWork(
                        fileSystem,
                        pageCache,
                        configuration.temporaryPath(),
                        nodeLocalRelationshipIdsFile,
                        nodeApplyLocking,
                        nodeRangeData,
                        temporaryFileMapOptions,
                        context);
                x1Warmer = x1WarmerSupplier.apply(currentRange);
            // Intentional fall through
            case SORT:
                wrappedExternalProgressMonitor.setPhaseIndex(0);
                assert sorterWork != null;
                // Check if we need to switch generation.
                var sorterSizeInPageCache = sorterWork.estimateSizeInPageCache();
                long pageCacheSize = pagePayloadSize * pageCache.maxCachedPages();
                double threshold = pageCacheSize * configuration.sorterSizeSwitchFactor;
                boolean switchGeneration = sorterSizeInPageCache > threshold;
                if (!switchGeneration) {
                    if (sorterWork.next(inputs, inputChunk, workersSorter, applier)) {
                        return Workload.SORT;
                    }
                    sortedAll = true;
                } else if (verboseProgressOutput) {
                    progress.mark('|');
                }
                state = State.DRAIN_SORTERS;
            // Intentional fall through
            case DRAIN_SORTERS:
                assert sorterWork != null;
                workersSorter.unbind();
                if (sorterWork.refCount.get() > 0) {
                    return Workload.WAIT;
                }
                // All workers sorting this range are done. Start applying.
                // Initialize the applier
                applierWork = sorterWork.toApplierWork(configuration.applyBatchSize());
                if (applierWork == null) {
                    sorterWork = null;
                    state = State.DONE;
                    return Workload.DONE;
                }
                sorterWork = null;
                state = State.APPLY;
            // Intentional fall through
            case APPLY:
                wrappedExternalProgressMonitor.setPhaseIndex(1);
                assert applierWork != null;
                if (applierWork.next(workersApplier)) {
                    return Workload.APPLY;
                }
                workersApplier.unbind();
                if (sortedAll) {
                    state = State.DONE;
                    return Workload.DONE;
                }
                state = State.DRAIN_APPLIERS;
            // Intentional fall through
            case DRAIN_APPLIERS:
                if (applierWork != null) {
                    // More data to apply?
                    if (applierWork.next(workersApplier)) {
                        return Workload.APPLY;
                    }
                    // Nothing more to apply for this worker for this range.
                    // Might be other workers still working that we need to wait for.
                    workersApplier.unbind();
                    if (!sortedAll) {
                        applier.flush(true);
                    }
                    if (applierWork.refCount.get() > 0) {
                        return Workload.WAIT;
                    }
                }

                // Applying this generation completed, either completely done or need more sorting
                if (!sortedAll) {
                    pageCacheFlusher.resumeSingle();
                    nodeRangeData.clear();
                    state = State.SORT;
                    sorterWork = new SorterWork(
                            fileSystem,
                            pageCache,
                            configuration.temporaryPath(),
                            nodeLocalRelationshipIdsFile,
                            nodeApplyLocking,
                            nodeRangeData,
                            temporaryFileMapOptions,
                            NULL_CONTEXT);
                    if (sorterWork.next(inputs, inputChunk, workersSorter, applier)) {
                        return Workload.SORT;
                    }
                    sorterWork.close();
                    sorterWork = null;
                    sortedAll = true;
                }

                state = State.DONE;
            // Intentional fall through
            case DONE:
                workersApplier.unbind();
                return Workload.DONE;
            case ERROR:
                workersSorter.unbind();
                workersApplier.unbind();
                return Workload.DONE;
            default:
                state = State.ERROR;
                error.error(new IllegalStateException());
                return Workload.DONE;
        }
    }

    static int estimateTempDataSizePerRelationship(boolean singleRange) {
        // based on Sorter#encodeRelationship and Sorter#writeProperties
        int roughSingleRelationshipTempDataSize = 16;
        int roughSinglePropertyTempDataSize = 5;

        int roughRelationshipTempDataSize = roughSingleRelationshipTempDataSize * 2;
        int roughPropertyTempDataSize =
                singleRange ? roughSinglePropertyTempDataSize : roughSinglePropertyTempDataSize * 2;

        // This is w/o the actual property data
        return roughRelationshipTempDataSize + roughPropertyTempDataSize;
    }

    void error(Throwable e, RegisteredRelationshipBatch applier, Sorter sorter) {
        error.error(e);
        state = State.ERROR;
        applier.unbind();
        sorter.unbind();
    }

    Throwable error() {
        return error.error();
    }

    @Override
    public void close() throws IOException {
        IOUtils.closeAll(
                () -> {
                    if (sorterWork != null) {
                        sorterWork.close();
                        sorterWork = null;
                    }
                },
                nodeRangeData,
                nodeLocalRelationshipIdsFile,
                x1Warmer);
    }

    static void checkCursor(PageCursor cursor) throws IOException {
        cursor.checkAndClearCursorException();
        if (cursor.checkAndClearBoundsFlag()) {
            throw new IOException(String.format("Cursor exception on %d", cursor.getCurrentPageId()));
        }
    }

    static class SorterWork implements Closeable {
        private final NodeRelationshipData nodeLocalRelationshipIdsFile;
        private final NodeApplyLocking nodeLocking;
        private final CursorContext cursorContext;
        private final AtomicLong dataPage = new AtomicLong();
        private final AtomicLong relsPage = new AtomicLong();
        private final AtomicLong lowId = new AtomicLong(Long.MAX_VALUE);
        private final AtomicLong highId = new AtomicLong(Long.MIN_VALUE);
        private final AtomicInteger refCount = new AtomicInteger();
        private final LongAdder relsCount = new LongAdder();
        private final int payloadSize;
        private final AtomicLong largeRelPropsPos = new AtomicLong();

        private NodeRangeData nodeRangeData;
        private PagedFile relationshipsFile;
        private PagedFile propertiesFile;
        private StoreChannel largePropertiesFile;

        SorterWork(
                FileSystemAbstraction fileSystem,
                PageCache pageCache,
                Path temp,
                NodeRelationshipData nodeLocalRelationshipIdsFile,
                NodeApplyLocking nodeLocking,
                NodeRangeData nodeRangeData,
                ImmutableSet<OpenOption> temporaryFileMapOptions,
                CursorContext cursorContext)
                throws IOException {
            this.nodeLocalRelationshipIdsFile = nodeLocalRelationshipIdsFile;
            this.nodeLocking = nodeLocking;
            this.nodeRangeData = nodeRangeData;
            this.relationshipsFile = pageCache.map(
                    new StoreFile(Paths.get(temp.toString(), "relationships")), DATABASE, temporaryFileMapOptions);
            this.propertiesFile = pageCache.map(
                    new StoreFile(Paths.get(temp.toString(), "relationshipProperties")),
                    DATABASE,
                    temporaryFileMapOptions);
            this.largePropertiesFile = fileSystem.open(
                    Paths.get(temp.toString(), "relationshipLargeProps"),
                    Set.of(CREATE, TRUNCATE_EXISTING, StandardOpenOption.WRITE, StandardOpenOption.READ));
            this.cursorContext = cursorContext;
            this.payloadSize = pageCache.pagePayloadSize(temporaryFileMapOptions);
        }

        private long estimateSizeInPageCache() {
            // Ignore used page cache occupied by node to relationships for now
            return (dataPage.get() + relsPage.get()) * payloadSize;
        }

        private void trackLowId(long nodeId) {
            long from;
            long to;
            do {
                from = lowId.get();
                if (nodeId < from) {
                    to = nodeId;
                } else {
                    break;
                }
            } while (!lowId.compareAndSet(from, to));
        }

        private void trackHighId(long nodeId) {
            long from;
            long to;
            do {
                from = highId.get();
                if (nodeId > from) {
                    to = nodeId;
                } else {
                    break;
                }
            } while (!highId.compareAndSet(from, to));
        }

        private void trackRegisteredNode(long nodeId) {
            trackLowId(nodeId);
            trackHighId(nodeId);
        }

        private long allocatePageForRelationships() {
            return relsPage.getAndIncrement();
        }

        private long allocatePageForProperties() {
            return dataPage.getAndIncrement();
        }

        void registeredRelationship() {
            relsCount.add(1);
        }

        private boolean next(InputIterator inputs, InputChunk inputChunk, Sorter workerSorter, Sorter.Applier applier)
                throws IOException {
            if (inputs.next(inputChunk)) {
                workerSorter.bind(this, cursorContext, applier);
                return true;
            }
            workerSorter.unbind();
            return false;
        }

        private ApplierWork toApplierWork(int batchSize) throws IOException {
            if (relsCount.sum() > 0) {
                // Transfer ownership of mapped files to applier
                // Could perhaps do this by mapping again and relying on page cache ref counting instead
                var applier = new ApplierWork(
                        nodeRangeData,
                        relationshipsFile,
                        propertiesFile,
                        largePropertiesFile,
                        cursorContext,
                        lowId.get(),
                        highId.get(),
                        batchSize);
                nodeRangeData = null;
                relationshipsFile = null;
                propertiesFile = null;
                return applier;
            }
            close();
            return null;
        }

        private void ref() {
            refCount.incrementAndGet();
        }

        private void unref() {
            refCount.decrementAndGet();
        }

        @Override
        public void close() throws IOException {
            closeAll(relationshipsFile, propertiesFile, largePropertiesFile);
            nodeRangeData = null;
            relationshipsFile = null;
            propertiesFile = null;
            largePropertiesFile = null;
        }
    }

    static class ApplierWork {
        private final NodeRangeData nodeRangeData;
        private final PagedFile relationshipsFile;
        private final PagedFile propertiesFile;
        private final StoreChannel largePropertiesFile;
        private final CursorContext cursorContext;

        private final long highId;
        private final int batchSize;
        private volatile long nextId;
        private final AtomicInteger refCount;

        private ApplierWork(
                NodeRangeData nodeRangeData,
                PagedFile relationshipsFile,
                PagedFile propertiesFile,
                StoreChannel largePropertiesFile,
                CursorContext cursorContext,
                long lowId,
                long highId,
                int batchSize) {
            this.nodeRangeData = nodeRangeData;
            this.relationshipsFile = relationshipsFile;
            this.propertiesFile = propertiesFile;
            this.largePropertiesFile = largePropertiesFile;
            this.cursorContext = cursorContext;
            this.nextId = lowId;
            this.highId = highId;
            this.batchSize = batchSize;
            this.refCount = new AtomicInteger();
        }

        private void close() {
            closeAllUnchecked(relationshipsFile, propertiesFile, largePropertiesFile);
        }

        private void ref() {
            refCount.incrementAndGet();
        }

        private void unref() {
            var count = refCount.decrementAndGet();
            if (count == 0) {
                close();
            }
        }

        synchronized boolean next(RegisteredRelationshipBatch applier) throws IOException {
            // Done?
            if (nextId > highId) {
                applier.unbind();
                return false;
            }
            applier.bind(this, cursorContext);
            var startId = nextId;
            var endId = Math.min(nextId + batchSize, highId);
            nextId = endId + 1;
            applier.scan(startId, endId);
            return true;
        }
    }

    private static class SortDataPointerAllocator {
        private final LongSupplier globalAllocator;
        private final int payloadSize;
        private long pageStartPointer;
        private int offset;

        private SortDataPointerAllocator(LongSupplier globalAllocator, int payloadSize) {
            this.globalAllocator = globalAllocator;
            this.payloadSize = payloadSize;
            this.offset = payloadSize;
        }

        long allocate(PageCursor cursor, int size) throws IOException {
            if (offset + size > payloadSize) {
                var page = globalAllocator.getAsLong();
                pageStartPointer = page * payloadSize;
                offset = 0;
                cursor.next(page);
            }
            cursor.setOffset(offset);
            var pointer = pageStartPointer + offset;
            offset += size;
            return pointer;
        }
    }

    static class Sorter {
        static final LongPredicate ALLOW = relationshipId -> true;
        private static final byte REL_MODE_SHIFT = 2;
        private static final int REL_OUTGOING = 0b1000_0000;
        private static final int REL_RELATIVE_OTHER_NODE = 0b0100_0000;
        private static final int PROP_EMPTY = 0b1000_0000;
        private static final int PROP_OFFLOADED = 0b100_0000;
        // Essentially half a page minus the max header size of properties data
        // After this the properties data will instead encode a pointer to a "largePropertiesFile"
        @VisibleForTesting
        static final int LARGE_PROPERTIES_THRESHOLD = 4050;

        private final int maxRelationshipsPerNodeBatchSize;
        private final BlockByteBuffer scratchBuffer;
        private final RegisteredRelationshipIterator relationships;

        private NodeRelationshipData.Client nodeLocalRelationshipIdsClient;
        private NodeRangeData nodeRangeData;
        private PageCursor relationshipCursor;
        private PageCursor propertiesCursor;
        private PageCursor applyRelationshipCursor;
        private PageCursor applyPropertyCursor;
        private SorterWork sorterWork;

        private long currentPropertiesPtr;
        private SortDataPointerAllocator relationshipsPointerAllocator;
        private SortDataPointerAllocator propertiesPointerAllocator;
        private Applier applier;

        Sorter(ImportError errorReference, int maxRelationshipsPerNodeBatchSize, int pagePayloadSize) {
            this.maxRelationshipsPerNodeBatchSize = maxRelationshipsPerNodeBatchSize;
            this.scratchBuffer = BlockByteBuffer.allocate(pagePayloadSize);
            this.relationships = new RegisteredRelationshipIterator(errorReference, pagePayloadSize);
        }

        void bind(SorterWork nextSorterWork, CursorContext cursorContext, Applier applier) throws IOException {
            if (sorterWork == null) {
                unbind();
                nextSorterWork.ref();
                nodeLocalRelationshipIdsClient = nextSorterWork.nodeLocalRelationshipIdsFile.newClient(cursorContext);
                nodeRangeData = nextSorterWork.nodeRangeData;
                propertiesCursor = nextSorterWork.propertiesFile.io(
                        PageCursor.UNBOUND_PAGE_ID, PagedFile.PF_SHARED_WRITE_LOCK, cursorContext);
                relationshipCursor = nextSorterWork.relationshipsFile.io(
                        PageCursor.UNBOUND_PAGE_ID, PagedFile.PF_SHARED_WRITE_LOCK, cursorContext);
                applyPropertyCursor = nextSorterWork.propertiesFile.io(
                        PageCursor.UNBOUND_PAGE_ID, PagedFile.PF_SHARED_WRITE_LOCK, cursorContext);
                applyRelationshipCursor = nextSorterWork.relationshipsFile.io(
                        PageCursor.UNBOUND_PAGE_ID, PagedFile.PF_SHARED_WRITE_LOCK, cursorContext);
                sorterWork = nextSorterWork;
                relationshipsPointerAllocator =
                        new SortDataPointerAllocator(sorterWork::allocatePageForRelationships, sorterWork.payloadSize);
                propertiesPointerAllocator =
                        new SortDataPointerAllocator(sorterWork::allocatePageForProperties, sorterWork.payloadSize);
            }
            this.applier = applier;
        }

        void unbind() {
            if (sorterWork != null) {
                closeAllUnchecked(
                        // Flush the applier, ensuring that all e.g. ID updates gets applied before potentially
                        // moving on to a new generation or sorting.
                        () -> applier.flush(true),
                        nodeLocalRelationshipIdsClient,
                        propertiesCursor,
                        relationshipCursor,
                        applyPropertyCursor,
                        applyRelationshipCursor);
                sorterWork.unref();
                sorterWork = null;
            }
        }

        interface Applier extends Closeable {
            /**
             * Applies a batch of relationships for a specific node during the "register" phase of import.
             * I.e. this call can potentially execute concurrently with another call for the same node.
             * Therefor additional locking care need to be taken.
             * @param relationships relationships to apply for the node specified by the {@link RelationshipIterator}.
             * @param nodeLocking lock coordinator.
             * @throws IOException on I/O related error.
             */
            void applyBatch(RelationshipIterator relationships, NodeApplyLocking nodeLocking) throws IOException;

            /**
             * A gentle nudge to let this applier know that this is could be a good time to flush various batches
             * or state that is built up for performance.
             * @param forcedAndBlocking if {@code true} then any batched state needs to be flushed, even if not
             * beyond some certain threshold in size, and also that this method call must block until the flushed
             * data has been applied. If {@code false} then this applier can choose to flush or not flush,
             * and it doesn't need to await their completion.
             * @throws IOException on I/O error.
             */
            void flush(boolean forcedAndBlocking) throws IOException;
        }

        long allocateRelationshipId(
                CursorContext cursorContext,
                Function<CursorContext, Long> mappedRelationshipIdAllocator,
                long relationshipId,
                long startNodeId,
                long endNodeId,
                int type,
                NodeIdRange.Range nodeIdRange)
                throws IOException {
            if (relationshipId != NULL) {
                return relationshipId;
            }

            boolean startNodeInRange = nodeIdRange.covers(startNodeId);
            boolean endNodeInRange = nodeIdRange.covers(endNodeId);
            if (!startNodeInRange && !endNodeInRange) {
                throw new IllegalArgumentException("At least one of the nodes must be within the current range "
                        + nodeIdRange + ", startNodeId:" + startNodeId + ", endNodeId:" + endNodeId);
            }
            var loop = startNodeId == endNodeId;
            // For incremental import it's slightly more favorable to look at the higher node ID,
            // or more precisely whichever node is incrementally added, first because then we can
            // potentially avoid loading existing node-local relationship IDs.
            // And to preserve the functionality of using the start node as first node to look at
            // during initial import the selection is conditional.
            // Favor node that is inside the range
            long firstNodeId = startNodeInRange ? startNodeId : endNodeId;
            long secondNodeId = startNodeInRange ? endNodeId : startNodeId;
            boolean firstNodeIsOutgoing = firstNodeId == startNodeId;
            relationshipId = getLocalRelationshipId(firstNodeId, type, firstNodeIsOutgoing);
            if (relationshipId == NULL && !loop) {
                relationshipId = getLocalRelationshipId(secondNodeId, type, !firstNodeIsOutgoing);
            }
            return relationshipId != NULL ? relationshipId : mappedRelationshipIdAllocator.apply(cursorContext);
        }

        /**
         *
         * @param mode the {@link ApplicationMode} under which the relationship should be processed
         * @param relationshipId the ID of the relationship
         * @param startNodeId the ID of the start node
         * @param endNodeId the ID of the end node
         * @param type the type of the relationship
         * @param getProperties the encoded properties
         * @param applier how to add the relationship to the stores
         * @param progress the progress reporter
         * @param generatedRelationshipIdAction filter to check whether the relationship should be applied
         * @param nodeIdRange the current node range being processed
         * @param relationshipToImportLaterWriter the writer used to track relationships that should be processed in a
         *                                        future {@link NodeIdRange.Range}
         * @return flag indicating that the relationship was processed successfully and whether it was the first time
         * it was encountered, i.e. the creation of the relationship is only tracked once for the start|end=>end|start
         * directions stored in block format
         * @throws IOException if unable to process the relationship
         */
        boolean registerRelationship(
                ApplicationMode mode,
                long relationshipId,
                long startNodeId,
                long endNodeId,
                int type,
                PropertiesEncoder getProperties,
                Applier applier,
                ProgressListener progress,
                LongPredicate generatedRelationshipIdAction,
                NodeIdRange.Range nodeIdRange,
                RelationshipsToImportLater.Writer relationshipToImportLaterWriter)
                throws IOException {
            assert relationshipId != NULL : "Relationship ID should have been allocated before calling this method";
            assert sanityCheckRelationshipId(relationshipId, startNodeId, endNodeId, type)
                    : "Mismatching relationship ID " + relationshipId + " for nodes " + startNodeId + ", " + endNodeId
                            + " and type " + type;
            boolean startNodeInRange = nodeIdRange.covers(startNodeId);

            currentPropertiesPtr = NULL;
            var loop = startNodeId == endNodeId;
            boolean firstTimeRelationshipHasBeenSeen = nodeIdRange.covers(Math.min(startNodeId, endNodeId));

            long firstNodeId = startNodeInRange ? startNodeId : endNodeId;
            long secondNodeId = startNodeInRange ? endNodeId : startNodeId;
            boolean firstNodeIsOutgoing = firstNodeId == startNodeId;

            EncodedProperties properties;
            long unregisteredNodeId;
            int numSidesActuallyRegistered = 0;
            if (firstTimeRelationshipHasBeenSeen && !generatedRelationshipIdAction.test(relationshipId)) {
                return false;
            }

            properties = getProperties.encodeProperties(startNodeId, relationshipId);
            if (registerRelationshipAndUnlock(
                    mode,
                    firstNodeId,
                    secondNodeId,
                    type,
                    firstNodeIsOutgoing,
                    relationshipId,
                    properties.buffer(),
                    properties.offloaded(),
                    applier,
                    nodeIdRange,
                    relationshipToImportLaterWriter)) {
                numSidesActuallyRegistered++;
            }
            unregisteredNodeId = secondNodeId;

            if (!loop) {
                boolean outgoing = unregisteredNodeId == startNodeId;
                var otherNodeId = outgoing ? endNodeId : startNodeId;
                if (registerRelationshipAndUnlock(
                        mode,
                        unregisteredNodeId,
                        otherNodeId,
                        type,
                        outgoing,
                        relationshipId,
                        properties.buffer(),
                        properties.offloaded(),
                        applier,
                        nodeIdRange,
                        relationshipToImportLaterWriter)) {
                    numSidesActuallyRegistered++;
                }
            } else {
                numSidesActuallyRegistered++;
            }
            progress.add(numSidesActuallyRegistered);
            sorterWork.registeredRelationship();
            return firstTimeRelationshipHasBeenSeen;
        }

        private boolean sanityCheckRelationshipId(long relationshipId, long startNodeId, long endNodeId, int type) {
            if (!isMapped(relationshipId)) {
                RelationshipId.LocalScheme decoded = decode(relationshipId);
                return decoded.type(relationshipId) == type
                        && (decoded.nodeId(relationshipId) == startNodeId
                                || decoded.nodeId(relationshipId) == endNodeId);
            }
            return true;
        }

        private boolean registerRelationshipAndUnlock(
                ApplicationMode mode,
                long nodeId,
                long otherNodeId,
                int type,
                boolean outgoing,
                long relationshipId,
                BlockByteBuffer properties,
                boolean propertiesOffloaded,
                Applier applier,
                NodeIdRange.Range nodeIdRange,
                RelationshipsToImportLater.Writer relationshipToImportLaterWriter)
                throws IOException {
            var propertiesPos = properties.position();
            try {
                if (!nodeIdRange.covers(nodeId)) {
                    if (nodeIdRange.isAbove(nodeId)) {
                        long startNodeId = outgoing ? nodeId : otherNodeId;
                        long endNodeId = outgoing ? otherNodeId : nodeId;
                        relationshipToImportLaterWriter.writeFinal(
                                mode,
                                startNodeId,
                                endNodeId,
                                type,
                                relationshipId,
                                properties.raw(),
                                propertiesOffloaded);
                    }
                    return false;
                }

                sorterWork.trackRegisteredNode(nodeId);
                long compactRelationshipId = RelationshipId.toCompact(relationshipId);
                register(
                        mode,
                        compactRelationshipId,
                        nodeId,
                        otherNodeId,
                        type,
                        outgoing,
                        properties,
                        propertiesOffloaded,
                        applier);
            } finally {
                // Writing the properties from the properties buffer changes position in the buffer
                // and so it needs to be restored when registering the other side of the relationship.
                properties.position(propertiesPos);
            }
            return true;
        }

        private long getLocalRelationshipId(long nodeId, int type, boolean outgoing) throws IOException {
            var scheme = RelationshipId.LocalScheme.get(nodeId, type, outgoing);
            if (scheme != null) {
                var nextLocalRelationshipId = nodeLocalRelationshipIdsClient.getAndIncrementNextLocalRelationshipId(
                        nodeId, type, scheme.maxLocalId(), sorterWork.nodeLocking);
                if (nextLocalRelationshipId != NULL) {
                    return scheme.encode(nodeId, type, nextLocalRelationshipId);
                }
            }
            return NULL;
        }

        private void register(
                ApplicationMode mode,
                long compactRelationshipId,
                long nodeId,
                long otherNodeId,
                int type,
                boolean outgoing,
                BlockByteBuffer properties,
                boolean propertiesOffloaded,
                Applier applier)
                throws IOException {
            // Write the shared properties
            if (currentPropertiesPtr == NULL) {
                currentPropertiesPtr = writeProperties(compactRelationshipId, type, properties, propertiesOffloaded);
            }

            byte header = encodeRelationship(otherNodeId, outgoing, nodeId, currentPropertiesPtr);
            int size = scratchBuffer.limit();
            long pointer = relationshipsPointerAllocator.allocate(relationshipCursor, size);
            long previousPointerAndCounter = nodeRangeData.writeRelationshipPointer(nodeId, pointer);
            setPrevPointerInEncodedRelationship(relationshipPointerFromRangeData(previousPointerAndCounter, true));
            int offset = relationshipCursor.getOffset();
            // Write the data without the completion marker
            relationshipCursor.putBytes(scratchBuffer.array(), 0, size);
            // Write the completion marker
            relationshipCursor.putByte(offset, (byte) (header | encodeApplicationMode(mode) << REL_MODE_SHIFT));
            checkCursor(relationshipCursor);
            if (countFromRangeData(previousPointerAndCounter) == maxRelationshipsPerNodeBatchSize) {
                relationships.reset(
                        applyRelationshipCursor, applyPropertyCursor, pointer, sorterWork.largePropertiesFile, nodeId);
                applier.applyBatch(relationships, sorterWork.nodeLocking);
            }
        }

        private byte encodeRelationship(
                long otherNodeId, boolean outgoing, long nodeIdForReference, long propertiesPtr) {
            // Use a byte header as:
            //
            //  [droo,mmPP][8B prev pointer][other node ID][properties pointer][end marker]
            //  o - size code of other node id delta
            //  r - reference for other node id delta, 1 = node id, 0 = zero
            //  d - direction, 1 = outgoing, 0 = incoming
            //  P - size of properties pointer
            //  m - mode:
            //      01: CREATE
            //      10: UPDATE
            //      11: DELETE
            //
            //  The two 1's as well as the end marker acts as a marker for a completely written
            //  relationship, which comes into play for applying a batch mid-register "phase" where one
            //  node sees lots of relationships. At that point the thread that crosses the count threshold
            //  will apply all relationships and there can be threads that have very recently installed
            //  relationships in this chain, but not yet written (not at all or partly).
            //  Therefor the reader will verify the start markers and retry read until it sees those.
            //  This achieves concurrency control w/ locking.
            byte header = (byte) (outgoing ? REL_OUTGOING : 0);
            long otherNodeIdDelta;
            if (otherNodeId < nodeIdForReference || otherNodeId < (otherNodeId - nodeIdForReference)) {
                // Relative zero
                otherNodeIdDelta = otherNodeId;
            } else {
                // Relative this node
                header |= REL_RELATIVE_OTHER_NODE;
                otherNodeIdDelta = otherNodeId - nodeIdForReference;
            }
            byte otherNodeIdDeltaSizeCode = VByte.longValueSizeCode(otherNodeIdDelta);
            byte propertiesPointerSizeCode = VByte.longValueSizeCode(propertiesPtr);
            header |= (byte) (otherNodeIdDeltaSizeCode << 4) | propertiesPointerSizeCode;
            scratchBuffer.clear();
            scratchBuffer.put(header);
            // just reserve space for setting the prev pointer later
            scratchBuffer.position(scratchBuffer.position() + 6);
            VByte.encodeLongValue(otherNodeIdDelta, otherNodeIdDeltaSizeCode, scratchBuffer);
            VByte.encodeLongValue(propertiesPtr, propertiesPointerSizeCode, scratchBuffer);
            scratchBuffer.flip();
            return header;
        }

        private void setPrevPointerInEncodedRelationship(long previousPointer) {
            // right after the header byte
            put6BLong(scratchBuffer, previousPointer, 1);
        }

        private long writeProperties(
                long compactRelationshipId, int type, BlockByteBuffer properties, boolean offloaded)
                throws IOException {
            // Use a byte header as:
            //
            //  [zopp,ttii]
            //
            //  i - size code of compact relationship id
            //  z - properties zero
            //  p - size code of properties if not zero
            //  t - size code of type
            //  o - whether properties are offloaded
            //
            byte compactRelationshipIdSizeCode = VByte.longValueSizeCode(compactRelationshipId);
            int propertiesSize = properties.remaining();
            byte propertiesSizeCode = VByte.intValueSizeCode(propertiesSize);
            byte typeSizeCode = VByte.intValueSizeCode(type);
            byte header = (byte) ((propertiesSize == 0 ? PROP_EMPTY : 0)
                    | (offloaded ? PROP_OFFLOADED : 0)
                    | (propertiesSizeCode << 4)
                    | (typeSizeCode << 2)
                    | compactRelationshipIdSizeCode);
            scratchBuffer.clear();
            scratchBuffer.put(header);
            VByte.encodeLongValue(compactRelationshipId, compactRelationshipIdSizeCode, scratchBuffer);
            VByte.encodeIntValue(type, typeSizeCode, scratchBuffer);
            if (propertiesSize > 0) {
                VByte.encodeIntValue(propertiesSize, propertiesSizeCode, scratchBuffer);
                if (propertiesSize >= LARGE_PROPERTIES_THRESHOLD) {
                    long largePropertiesPosition = sorterWork.largeRelPropsPos.getAndAdd(propertiesSize);
                    scratchBuffer.putLong(largePropertiesPosition);
                    int rawBufferPosition = properties.raw().position();
                    try {
                        sorterWork.largePropertiesFile.writeAll(properties.raw(), largePropertiesPosition);
                    } finally {
                        properties.raw().position(rawBufferPosition);
                    }
                } else {
                    scratchBuffer.put(properties);
                }
            }
            scratchBuffer.flip();
            int size = scratchBuffer.limit();
            var pointer = propertiesPointerAllocator.allocate(propertiesCursor, size);
            propertiesCursor.putBytes(scratchBuffer.array(), 0, size);
            checkCursor(propertiesCursor);
            return pointer;
        }
    }

    public interface RelationshipBatch {
        boolean nextNode();

        RelationshipIterator relationships();
    }

    public interface RelationshipIterator {
        boolean next() throws IOException;

        long relationshipId();

        long nodeId();

        long otherNodeId();

        default long startNodeId() {
            return outgoing() ? nodeId() : otherNodeId();
        }

        int type();

        boolean outgoing();

        byte[] properties();

        boolean propertiesOffloaded();

        default Iterable<StorageProperty> addedProperties() {
            return null;
        }

        default IntIterable removedProperties() {
            return null;
        }

        ApplicationMode mode();
    }

    static class RegisteredRelationshipIterator implements RelationshipIterator {
        private final ImportError errorReference;
        private final int pagePayloadSize;
        private long previousPointer;
        private PageCursor relationshipsCursor;
        private PageCursor propertiesCursor;
        private StoreChannel largePropertiesFile;

        long nodeId;
        long otherNodeId;
        int type;
        boolean outgoing;
        byte[] properties;
        boolean propertiesOffloaded;
        ApplicationMode mode;
        long relationshipId;
        private final MutableLongSet seenRelationshipIds = LongSets.mutable.empty();

        RegisteredRelationshipIterator(ImportError errorReference, int pagePayloadSize) {
            this.errorReference = errorReference;
            this.pagePayloadSize = pagePayloadSize;
        }

        void reset(
                PageCursor relationshipsCursor,
                PageCursor propertiesCursor,
                long relationshipPointer,
                StoreChannel largePropertiesFile,
                long nodeId) {
            this.relationshipsCursor = relationshipsCursor;
            this.propertiesCursor = propertiesCursor;
            this.previousPointer = relationshipPointer;
            this.largePropertiesFile = largePropertiesFile;
            this.nodeId = nodeId;
            seenRelationshipIds.clear();
        }

        @Override
        public long relationshipId() {
            return relationshipId;
        }

        @Override
        public long nodeId() {
            return nodeId;
        }

        @Override
        public long otherNodeId() {
            return otherNodeId;
        }

        @Override
        public int type() {
            return type;
        }

        @Override
        public boolean outgoing() {
            return outgoing;
        }

        @Override
        public byte[] properties() {
            return properties;
        }

        @Override
        public boolean propertiesOffloaded() {
            return propertiesOffloaded;
        }

        @Override
        public ApplicationMode mode() {
            return mode;
        }

        @Override
        public boolean next() throws IOException {
            while (goToNext()) {
                // This condition prevents a relationship to be applied multiple times, which isn't really
                // supported in MutationRelationships. And to avoid this set overhead for creations.
                if (mode == ApplicationMode.CREATE || seenRelationshipIds.add(relationshipId)) {
                    return true;
                }
            }
            return false;
        }

        private boolean goToNext() throws IOException {
            if (previousPointer < 0) {
                return false;
            }
            var pageId = previousPointer / pagePayloadSize;
            int pageOffset = (int) (previousPointer % pagePayloadSize);
            long propertiesPointer = NULL;
            if (relationshipsCursor.next(pageId)) {
                boolean complete;
                int count = 0;
                byte header = 0;
                do {
                    if (++count % 100_000 == 0 && errorReference.hasError()) {
                        break;
                    }

                    relationshipsCursor.setOffset(pageOffset);
                    header = relationshipsCursor.getByte();
                    complete = ((header >>> Sorter.REL_MODE_SHIFT) & ApplicationModeEncoding.MASK) != 0;
                    if (!complete) {
                        continue;
                    }
                    outgoing = (header & Sorter.REL_OUTGOING) != 0;
                    boolean relativeNodeId = (header & Sorter.REL_RELATIVE_OTHER_NODE) != 0;
                    previousPointer = get6BLong(relationshipsCursor);
                    long otherNodeIdDelta = VByte.decodeLongValue((byte) ((header >>> 4) & 0b11), relationshipsCursor);
                    if (relativeNodeId) {
                        otherNodeId = nodeId + otherNodeIdDelta;
                    } else {
                        otherNodeId = otherNodeIdDelta;
                    }
                    propertiesPointer = VByte.decodeLongValue((byte) (header & 0b11), relationshipsCursor);
                } while (relationshipsCursor.shouldRetry() || !complete);
                checkCursor(relationshipsCursor);
                mode = decodeApplicationMode(
                        (byte) ((header >>> Sorter.REL_MODE_SHIFT) & ApplicationModeEncoding.MASK));
            } else {
                throw new IOException(String.format(
                        "Failed to read next relationship at %d(page %d, offset %d)",
                        previousPointer, pageId, pageOffset));
            }
            pageId = propertiesPointer / pagePayloadSize;
            pageOffset = (int) (propertiesPointer % pagePayloadSize);
            properties = EMPTY_BYTE_ARRAY;
            long compactRelationshipId;
            long largePropertiesPosition = -1;
            int propertiesSize = 0;
            int propertiesDataOffset = 0;
            if (propertiesCursor.next(pageId)) {
                do {
                    propertiesCursor.setOffset(pageOffset);
                    byte header = propertiesCursor.getByte();
                    compactRelationshipId = VByte.decodeLongValue((byte) (header & 0b11), propertiesCursor);
                    type = VByte.decodeIntValue((byte) ((header >>> 2) & 0b11), propertiesCursor);
                    largePropertiesPosition = -1;
                    if ((header & Sorter.PROP_EMPTY) == 0) {
                        propertiesSize = VByte.decodeIntValue((byte) ((header >>> 4) & 0b11), propertiesCursor);
                        if (propertiesSize >= Sorter.LARGE_PROPERTIES_THRESHOLD) {
                            largePropertiesPosition = propertiesCursor.getLong();
                        }
                        propertiesDataOffset = propertiesCursor.getOffset();
                    } else {
                        propertiesSize = 0;
                    }
                    propertiesOffloaded = (header & Sorter.PROP_OFFLOADED) != 0;
                } while (propertiesCursor.shouldRetry());
                checkCursor(propertiesCursor);

                if (propertiesSize == 0) {
                    properties = EMPTY_BYTE_ARRAY;
                } else {
                    properties = new byte[propertiesSize];
                    if (largePropertiesPosition != -1) {
                        largePropertiesFile.readAll(ByteBuffer.wrap(properties), largePropertiesPosition);
                    } else {
                        do {
                            propertiesCursor.setOffset(propertiesDataOffset);
                            propertiesCursor.getBytes(properties);
                        } while (propertiesCursor.shouldRetry());
                    }
                    checkCursor(propertiesCursor);
                }
            } else {
                throw new IOException();
            }
            previousPointer -= 1;
            relationshipId = RelationshipId.fromCompact(compactRelationshipId, nodeId, otherNodeId, type, outgoing);
            return true;
        }
    }

    public static class RegisteredRelationshipBatch implements RelationshipBatch {
        private ApplierWork applierWork;
        private NodeRangeData.Scanner nodeScan;
        private PageCursor relationshipsCursor;
        private PageCursor propertiesCursor;
        private StoreChannel largePropertiesFile;

        RegisteredRelationshipIterator relationships;

        private RegisteredRelationshipBatch(ImportError errorReference, int pagePayloadSize) {
            this.relationships = new RegisteredRelationshipIterator(errorReference, pagePayloadSize);
        }

        private void bind(ApplierWork nextApplierWork, CursorContext cursorContext) throws IOException {
            if (applierWork == null) {
                unbind();
                nextApplierWork.ref();
                relationshipsCursor = nextApplierWork.relationshipsFile.io(
                        PageCursor.UNBOUND_PAGE_ID, PagedFile.PF_SHARED_READ_LOCK, cursorContext);
                propertiesCursor = nextApplierWork.propertiesFile.io(
                        PageCursor.UNBOUND_PAGE_ID, PagedFile.PF_SHARED_READ_LOCK, cursorContext);
                largePropertiesFile = nextApplierWork.largePropertiesFile;
                applierWork = nextApplierWork;
            }
        }

        private void unbind() {
            if (applierWork != null) {
                closeAllUnchecked(relationshipsCursor, propertiesCursor, largePropertiesFile);
                applierWork.unref();
                applierWork = null;
            }
        }

        private void scan(long startInclusive, long endInclusive) {
            this.nodeScan = applierWork.nodeRangeData.newScanner(startInclusive, endInclusive + 1);
        }

        @Override
        public boolean nextNode() {
            while (nodeScan.next()) {
                long counterAndPointer = nodeScan.value();
                long relationshipPointer = relationshipPointerFromRangeData(counterAndPointer);
                if (relationshipPointer >= 0) {
                    relationships.reset(
                            relationshipsCursor,
                            propertiesCursor,
                            relationshipPointer,
                            largePropertiesFile,
                            nodeScan.nodeId());
                    return true;
                }
            }
            return false;
        }

        @Override
        public RelationshipIterator relationships() {
            return relationships;
        }
    }
}
