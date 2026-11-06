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

import static java.lang.String.format;
import static org.neo4j.internal.blockformat.BlockConstants.NULL;
import static org.neo4j.internal.blockformat.PageCursorUtil.checkPageCursorAfterInteraction;
import static org.neo4j.internal.helpers.Numbers.isPowerOfTwo;
import static org.neo4j.internal.id.IdSlotDistribution.slotDistribution;
import static org.neo4j.io.layout.DatabaseFile.ID_FILE_SUFFIX;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.file.OpenOption;
import java.nio.file.StandardOpenOption;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Stream;
import org.eclipse.collections.api.factory.primitive.IntLists;
import org.eclipse.collections.api.map.primitive.MutableLongObjectMap;
import org.eclipse.collections.api.set.ImmutableSet;
import org.eclipse.collections.impl.factory.primitive.LongObjectMaps;
import org.neo4j.configuration.Config;
import org.neo4j.graphdb.Resource;
import org.neo4j.internal.blockformat.BlockCachedStoreCursors.StorePageCursorSupplier;
import org.neo4j.internal.helpers.progress.ProgressMonitorFactory;
import org.neo4j.internal.id.FreeIds;
import org.neo4j.internal.id.IdGenerator;
import org.neo4j.internal.id.IdGeneratorFactory;
import org.neo4j.internal.id.IdSlotDistribution;
import org.neo4j.internal.nativeimpl.NativeAccess;
import org.neo4j.internal.nativeimpl.NativeAccessProvider;
import org.neo4j.internal.nativeimpl.NativeCallResult;
import org.neo4j.io.IOUtils;
import org.neo4j.io.async.AsyncBlockAccessor;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.fs.StoreChannel;
import org.neo4j.io.pagecache.ByteArrayPageCursor;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.io.pagecache.PageCursor;
import org.neo4j.io.pagecache.PagedFile;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.io.pagecache.context.CursorContextFactory;
import org.neo4j.io.pagecache.impl.muninn.StoreFile;
import org.neo4j.io.pagecache.tracing.FileFlushEvent.FileFlushEventProvider;
import org.neo4j.kernel.lifecycle.LifecycleAdapter;
import org.neo4j.storageengine.CheckpointableStore;
import org.neo4j.storageengine.api.cursor.StoreCursors;

/**
 * A store, using a single file.
 * This abstraction is built for stores that have multiple records per page.
 * No records in this store can span over page boundaries.
 */
public abstract class BareBoneSingleFileStore extends LifecycleAdapter
        implements StorePageCursorSupplier, AutoCloseable, CheckpointableStore {
    interface Monitor {
        default void idRebuildRequired() {}

        default void foundFreeIdDuringRebuild(long id) {}
    }

    static final Monitor NO_MONITOR = new Monitor() {};

    protected final StoreFile storeFile;
    protected final int recordUnitSize;
    protected final int recordAlignment;
    protected final int recordUnitsPerPage;
    protected final int maxUnitsPerRecord;
    private final BlockCursorTypes cursorType;
    private final CursorContextFactory contextFactory;
    private final Monitor monitor;
    private final PagedFile mappedFile;
    private final IdGenerator idGenerator;
    private final boolean pow2Alignment;
    private final int pow2OffsetModMask;
    private final int pow2PageDivShift;
    private final int[] slotSizes;
    protected final int maxIdSize;

    protected BareBoneSingleFileStore(
            String databaseName,
            StoreFile storeFile,
            PageCache pageCache,
            IdGeneratorFactory idGeneratorFactory,
            BlockStoreIdType idType,
            long maxId,
            IdSlotDistribution idSlotDistribution,
            boolean readOnly,
            int recordUnitSize,
            int recordAlignment,
            BlockCursorTypes cursorType,
            CursorContextFactory contextFactory,
            Config config,
            Monitor monitor,
            ImmutableSet<OpenOption> openOptions)
            throws IOException {
        this.storeFile = storeFile;
        this.recordUnitSize = recordUnitSize;
        this.recordAlignment = recordAlignment;
        this.recordUnitsPerPage = recordsPerPageFrom(pageCache.pagePayloadSize(openOptions), recordAlignment);
        this.pow2Alignment =
                isPowerOfTwo(recordUnitSize) && isPowerOfTwo(recordAlignment) && isPowerOfTwo(recordUnitsPerPage);
        this.pow2OffsetModMask = pow2Alignment ? recordUnitsPerPage - 1 : 0;
        this.pow2PageDivShift = pow2Alignment ? Long.numberOfTrailingZeros(recordUnitsPerPage) : 0;

        this.maxUnitsPerRecord = idSlotDistribution.maxSlotSize();
        this.cursorType = cursorType;
        this.contextFactory = contextFactory;
        this.monitor = monitor;
        this.slotSizes = buildSlotSizes(idSlotDistribution);
        this.maxIdSize = this.slotSizes[this.slotSizes.length - 1];

        this.idGenerator = idGeneratorFactory.open(
                pageCache,
                idFileStoreFile(),
                idType,
                () -> 0,
                maxId,
                readOnly,
                config,
                contextFactory,
                openOptions,
                idSlotDistribution);
        var storeOpenOptions = openOptions.newWith(StandardOpenOption.READ);
        this.mappedFile = pageCache.map(
                storeFile,
                databaseName,
                readOnly
                        ? storeOpenOptions
                        : storeOpenOptions.newWithAll(List.of(StandardOpenOption.WRITE, StandardOpenOption.CREATE)));
    }

    public PageCursor readCursor(StoreCursors storeCursors, boolean includeChangesFromThisTransaction) {
        PageCursor cursor = storeCursors.readCursor(cursorType, includeChangesFromThisTransaction);
        assert !cursor.checkAndClearBoundsFlag() : "Should not be out of bounds when fetched";
        return cursor;
    }

    public PageCursor readCursor(StoreCursors storeCursors) {
        return readCursor(storeCursors, true);
    }

    protected static int recordsPerPageFrom(int pagePayloadSize, int recordAlignment) {
        return pagePayloadSize / recordAlignment;
    }

    @Override
    public void start() throws Exception {
        super.start();
        try (var cursorContext = contextFactory.create("Start ID generator")) {
            idGenerator.start(freeIdsForRebuild(cursorContext, ProgressMonitorFactory.NONE), cursorContext);
        }
    }

    protected FreeIds freeIdsForRebuild(CursorContext cursorContext, ProgressMonitorFactory progressMonitorFactory) {
        return visitor -> {
            monitor.idRebuildRequired();
            long[] foundIds = new long[recordUnitsPerPage];
            int foundIdsCursor = 0;
            try (PageCursor cursor = openReadCursor(cursorContext);
                    var progress =
                            progressMonitorFactory.singlePart("Rebuild ID generator", mappedFile.getLastPageId() + 1)) {
                long baseId = -1;
                while (cursor.next()) // <-- will stop after last page, since this is a read cursor
                {
                    // Report previous page
                    for (int i = 0; i < foundIdsCursor; i++) {
                        visitor.accept(foundIds[i]);
                        monitor.foundFreeIdDuringRebuild(foundIds[i]);
                    }

                    // Then read next
                    baseId = cursor.getCurrentPageId() * recordUnitsPerPage;
                    do {
                        cursor.setOffset(0);
                        foundIdsCursor = freeIdsInPage(cursor, baseId, foundIds);
                    } while (cursor.shouldRetry());
                    checkPageCursorAfterInteraction(cursor, baseId);
                    progress.add(1);
                }

                // Report last page, but skip tailing "free" ids
                long highestUsedId = baseId >= 0 ? baseId + recordUnitsPerPage - 1 : -1;
                while (foundIdsCursor > 0 && foundIds[foundIdsCursor - 1] == highestUsedId) {
                    highestUsedId--;
                    foundIdsCursor--;
                }

                for (int i = 0; i < foundIdsCursor; i++) {
                    visitor.accept(foundIds[i]);
                    monitor.foundFreeIdDuringRebuild(foundIds[i]);
                }
                return highestUsedId;
            }
        };
    }

    /**
     * Given {@code baseId}, fill the given {@code foundIds} with free ids in the page.
     * All ids written to {@code foundIds} must be greater or equal to {@code baseId}.
     * This method is called inside a shouldRetry loop.
     *
     * @param cursor the page cursor to use. It is positioned at the beginning of the page.
     * @param baseId the id at the beginning of the page.
     * @param foundIds Array to fill with found free IDs.
     * @return the number of free IDs found.
     */
    abstract int freeIdsInPage(PageCursor cursor, long baseId, long[] foundIds) throws IOException;

    private StoreFile idFileStoreFile() {
        return idFileStoreFile(storeFile);
    }

    static StoreFile idFileStoreFile(StoreFile sp) {
        return new StoreFile(sp.baseSegment().getParent().resolve(sp.storeBaseFileName() + ID_FILE_SUFFIX));
    }

    long estimateAvailableReservedSpace() {
        return idGenerator.getUnusedIdCount() * recordAlignment;
    }

    protected int idOffset(long id) {
        if (pow2Alignment) {
            return (int) (id & pow2OffsetModMask) * recordAlignment;
        }
        return (int) (id % recordUnitsPerPage) * recordAlignment;
    }

    protected long idPage(long id) {
        if (pow2Alignment) {
            return id >>> pow2PageDivShift;
        }
        return id / recordUnitsPerPage;
    }

    public int recordAlignment() {
        return recordAlignment;
    }

    /** @return the last page the store's file has, as the page cache sees it; -1 for an empty file. */
    public long lastPageId() throws IOException {
        return mappedFile.getLastPageId();
    }

    /** The page size less any reserved bytes. */
    public int pagePayloadSize() {
        return mappedFile.payloadSize();
    }

    /** Whether {@link #openDirectPageWriter} and {@link #openDirectWriteCursor} can write this store. */
    public boolean canWriteDirectly(FileSystemAbstraction fileSystem) {
        return mappedFile.payloadSize() == mappedFile.pageSize()
                && !fileSystem.fileExists(StoreFile.segmentPath(storeFile.baseSegment(), 1));
    }

    /**
     * Opens a writer of whole pages straight to the store file, bypassing the page cache. The caller must own the
     * pages it writes; nothing else may touch them, directly or through the page cache, until they are written.
     */
    public DirectPageWriter openDirectPageWriter(FileSystemAbstraction fileSystem) throws IOException {
        return new DirectPageWriter(fileSystem);
    }

    /**
     * Like {@link #openDirectPageWriter}, but lays records into a page image through the store's own writers and
     * writes each page as the cursor moves off it. Pages must be visited in ascending order, each once.
     */
    public PageCursor openDirectWriteCursor(FileSystemAbstraction fileSystem) throws IOException {
        return DirectWriteCursor.open(this, fileSystem);
    }

    private static final class DirectWriteCursor extends ByteArrayPageCursor {
        private final DirectPageWriter writer;
        private final MutableLongObjectMap<ByteBuffer> pages;
        private final ByteBuffer image;
        private long imagePage = -1;

        static DirectWriteCursor open(BareBoneSingleFileStore store, FileSystemAbstraction fileSystem)
                throws IOException {
            ByteBuffer image = BlockByteBuffer.allocate(store.pagePayloadSize()).raw();
            MutableLongObjectMap<ByteBuffer> pages = LongObjectMaps.mutable.empty();
            pages.put(-1, image);
            return new DirectWriteCursor(store.new DirectPageWriter(fileSystem), pages, image);
        }

        private DirectWriteCursor(DirectPageWriter writer, MutableLongObjectMap<ByteBuffer> pages, ByteBuffer image) {
            super(pages, -1);
            this.writer = writer;
            this.pages = pages;
            this.image = image;
        }

        @Override
        public boolean next() {
            if (imagePage < 0) {
                throw new IllegalStateException("A direct write cursor must first be positioned with next(pageId)");
            }
            return next(imagePage + 1);
        }

        @Override
        public boolean next(long pageId) {
            if (pageId != imagePage) {
                if (pageId < 0 || pageId < imagePage) {
                    throw new IllegalStateException(
                            "Page %d after page %d; pages must ascend".formatted(pageId, imagePage));
                }
                writeImage();
                Arrays.fill(image.array(), (byte) 0);
                pages.clear();
                pages.put(pageId, image);
                imagePage = pageId;
            }
            return super.next(pageId);
        }

        private void writeImage() {
            if (imagePage >= 0) {
                try {
                    writer.write(imagePage, image.array());
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
                imagePage = -1;
            }
        }

        @Override
        public PageCursor openLinkedCursor(long pageId) {
            throw new UnsupportedOperationException("A direct write cursor cannot open linked cursors");
        }

        @Override
        public void close() {
            try (Resource cursor = super::close;
                    writer) {
                writeImage();
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }
    }

    private void grewTo(long fileSizeInBytes) throws IOException {
        if (fileSizeInBytes <= knownFileSize()) {
            return;
        }
        try {
            mappedFile.notifyFileGrewTo(fileSizeInBytes);
        } catch (IOException e) {
            // Refused when another writer, direct or through the page cache, grew the file past this since the check.
            if (fileSizeInBytes > knownFileSize()) {
                throw e;
            }
        }
    }

    private long knownFileSize() throws IOException {
        return (mappedFile.getLastPageId() + 1) * mappedFile.pageSize();
    }

    /**
     * Batches consecutive pages into one write; a page at a time measured slower than going through the page cache.
     * Not thread safe.
     */
    public final class DirectPageWriter implements AutoCloseable {
        private static final int BATCH_PAGES = 128;

        private final StoreChannel channel;
        private final int payloadSize = pagePayloadSize();
        private final ByteBuffer batch = ByteBuffer.allocateDirect(BATCH_PAGES * payloadSize);
        private long batchFirstPage = -1;
        private int batchedPages;

        private DirectPageWriter(FileSystemAbstraction fileSystem) throws IOException {
            if (!canWriteDirectly(fileSystem)) {
                throw new IOException("%s reserves bytes in its pages or is segmented, and cannot be written directly"
                        .formatted(storeFile.baseSegment().getFileName()));
            }
            this.channel = fileSystem.write(storeFile.baseSegment());
        }

        /**
         * Reserves disk space for pages this writer owns; without a native {@code fallocate} the C library writes
         * zeros instead. False where the platform cannot.
         */
        public boolean reserve(long firstPage, long pages) throws IOException {
            if (pages <= 0) {
                return false;
            }
            NativeAccess nativeAccess = NativeAccessProvider.getNativeAccess();
            int fd = channel.getFileDescriptor();
            if (!nativeAccess.isAvailable() || fd == FileSystemAbstraction.INVALID_FILE_DESCRIPTOR) {
                return false;
            }
            NativeCallResult result =
                    nativeAccess.tryPreallocateSpace(fd, firstPage * payloadSize, pages * payloadSize);
            if (result.isError()) {
                if (nativeAccess.errorTranslator().isOutOfDiskSpace(result)) {
                    throw new IOException("Out of disk space reserving %,d pages of %s: %s"
                            .formatted(pages, storeFile.baseSegment(), result));
                }
                return false;
            }
            return true;
        }

        /** @param page exactly {@link #pagePayloadSize()} bytes, laid out as this store's records. */
        public void write(long pageId, byte[] page) throws IOException {
            if (batchedPages > 0 && pageId != batchFirstPage + batchedPages) {
                flush();
            }
            if (batchedPages == 0) {
                batchFirstPage = pageId;
            }
            batch.put(page, 0, payloadSize);
            batchedPages++;
            if (batchedPages == BATCH_PAGES) {
                flush();
            }
        }

        public void flush() throws IOException {
            if (batchedPages == 0) {
                return;
            }
            batch.flip();
            long at = batchFirstPage * (long) payloadSize;
            channel.writeAll(batch, at);
            at += (long) batchedPages * payloadSize;
            grewTo(at);
            batch.clear();
            batchedPages = 0;
            batchFirstPage = -1;
        }

        @Override
        public void close() throws IOException {
            try (channel) {
                flush();
            }
        }
    }

    @Override
    public PageCursor openWriteCursor(CursorContext cursorContext) {
        try {
            return mappedFile.io(0, PagedFile.PF_SHARED_WRITE_LOCK, cursorContext);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    public PageCursor openReadCursor(CursorContext cursorContext, int extraPfFlags) {
        try {
            return mappedFile.io(0, PagedFile.PF_SHARED_READ_LOCK | extraPfFlags, cursorContext);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    public void checkpoint(
            FileFlushEventProvider flushEvent, AsyncBlockAccessor asyncBlockAccessor, CursorContext cursorContext)
            throws IOException {
        try (var fileFlushEvent = flushEvent.beginFileFlush()) {
            mappedFile.flushAndForce(fileFlushEvent, asyncBlockAccessor);
            idGenerator.checkpoint(fileFlushEvent, asyncBlockAccessor, cursorContext);
        }
    }

    @Override
    public long compact(
            FileFlushEventProvider flushEvent, AsyncBlockAccessor asyncBlockAccessor, CursorContext cursorContext)
            throws IOException {
        try (var fileFlushEvent = flushEvent.beginFileFlush()) {
            return idGenerator.compact(fileFlushEvent, asyncBlockAccessor, cursorContext);
        }
    }

    @Override
    public StoreFile storeFile() {
        return storeFile;
    }

    @Override
    public void shutdown() {
        IOUtils.closeAllUnchecked(idGenerator, mappedFile);
    }

    @Override
    public void close() {
        shutdown();
    }

    /**
     * @return {@link IdGenerator#getHighId()} which is the high ID (highest ever _allocated_ ID + 1)
     */
    public long getHighId() {
        return idGenerator != null ? idGenerator.getHighId() : NULL;
    }

    /**
     * @return a "high ID" based on {@link IdGenerator#getHighestWritten()} which is the highest ever _written_ ID + 1
     */
    public long getHighWrittenId() {
        return idGenerator != null ? idGenerator.getHighestWritten() + 1 : NULL;
    }

    public IdGenerator idGenerator() {
        return idGenerator;
    }

    public int recordUnitsPerPage() {
        return recordUnitsPerPage;
    }

    protected boolean positionCursor(PageCursor cursor, long pageId, int offset) {
        try {
            if (!cursor.next(pageId)) {
                return false;
            }
            cursor.setOffset(offset);
            return !cursor.checkAndClearBoundsFlag();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    BlockCursorTypes cursorType() {
        return cursorType;
    }

    public void touch(long startPageId, int count, CursorContext cursorContext) throws IOException {
        // mappedFile.touch() seems to have the downside that before faulting in the pages
        // it will grab the page latches for _all_ the (count) pages. This creates unnecessary contention.
        // The other downside is that it contends with any flushAndForce() (on some channel positionLock)
        // whereas a normal read cursor won't.

        try (var cursor = openReadCursor(cursorContext)) {
            cursor.next(startPageId);
            for (int i = 0; i < count; i++) {
                cursor.next();
            }
        }
    }

    private static int[] buildSlotSizes(IdSlotDistribution idSlotDistribution) {
        int[] slotSizes = Stream.of(idSlotDistribution.slots(1_000))
                .mapToInt(IdSlotDistribution.Slot::slotSize)
                .toArray();
        int[] result = new int[slotSizes[slotSizes.length - 1] + 1];
        for (int size = 1; size < result.length; size++) {
            result[size] = getSlotIndex(slotSizes, size);
        }
        return result;
    }

    private static int getSlotIndex(int[] slotSizes, int size) {
        for (int slotSize : slotSizes) {
            if (slotSize >= size) {
                return slotSize;
            }
        }
        throw new IllegalArgumentException(String.valueOf(size));
    }

    protected int nearestHigherSlotSize(int idSize) {
        return slotSizes[idSize];
    }

    static IdSlotDistribution idSlotDistributionFrom(int idsPerEntry, int[] slotSizes) {
        final var cappedSlotSizes =
                Arrays.stream(slotSizes).filter(i -> i <= idsPerEntry).toArray();
        return slotDistribution(idsPerEntry, cappedSlotSizes);
    }

    int[] slotSizes() {
        return slotSizes;
    }

    @Override
    public String toString() {
        return format("%s[highId:%d,%s]", getClass().getSimpleName(), getHighId(), storeFile);
    }

    /**
     * Produces an array of ID slot sizes for a multi-ID generator, where the slots are as granular as possible
     * to waste as little storage space as possible (all allocations will adhere to one of these slot sizes).
     * @param maxSlotSize generate slots from 1 up to this size.
     * @param growthFactor factor that each slot is bigger than the previous. Another way to look at it is
     * expected worst-case waste (over-allocation) that can be expected for any allocation. E.g. 1.1 means
     * 10% growth/worst-case-over-allocation.
     * @return the slot sizes between 1 and {@code maxSlotSize}.
     */
    public static int[] lowWasteGranularIdSlotSizes(int maxSlotSize, double growthFactor) {
        var slots = IntLists.mutable.empty();
        int slotSize = 1;
        while (slotSize <= maxSlotSize) {
            slots.add(slotSize);
            slotSize = (int) Math.max(slotSize * growthFactor, slotSize + 1);
        }
        if (slots.get(slots.size() - 1) != maxSlotSize) {
            slots.add(maxSlotSize);
        }
        return slots.toArray();
    }
}
