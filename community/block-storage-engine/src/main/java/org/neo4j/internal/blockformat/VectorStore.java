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
import static org.neo4j.internal.id.IdSlotDistribution.SINGLE_IDS;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.OpenOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;
import java.util.function.Supplier;
import org.eclipse.collections.api.list.primitive.MutableLongList;
import org.eclipse.collections.api.set.ImmutableSet;
import org.eclipse.collections.impl.list.mutable.primitive.LongArrayList;
import org.neo4j.common.EntityType;
import org.neo4j.configuration.Config;
import org.neo4j.graphdb.Resource;
import org.neo4j.graphdb.Vector;
import org.neo4j.internal.blockformat.NonInlineStorageContext.NonInlineValueStore;
import org.neo4j.internal.blockformat.VectorPropertyValueRecord.VectorRecordId;
import org.neo4j.internal.blockformat.VectorValueReaders.VectorValueReader;
import org.neo4j.internal.blockformat.VectorValueWriters.VectorValueWriter;
import org.neo4j.internal.helpers.progress.ProgressListener;
import org.neo4j.internal.helpers.progress.ProgressMonitorFactory;
import org.neo4j.internal.id.FreeIds;
import org.neo4j.internal.id.IdGenerator;
import org.neo4j.internal.id.IdGeneratorFactory;
import org.neo4j.internal.id.IdSequence;
import org.neo4j.internal.id.IdSequenceProvider;
import org.neo4j.io.IOUtils;
import org.neo4j.io.async.AsyncBlockAccessor;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.io.pagecache.PageCursor;
import org.neo4j.io.pagecache.PagedFile;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.io.pagecache.context.CursorContextFactory;
import org.neo4j.io.pagecache.impl.muninn.StoreFile;
import org.neo4j.io.pagecache.tracing.FileFlushEvent.FileFlushEventProvider;
import org.neo4j.kernel.lifecycle.LifecycleAdapter;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.storageengine.api.cursor.StoreCursors;
import org.neo4j.storageengine.util.IdUpdateListener;
import org.neo4j.util.VisibleForTesting;

/// A store for vectors that all have the same dimension and coordinate type.
///
/// - Each vector is one record and has one ID.
/// - A vector can span multiple pages.
/// - Updates must not reuse a record, they must use a new one. Like that, we don't have to guard against read skews.
public final class VectorStore extends LifecycleAdapter
        implements VectorValueReader,
                VectorValueWriter,
                NonInlineValueStore,
                Resource,
                BlockCachedStoreCursors.StorePageCursorSupplier {

    // Header
    // i: In use bit
    // v: Version
    // x: metadata
    // [ix_v,vvvv]

    // Format header
    // metadata x = owner type (0: node, 1: relationship)
    // O: Owner ID
    // [O 8B...]

    private static final byte FLAG_IN_USE = (byte) 0b1000_0000;
    private static final byte HEADER_MASK_OWNER_TYPE = (byte) 0b0100_0000;

    public static final int LAYOUT_HEADER_SIZE = Byte.BYTES; /* 1B for in use and metadata and version */
    public static final int FORMAT_HEADER_SIZE = Long.BYTES; /* Owner ID back-pointer */

    private final StoreFile storeFile;
    private final int recordUnitSize;
    private final VectorStoreIdType idType;
    private final CursorContextFactory contextFactory;
    private final BareBoneSingleFileStore.Monitor monitor;
    private final PagedFile mappedFile;
    private final IdGenerator idGenerator;
    private final BlockLayoutVersion blockLayoutVersion;
    private final int usablePageSize;
    private final VectorCursorType cursorType;

    private volatile boolean closed = true;

    private VectorStore(
            String databaseName,
            StoreFile storeFile,
            PageCache pageCache,
            IdGeneratorFactory idGeneratorFactory,
            boolean readOnly,
            int recordUnitSize,
            CursorContextFactory contextFactory,
            Config config,
            BareBoneSingleFileStore.Monitor monitor,
            ImmutableSet<OpenOption> openOptions,
            BlockLayoutVersion blockLayoutVersion,
            VectorStoreIdType idType)
            throws IOException {
        this.storeFile = storeFile;
        this.recordUnitSize = recordUnitSize;
        this.idType = idType;
        this.cursorType = new VectorCursorType(idType);
        this.contextFactory = contextFactory;
        this.monitor = monitor;

        IdGenerator idGenerator = null;
        PagedFile mappedFile = null;
        boolean success = false;

        try {
            idGenerator = idGeneratorFactory.open(
                    pageCache,
                    BareBoneSingleFileStore.idFileStoreFile(storeFile),
                    idType,
                    () -> 0,
                    Long.MAX_VALUE,
                    readOnly,
                    config,
                    contextFactory,
                    openOptions,
                    SINGLE_IDS);
            var storeOpenOptions = openOptions.newWith(StandardOpenOption.READ);
            mappedFile = pageCache.map(
                    storeFile,
                    databaseName,
                    readOnly ? storeOpenOptions : storeOpenOptions.newWithAll(List.of(StandardOpenOption.WRITE)));
            this.blockLayoutVersion = blockLayoutVersion;

            this.usablePageSize = pageCache.pagePayloadSize(openOptions);
            success = true;
            this.idGenerator = idGenerator;
            this.mappedFile = mappedFile;
            this.closed = false;
        } finally {
            if (!success) {
                IOUtils.closeAllUnchecked(idGenerator, mappedFile);
            }
        }
    }

    static VectorStore open(
            Vector.CoordinateType coordinateType,
            int dimensions,
            String databaseName,
            StoreFile storeFile,
            PageCache pageCache,
            IdGeneratorFactory idGeneratorFactory,
            boolean readOnly,
            CursorContextFactory contextFactory,
            Config config,
            BareBoneSingleFileStore.Monitor monitor,
            ImmutableSet<OpenOption> openOptions,
            BlockLayoutVersion blockLayoutVersion)
            throws IOException {
        final int recordUnitSize =
                LAYOUT_HEADER_SIZE + FORMAT_HEADER_SIZE + VectorFormatSizes.sizeOfVector(coordinateType, dimensions);

        return new VectorStore(
                databaseName,
                storeFile,
                pageCache,
                idGeneratorFactory,
                readOnly,
                recordUnitSize,
                contextFactory,
                config,
                monitor,
                openOptions,
                blockLayoutVersion,
                new VectorStoreIdType(coordinateType, dimensions));
    }

    @Override
    public void start() throws Exception {
        try (var cursorContext = contextFactory.create("Start ID generator")) {
            idGenerator.start(freeIdsForRebuild(cursorContext, ProgressMonitorFactory.NONE), cursorContext);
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
    public PageCursor openWriteCursor(CursorContext cursorContext) {
        try {
            return mappedFile.io(0, PagedFile.PF_SHARED_WRITE_LOCK, cursorContext);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    public PageCursor readCursor(StoreCursors storeCursors) {
        PageCursor cursor = storeCursors.readCursor(cursorType);
        assert !cursor.checkAndClearBoundsFlag() : "Should not be out of bounds when fetched";
        return cursor;
    }

    private boolean positionCursor(PageCursor cursor, long pageId, int offset) {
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

    private boolean positionCursor(PageCursor cursor, long id) {
        return positionCursor(cursor, idPage(id), idOffset(id));
    }

    FreeIds freeIdsForRebuild(CursorContext cursorContext, ProgressMonitorFactory progressMonitorFactory) {
        return visitor -> {
            monitor.idRebuildRequired();

            long highestIdInUse = -1;
            var numPages = mappedFile.getLastPageId() + 1;

            /* The store believes itself to be empty. */
            if (numPages < 0) {
                return highestIdInUse;
            }

            /* Open a cursor from the beginning. Since we intend to scan the store, hint READ_AHEAD to page cache. */
            try (PageCursor cursor =
                            mappedFile.io(0, PagedFile.PF_SHARED_READ_LOCK | PagedFile.PF_READ_AHEAD, cursorContext);
                    ProgressListener progress = progressMonitorFactory.singlePart("Rebuild ID generator", numPages)) {

                /* The store was empty, stop processing. */
                if (!cursor.next()) {
                    return highestIdInUse;
                }

                /* The number of records we can collect is bounded by the page size. */
                MutableLongList pendingCandidates = new LongArrayList();
                Deque<Long> candidates = new ArrayDeque<>();

                long id = 0;
                long targetPage = 0;

                /* Since we scan the entire file, bound the loop by the number of pages. */
                while (targetPage < numPages) {
                    /* Take a snapshot of the current state of the world, before we do cursor work,
                    so that we can restore it if we need to retry. */
                    long baseId = id;
                    long baseHighestInUse = highestIdInUse;
                    long basePage = cursor.getCurrentPageId();

                    /* Advance the cursor to the correct page. */
                    if (!cursor.next(targetPage)) {
                        /* Reached the end of the file, then stop processing. Since we have not modified
                         * highestIdInUse there are no new entries to be reported. */
                        return highestIdInUse;
                    }

                    do {
                        /* Restore snapshot on retry. */
                        pendingCandidates.clear();
                        id = baseId;
                        highestIdInUse = baseHighestInUse;

                        /* Read as many entries that we can off of the page. */
                        while (targetPage == idPage(id)) {
                            /* We have arrived at the right position. Now check if the entry is in use. */
                            byte header = cursor.getByte(idOffset(id));
                            if (isInUse(header)) {
                                if (id > highestIdInUse) {
                                    /* We need to keep this around, to report at the end. */
                                    highestIdInUse = id;
                                }
                            } else {
                                /* Entry was not in use. Flag it! */
                                pendingCandidates.add(id);
                            }

                            /* Done with the entry, move on. */
                            id += 1;
                        }
                        /* Retry reading the page if necessary. */
                    } while (cursor.shouldRetry());

                    /* Done with the page. */
                    checkPageCursorAfterInteraction(cursor, id);
                    progress.add(targetPage - basePage);

                    /* Accept all new candidates, when the read has been confirmed. */
                    pendingCandidates.forEach(candidates::add);

                    /* Report discovered entries. */
                    while (!candidates.isEmpty()) {
                        var val = candidates.peek();
                        if (val > highestIdInUse) {
                            /* If the id is higher than the highestInUse, then we keep tracking it until we can release it
                             * by finding a higher id in use on a later page. */
                            break;
                        }
                        candidates.pop();
                        visitor.accept(val);
                        monitor.foundFreeIdDuringRebuild(val);
                    }

                    /* Calculate how far we should move the cursor. */
                    targetPage = idPage(id);
                }

                /* Ran out of pages */
                return highestIdInUse;
            }
        };
    }

    public StoreFile storeFile() {
        return storeFile;
    }

    long estimateAvailableReservedSpace() {
        return idGenerator.getUnusedIdCount() * recordUnitSize;
    }

    private static EntityType getEntityTypeFrom(byte header) {
        return (header & HEADER_MASK_OWNER_TYPE) == 0 ? EntityType.NODE : EntityType.RELATIONSHIP;
    }

    private static boolean isInUse(byte header) {
        return ((header & FLAG_IN_USE) == FLAG_IN_USE);
    }

    public interface VectorStoreHeaderVisitor extends AutoCloseable {
        /**
         * Callback for every ID in the store. If the ID is not in use, {@code ownerId} will be
         * {@link BlockConstants#NULL}, {@code version} and {@code ownerType} will be {@code null}.
         */
        void visit(
                VectorStoreIdType idType,
                long id,
                long ownerId,
                BlockFormatVersion version,
                EntityType ownerType,
                boolean inUse);

        default void error(IOException e) throws IOException {
            throw e;
        }

        @Override
        default void close() {}
    }

    /**
     * Scans the whole file and calls the visitor for every ID. This scans even past `highId`, but those
     * records will have `inUse=false`.
     * </p>
     * Note: We don't use cached cursors here for two reasons:
     * 1) This is only used from {@link org.neo4j.internal.blockformat.consistency.NonInlineValueStoreChecker}, and
     *    we would create the cached cursors just before scanning, so we don't gain anything by caching them.
     * 2) We pass in the {@code PagedFile.PF_READ_AHEAD} flag, which is not compatible with cached cursors.
     */
    public void scanHeaders(CursorContext cursorContext, MemoryTracker memoryTracker, VectorStoreHeaderVisitor visitor)
            throws IOException {
        scanHeaders(cursorContext, memoryTracker, visitor, 0, getHighId());
    }

    /**
     * Scans the file between the given IDs and calls the visitor for every ID.
     * </p>
     * Note: We don't use cached cursors here for two reasons:
     * 1) This is only used from {@link org.neo4j.internal.blockformat.consistency.NonInlineValueStoreChecker}, and
     *    we would create the cached cursors just before scanning, so we don't gain anything by caching them.
     * 2) We pass in the {@code PagedFile.PF_READ_AHEAD} flag, which is not compatible with cached cursors.
     */
    public void scanHeaders(
            CursorContext cursorContext,
            MemoryTracker memoryTracker,
            VectorStoreHeaderVisitor visitor,
            long fromId,
            long toId)
            throws IOException {
        try (final var scopedMemoryTracker = memoryTracker.getScopedMemoryTracker()) {
            // In case we cannot read the whole format header in one go, we still have to read it partially.
            // To make that easier, we store it in an intermediate buffer.
            scopedMemoryTracker.allocateHeap(FORMAT_HEADER_SIZE);
            final var formatHeaderBuffer = BlockByteBuffer.allocate(FORMAT_HEADER_SIZE);

            BlockFormatVersion version = null;
            boolean firstPage = true;
            long ownerId = NULL;
            EntityType ownerType = null;
            boolean inUse = false;
            if (toId == getHighId()) {
                // For checking the last partition, let the scan potentially go beyond highId so that mismatch
                // between id-generator and store can be detected
                toId = Long.MAX_VALUE;
            }

            try (final var cursor =
                    mappedFile.io(0, PagedFile.PF_SHARED_READ_LOCK | PagedFile.PF_READ_AHEAD, cursorContext)) {
                // Go through all IDs
                for (long id = fromId; id < toId; id++) {
                    // Read the header. The header can be spread over 2 pages, thus this loop.
                    boolean error = false;
                    while (formatHeaderBuffer.hasRemaining()) {
                        if (firstPage) {
                            // Position cursor at correct page, if needed
                            if (cursor.getCurrentPageId() != idPage(id)) {
                                if (!cursor.next(idPage(id))) {
                                    // No more things to read
                                    return;
                                }
                            }
                            cursor.setOffset(idOffset(id));
                        } else {
                            // Move the cursor to the next page
                            if (!cursor.next()) {
                                // No more things to read
                                return;
                            }
                        }

                        final int cursorOffset = cursor.getOffset();
                        final int formatBufferOffset = formatHeaderBuffer.position();
                        do {
                            cursor.setOffset(cursorOffset);
                            formatHeaderBuffer.position(formatBufferOffset);

                            if (firstPage) {
                                final byte layoutHeader = cursor.getByte();
                                inUse = isInUse(layoutHeader);
                                if (!inUse) {
                                    version = null;
                                    ownerType = null;
                                    ownerId = NULL;
                                    // Skip reading, since version is not set and thus invalid on unused records
                                    continue;
                                }
                                version = blockLayoutVersion.versionOrUnknown(layoutHeader);
                                if (!blockLayoutVersion.validVersion(version)) {
                                    cursor.setCursorException(version + " is not a valid version. Id: " + id
                                            + ", offset: " + cursor.getOffset());
                                    continue;
                                }

                                ownerType = getEntityTypeFrom(layoutHeader);
                            }

                            if (formatHeaderBuffer.hasRemaining()) {
                                readFromPageToBuffer(cursor, formatHeaderBuffer);
                                if (!formatHeaderBuffer.hasRemaining()) {
                                    formatHeaderBuffer.flip();
                                    ownerId = formatHeaderBuffer.getLong();
                                }
                            }
                        } while (cursor.shouldRetry());
                        try {
                            PageCursorUtil.checkPageCursorAfterInteraction(cursor, id);
                        } catch (IOException e) {
                            visitor.error(e);
                            error = true;
                        }
                        firstPage = false;
                        // Skip reading rest of the header on the next page if not in use
                        if (!inUse) {
                            break;
                        }
                    }

                    if (!error) {
                        visitor.visit(idType, id, ownerId, version, ownerType, inUse);
                    }
                    firstPage = true;
                    formatHeaderBuffer.clear();
                }
            }
        }
    }

    @Override
    public VectorPropertyValueRecord read(
            long id,
            long expectedOwnerId,
            EntityType expectedOwnerType,
            MemoryTracker memoryTracker,
            StoreCursors storeCursors)
            throws IOException {
        try (final var scopedMemoryTracker = memoryTracker.getScopedMemoryTracker()) {
            boolean firstPage = true;
            long ownerId = NULL;
            EntityType ownerType = null;
            // In case we cannot read the whole format header in one go, we still have to read it partially.
            // To make that easier, we store it in an intermediate buffer.
            scopedMemoryTracker.allocateHeap(FORMAT_HEADER_SIZE);
            final var formatHeaderBuffer = BlockByteBuffer.allocate(FORMAT_HEADER_SIZE);
            scopedMemoryTracker.allocateHeap(recordUnitDataSize());
            final var dataBuffer = BlockByteBuffer.allocate(recordUnitDataSize());
            BlockFormatVersion version = null;

            PageCursor cursor = readCursor(storeCursors);
            while (dataBuffer.hasRemaining()) {
                if (firstPage) {
                    if (!positionCursor(cursor, id)) {
                        return null;
                    }
                } else if (!cursor.next()) {
                    return null;
                }

                final int cursorOffset = cursor.getOffset();
                final int formatBufferOffset = formatHeaderBuffer.position();
                final int dataBufferOffset = dataBuffer.position();
                do {
                    cursor.setOffset(cursorOffset);
                    formatHeaderBuffer.position(formatBufferOffset);
                    dataBuffer.position(dataBufferOffset);

                    if (firstPage) {
                        final byte layoutHeader = cursor.getByte();
                        version = blockLayoutVersion.versionOrUnknown(layoutHeader);

                        if (!blockLayoutVersion.validVersion(version)) {
                            cursor.setCursorException(
                                    version + " is not a valid version. Id: " + id + ", offset: " + cursor.getOffset());
                            continue;
                        }

                        // Verify owner type is correct
                        ownerType = getEntityTypeFrom(layoutHeader);
                        if (expectedOwnerId != NULL
                                && expectedOwnerType != null
                                && !ownerType.equals(expectedOwnerType)) {
                            cursor.setCursorException(format(
                                    "%d has a different owner type. Expected: %s but was: %s",
                                    id, expectedOwnerType.name(), ownerType));
                            continue;
                        }
                    }

                    if (formatHeaderBuffer.hasRemaining()) {
                        readFromPageToBuffer(cursor, formatHeaderBuffer);
                        if (!formatHeaderBuffer.hasRemaining()) {
                            formatHeaderBuffer.flip();
                            // Verify owner ID is correct
                            ownerId = formatHeaderBuffer.getLong();
                            if (expectedOwnerId != NULL && ownerId != expectedOwnerId) {
                                cursor.setCursorException(format(
                                        "%d has a different owner ID. Expected: %d but was: %d",
                                        id, expectedOwnerId, ownerId));
                                continue;
                            }
                        }
                    }

                    readFromPageToBuffer(cursor, dataBuffer);
                } while (cursor.shouldRetry());
                PageCursorUtil.checkPageCursorAfterInteraction(cursor, id);
                firstPage = false;
            }
            assert version != null;
            memoryTracker.allocateHeap(
                    VectorPropertyValueRecord.SHALLOW_SIZE + VectorRecordId.SHALLOW_SIZE + dataBuffer.capacity());
            scopedMemoryTracker.releaseHeap(dataBuffer.capacity());
            return new VectorPropertyValueRecord(
                    new VectorRecordId(idType, id), ownerId, ownerType, version.versionByte, dataBuffer.flip());
        }
    }

    @Override
    public boolean validate(long id, long expectedOwnerId, EntityType expectedOwnerType, StoreCursors storeCursors)
            throws IOException {
        boolean firstPage = true;
        // In case we cannot read the whole format header in one go, we still have to read it partially.
        // To make that easier, we store it in an intermediate buffer.
        final var formatHeaderBuffer = BlockByteBuffer.allocate(FORMAT_HEADER_SIZE);
        BlockFormatVersion version;
        long ownerId = NULL;
        EntityType ownerType = null;
        boolean inUse = false;

        PageCursor cursor = readCursor(storeCursors);
        while (formatHeaderBuffer.hasRemaining()) {
            if (firstPage) {
                if (!positionCursor(cursor, id)) {
                    throw new IOException("Unable to position the cursor for " + id);
                }
            } else if (!cursor.next()) {
                throw new IOException("Unable to position the cursor for " + id);
            }

            final int cursorOffset = cursor.getOffset();
            final int formatBufferOffset = formatHeaderBuffer.position();
            do {
                cursor.setOffset(cursorOffset);
                formatHeaderBuffer.position(formatBufferOffset);

                if (firstPage) {
                    final byte layoutHeader = cursor.getByte();
                    inUse = isInUse(layoutHeader);
                    if (!inUse) {
                        // Skip reading, since version is not set and thus invalid on unused records
                        continue;
                    }
                    version = blockLayoutVersion.versionOrUnknown(layoutHeader);

                    if (!blockLayoutVersion.validVersion(version)) {
                        cursor.setCursorException(
                                version + " is not a valid version. Id: " + id + ", offset: " + cursor.getOffset());
                        continue;
                    }
                    ownerType = getEntityTypeFrom(layoutHeader);
                }

                if (formatHeaderBuffer.hasRemaining()) {
                    readFromPageToBuffer(cursor, formatHeaderBuffer);
                    if (!formatHeaderBuffer.hasRemaining()) {
                        formatHeaderBuffer.flip();
                        ownerId = formatHeaderBuffer.getLong();
                    }
                }
            } while (cursor.shouldRetry());
            PageCursorUtil.checkPageCursorAfterInteraction(cursor, id);
            firstPage = false;
            // Skip reading rest of the header on the next page if not in use
            if (!inUse) {
                break;
            }
        }
        return inUse
                && ((expectedOwnerId == NULL && expectedOwnerType == null)
                        || (expectedOwnerId == ownerId && expectedOwnerType.equals(ownerType)));
    }

    /**
     * Reads as much as possible from the page (that the given {@code cursor} points to) to {@code buffer}.
     * Will make sure not to read over page boundaries.
     */
    private void readFromPageToBuffer(PageCursor cursor, BlockByteBuffer buffer) {
        int dataLeftOnThisPage = usablePageSize - cursor.getOffset();
        int remainingBytesToRead = buffer.remaining();
        if (dataLeftOnThisPage != 0) {
            final int bytesToRead = Math.min(remainingBytesToRead, dataLeftOnThisPage);
            cursor.getBytes(buffer.array(), buffer.position(), bytesToRead);
            buffer.position(buffer.position() + bytesToRead);
        }
    }

    @Override
    public VectorPropertyValueRecord allocate(
            long ownerId,
            EntityType ownerType,
            BlockByteBuffer data,
            IdSequenceProvider idSequenceProvider, // ignored
            CursorContext cursorContext,
            MemoryTracker memoryTracker) {
        return allocate(ownerId, ownerType, data, this::idGenerator, cursorContext, memoryTracker);
    }

    private VectorPropertyValueRecord allocate(
            long ownerId,
            EntityType ownerType,
            BlockByteBuffer data,
            Supplier<IdSequence> idSequenceProvider,
            CursorContext cursorContext,
            MemoryTracker memoryTracker) {
        memoryTracker.allocateHeap(VectorPropertyValueRecord.SHALLOW_SIZE + VectorRecordId.SHALLOW_SIZE);
        // we workaround the fact that idSequenceProvider is id generator itself here and calling nextId on it
        // is restricted in mvcc so for the time we will instead to a range of one for vector ids
        long id = idSequenceProvider
                .get()
                .nextConsecutiveIdRange(1, 0, cursorContext)
                .id();
        return new VectorPropertyValueRecord(
                new VectorRecordId(idType, id), ownerId, ownerType, BlockFormatVersion.UNKNOWN.versionByte, data);
    }

    @Override
    public void write(
            PageCursor cursor,
            VectorPropertyValueRecord record,
            BlockLayoutVersion layoutVersion,
            BlockFormatVersion versionIfNotSpecified,
            IdUpdateListener idUpdateListener,
            CursorContext cursorContext,
            MemoryTracker memoryTracker)
            throws IOException {
        write(
                cursor,
                record.id(),
                record.ownerId(),
                record.ownerType(),
                record.buffer(),
                record.specificFormatVersion() != BlockFormatVersion.UNKNOWN.versionByte
                        ? layoutVersion.version(record.specificFormatVersion())
                        : versionIfNotSpecified,
                idUpdateListener,
                cursorContext,
                memoryTracker);
    }

    private void write(
            PageCursor cursor,
            long id,
            long ownerId,
            EntityType ownerType,
            BlockByteBuffer dataBuffer,
            BlockFormatVersion version,
            IdUpdateListener idUpdateListener,
            CursorContext cursorContext,
            MemoryTracker memoryTracker)
            throws IOException {
        try (final var scopedMemoryTracker = memoryTracker.getScopedMemoryTracker()) {
            // In case we cannot write the whole format header in one go, we still have to write it partially.
            // To make that easier, we store it in an intermediate buffer.
            scopedMemoryTracker.allocateHeap(FORMAT_HEADER_SIZE);
            final var formatHeaderBuffer = BlockByteBuffer.allocate(FORMAT_HEADER_SIZE)
                    .putLong(ownerId)
                    .flip();

            boolean firstPage = true;

            while (dataBuffer.hasRemaining()) {
                if (firstPage) {
                    if (!positionCursor(cursor, id)) {
                        throw new IllegalStateException("Cannot keep writing");
                    }
                    byte layoutHeader = (byte) (FLAG_IN_USE
                            | version.versionByte
                            | (ownerType == EntityType.RELATIONSHIP ? HEADER_MASK_OWNER_TYPE : 0));
                    cursor.putByte(layoutHeader);
                } else if (!cursor.next()) {
                    throw new IllegalStateException("Cannot keep writing");
                }

                if (formatHeaderBuffer.hasRemaining()) {
                    writeFromBufferToPage(cursor, formatHeaderBuffer);
                }
                writeFromBufferToPage(cursor, dataBuffer);
                PageCursorUtil.checkPageCursorAfterInteraction(cursor, id);
                firstPage = false;
            }
            idUpdateListener.markId(idGenerator, id, 1, true, cursorContext);
        }
    }

    /** Rewrites the owner of record {@code id} in place. The owner may cross into the next page. */
    public void rewriteOwner(PageCursor cursor, long id, long ownerId) throws IOException {
        BlockByteBuffer owner =
                BlockByteBuffer.allocate(FORMAT_HEADER_SIZE).putLong(ownerId).flip();
        final long at = recordUnitSize * id + LAYOUT_HEADER_SIZE;
        if (!positionCursor(cursor, at / usablePageSize, (int) (at % usablePageSize))) {
            throw new IllegalStateException("Cannot position at the owner of " + id);
        }
        writeFromBufferToPage(cursor, owner);
        while (owner.hasRemaining()) {
            if (!cursor.next()) {
                throw new IllegalStateException("Cannot keep writing the owner of " + id);
            }
            writeFromBufferToPage(cursor, owner);
        }
        PageCursorUtil.checkPageCursorAfterInteraction(cursor, id);
    }

    /**
     * Writes as much as possible from {@code buffer} to the page that the given {@code cursor} points to.
     * Will make sure not to write over page boundaries.
     */
    private void writeFromBufferToPage(PageCursor cursor, BlockByteBuffer buffer) {
        int dataLeftOnThisPage = usablePageSize - cursor.getOffset();
        int remainingBytesToWrite = buffer.remaining();
        if (dataLeftOnThisPage != 0) {
            final int bytesToWrite = Math.min(remainingBytesToWrite, dataLeftOnThisPage);
            cursor.putBytes(buffer.array(), buffer.position(), bytesToWrite);
            buffer.position(buffer.position() + bytesToWrite);
        }
    }

    @Override
    public void delete(long id, IdUpdateListener idUpdateListener, CursorContext cursorContext, PageCursor cursor)
            throws IOException {
        setInUse(id, false, idUpdateListener, cursorContext, cursor);
    }

    @Override
    public void undelete(long id, IdUpdateListener idUpdateListener, CursorContext cursorContext, PageCursor cursor)
            throws IOException {
        setInUse(id, true, idUpdateListener, cursorContext, cursor);
    }

    private void setInUse(
            long id, boolean inUse, IdUpdateListener idUpdateListener, CursorContext cursorContext, PageCursor cursor)
            throws IOException {
        if (!positionCursor(cursor, id)) {
            throw new IllegalStateException("Cannot set in-use");
        }
        byte header = cursor.getByte(cursor.getOffset());
        cursor.putByte(inUse ? (byte) (header | FLAG_IN_USE) : (byte) (header & ~FLAG_IN_USE));
        checkPageCursorAfterInteraction(cursor, id);
        idUpdateListener.markId(idGenerator(), id, 1, inUse, cursorContext);
    }

    @VisibleForTesting
    boolean inUse(long id, StoreCursors storeCursors) throws IOException {
        PageCursor cursor = readCursor(storeCursors);
        if (!positionCursor(cursor, id)) {
            throw new IllegalStateException("Cannot check in-use");
        }
        byte header;
        do {
            cursor.setOffset(idOffset(id));
            header = cursor.getByte(cursor.getOffset());
        } while (cursor.shouldRetry());
        return isInUse(header);
    }

    long idPage(long id) {
        return recordUnitSize * id / usablePageSize;
    }

    int idOffset(long id) {
        return (int) ((recordUnitSize * id) % usablePageSize);
    }

    /**
     * @return the number of pages that have data for the given ID. This can be more than 1 since a record
     * may span multiple pages.
     */
    int numberOfPagesForId(long id) {
        long thisIdPage = idPage(id);
        long nextIdPage = idPage(id + 1);
        if (thisIdPage == nextIdPage) {
            return 1;
        }
        boolean nextIdStartsWithOffset0 = idOffset(id + 1) == 0;
        int pageDiff = (int) (nextIdPage - thisIdPage);
        return nextIdStartsWithOffset0 ? pageDiff : pageDiff + 1;
    }

    void checkpoint(
            FileFlushEventProvider flushEvent, AsyncBlockAccessor asyncBlockAccessor, CursorContext cursorContext)
            throws IOException {
        try (var fileFlushEvent = flushEvent.beginFileFlush()) {
            mappedFile.flushAndForce(fileFlushEvent, asyncBlockAccessor);
            idGenerator.checkpoint(fileFlushEvent, asyncBlockAccessor, cursorContext);
        }
    }

    public VectorStoreIdType idType() {
        return idType;
    }

    int recordUnitSize() {
        return recordUnitSize;
    }

    public int recordUnitsPerPage() {
        return usablePageSize / recordUnitSize;
    }

    int recordUnitDataSize() {
        return recordUnitSize - LAYOUT_HEADER_SIZE - FORMAT_HEADER_SIZE;
    }

    @Override
    public void shutdown() {
        close();
    }

    @Override
    public void close() {
        if (closed) {
            return;
        }

        // noinspection EmptyTryBlock
        try (idGenerator;
                mappedFile) {
        } finally {
            closed = true;
        }
    }

    public long getHighId() {
        return idGenerator != null ? idGenerator.getHighId() : NULL;
    }

    public IdGenerator idGenerator() {
        return idGenerator;
    }

    boolean containsVectorData() {
        if (idGenerator == null) {
            return false;
        }
        return idGenerator.getHighId() - idGenerator.getUnusedIdCount() > 0;
    }

    @Override
    public String toString() {
        return format("VectorStore[highId:%d,%s]", getHighId(), storeFile);
    }
}
