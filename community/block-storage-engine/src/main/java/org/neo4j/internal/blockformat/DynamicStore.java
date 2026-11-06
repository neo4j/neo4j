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

import static java.lang.Integer.max;
import static org.neo4j.internal.blockformat.BlockLimitations.MAX_DYNAMIC_ID;
import static org.neo4j.internal.blockformat.PageCursorUtil.checkPageCursorAfterInteraction;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.OpenOption;
import org.eclipse.collections.api.set.ImmutableSet;
import org.neo4j.configuration.Config;
import org.neo4j.exceptions.UnderlyingStorageException;
import org.neo4j.internal.id.IdGeneratorFactory;
import org.neo4j.internal.id.IdSequence;
import org.neo4j.internal.id.IdSlotDistribution;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.io.pagecache.PageCursor;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.io.pagecache.context.CursorContextFactory;
import org.neo4j.io.pagecache.impl.muninn.StoreFile;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.storageengine.api.cursor.StoreCursors;
import org.neo4j.storageengine.util.IdUpdateListener;

public class DynamicStore extends BareBoneSingleFileStore {
    static final double SLOT_SIZE_GROWTH_FACTOR = 1.17;
    static final int FLAG_IN_USE = 0x80;
    private static final int MASK_ID_SIZE = 0x7F;
    private final int maxDynamicRecordCapacity;

    static final int HEADER_SIZE = 1;

    private final int maxDataSize;

    private DynamicStore(
            String databaseName,
            StoreFile storeFile,
            PageCache pageCache,
            IdGeneratorFactory idGeneratorFactory,
            BlockStoreIdType idType,
            IdSlotDistribution idSlotDistribution,
            boolean readOnly,
            int recordUnitSize,
            CursorContextFactory contextFactory,
            Config config,
            Monitor monitor,
            BlockCursorTypes cursorType,
            ImmutableSet<OpenOption> openOptions)
            throws IOException {
        super(
                databaseName,
                storeFile,
                pageCache,
                idGeneratorFactory,
                idType,
                MAX_DYNAMIC_ID,
                idSlotDistribution,
                readOnly,
                recordUnitSize,
                recordUnitSize,
                cursorType,
                contextFactory,
                config,
                monitor,
                openOptions);
        this.maxDynamicRecordCapacity = pageCache.pagePayloadSize(openOptions);
        this.maxDataSize = dataSize(maxIdSize);
    }

    static DynamicStore create(
            String databaseName,
            StoreFile storeFile,
            PageCache pageCache,
            IdGeneratorFactory idGeneratorFactory,
            BlockStoreIdType idType,
            boolean readOnly,
            int recordUnitSize,
            int maxUnitsPerRecord,
            CursorContextFactory contextFactory,
            Config config,
            Monitor monitor,
            BlockCursorTypes cursorType,
            ImmutableSet<OpenOption> openOptions)
            throws IOException {
        final var recordsPerPage = recordsPerPageFrom(pageCache, openOptions, recordUnitSize);
        final var slotSizes =
                lowWasteGranularIdSlotSizes(Math.min(recordsPerPage, maxUnitsPerRecord), SLOT_SIZE_GROWTH_FACTOR);
        final var idSlotDistribution = idSlotDistributionFrom(recordsPerPage, slotSizes);

        return new DynamicStore(
                databaseName,
                storeFile,
                pageCache,
                idGeneratorFactory,
                idType,
                idSlotDistribution,
                readOnly,
                recordUnitSize,
                contextFactory,
                config,
                monitor,
                cursorType,
                openOptions);
    }

    private static int recordsPerPageFrom(
            PageCache pageCache, ImmutableSet<OpenOption> openOptions, int recordUnitSize) {
        return recordsPerPageFrom(pageCache.pagePayloadSize(openOptions), recordUnitSize);
    }

    int dataSize(int idSize) {
        return idSize * recordUnitSize - HEADER_SIZE;
    }

    int maxIdSize() {
        return maxIdSize;
    }

    int maxDataSize() {
        return maxDataSize;
    }

    BlockByteBuffer allocateConfiguredMaxSizeReadBuffer(MemoryTracker memoryTracker) {
        int capacity = maxIdSize * recordUnitSize;
        memoryTracker.allocateHeap(BlockByteBuffer.estimateMemory(capacity));
        return BlockByteBuffer.wrap(new byte[capacity]);
    }

    BlockByteBuffer allocateMaxReadBuffer() {
        return BlockByteBuffer.wrap(new byte[maxDynamicRecordCapacity]);
    }

    BlockByteBuffer allocateMaxWriteBuffer() {
        return BlockByteBuffer.wrap(new byte[maxDataSize]);
    }

    private BlockByteBuffer allocateBuffer(int idSize) {
        return BlockByteBuffer.wrap(new byte[dataSize(idSize)]);
    }

    DynamicRecord allocate(BlockByteBuffer buffer, DynamicRecord existingRecordOrNull, CursorContext cursorContext) {
        return allocate(buffer, existingRecordOrNull, cursorContext, idGenerator());
    }

    /**
     * Allocates a {@link DynamicRecord} for the given {@code buffer} containing the data.
     *
     * @param buffer the data to allocate the record for.
     * @param existingRecordOrNull {@link DynamicRecord} to use as source of id (plus its idSize) to see whether or not it can be reused
     * for the newly allocated data.
     * @param cursorContext the tracer.
     * @return a new {@link DynamicRecord} with the supplied {@code buffer} and with an either new or reused ID.
     */
    public DynamicRecord allocate(
            BlockByteBuffer buffer,
            DynamicRecord existingRecordOrNull,
            CursorContext cursorContext,
            IdSequence idSequence) {
        int actualByteSize = HEADER_SIZE + buffer.limit();
        int idSize = ((actualByteSize - 1) / recordUnitSize) + 1;
        idSize = nearestHigherSlotSize(idSize);

        long id;
        if (existingRecordOrNull != null && existingRecordOrNull.idSize >= idSize) {
            // TODO overly simplistic reuse, only for when idSize is equal
            id = existingRecordOrNull.id;
        } else {
            id = idSequence
                    .nextConsecutiveIdRange(idSize, IdSequence.FLAG_FAVOR_SAME_PAGE, cursorContext)
                    .id();
        }
        return new DynamicRecord(id, idSize, true, buffer);
    }

    public DynamicRecord newRecord() {
        return new DynamicRecord(-1, 0, false, allocateMaxReadBuffer());
    }

    @Override
    int freeIdsInPage(PageCursor cursor, long baseId, long[] foundIds) {
        int foundIdsCursor = 0;
        for (int i = 0; i < recordUnitsPerPage; i++) {
            cursor.setOffset(i * recordAlignment);
            byte header = cursor.getByte(cursor.getOffset());
            if (inUseFromHeader(header)) {
                int idSize = idSizeFromHeader(header);
                // Do this cumbersome parry due to the possibility of (however unlikely) inconsistent reads
                i += max(0, idSize - 1);
            } else {
                foundIds[foundIdsCursor++] = baseId + i;
            }
        }
        return foundIdsCursor;
    }

    /**
     * Reads the contents of the record at the given {@code id} into {@code record}. The record should have been allocated using {@link #newRecord()}
     * or at least the buffer allocated with {@link #allocateMaxReadBuffer()} so that it's guaranteed to be able to fit the data.
     *
     * @param storeCursors {@link StoreCursors} to get a {@link PageCursor} from.
     * @param record the {@link DynamicRecord} to read into.
     * @param id the record id to read.
     */
    public boolean read(StoreCursors storeCursors, DynamicRecord record, long id) {
        PageCursor cursor = readCursor(storeCursors);
        try {
            positionCursor(cursor, id);
            record.id = id;
            cursor.mark();
            do {
                cursor.setOffsetToMark();
                byte header = cursor.getByte();
                record.inUse = inUseFromHeader(header);
                if (!record.inUse) {
                    continue;
                }
                int idSize = idSizeFromHeader(header);
                if (idSize > recordUnitsPerPage) {
                    cursor.setCursorException("Id size of id:" + id + " too large " + idSize + ", header was " + header
                            + " in store " + this);
                    continue;
                }
                readIntoRecord(cursor, record, idSize);
            } while (cursor.shouldRetry());
            cursor.checkAndClearCursorException();
            return !cursor.checkAndClearBoundsFlag() && record.inUse;
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /**
     * Reads the contents of the record at the given {@code id} into a new {@link DynamicRecord}.
     * The main difference to the other read method is that this method is more conservative with memory and will allocate the record's buffer
     * only large enough to hold the loaded record data, which in most cases will be much smaller than the max buffer size.
     * The returned record should not be used to read other records later on since it may not be large enough to hold its data.
     *
     * @param id the record id to read.
     * @param storeCursors {@link StoreCursors} to get a {@link PageCursor} from..
     * @return the read record or {@code null} if record was not in use.
     */
    DynamicRecord read(StoreCursors storeCursors, long id) {
        PageCursor cursor = readCursor(storeCursors);
        try {
            positionCursor(cursor, id);
            DynamicRecord record = null;
            cursor.mark();
            boolean inUse;
            do {
                cursor.setOffsetToMark();
                byte header = cursor.getByte();
                inUse = inUseFromHeader(header);
                if (!inUse) {
                    if (record != null) {
                        record.inUse = false;
                    }
                    continue;
                }
                int idSize = idSizeFromHeader(header);
                if (idSize > recordUnitsPerPage) {
                    cursor.setCursorException("Id size of id:" + id + " too large " + idSize + ", header was " + header
                            + " in store " + this);
                    continue;
                }
                if (record == null || record.idSize < idSize) {
                    record = new DynamicRecord(id, idSize, true, allocateBuffer(idSize));
                }
                readIntoRecord(cursor, record, idSize);
            } while (cursor.shouldRetry());
            checkPageCursorAfterInteraction(cursor, id);
            return record;
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private void readIntoRecord(PageCursor cursor, DynamicRecord record, int idSize) {
        int bytesToRead = dataSize(idSize);
        record.data.clear();
        cursor.getBytes(record.data.array(), 0, bytesToRead);
        record.data.position(bytesToRead).flip();
        record.idSize = idSize;
        record.inUse = true;
    }

    boolean inUseFromHeader(byte header) {
        return (header & FLAG_IN_USE) != 0;
    }

    int idSizeFromHeader(byte header) {
        // The stored idSize is 0-based to allow one less bit of storage, but the user-facing idSize is 1-based... hence
        // the +1 here
        return (header & MASK_ID_SIZE) + 1;
    }

    public int getMaxDynamicRecordCapacity() {
        return maxDynamicRecordCapacity;
    }

    public void write(
            PageCursor cursor, DynamicRecord record, IdUpdateListener idUpdateListener, CursorContext cursorContext)
            throws IOException {
        goToId(cursor, record.id);

        if (record.inUse) {
            byte header = (byte) (FLAG_IN_USE | (record.idSize - 1));
            cursor.putByte(header);
            cursor.putBytes(record.data.array(), record.data.arrayOffset(), record.data.limit());
        } else {
            // Hmm, for scanning purposes: write a zero header at each record unit? How would a scan otherwise have any
            // idea about this?
            for (int i = 0; i < record.idSize; i++) {
                int nextOffset = cursor.getOffset() + recordAlignment;
                cursor.putByte((byte) 0);
                cursor.setOffset(nextOffset);
            }
        }
        checkPageCursorAfterInteraction(cursor, record.id);
        idUpdateListener.markId(idGenerator(), record.id, record.idSize, record.inUse, cursorContext);
    }

    /** Overwrites the six-byte owner id at {@code ownerOffsetInData} in the data of record {@code id}. */
    public void rewriteOwnerId(PageCursor cursor, long id, int ownerOffsetInData, long ownerId) throws IOException {
        goToId(cursor, id);
        cursor.setOffset(cursor.getOffset() + HEADER_SIZE + ownerOffsetInData);
        Bytes.put6BLong(cursor, ownerId);
        checkPageCursorAfterInteraction(cursor, id);
    }

    public int recordUnitDataSize() {
        return recordUnitSize - HEADER_SIZE;
    }

    boolean positionCursor(PageCursor cursor, long id) {
        return positionCursor(cursor, idPage(id), idOffset(id));
    }

    private void goToId(PageCursor cursor, long id) {
        if (!positionCursor(cursor, id)) {
            throw new UnderlyingStorageException("XD ID " + id + " does not exist");
        }
    }
}
