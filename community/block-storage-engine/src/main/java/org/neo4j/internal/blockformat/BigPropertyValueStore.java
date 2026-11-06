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
import static java.lang.Integer.min;
import static java.lang.String.format;
import static org.neo4j.internal.blockformat.BlockConstants.NULL;
import static org.neo4j.internal.blockformat.Bytes.get6BLong;
import static org.neo4j.internal.blockformat.Bytes.put6BLong;
import static org.neo4j.internal.blockformat.PageCursorUtil.checkPageCursorAfterInteraction;
import static org.neo4j.internal.blockformat.VByte.decodeIntValue;
import static org.neo4j.internal.blockformat.VByte.decodeLongValue;
import static org.neo4j.internal.blockformat.VByte.encodeIntValue;
import static org.neo4j.internal.blockformat.VByte.encodeLongValue;
import static org.neo4j.internal.blockformat.VByte.intValueSizeCode;
import static org.neo4j.internal.blockformat.VByte.longValueSizeCode;
import static org.neo4j.internal.blockformat.VByte.sizeOfIntSizeIndex;
import static org.neo4j.internal.blockformat.VByte.sizeOfLongSizeIndex;
import static org.neo4j.internal.id.IdSequence.FLAG_ALLOW_ALLOCATE_SMALLER;
import static org.neo4j.internal.id.IdSequence.FLAG_FAVOR_SAME_PAGE;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.OpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Function;
import java.util.function.LongFunction;
import java.util.function.Supplier;
import org.apache.commons.lang3.mutable.MutableLong;
import org.eclipse.collections.api.factory.Lists;
import org.eclipse.collections.api.factory.primitive.LongSets;
import org.eclipse.collections.api.list.MutableList;
import org.eclipse.collections.api.set.ImmutableSet;
import org.eclipse.collections.api.set.primitive.MutableLongSet;
import org.neo4j.common.EntityType;
import org.neo4j.configuration.BlockStorageSettings;
import org.neo4j.configuration.Config;
import org.neo4j.exceptions.UnderlyingStorageException;
import org.neo4j.internal.blockformat.BigPropertyValueRecord.BigPropertyValueRecords;
import org.neo4j.internal.blockformat.NonInlineStorageContext.NonInlineValueStore;
import org.neo4j.internal.helpers.progress.ProgressMonitorFactory;
import org.neo4j.internal.id.FreeIds;
import org.neo4j.internal.id.IdGeneratorFactory;
import org.neo4j.internal.id.IdSequence;
import org.neo4j.internal.id.IdSequence.ConsecutiveId;
import org.neo4j.internal.id.IdSequenceProvider;
import org.neo4j.internal.id.IdSlotDistribution;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.io.pagecache.PageCursor;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.io.pagecache.context.CursorContextFactory;
import org.neo4j.io.pagecache.impl.muninn.StoreFile;
import org.neo4j.memory.EmptyMemoryTracker;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.storageengine.api.cursor.StoreCursors;
import org.neo4j.storageengine.util.IdUpdateListener;
import org.neo4j.util.Preconditions;
import org.neo4j.util.VisibleForTesting;

public final class BigPropertyValueStore extends BareBoneSingleFileStore
        implements BigPropertyValueReader, NonInlineValueStore {
    // Layout header, not part of payload
    // i: In use bit
    // v: Version
    // [i__v,vvvv]

    // Semi layout header, not part of payload
    // [ssss,ssss]
    // s: size of this record; i.e., how many units where each unit is recordSize

    // Format header
    // T: v-byte size marker for total length
    // t: total length
    // F: forward pointer 6B
    // f: is first record in chain
    // l: is last record in chain
    // d: data bytes
    // O: owner ID size code (only if f=1)
    // o: owner type (0: node, 1: relationship) (only if f=1)
    // w: owner vbyte long
    // [OOTT,_ofl][F 6B...][t...][w...][d...]
    // Examples:
    //
    // Single record occupying one unit, data size:35B:
    //    [0000,0001][  00, 111][0010,0011][w...][data...]
    //    <--- s --->           <--- t --->
    //
    // Single record occupying five units, data size:272B:
    //    [0000,0101][  01, 111][0001,0000][0000,0001][w...][d...]
    //    <--- s --->           <-------- t --------->
    //
    // Two records, first occupying a full page, second record id:173, data size:9023B:
    // First record will contain 8192 - HEADER_SIZE - 2 /*bytes for total length*/ - w - FORWARD_REFERENCE_SIZE ~= 8180B
    // 1. [1000,0000][  01, 110][f 6B...][0011,1111][0010,0011][w...][d...]
    //    <--- s --->                    <-------- t --------->
    // Second record will contain the rest of the bytes, which is 9023 - 8187 = 836B (14 units)
    // 2. [0000,1110][  00, 101][d...]
    //    <--- s --->

    private static final byte FLAG_IN_USE = (byte) 0x80;
    private static final int LAYOUT_HEADER_SIZE = 2; /* 1B for in use and version, 1B for idSize */
    private static final int FORMAT_HEADER_SIZE = 1; /* Flags */
    static final int MAX_RECORD_UNIT_SIZE = 64;
    static final int HEADER_MARK_LAST = 0b1;
    static final int HEADER_MARK_FIRST = 0b10;
    static final int HEADER_MASK_OWNER_TYPE = 0b100;
    private static final int FORWARD_REFERENCE_SIZE = 6;
    private static final int TOTAL_LENGTH_MARK_SHIFT = 4;
    private static final int OWNER_MARK_SHIFT = 6;
    static final int DEFENSIVE_INITIAL_READ_BUFFER_ALLOCATION_MAX_PAGES = 64;
    private static final double SLOT_SIZE_GROWTH_FACTOR = 1.16;

    private final int maxRecordSize;
    private final Function<CursorContext, FreeIds> idRebuildSupplier;
    private final BlockLayoutVersion blockLayoutVersion;
    private final int idAllocationFlags;

    private BigPropertyValueStore(
            String databaseName,
            StoreFile storeFile,
            PageCache pageCache,
            IdGeneratorFactory idGeneratorFactory,
            IdSlotDistribution idSlotDistribution,
            boolean readOnly,
            int recordUnitSize,
            CursorContextFactory contextFactory,
            Config config,
            Monitor monitor,
            ImmutableSet<OpenOption> openOptions,
            Function<CursorContext, FreeIds> idRebuildSupplier,
            BlockLayoutVersion blockLayoutVersion)
            throws IOException {
        super(
                databaseName,
                storeFile,
                pageCache,
                idGeneratorFactory,
                BlockStoreIdType.BIG_PROPERTY_VALUE,
                Long.MAX_VALUE,
                idSlotDistribution,
                readOnly,
                recordUnitSize,
                recordUnitSize,
                BlockCursorTypes.BIG_PROPERTY_CURSOR,
                contextFactory,
                config,
                monitor,
                openOptions);
        this.maxRecordSize = recordUnitSize * maxUnitsPerRecord;
        this.idRebuildSupplier = idRebuildSupplier;
        this.blockLayoutVersion = blockLayoutVersion;
        boolean allowFragmentation = config.get(BlockStorageSettings.big_value_store_fragmentation);
        this.idAllocationFlags = FLAG_FAVOR_SAME_PAGE | (allowFragmentation ? FLAG_ALLOW_ALLOCATE_SMALLER : 0);
    }

    static BigPropertyValueStore create(
            String databaseName,
            StoreFile storeFile,
            PageCache pageCache,
            IdGeneratorFactory idGeneratorFactory,
            boolean readOnly,
            CursorContextFactory contextFactory,
            Config config,
            Monitor monitor,
            ImmutableSet<OpenOption> openOptions,
            Function<CursorContext, FreeIds> idRebuildSupplier,
            BlockLayoutVersion blockLayoutVersion)
            throws IOException {
        final var recordSize = MAX_RECORD_UNIT_SIZE;
        final var recordsPerPage = recordsPerPageFrom(pageCache.pagePayloadSize(openOptions), recordSize);
        final var slotSizes = lowWasteGranularIdSlotSizes(recordsPerPage, SLOT_SIZE_GROWTH_FACTOR);
        final var idSlotDistribution = BareBoneSingleFileStore.idSlotDistributionFrom(recordsPerPage, slotSizes);

        return new BigPropertyValueStore(
                databaseName,
                storeFile,
                pageCache,
                idGeneratorFactory,
                idSlotDistribution,
                readOnly,
                recordSize,
                contextFactory,
                config,
                monitor,
                openOptions,
                idRebuildSupplier,
                blockLayoutVersion);
    }

    @Override
    protected FreeIds freeIdsForRebuild(CursorContext cursorContext, ProgressMonitorFactory progressMonitorFactory) {
        var freeIds = idRebuildSupplier.apply(cursorContext);
        return freeIds != null ? freeIds : super.freeIdsForRebuild(cursorContext, progressMonitorFactory);
    }

    public void write(
            PageCursor cursor,
            Iterable<BigPropertyValueRecord> records,
            BlockLayoutVersion layoutVersion,
            BlockFormatVersion versionIfNotSpecified,
            IdUpdateListener idUpdateListener,
            CursorContext cursorContext)
            throws IOException {
        for (BigPropertyValueRecord record : records) {
            long id = record.id();
            var data = record.buffer();
            write(
                    cursor,
                    id,
                    record.idSize(),
                    record.specificFormatVersion() != BlockFormatVersion.UNKNOWN.versionByte
                            ? layoutVersion.version(record.specificFormatVersion())
                            : versionIfNotSpecified,
                    data.array(),
                    0,
                    data.limit(),
                    idUpdateListener,
                    cursorContext);
        }
    }

    private void write(
            PageCursor cursor,
            long id,
            int idSize,
            BlockFormatVersion version,
            byte[] data,
            int dataOffset,
            int dataSize,
            IdUpdateListener idUpdateListener,
            CursorContext cursorContext)
            throws IOException {
        goToId(cursor, id);
        cursor.putByte((byte) (FLAG_IN_USE | version.versionByte));
        cursor.putByte((byte) idSize);
        cursor.putBytes(data, dataOffset, dataSize);
        checkPageCursorAfterInteraction(cursor, id);
        idUpdateListener.markId(idGenerator(), id, idSize, true, cursorContext);
    }

    public void delete(
            PageCursor cursor,
            Iterable<BigPropertyValueRecord> records,
            IdUpdateListener idUpdateListener,
            CursorContext cursorContext)
            throws IOException {
        for (var record : records) {
            delete(cursor, record.id(), record.idSize(), idUpdateListener, cursorContext);
        }
    }

    void delete(PageCursor cursor, long id, int idSize, IdUpdateListener idUpdateListener, CursorContext cursorContext)
            throws IOException {
        goToId(cursor, id);
        byte header = cursor.getByte(cursor.getOffset());
        header &= ~FLAG_IN_USE;
        cursor.putByte(header);
        checkPageCursorAfterInteraction(cursor, id);
        idUpdateListener.markId(idGenerator(), id, idSize, false, cursorContext);
    }

    @VisibleForTesting
    public BlockFormatVersion getVersion(StoreCursors storeCursors, long recordId) {
        PageCursor cursor = readCursor(storeCursors);
        if (!positionCursor(cursor, recordId)) {
            return null;
        }
        return blockLayoutVersion.versionOrUnknown(cursor.getByte());
    }

    /**
     * Reads the data at the given {@code startId}, verifying expected owner.
     *
     * @param storeCursors to get page cursor from.
     * @param startId the record ID which is the first record ID to read (it's potentially a chain of records).
     * @return the {@link BlockByteBuffer} containing the read data, or {@code null} if the record or some of the records in the chain wasn't in use.
     * @throws IOException on I/O error.
     * @throws IllegalStateException on trying to read a record chain that has internal inconsistencies or doesn't exist.
     */
    @Override
    public BlockByteBuffer read(
            TrackedReusableBlockByteBuffer reusedBuffer,
            long expectedOwnerId,
            EntityType expectedOwnerType,
            StoreCursors storeCursors,
            long startId)
            throws IOException {
        PageCursor cursor = readCursor(storeCursors);
        long nextId = NULL;
        int remainingBytesToRead = 0;
        int recordDataLength = 0;
        byte header;

        // Don't just look at the inUse bit because even unused values should be read, here's the reason behind that:
        // Consider a node having properties A and B. A and B are always updated together in user transactions, and user
        // expects that transactions are atomic units of work. Given the scenario where a read tx does an atomic read on
        // the node data and property B is a big values, then the read of the actual B value happens later, at which
        // point it might have been changed by a write tx updating both A and B. In this case the old B big value is
        // still present in the store although marked as unused and logically matches A.

        // Read first record, it has a bit different header than the others.
        if (!positionCursor(cursor, startId)) {
            return null;
        }
        int offset = cursor.getOffset();
        do {
            cursor.setOffset(offset);
            // The version here should be passed to where the actual property is parsed.
            // Right now we just "read and forget".
            // It will be important when we introduce property codec changes
            BlockFormatVersion version = blockLayoutVersion.versionOrUnknown(cursor.getByte());
            if (!blockLayoutVersion.validVersion(version)) {
                cursor.setCursorException(version + " is not a valid version. Id: " + startId + ", offset: " + offset);
                continue;
            }
            int idSize = readIdSize(cursor);
            header = cursor.getByte();
            if (!isFirst(header)) {
                cursor.setCursorException(format("%d was expected to be first in chain, but wasn't", startId));
                continue;
            }

            nextId = readNextId(cursor, header);
            remainingBytesToRead = getRemainingBytesToRead(cursor, header);
            EntityType ownerType = getEntityTypeFrom(header);
            long ownerToken = decodeLongValue(getOwnerTokenSizeCode(header), cursor);
            if (!isOwnerValid(expectedOwnerId, expectedOwnerType, ownerToken, ownerType)) {
                cursor.setCursorException(format(
                        "%d has a different owner expected:%s[%d] but was:%s[%d]",
                        startId, expectedOwnerType.name(), expectedOwnerId, ownerType, ownerToken));
                continue;
            }
            recordDataLength = recordAlignment * idSize - (cursor.getOffset() - offset);
            if (isLast(header)) {
                if (remainingBytesToRead > recordDataLength) {
                    cursor.setCursorException(format(
                            "%d with idSize:%d is marked as being last in chain, but claims there are %d bytes left to read",
                            startId, idSize, remainingBytesToRead));
                    continue;
                }
                recordDataLength = remainingBytesToRead;
            }
        } while (cursor.shouldRetry());
        checkPageCursorAfterInteraction(cursor, startId);

        // In the event of corrupted record it's dangerous to blindly trust a 4B length to size the buffer
        // instead start off with a decent size and grow if we discover that it's actually true below.
        var buffer = reusedBuffer.buffer(Math.min(
                remainingBytesToRead, DEFENSIVE_INITIAL_READ_BUFFER_ALLOCATION_MAX_PAGES * PageCache.PAGE_SIZE));
        copyFromCursorToBuffer(cursor, buffer, recordDataLength, startId);
        remainingBytesToRead -= recordDataLength;

        // Read the rest of the records
        while (remainingBytesToRead > 0) {
            if (nextId == NULL) {
                throw new IllegalStateException(format(
                        "Unexpected end of chain, chain started at %d with remaining bytes to read %d",
                        startId, remainingBytesToRead));
            }
            if (!positionCursor(cursor, nextId)) {
                return null;
            }
            long id = nextId;

            offset = cursor.getOffset();
            do {
                cursor.setOffset(offset);
                cursor.getByte(); // Skip over layout header
                int idSize = readIdSize(cursor);
                header = cursor.getByte();
                // Sanity checks
                if (isFirst(header)) {
                    cursor.setCursorException(format(
                            "%d is marked as being first in chain, but should not be, chain started at %d",
                            nextId, startId));
                    continue;
                }
                nextId = readNextId(cursor, header);
                recordDataLength = recordAlignment * idSize - (cursor.getOffset() - offset);
                if (isLast(header)) {
                    if (remainingBytesToRead > recordDataLength) {
                        cursor.setCursorException(format(
                                "%d with idSize:%d is marked as being last in chain, but claims there are %d bytes left to read",
                                id, idSize, remainingBytesToRead));
                        continue;
                    }
                    recordDataLength = remainingBytesToRead;
                }
            } while (cursor.shouldRetry());
            checkPageCursorAfterInteraction(cursor, nextId);

            buffer = reusedBuffer.grow(buffer.position() + recordDataLength);
            copyFromCursorToBuffer(cursor, buffer, recordDataLength, nextId);
            remainingBytesToRead -= recordDataLength;
        }
        return buffer.flip();
    }

    /**
     * "Reads" big value data from allocated records. Sort of the inverse of
     * {@link #allocate(long, EntityType, BlockByteBuffer, CursorContext, MemoryTracker)}.
     * @param record first (and often only) record containing the big value data.
     * @param otherRecords way to find chained records, if the big value is too large to fit in one record.
     * @return a {@link BlockByteBuffer} containing the big value data.
     */
    static BlockByteBuffer read(BigPropertyValueRecord record, LongFunction<BigPropertyValueRecord> otherRecords) {
        var firstBuffer = record.buffer().duplicate();
        var firstHeader = firstBuffer.get();
        var firstIsLast = isLast(firstHeader);
        var nextId = firstIsLast ? NULL : get6BLong(firstBuffer);
        var totalLength = decodeIntValue(getTotalLengthSizeCode(firstHeader), firstBuffer);
        decodeLongValue(getOwnerTokenSizeCode(firstHeader), firstBuffer);
        if (firstIsLast) {
            // Return the very buffer of the first (and only) record, although positioned after all the
            // header data so that it's ripe for reading the actual value from it. This avoids allocating
            // a buffer if the big value is <= a whole data page.
            return firstBuffer;
        }

        var buffer = BlockByteBuffer.allocate(totalLength);
        buffer.put(firstBuffer);
        while (nextId != NULL) {
            var nextRecord = otherRecords.apply(nextId);
            if (nextRecord == null) {
                throw new IllegalStateException(
                        format("'next' record %d missing from startId:%d", nextId, record.id()));
            }
            var nextBuffer = nextRecord.buffer().duplicate();
            var nextHeader = nextBuffer.get();
            var nextIsLast = isLast(nextHeader);
            nextId = nextIsLast ? NULL : get6BLong(nextBuffer);
            buffer.put(nextBuffer);
        }
        return buffer.flip();
    }

    /**
     * Rewrites the owner of a chain's first record in place. The new token must fit the width the record was written
     * with.
     */
    public void rewriteOwner(PageCursor cursor, long firstId, long ownerId, EntityType ownerType) throws IOException {
        goToId(cursor, firstId);
        cursor.setOffset(cursor.getOffset() + LAYOUT_HEADER_SIZE);
        byte header = cursor.getByte();
        if (!isFirst(header)) {
            throw new IllegalArgumentException("%d is not the first record of a chain".formatted(firstId));
        }
        if (getEntityTypeFrom(header) != ownerType) {
            throw new IllegalArgumentException("%d was written as owned by a %s, not a %s"
                    .formatted(firstId, getEntityTypeFrom(header), ownerType));
        }
        if (!isLast(header)) {
            cursor.setOffset(cursor.getOffset() + FORWARD_REFERENCE_SIZE);
        }
        cursor.setOffset(cursor.getOffset() + sizeOfIntSizeIndex(getTotalLengthSizeCode(header)));
        byte width = getOwnerTokenSizeCode(header);
        long token = toOwnerToken(ownerId, ownerType);
        if (longValueSizeCode(token) > width) {
            throw new IllegalArgumentException(
                    "Owner %d of %d needs a wider token than the record was written with".formatted(ownerId, firstId));
        }
        encodeLongValue(token, width, cursor);
        checkPageCursorAfterInteraction(cursor, firstId);
    }

    public PageCursor openWriteCursorAtId(long id, CursorContext cursorContext) {
        final var writeCursor = openWriteCursor(cursorContext);
        goToId(writeCursor, id);
        return writeCursor;
    }

    @Override
    public boolean validate(
            long expectedOwnerId,
            EntityType expectedOwnerType,
            StoreCursors storeCursors,
            long startId,
            byte maskForFirstDataByte,
            byte valueForFirstDataByte)
            throws IOException {
        long ownerToken = NULL;
        EntityType ownerType = null;
        boolean inUse;
        byte header;
        byte firstDataByte = 0;

        // Don't just look at the inUse bit because even unused values should be read, here's the reason behind that:
        // Consider a node having properties A and B. A and B are always updated together in user transactions, and user
        // expects that transactions are atomic units of work. Given the scenario where a read tx does an atomic read on
        // the node data and property B is a big values, then the read of the actual B value happens later, at which
        // point it might have been changed by a write tx updating both A and B. In this case the old B big value is
        // still present in the store although marked as unused and logically matches A.

        final var cursor = readCursor(storeCursors);
        if (!positionCursor(cursor, startId)) {
            throw new IOException(format("Unable to position the cursor for %d", startId));
        }

        final var offset = cursor.getOffset();
        do {
            cursor.setOffset(offset);
            // The version here should be passed to where the actual property is parsed.
            // Right now we just "read and forget".
            // It will be important when we introduce property codec changes
            final var recordHeader = cursor.getByte();
            inUse = inUseFromHeader(recordHeader);
            if (!inUse) {
                // Skip reading, since version is not set and thus invalid on unused records
                continue;
            }
            BlockFormatVersion version = blockLayoutVersion.versionOrUnknown(recordHeader);
            if (!blockLayoutVersion.validVersion(version)) {
                cursor.setCursorException(version + " is not a valid version. Id: " + startId + ", offset: " + offset);
                continue;
            }

            readIdSize(cursor);
            header = cursor.getByte();
            if (!isFirst(header)) {
                cursor.setCursorException(format("%d was expected to be first in chain, but wasn't", startId));
                continue;
            }
            readNextId(cursor, header);
            getRemainingBytesToRead(cursor, header);
            ownerType = getEntityTypeFrom(header);
            ownerToken = decodeLongValue(getOwnerTokenSizeCode(header), cursor);
            firstDataByte = cursor.getByte();
        } while (cursor.shouldRetry());
        checkPageCursorAfterInteraction(cursor, startId);
        return inUse
                && isOwnerValid(expectedOwnerId, expectedOwnerType, ownerToken, ownerType)
                && ((firstDataByte & maskForFirstDataByte) == valueForFirstDataByte);
    }

    public static EntityType getEntityTypeFrom(byte header) {
        return (header & HEADER_MASK_OWNER_TYPE) == 0 ? EntityType.NODE : EntityType.RELATIONSHIP;
    }

    public static int getRemainingBytesToRead(PageCursor cursor, byte header) {
        return decodeIntValue(getTotalLengthSizeCode(header), cursor);
    }

    private static byte getTotalLengthSizeCode(byte header) {
        return (byte) ((header >>> TOTAL_LENGTH_MARK_SHIFT) & 0x3);
    }

    private static byte getOwnerTokenSizeCode(byte header) {
        return (byte) ((header >>> OWNER_MARK_SHIFT) & 0x3);
    }

    private static void copyFromCursorToBuffer(PageCursor cursor, BlockByteBuffer buffer, int numBytes, long ref)
            throws IOException {
        int offset = buffer.position();
        buffer.limit(buffer.capacity());
        cursor.mark();
        do {
            cursor.setOffsetToMark();
            cursor.getBytes(buffer.array(), offset, numBytes);
        } while (cursor.shouldRetry());
        checkPageCursorAfterInteraction(cursor, ref);
        buffer.position(offset + numBytes);
    }

    private static long readNextId(PageCursor cursor, byte header) {
        return isLast(header) ? NULL : get6BLong(cursor);
    }

    private static boolean inUseFromHeader(byte header) {
        return (header & FLAG_IN_USE) != 0;
    }

    private static boolean isFirst(byte header) {
        return (header & HEADER_MARK_FIRST) != 0;
    }

    public static boolean isLast(byte header) {
        return (header & HEADER_MARK_LAST) != 0;
    }

    private static int readIdSize(PageCursor cursor) {
        return cursor.getByte() & 0xFF;
    }

    public static long toOwnerToken(long ownerId, EntityType ownerType) {
        if (ownerType == EntityType.NODE) {
            return ownerId;
        }
        // Full RelationshipId will always take a full long,
        // the compact one only between 9 and 13 bits, thus a short when var-length encoded.
        return RelationshipId.toCompact(ownerId);
    }

    static boolean isOwnerValid(
            long expectedOwnerId, EntityType expectedOwnerType, long ownerToken, EntityType ownerType) {
        if (expectedOwnerId == NULL) {
            return true;
        }
        if (expectedOwnerType != ownerType) {
            return false;
        }
        return toOwnerToken(expectedOwnerId, expectedOwnerType) == ownerToken;
    }

    @VisibleForTesting
    BigPropertyValueRecords allocate(
            long ownerNodeIdOrRelationshipId,
            EntityType ownerType,
            BlockByteBuffer data,
            CursorContext cursorContext,
            MemoryTracker memoryTracker) {
        return allocate(ownerNodeIdOrRelationshipId, ownerType, data, this::idGenerator, cursorContext, memoryTracker);
    }

    /**
     * Allocates space for the given {@code data}, splitting it up into multiple {@link BigPropertyValueRecord records} if required. The resulting
     * value contains the records with its allocated IDs, ready to be written.
     */
    @Override
    public BigPropertyValueRecords allocate(
            long ownerNodeIdOrRelationshipId,
            EntityType ownerType,
            BlockByteBuffer data,
            IdSequenceProvider idSequenceProvider,
            CursorContext cursorContext,
            MemoryTracker memoryTracker) {
        return allocate(
                ownerNodeIdOrRelationshipId,
                ownerType,
                data,
                () -> idSequenceProvider.getIdSequence(BlockStoreIdType.BIG_PROPERTY_VALUE),
                cursorContext,
                memoryTracker);
    }

    /**
     * Allocates space for the given {@code data}, splitting it up into multiple {@link Record records} if required. The resulting
     * list contains the records with its allocated IDs, ready to be written.
     */
    @VisibleForTesting
    BigPropertyValueRecords allocate(
            long ownerNodeIdOrRelationshipId,
            EntityType ownerType,
            BlockByteBuffer data,
            Supplier<IdSequence> idSequenceProvider,
            CursorContext cursorContext,
            MemoryTracker memoryTracker) {
        int totalLength = data.remaining();
        List<BigPropertyValueRecord> records = new ArrayList<>();
        IdSequence idSequence = idSequenceProvider.get();
        byte totalLengthSizeCode = intValueSizeCode(totalLength);
        long ownerToken = toOwnerToken(ownerNodeIdOrRelationshipId, ownerType);
        byte ownerTokenSizeCode = longValueSizeCode(ownerToken);

        for (int i = 0; data.hasRemaining(); i++) {
            BlockByteBuffer buffer;
            int idSize;
            byte header = 0;
            boolean isFirst = i == 0;
            int additionalHeaderSize = 0;
            if (isFirst) {
                header |= HEADER_MARK_FIRST;
                header |= totalLengthSizeCode << TOTAL_LENGTH_MARK_SHIFT;
                header |= ownerTokenSizeCode << OWNER_MARK_SHIFT;
                header |= ownerType == EntityType.RELATIONSHIP ? HEADER_MASK_OWNER_TYPE : 0;
                additionalHeaderSize =
                        sizeOfIntSizeIndex(totalLengthSizeCode) + sizeOfLongSizeIndex(ownerTokenSizeCode);
            }

            int desiredSize = data.remaining() + LAYOUT_HEADER_SIZE + FORMAT_HEADER_SIZE + additionalHeaderSize;
            int possibleSize = Math.min(desiredSize, maxRecordSize);
            boolean isLast = desiredSize == possibleSize;
            int desiredIdSize =
                    isLast ? nearestHigherSlotSize(((possibleSize - 1) / recordUnitSize) + 1) : maxUnitsPerRecord;

            ConsecutiveId consecutiveId =
                    idSequence.nextConsecutiveIdRange(desiredIdSize, idAllocationFlags, cursorContext);
            long id = consecutiveId.id();
            idSize = consecutiveId.numberOfIds();
            if (isLast && idSize < desiredIdSize) {
                isLast = false;
            }

            int bufferSize = idSize * recordUnitSize - LAYOUT_HEADER_SIZE;
            memoryTracker.allocateHeap(bufferSize);
            buffer = BlockByteBuffer.allocate(bufferSize);
            if (isLast) {
                header |= HEADER_MARK_LAST;
            }
            buffer.put(header);
            if (!isLast) {
                // Leave room for the forward reference
                buffer.position(buffer.position() + FORWARD_REFERENCE_SIZE);
            }
            if (isFirst) {
                encodeIntValue(totalLength, totalLengthSizeCode, buffer);
                encodeLongValue(ownerToken, ownerTokenSizeCode, buffer);
            }

            int prevLimit = data.limit();
            data.limit(min(prevLimit, data.position() + buffer.remaining()));
            buffer.put(data);
            data.limit(prevLimit);
            buffer.flip();

            memoryTracker.allocateHeap(BigPropertyValueRecord.SHALLOW_SIZE);
            records.add(new BigPropertyValueRecord(id, idSize, BlockFormatVersion.UNKNOWN.versionByte, buffer));

            if (i > 0) {
                put6BLong(records.get(i - 1).buffer(), id, FORMAT_HEADER_SIZE);
            }
        }

        memoryTracker.releaseHeap(data.capacity());
        return new BigPropertyValueRecords(records);
    }

    static BlockByteBuffer chainToBigBuffer(Iterable<BigPropertyValueRecord> recordChain) {
        assert recordChain.iterator().hasNext();
        BlockByteBuffer bigBuffer = null;
        for (var record : recordChain) {
            BlockByteBuffer recordBuffer = record.buffer();
            byte header = recordBuffer.get();
            if (!isLast(header)) {
                // Skip past next id
                get6BLong(recordBuffer);
            }
            if (bigBuffer == null) {
                assert isFirst(header);
                int totalSize = decodeIntValue(getTotalLengthSizeCode(header), recordBuffer);
                bigBuffer = BlockByteBuffer.wrap(new byte[totalSize]);
                // skip owner
                decodeLongValue((byte) ((header >>> OWNER_MARK_SHIFT) & 0x3), recordBuffer);
            }
            if (isLast(header)) {
                recordBuffer.limit(recordBuffer.position() + bigBuffer.remaining());
            }
            bigBuffer.put(recordBuffer);
        }
        bigBuffer.flip();
        return bigBuffer;
    }

    @Override
    int freeIdsInPage(PageCursor cursor, long baseId, long[] foundIds) {
        int foundIdsCursor = 0;
        for (int i = 0; i < recordUnitsPerPage; ) {
            cursor.setOffset(i * recordAlignment);
            byte layoutHeader = cursor.getByte();
            int idSize = max(1, readIdSize(cursor));
            if (!inUseFromHeader(layoutHeader)) {
                for (int j = 0; j < idSize; j++) {
                    if (foundIdsCursor >= foundIds.length) {
                        cursor.setCursorException(
                                "Unreasonable amount of free IDs in page " + cursor.getCurrentPageId());
                        return foundIds.length;
                    }
                    foundIds[foundIdsCursor++] = baseId + i + j;
                }
            }
            i += idSize;
        }
        return foundIdsCursor;
    }

    public interface RecordChainVisitor {
        default void ownerToken(
                long ownerToken, EntityType ownerType, boolean inUse, byte externalType, boolean isArray) {}

        void accept(BigPropertyValueRecord record, long nextId);

        default void error(IOException e) throws IOException {
            throw e;
        }
    }

    public void visitAllRecordChains(
            StoreCursors storeCursors, boolean tagWithSpecificVersion, RecordChainVisitor visitor) {
        visitAllRecordChains(storeCursors, tagWithSpecificVersion, visitor, 0, getHighWrittenId());
    }

    /**
     * Visits all record chains in the store between the given ids. Due to the inability to deterministically
     * being able to go to any ID in a page and determine if it's the first unit in a record, the given IDs
     * need to specify the first (inclusive) and last (exclusive) ID respectively of a page.
     */
    public void visitAllRecordChains(
            StoreCursors storeCursors,
            boolean tagWithSpecificVersion,
            RecordChainVisitor visitor,
            long fromId,
            long toId) {
        Preconditions.checkArgument(
                fromId % recordUnitsPerPage == 0,
                "fromId must be a multiple of recordUnitsPerPage:%d, but was:%d",
                recordUnitsPerPage,
                fromId);
        Preconditions.checkArgument(toId > fromId, "toId:%d must be larger than fromId:%d", toId, fromId);

        final var inUseBlocks = Lists.mutable.<Range>empty();
        final var trackingVisitor = new InUseBlocksTrackingVisitor(inUseBlocks, visitor);

        final var cursor = readCursor(storeCursors);
        try {
            var recordId = fromId;
            @SuppressWarnings("resource")
            final var idGenerator = idGenerator();
            try (var idsIterator = idGenerator.notUsedIdsIterator(fromId, toId)) {
                while (idsIterator.hasNext()) {
                    final var nextFree = idsIterator.next();
                    if (nextFree != recordId) {
                        visitChainsBetweenRecords(
                                cursor, recordId, nextFree, inUseBlocks, tagWithSpecificVersion, trackingVisitor);
                    }

                    recordId = nextFree + 1;
                }
            }

            final var blockStart = recordId;
            final var highId = idGenerator.getHighestWritten() + 1;
            recordId = visitChainsBetweenRecords(
                    cursor, recordId, toId, inUseBlocks, tagWithSpecificVersion, trackingVisitor);

            if (recordId > highId) {
                visitor.error(new IOException("The record chain [ %d , %d ] spans past the high ID %d"
                        .formatted(blockStart, recordId - 1, highId)));
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    void visitRecordChain(
            StoreCursors storeCursors,
            long id,
            boolean tagWithSpecificVersion,
            RecordChainVisitor visitor,
            MemoryTracker memoryTracker) {
        if (id == NULL) {
            return;
        }

        PageCursor cursor = readCursor(storeCursors);
        try {
            visitRecordChain(cursor, id, false, tagWithSpecificVersion, visitor, memoryTracker);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    public int recordUnitDataSize() {
        return recordUnitSize - LAYOUT_HEADER_SIZE - FORMAT_HEADER_SIZE;
    }

    private long visitChainsBetweenRecords(
            PageCursor cursor,
            long recordId,
            long nextFree,
            MutableList<Range> inUseBlocks,
            boolean tagWithSpecificVersion,
            RecordChainVisitor visitor)
            throws IOException {
        clearPreviousInUseBlocks(recordId, inUseBlocks);
        while (recordId < nextFree) {
            if (!inUseBlocks.isEmpty() && inUseBlocks.get(0).adjoinsStart(recordId)) {
                recordId = inUseBlocks.remove(0).toExclusive;
            } else {
                recordId = visitRecordChain(
                        cursor, recordId, true, tagWithSpecificVersion, visitor, EmptyMemoryTracker.INSTANCE);
            }
        }
        return recordId;
    }

    private long visitRecordChain(
            PageCursor cursor,
            long id,
            boolean runningFullScan,
            boolean tagWithSpecificVersion,
            RecordChainVisitor visitor,
            MemoryTracker memoryTracker)
            throws IOException {
        final var startId = id;
        int idSizeOfFirst = 1;
        var ownerToken = NULL;
        var expectingFirst = true;
        var payloadSize = 0;
        var remainingBytesToRead = 0;
        BlockFormatVersion version;
        EntityType ownerType = null;
        BlockByteBuffer buffer = null;
        MutableLongSet visitedRecordIds = null;
        boolean firstRecordFailed = false;
        while (id != NULL) {
            var header = (byte) 0;
            var nextId = NULL;
            var idSize = 0;
            goToId(cursor, id);
            var offset = cursor.getOffset();
            var headerSize = 0;
            boolean first = false;
            boolean inUse;
            byte externalValueType = -1;
            boolean isArray = false;
            do {
                cursor.setOffset(offset);
                byte headerByte = cursor.getByte();
                version = blockLayoutVersion.versionOrUnknown(headerByte);
                inUse = (headerByte & FLAG_IN_USE) != 0;

                idSize = readIdSize(cursor);
                if (expectingFirst) {
                    idSizeOfFirst = idSize;
                }

                if (!blockLayoutVersion.validVersion(version)) {
                    cursor.setCursorException(version + " is not a valid version. Id: " + id + ", offset: " + offset);
                    continue;
                }

                // Everything from here should be included in the buffer (if required)
                header = cursor.getByte();
                first = isFirst(header);
                if (first != expectingFirst) {
                    if (!runningFullScan) {
                        final var message = expectingFirst
                                ? format("%d was expected to be first in chain, but wasn't", id)
                                : format(
                                        "%d is marked as being first in chain, but should not be, chain started at %d",
                                        id, startId);
                        cursor.setCursorException(message);
                        continue;
                    }

                    // When running a full sequential scan we can see records that are not the first
                    // in the chain. Skip those because those will be hopefully verified when going through
                    // the chain from the beginning.
                    // TODO figure out a way to check that all those are found from other starting points
                }

                nextId = readNextId(cursor, header);

                if (first) {
                    remainingBytesToRead = getRemainingBytesToRead(cursor, header);
                    ownerToken = decodeLongValue(getOwnerTokenSizeCode(header), cursor);
                    ownerType = getEntityTypeFrom(header);
                    int typeBits = keepTypeBits(cursor);
                    externalValueType = PropertyValueFormat.externalType(typeBits);
                    isArray = PropertyValueFormat.isArrayType(typeBits);
                }
                headerSize = cursor.getOffset() - offset - LAYOUT_HEADER_SIZE;
                if (isLast(header)) {
                    payloadSize = remainingBytesToRead;
                } else {
                    payloadSize = recordAlignment * idSize - (cursor.getOffset() - offset);
                }
            } while (cursor.shouldRetry());
            cursor.setOffset(cursor.getOffset() - headerSize);
            try {
                checkPageCursorAfterInteraction(cursor, id);
            } catch (IOException e) {
                firstRecordFailed = expectingFirst;
                visitor.error(e);
                break;
            }

            if (expectingFirst && !first) {
                break;
            }

            if (!runningFullScan) {
                int capacity = payloadSize + headerSize;
                memoryTracker.allocateHeap(capacity);
                buffer = BlockByteBuffer.allocate(capacity);
                copyFromCursorToBuffer(cursor, buffer, payloadSize + headerSize, id);
                buffer.flip();
            }

            remainingBytesToRead -= payloadSize;

            memoryTracker.allocateHeap(BigPropertyValueRecord.SHALLOW_SIZE);
            if (expectingFirst) {
                expectingFirst = false;
                visitor.ownerToken(ownerToken, ownerType, inUse, externalValueType, isArray);
            }
            visitor.accept(
                    new BigPropertyValueRecord(
                            id,
                            idSize,
                            tagWithSpecificVersion ? version.versionByte : BlockFormatVersion.UNKNOWN.versionByte,
                            buffer),
                    nextId);

            if (nextId != NULL) {
                if (visitedRecordIds == null) {
                    visitedRecordIds = LongSets.mutable.empty();
                    visitedRecordIds.add(id);
                }
                if (!visitedRecordIds.add(nextId)) {
                    visitor.error(new IOException("Found loop in record chain starting at " + startId));
                    break;
                }
            }

            id = nextId;
        }

        // Added stride safety - if idSize isn't sane then move to the next page
        if (firstRecordFailed && runningFullScan) {
            long nextPageStart = (startId / recordUnitsPerPage + 1) * recordUnitsPerPage;
            boolean idSizeIsSane = idSizeOfFirst >= 1
                    && idSizeOfFirst <= maxUnitsPerRecord
                    && startId + idSizeOfFirst <= nextPageStart;
            if (!idSizeIsSane) {
                return nextPageStart;
            }
        }
        return startId + idSizeOfFirst;
    }

    private int keepTypeBits(PageCursor cursor) {
        int offset = cursor.getOffset();
        try {
            return PropertyValueFormat.readTypeBits(ReadBuffer.wrap(cursor));
        } finally {
            cursor.setOffset(offset);
        }
    }

    // Keep this method, it could be useful information to expose in statistics later
    FragmentationStats fragmentationDegree(StoreCursors cursors) {
        MutableLong numSmallRecords = new MutableLong();
        MutableLong numLastRecords = new MutableLong();
        MutableLong numSmallRecordUnits = new MutableLong();
        visitAllRecordChains(cursors, false, (record, nextId) -> {
            if (record.idSize() < maxUnitsPerRecord) {
                numSmallRecords.increment();
                numSmallRecordUnits.add(record.idSize());
                if (nextId == NULL) {
                    numLastRecords.increment();
                }
            }
        });
        double fragmentationDegree = 1D - (numLastRecords.doubleValue() / numSmallRecords.doubleValue());
        double averageRecordUnitSize = numSmallRecordUnits.doubleValue() / numSmallRecords.doubleValue();
        return new FragmentationStats(fragmentationDegree, averageRecordUnitSize);
    }

    private static void clearPreviousInUseBlocks(long currentId, List<Range> inUseBlocks) {
        final var iterator = inUseBlocks.iterator();
        while (iterator.hasNext()) {
            final var range = iterator.next();
            if (range.isBefore(currentId)) {
                iterator.remove();
            }

            if (range.isAfter(currentId)) {
                break;
            }
        }
    }

    private record Range(long fromInclusive, long toExclusive) {
        boolean adjoinsStart(long id) {
            return id == fromInclusive;
        }

        boolean adjoinsEnd(long id) {
            return id == toExclusive;
        }

        boolean isBefore(long id) {
            return id >= toExclusive;
        }

        boolean isAfter(long id) {
            return id < fromInclusive;
        }

        Range extend(long count) {
            return new Range(fromInclusive, toExclusive + count);
        }
    }

    private record InUseBlocksTrackingVisitor(MutableList<Range> inUseBlocks, RecordChainVisitor visitor)
            implements RecordChainVisitor {
        @Override
        public void ownerToken(long ownerId, EntityType ownerType, boolean inUse, byte externalType, boolean isArray) {
            visitor.ownerToken(ownerId, ownerType, inUse, externalType, isArray);
        }

        @Override
        public void accept(BigPropertyValueRecord record, long nextId) {
            final var id = record.id();
            final var range = inUseBlocks.getLast();
            if (range != null && range.adjoinsEnd(id)) {
                inUseBlocks.set(inUseBlocks.size() - 1, range.extend(record.idSize()));
            } else {
                inUseBlocks.add(new Range(id, id + record.idSize()));
            }

            visitor.accept(record, nextId);
        }

        @Override
        public void error(IOException e) throws IOException {
            visitor.error(e);
        }
    }

    private boolean positionCursor(PageCursor cursor, long id) {
        return positionCursor(cursor, idPage(id), idOffset(id));
    }

    private void goToId(PageCursor cursor, long id) {
        if (!positionCursor(cursor, id)) {
            throw new UnderlyingStorageException("BigProperty ID " + id + " does not exist");
        }
    }

    record FragmentationStats(double fragmentationDegree, double averageRecordSize) {}
}
