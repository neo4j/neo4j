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
package org.neo4j.internal.blockformat.counts;

import static org.neo4j.internal.blockformat.counts.VariableLengthLongUtils.readVLong;
import static org.neo4j.internal.blockformat.counts.VariableLengthLongUtils.readZigZagVLong;

import java.io.IOException;
import java.io.UncheckedIOException;
import org.neo4j.io.pagecache.PageCursor;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.io.pagecache.impl.muninn.VersionStorageAccessor;

/**
 * Reading and writing of OFFLOADED degree data as blocks in version storage. A block holds up to
 * {@link VersionStorageAccessor#maxAreaSize()} bytes.
 *
 * Block format:
 *
 * [TAIL_SUM][TAIL_MAX_TX_ID][TAIL_POINTER][DELTA_COUNT][[DELTA_ENTRY][DELTA_ENTRY].....]
 *
 * - TAIL_SUM: the sum of all deltas in the blocks accessible through TAIL_POINTER
 *   (does not include this block or blocks before it)
 * - TAIL_MAX_TX_ID: the maximum transaction id in the blocks accessible through TAIL_POINTER
 * - TAIL_POINTER: pointer to the next block
 * - DELTA_COUNT: the number of entries in this block
 * - DELTA_ENTRY: an entry in the DELTA_ENTRY format of {@link DegreeSerialization}
 *
 * Blocks form a singly linked list. When writing OFFLOADED data for the first time, entries are written
 * in descending order, so the head of the list contains the highest transaction numbers and the tail
 * contains the lowest.
 *
 * Illustration of the offloaded degree and its blocks:
 *
 *    OFFLOADED DEGREE                HEAD OF THE LIST               SECOND BLOCK                    THIRD BLOCK
 *  +------------------+            +------------------+            +------------------+            +------------------+
 *  | FULL_SUM         |            | TAIL_SUM         |            | TAIL_SUM         |            | TAIL_SUM (0)     |
 *  | MAX_TX_ID        |            | TAIL_MAX_TX_ID   |            | TAIL_MAX_TX_ID   |            | TAIL_MAX_TX_ID   |
 *  | POINTER ---------+----------->| TAIL_POINTER ----+----------->| TAIL_POINTER ----+----------->| TAIL_POINTER (0) |
 *  +------------------+            | ---------------- |            | ---------------- |            | ---------------- |
 *                                  | DELTA_COUNT      |            | DELTA_COUNT      |            | DELTA_COUNT      |
 *                                  | DELTA_ENTRY[0]   |            | DELTA_ENTRY[0]   |            | DELTA_ENTRY[0]   |
 *                                  | DELTA_ENTRY[1]   |            | DELTA_ENTRY[1]   |            | DELTA_ENTRY[1]   |
 *                                  | ...              |            | ...              |            | ...              |
 *                                  +------------------+            +------------------+            +------------------+
 */
final class DegreeOffloadStorage {

    static final int BLOCK_HEADER_SIZE = Long.BYTES + Long.BYTES + Long.BYTES + Short.BYTES;

    private DegreeOffloadStorage() {}

    /**
     * The fixed part of a block: the sum and maximum transaction id of all deltas in the
     * blocks reachable through {@code nextPointer}, and that pointer itself. {@link #EMPTY} ends the chain.
     */
    record BlockHeader(long tailSum, long tailMaxTxId, long nextPointer) {

        static final BlockHeader EMPTY = new BlockHeader(0, 0, 0);

        static BlockHeader read(PageCursor cursor) {
            return new BlockHeader(cursor.getLong(), cursor.getLong(), cursor.getLong());
        }

        void write(PageCursor cursor) {
            cursor.putLong(tailSum);
            cursor.putLong(tailMaxTxId);
            cursor.putLong(nextPointer);
        }
    }

    record OffloadedBlock(BlockHeader header, BlockDegree.FullDegree entries) {}

    record OffloadedBlockSum(BlockHeader header, long sum) {}

    static int maxEntriesCount(VersionStorageAccessor accessor) {
        return (accessor.maxAreaSize() - BLOCK_HEADER_SIZE) / DegreeSerialization.MIN_ENTRY_SIZE;
    }

    static long flushBlock(
            VersionStorageAccessor accessor,
            long visibilityBoundary,
            BlockHeader tail,
            BlockDegree.FullDegree deltas,
            int from,
            int count,
            int size)
            throws IOException {
        long pointer = accessor.allocate(visibilityBoundary, size);
        try (var cursor = accessor.writer(pointer, visibilityBoundary)) {
            tail.write(cursor);
            cursor.putShort((short) count);
            for (int i = from; i < from + count; i++) {
                DegreeSerialization.writeEntry(cursor, deltas, i);
            }
        }
        return pointer;
    }

    static OffloadedBlock readBlock(VersionStorageAccessor accessor, long pointer, int maxCount) {
        try (var cursor = accessor.reader(pointer)) {
            cursor.mark();
            BlockDegree.FullDegree entries = null;
            BlockHeader header;
            do {
                cursor.setOffsetToMark();
                header = BlockHeader.read(cursor);
                int count = cursor.getShort();
                if (count < 0 || count > maxCount) {
                    cursor.setCursorException("Invalid count " + count);
                    continue;
                }
                var builder = new BlockDegree.FullDegree.Builder(count);
                boolean ordered = true;
                for (int i = 0; i < count && ordered; i++) {
                    ordered = builder.add(cursor.getLong(), readVLong(cursor), readZigZagVLong(cursor));
                }
                if (!ordered) {
                    cursor.setCursorException("Degree entries are not sorted by unique transaction id");
                    continue;
                }
                entries = builder.build();
            } while (cursor.shouldRetry());
            cursor.checkAndClearCursorException();
            cursor.checkAndClearBoundsFlag();
            return new OffloadedBlock(header, entries);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    static OffloadedBlockSum readBlockSum(
            VersionStorageAccessor accessor, long pointer, CursorContext cursorContext, int maxCount)
            throws IOException {
        BlockHeader header;
        long visibleSum;
        try (var cursor = accessor.reader(pointer)) {
            cursor.mark();
            do {
                cursor.setOffsetToMark();
                visibleSum = 0L;
                header = BlockHeader.read(cursor);
                int count = cursor.getShort();
                if (count < 0 || count > maxCount) {
                    cursor.setCursorException("Invalid count " + count);
                    continue;
                }

                for (int i = 0; i < count; i++) {
                    long txId = BlockDegree.FullDegree.decodeTxId(cursor.getLong());
                    readVLong(cursor); // skip chunk id
                    long delta = readZigZagVLong(cursor);
                    if (!cursorContext.isNotVisibleVersion(txId)) {
                        visibleSum += delta;
                    }
                }
            } while (cursor.shouldRetry());
            cursor.checkAndClearCursorException();
            cursor.checkAndClearBoundsFlag();
        }
        return new OffloadedBlockSum(header, visibleSum);
    }
}
