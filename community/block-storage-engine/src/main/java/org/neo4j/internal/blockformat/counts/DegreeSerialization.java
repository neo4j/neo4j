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
import static org.neo4j.internal.blockformat.counts.VariableLengthLongUtils.vLongSize;
import static org.neo4j.internal.blockformat.counts.VariableLengthLongUtils.writeVLong;
import static org.neo4j.internal.blockformat.counts.VariableLengthLongUtils.writeZigZagVLong;
import static org.neo4j.internal.blockformat.counts.VariableLengthLongUtils.zigZagVLongSize;
import static org.neo4j.io.pagecache.PageCursorUtil._2B_MASK;

import java.nio.ByteBuffer;
import org.neo4j.index.internal.gbptree.DynamicSizeUtil;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.io.pagecache.PageCursor;

/**
 * Binary encoding and decoding of {@link BlockDegree} to and from {@link TreeDegreeValue}, and the
 * encoding of single delta entries, which the blocks of {@link DegreeOffloadStorage} share.
 *
 * Value format
 *
 * [HEADER][DATA]
 *
 * HEADER is 1 byte where 0 means FULL and 1 means OFFLOADED.
 *
 * DATA format for FULL:
 *
 * [DELTA_COUNT][[DELTA_ENTRY][DELTA_ENTRY].....]
 *
 * DATA format for OFFLOADED:
 *
 * [FULL_SUM][MAX_TX_ID][POINTER]
 *
 * - FULL_SUM (long): the total sum of all deltas
 * - MAX_TX_ID (long): the maximum transaction id of the deltas
 * - POINTER (long): pointer to the version storage area where detailed per-transaction deltas can be
 *   found, see {@link DegreeOffloadStorage}
 *
 * DELTA_ENTRY format:
 *
 * [COMPACTED|TX_ID|CHUNK_ID|DELTA]
 *
 * - COMPACTED (sign bit of txId): a flag indicating whether the delta is compacted, i.e., multiple deltas
 *   have been squashed together during a checkpoint.
 * - TX_ID (long): the transaction id in which the delta was last modified.
 * - CHUNK_ID (VLQ): the chunk id at the time the delta was last modified. Compacted deltas can contain
 *   changes from non-checkpointed chunk ids if the visibility boundary allows it. The chunk id is stored
 *   to preserve the ability to undo changes from non-checkpointed chunks during reverse recovery.
 * - DELTA (zig-zag VLQ): the delta value. It can be negative, and may be compacted.
 */
final class DegreeSerialization {

    private static final int HEADER_SIZE = Byte.BYTES;
    private static final int OFFLOADED_DEGREE_SIZE = HEADER_SIZE + Long.BYTES * 3;
    private static final byte HEADER_FULL = 0;
    private static final byte HEADER_OFFLOADED = 1;

    private static final int COUNT_FIELD_SIZE = Short.BYTES;
    private static final int MAX_FULL_DEGREE_ENTRIES = _2B_MASK;

    private static final int MAX_SERIALIZED_DELTA_SIZE =
            VariableLengthLongUtils.maxVLongSizeForBits(BlockDegree.FullDegree.DELTA_MAGNITUDE_BITS + 1);
    private static final int MAX_ENTRY_SIZE =
            Long.BYTES + VariableLengthLongUtils.MAX_VLONG_SIZE + MAX_SERIALIZED_DELTA_SIZE;
    static final int MIN_ENTRY_SIZE = Long.BYTES + VariableLengthLongUtils.MIN_VLONG_SIZE * 2;

    static final int MAX_INLINED_FULL_DEGREE_SIZE =
            DynamicSizeUtil.keyValueSizeCapFromPageSize(PageCache.PAGE_SIZE) - BlockDegreeKey.SIZE;
    static final int GUARANTEED_FULL_DEGREE_ENTRIES =
            (MAX_INLINED_FULL_DEGREE_SIZE - HEADER_SIZE - COUNT_FIELD_SIZE) / MAX_ENTRY_SIZE;

    private DegreeSerialization() {}

    static BlockDegree deserialize(TreeDegreeValue value) {
        var data = value.data;
        if (data == null || data.limit() == 0) {
            return BlockDegree.FullDegree.EMPTY;
        }
        data.rewind();
        byte header = data.get();
        return switch (header) {
            case HEADER_FULL -> deserializeAsFull(data);
            case HEADER_OFFLOADED -> deserializeAsOffloaded(data);
            default -> throw new IllegalArgumentException("Unknown header: " + header);
        };
    }

    private static BlockDegree deserializeAsOffloaded(ByteBuffer data) {
        return new BlockDegree.OffloadedDegree(data.getLong(), data.getLong(), data.getLong());
    }

    private static BlockDegree.FullDegree deserializeAsFull(ByteBuffer data) {
        int count = data.getShort() & _2B_MASK;
        var builder = new BlockDegree.FullDegree.Builder(count);
        for (int i = 0; i < count; i++) {
            if (!builder.add(data.getLong(), readVLong(data), readZigZagVLong(data))) {
                throw new IllegalStateException(
                        "Degree entries in tree value are not sorted by unique transaction id, at entry " + i);
            }
        }
        return builder.build();
    }

    static TreeDegreeValue serialize(BlockDegree blockDegree, TreeDegreeValue into) {
        return switch (blockDegree) {
            case BlockDegree.FullDegree fullDegree -> serializeFullDegree(into, fullDegree);
            case BlockDegree.OffloadedDegree offloadedDegree -> serializeOffloadDegree(into, offloadedDegree);
        };
    }

    private static TreeDegreeValue serializeOffloadDegree(
            TreeDegreeValue into, BlockDegree.OffloadedDegree offloadedDegree) {
        into.ensureCapacity(OFFLOADED_DEGREE_SIZE);
        into.data.clear();
        var buffer = into.data;
        buffer.put(HEADER_OFFLOADED);
        buffer.putLong(offloadedDegree.totalSum());
        buffer.putLong(offloadedDegree.maximumTxIdAtOffload());
        buffer.putLong(offloadedDegree.offloadPointer());
        into.data.flip();
        return into;
    }

    private static TreeDegreeValue serializeFullDegree(TreeDegreeValue into, BlockDegree.FullDegree fullDegree) {
        int size = fullDegree.size();
        assert size <= MAX_FULL_DEGREE_ENTRIES : "Size must fit in 2 bytes: " + size;
        into.ensureCapacity(maxFullSerializedSize(size));
        into.data.clear();
        var buffer = into.data;
        buffer.put(HEADER_FULL);
        buffer.putShort((short) size);
        for (int i = 0; i < size; i++) {
            buffer.putLong(fullDegree.encodedTxIdAt(i));
            writeVLong(buffer, fullDegree.chunkIdAt(i));
            writeZigZagVLong(buffer, assertDeltaInRange(fullDegree.deltaAt(i)));
        }
        into.data.flip();
        return into;
    }

    static int fullSerializedSize(BlockDegree.FullDegree fullDegree) {
        int result = HEADER_SIZE + COUNT_FIELD_SIZE;
        int size = fullDegree.size();
        for (int i = 0; i < size; i++) {
            result += entrySize(fullDegree.chunkIdAt(i), fullDegree.deltaAt(i));
        }
        return result;
    }

    static boolean fitsInTree(BlockDegree.FullDegree fullDegree) {
        int size = fullDegree.size();
        if (size <= GUARANTEED_FULL_DEGREE_ENTRIES) {
            return true;
        }
        return size <= MAX_FULL_DEGREE_ENTRIES && fullSerializedSize(fullDegree) <= MAX_INLINED_FULL_DEGREE_SIZE;
    }

    static int maxFullSerializedSize(int numDeltas) {
        return HEADER_SIZE + COUNT_FIELD_SIZE + numDeltas * MAX_ENTRY_SIZE;
    }

    static TreeDegreeValue wrapSingleDelta(long transactionId, long chunkId, long delta) {
        return serializeFullDegree(
                new TreeDegreeValue(), BlockDegree.FullDegree.single(transactionId, chunkId, delta, false));
    }

    static void writeEntry(PageCursor cursor, BlockDegree.FullDegree deltas, int index) {
        cursor.putLong(deltas.encodedTxIdAt(index));
        writeVLong(cursor, deltas.chunkIdAt(index));
        writeZigZagVLong(cursor, assertDeltaInRange(deltas.deltaAt(index)));
    }

    static int entrySize(long chunkId, long delta) {
        return Long.BYTES + vLongSize(chunkId) + zigZagVLongSize(delta);
    }

    private static long assertDeltaInRange(long delta) {
        assert delta >= BlockDegree.FullDegree.MIN_SUPPORTED_DELTA
                        && delta <= BlockDegree.FullDegree.MAX_SUPPORTED_DELTA
                : "Delta out of expected range: " + delta;
        return delta;
    }
}
