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

import java.io.IOException;
import java.io.UncheckedIOException;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.io.pagecache.impl.muninn.VersionStorageAccessor;

/**
 * Operations on the {@link BlockDegree} values of the {@link BlockVersionedDegreeStore} tree:
 * visibility-aware summing, compaction, undo and rollback, and the transitions between the FULL and
 * OFFLOADED variants. The value and delta entry encodings are described in {@link DegreeSerialization},
 * the offloaded block encoding in {@link DegreeOffloadStorage}.
 *
 * FULL vs OFFLOADED Variants
 *
 * BlockDegree can be either FULL or OFFLOADED:
 *
 * - FULL: contains everything encoded directly in the TreeDegreeValue.
 * - OFFLOADED: encodes only the total sum and a reference to version storage in the TreeDegreeValue;
 *   everything else is stored in version storage.
 *
 * The reason for having two variants is that GBPTree can only support a limited number of bytes per entry
 * ({@link DegreeSerialization#MAX_INLINED_FULL_DEGREE_SIZE}), but a multi-version counter may need to store data for an unbounded
 * number of separate transactions. A FULL degree of up to {@link DegreeSerialization#GUARANTEED_FULL_DEGREE_ENTRIES} entries
 * always fits, and a larger one stays FULL only while its measured serialized size stays within the limit.
 * Beyond that we switch to OFFLOADED, where entries are written to version storage in an unlimited chain
 * of blocks.
 *
 * Conversely, if the OFFLOADED variant detects it can drop enough entries to fit, we switch back to FULL.
 *
 * Therefore, operations on TreeDegreeValue can transition between FULL and OFFLOADED.
 *
 * Operations
 *
 * {@link #undoVersionedDelta(TreeDegreeValue, long, long, long)}
 * Used for reverse recovery; only removes data.
 *
 * - FULL to FULL: normal case
 * - OFFLOADED to FULL: always transitions (reverse recovery is an offline process where version storage
 *   is not available, so it cannot correctly undo offloaded data and will require a rebuild)
 *
 * {@link #rollbackVersionedDelta(BlockDegree, long, long, long, long, VersionStorageAccessor)}
 * Used for online rollback; in full mode only removes data.
 *
 * - FULL to FULL: normal case, can shrink value to zero
 * - OFFLOADED to OFFLOADED: if offloaded does not shrink enough
 * - OFFLOADED to FULL: if theoretically could convert but this is not supported at the moment, conversion to full only happens when entire offloaded data is visible which is not possible on rollback
 * - FULL to OFFLOADED: never, because rollback never adds new data
 *
 * {@link #incrementAsSingleDelta(TreeDegreeValue, long, long, long)}
 * Used for offline direct updates (no concurrent transactions requiring visibility).
 *
 * - Always transitions to FULL: the entire offloaded data is considered visible, so it is summed into a single value.
 *
 * {@link #incrementVersionedDelta(BlockDegree, long, long, long, long, VersionStorageAccessor)}
 * Used for online updates; preserves multiple versions and attempts compaction.
 *
 * - FULL to FULL: adds data; if it fits within the limit, remains FULL; also attempts compaction
 * - FULL to OFFLOADED: when adding an entry for a new transaction and compaction is not possible, it can exceed the limit
 * - OFFLOADED to OFFLOADED: if offloaded does not compact
 * - OFFLOADED to FULL: if offloaded is compacted sufficiently
 *
 * Modification Process
 *
 * Upon modifications via {@link #incrementVersionedDelta(BlockDegree, long, long, long, long, VersionStorageAccessor)}
 * or {@link #rollbackVersionedDelta(BlockDegree, long, long, long, long, VersionStorageAccessor)},
 * only the head block is updated. This does not preserve descending order or uniqueness of transaction ids,
 * but it does not break the algorithm.
 *
 * The update process is as follows:
 *
 * 1. Deserialize the head block
 * 2. Add or update the delta in the head block's deltas
 * 3. Either:
 *    a. If the head block's entries serialize within {@link DegreeSerialization#MAX_INLINED_FULL_DEGREE_SIZE} bytes
 *       and the entire tail is visible, convert to FULL
 *    b. Otherwise, serialize into up to two blocks, preserving tail sum and tail max tx id invariants
 *
 * For the offloaded case, rollback increments with a negated delta to avoid scanning and rewriting the entire tail.
 * This is in contrast to the full case, where the relevant transaction id is simply removed from the entries.
 *
 * Compaction
 *
 * We do not perform compaction of offloaded data because it is "naturally" compacted: parts of the tail that are
 * behind the horizon are never accessed, and the tail sum is used instead. Compaction happens only on conversion to FULL.
 */
class DegreeValueOperations {

    static BlockDegree compactBlockDegree(BlockDegree current, long horizon) {
        return switch (current) {
            case BlockDegree.FullDegree full -> full.compact(horizon);
            case BlockDegree.OffloadedDegree offloaded -> {
                if (offloaded.maximumTxIdAtOffload() <= horizon) {
                    yield BlockDegree.FullDegree.single(
                            offloaded.maximumTxIdAtOffload(), 0, offloaded.totalSum(), true);
                }
                yield offloaded;
            }
        };
    }

    /**
     * Undoes a previously applied delta during reverse recovery.
     * This method searches for the earliest delta entry that is greater than or equal to the specified
     * {@code targetTxId} and {@code chunkId}. If such an entry is found:
     *    - If the entry is marked as {@code compacted}, the provided {@code delta} is subtracted from it.
     *    - If the entry is not compacted, it is removed, effectively nullifying the change.
     *
     * @param targetTxId the transaction ID of the delta to undo.
     * @param chunkId the chunk id of the delta to undo.
     * @param delta the value to undo.
     * @return the undone degree, or null when no matching delta entry was found
     */
    private static BlockDegree.FullDegree undo(
            BlockDegree.FullDegree fullDegree, long targetTxId, long chunkId, long delta) {
        int index = findCeilingIndex(fullDegree, targetTxId, chunkId);
        if (index < 0) {
            return null;
        }
        if (fullDegree.compactedAt(index)) {
            return fullDegree.withDeltaAt(index, fullDegree.deltaAt(index) - delta);
        }
        return fullDegree.without(index);
    }

    // Find the least delta that is greater than or equal to the targetTxId, -1 if there is none
    private static int findCeilingIndex(BlockDegree.FullDegree deltas, long targetTxId, long chunkId) {
        int index = deltas.indexOf(targetTxId);
        if (index >= 0) {
            return deltas.chunkIdAt(index) >= chunkId ? index : -1;
        }
        int ceiling = -index - 1;
        return ceiling < deltas.size() ? ceiling : -1;
    }

    enum UndoResult {
        MODIFIED,
        UNCHANGED,
        EMPTY,
        REBUILD
    }
    /**
     * For reverse recovery, undos single delta for relevant transaction if exists.
     */
    static UndoResult undoVersionedDelta(TreeDegreeValue value, long transactionId, long chunkId, long delta) {
        var deltaMap = DegreeSerialization.deserialize(value);
        return switch (deltaMap) {
            case BlockDegree.FullDegree full -> {
                var undone = undo(full, transactionId, chunkId, delta);
                if (undone != null) {
                    DegreeSerialization.serialize(undone, value);
                    yield undone.isEmpty() ? UndoResult.EMPTY : UndoResult.MODIFIED;
                }
                yield UndoResult.UNCHANGED;
            }
            case BlockDegree.OffloadedDegree ignored -> UndoResult.REBUILD;
        };
    }

    /**
     * For offline direct updates, i.e. during import or recovery atm. Treats all deltas as visible and writes them as single value.
     */
    static void incrementAsSingleDelta(TreeDegreeValue existingDeltas, long transactionId, long chunkId, long delta) {
        long total = DegreeSerialization.deserialize(existingDeltas).totalSum();
        DegreeSerialization.serialize(
                BlockDegree.FullDegree.single(transactionId, chunkId, delta + total, true), existingDeltas);
    }

    /**
     * For online rollback. Removes the delta for the given transaction from a FULL degree, or adds
     * a negated delta to an OFFLOADED degree (the transaction in question is not closed yet so we
     * cannot just compact it away). Returns a fresh {@link BlockDegree}
     */
    static BlockDegree rollbackVersionedDelta(
            BlockDegree current,
            long transactionId,
            long chunkId,
            long horizon,
            long delta,
            VersionStorageAccessor versionStorageAccessor) {
        return switch (current) {
            case BlockDegree.FullDegree full -> {
                int index = full.indexOf(transactionId);
                yield index < 0 ? full : full.without(index);
            }
            case BlockDegree.OffloadedDegree offloaded ->
                incrementVersionedDeltaInOffloaded(
                        offloaded, transactionId, chunkId, horizon, -delta, versionStorageAccessor);
        };
    }

    static boolean isEmpty(BlockDegree degree) {
        return degree instanceof BlockDegree.FullDegree full && full.isEmpty();
    }

    /**
     * For online updates. Returns a fresh {@link BlockDegree} — never mutates the input
     * (callers in {@link NodeDegreeCacheEntry} rely on this for lock-free reads). A {@code null}
     * {@code current} is treated as a new empty FullDegree.
     */
    static BlockDegree incrementVersionedDelta(
            BlockDegree current,
            long transactionId,
            long chunkId,
            long horizon,
            long delta,
            VersionStorageAccessor versionStorageAccessor) {
        return switch (current == null ? BlockDegree.FullDegree.EMPTY : current) {
            case BlockDegree.FullDegree full ->
                convertToOffloadedIfNeeded(full.with(transactionId, chunkId, delta, horizon), versionStorageAccessor);
            case BlockDegree.OffloadedDegree offloaded ->
                incrementVersionedDeltaInOffloaded(
                        offloaded, transactionId, chunkId, horizon, delta, versionStorageAccessor);
        };
    }

    /**
     * The two entries of an "ultimate compaction": everything that was offloaded squashed into one
     * compacted entry, plus the delta of the incoming transaction. Ordered by transaction id, and if
     * the two collide the squashed entry wins — it already includes the incoming delta's predecessor.
     */
    private static BlockDegree.FullDegree offloadedSquashedWith(
            long offloadedTxId, long offloadedSum, long transactionId, long chunkId, long delta) {
        var squashed = BlockDegree.FullDegree.single(offloadedTxId, 0, offloadedSum, true);
        if (transactionId == offloadedTxId) {
            return squashed;
        }
        return squashed.with(transactionId, chunkId, delta);
    }

    private static BlockDegree incrementVersionedDeltaInOffloaded(
            BlockDegree.OffloadedDegree offloaded,
            long transactionId,
            long chunkId,
            long horizon,
            long delta,
            VersionStorageAccessor versionStorageAccessor) {
        if (offloaded.maximumTxIdAtOffload() <= horizon) {
            // ultimate compaction! everything that is offloaded is visible!
            return offloadedSquashedWith(
                    offloaded.maximumTxIdAtOffload(), offloaded.totalSum(), transactionId, chunkId, delta);
        }

        var headBlock = DegreeOffloadStorage.readBlock(
                versionStorageAccessor,
                offloaded.offloadPointer(),
                DegreeOffloadStorage.maxEntriesCount(versionStorageAccessor));
        var headEntries = headBlock.entries().with(transactionId, chunkId, delta);

        try {
            // The visibility boundary of the offloaded data is the maximum transaction id of all deltas.
            // Because if the last key is visible, we will not read into the storage
            long visibilityBoundary = headEntries.lastTxId();
            return offloadToVersionStorage(headEntries, visibilityBoundary, versionStorageAccessor, headBlock.header());
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static BlockDegree convertToOffloadedIfNeeded(
            BlockDegree.FullDegree fullDegree, VersionStorageAccessor versionStorageAccessor) {
        if (DegreeSerialization.fitsInTree(fullDegree)) {
            return fullDegree;
        }
        try {
            // The visibility boundary of the offloaded data is the maximum transaction id of all deltas.
            // Because if the last key is visible, we will not read into the storage
            return offloadToVersionStorage(
                    fullDegree, fullDegree.lastTxId(), versionStorageAccessor, DegreeOffloadStorage.BlockHeader.EMPTY);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static BlockDegree.OffloadedDegree offloadToVersionStorage(
            BlockDegree.FullDegree deltas,
            long visibilityBoundary,
            VersionStorageAccessor accessor,
            DegreeOffloadStorage.BlockHeader tail)
            throws IOException {
        int maxBlockSize = accessor.maxAreaSize();
        int size = deltas.size();

        long headPointer = tail.nextPointer();
        long totalSum = tail.tailSum();
        long totalMaxTxId = tail.tailMaxTxId();

        for (int from = 0; from < size; ) {
            int blockSize = DegreeOffloadStorage.BLOCK_HEADER_SIZE;
            int to = from;
            while (to < size) {
                int entrySize = DegreeSerialization.entrySize(deltas.chunkIdAt(to), deltas.deltaAt(to));
                if (blockSize + entrySize > maxBlockSize && to > from) {
                    break;
                }
                blockSize += entrySize;
                totalSum += deltas.deltaAt(to);
                totalMaxTxId = Long.max(totalMaxTxId, deltas.txIdAt(to));
                to++;
            }
            headPointer = DegreeOffloadStorage.flushBlock(
                    accessor, visibilityBoundary, tail, deltas, from, to - from, blockSize);
            tail = new DegreeOffloadStorage.BlockHeader(totalSum, totalMaxTxId, headPointer);
            from = to;
        }

        return new BlockDegree.OffloadedDegree(totalSum, totalMaxTxId, headPointer);
    }

    static long calculateDegree(
            TreeDegreeValue value, CursorContext cursorContext, VersionStorageAccessor versionStorageAccessor) {
        return calculateDegree(DegreeSerialization.deserialize(value), cursorContext, versionStorageAccessor);
    }

    static long calculateDegree(
            BlockDegree blockDegree, CursorContext cursorContext, VersionStorageAccessor versionStorageAccessor) {
        return switch (blockDegree) {
            case BlockDegree.FullDegree full -> calculateDegreeFromDeltas(full, cursorContext);
            case BlockDegree.OffloadedDegree offloaded ->
                calculateDegreeOffloaded(offloaded, cursorContext, versionStorageAccessor);
        };
    }

    /**
     * Returns the in-memory delta count of the given {@link BlockDegree} for cache weighting.
     * OFFLOADED degrees count as 1 (their in-memory footprint is just sum/maxTxId/pointer).
     */
    static int deltaCount(BlockDegree blockDegree) {
        return switch (blockDegree) {
            case BlockDegree.FullDegree full -> full.size();
            case BlockDegree.OffloadedDegree ignored -> 1;
        };
    }

    private static long calculateDegreeFromDeltas(BlockDegree.FullDegree deltas, CursorContext cursorContext) {
        long sum = 0L;
        for (int i = 0; i < deltas.size(); i++) {
            if (!cursorContext.isNotVisibleVersion(deltas.txIdAt(i))) {
                sum += deltas.deltaAt(i);
            }
        }
        return sum;
    }

    private static long calculateDegreeOffloaded(
            BlockDegree.OffloadedDegree offloaded, CursorContext cursorContext, VersionStorageAccessor accessor) {
        try {
            long highestGapFree = cursorContext.getVersionContext().highestGapFree();
            int maxCount = DegreeOffloadStorage.maxEntriesCount(accessor);
            long sum = 0L;

            long nextPointer = offloaded.offloadPointer();
            while (nextPointer != 0) {
                var result = DegreeOffloadStorage.readBlockSum(accessor, nextPointer, cursorContext, maxCount);
                sum += result.sum();
                var header = result.header();
                // if all transactions in the tail are <= highestGapFree,
                // they are all visible, so we can use tailSum directly and skip reading remaining blocks.
                if (header.tailMaxTxId() <= highestGapFree) {
                    sum += header.tailSum();
                    break;
                }
                nextPointer = header.nextPointer();
            }
            return sum;
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
