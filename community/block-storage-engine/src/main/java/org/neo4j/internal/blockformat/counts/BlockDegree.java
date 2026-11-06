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

import static org.apache.commons.lang3.ArrayUtils.EMPTY_LONG_ARRAY;

import java.util.Arrays;
import java.util.NavigableMap;
import java.util.SortedMap;
import java.util.TreeMap;
import org.neo4j.internal.blockformat.BlockLimitations;
import org.neo4j.internal.blockformat.RelationshipId;

/**
 *  Two options:
 *  - Full in memory degree. Consists of per-transaction deltas (chunkId, delta, compacted)
 *  - Degree offloaded into version storage. Consists of pointer to version storage and maximum transaction id that is written into version storage.
 *      At the pointer we have the same data as full in memory degree
 *
 */
public sealed interface BlockDegree permits BlockDegree.FullDegree, BlockDegree.OffloadedDegree {

    record DegreeDelta(long chunkId, long delta, boolean compacted) {
        public DegreeDelta combine(DegreeDelta other) {
            if (other == null) {
                return this;
            }
            return new DegreeDelta(Long.max(chunkId, other.chunkId), delta + other.delta, compacted || other.compacted);
        }
    }

    long totalSum();

    /**
     * The per-transaction deltas of one degree, held as 3 longs per entry:
     *      - transaction id with the compacted flag in its sign bit
     *      - chunk id
     *      - delta
     * Entries are sorted by ascending transaction id, and each transaction id appears at most once.
     * Instances are immutable, every modification returns a new instance.
     */
    final class FullDegree implements BlockDegree {

        static final int STRIDE = 3;
        private static final int TX_ID_OFFSET = 0;
        private static final int CHUNK_ID_OFFSET = 1;
        private static final int DELTA_OFFSET = 2;
        private static final long COMPACTED_BIT = 0x8000_0000_0000_0000L;
        private static final long TX_ID_BITS = 0x7FFF_FFFF_FFFF_FFFFL;

        /**
         * A degree counts the relationships of one node/type/direction, so one delta is bounded by that key's
         * local ids plus the whole mapped id space.
         */
        private static final long MAX_DEGREE =
                (RelationshipId.MAX_LOCAL_ID + 1L) + (BlockLimitations.MAX_MAPPED_RELATIONSHIP_ID + 1L);

        static final int DELTA_MAGNITUDE_BITS = Long.SIZE - Long.numberOfLeadingZeros(MAX_DEGREE);

        static final long MAX_SUPPORTED_DELTA = (1L << DELTA_MAGNITUDE_BITS) - 1;
        static final long MIN_SUPPORTED_DELTA = -(1L << DELTA_MAGNITUDE_BITS);

        static final FullDegree EMPTY = new FullDegree(EMPTY_LONG_ARRAY);

        private final long[] deltas;

        private FullDegree(long[] deltas) {
            this.deltas = deltas;
        }

        static FullDegree single(long txId, long chunkId, long delta, boolean compacted) {
            return new FullDegree(new long[] {encodeTxId(txId, compacted), chunkId, delta});
        }

        static long encodeTxId(long txId, boolean compacted) {
            return compacted ? (txId | COMPACTED_BIT) : txId;
        }

        static long decodeTxId(long encodedTxId) {
            return encodedTxId & TX_ID_BITS;
        }

        @Override
        public long totalSum() {
            long sum = 0L;
            int size = size();
            for (int i = 0; i < size; i++) {
                sum += deltaAt(i);
            }
            return sum;
        }

        int size() {
            return deltas.length / STRIDE;
        }

        boolean isEmpty() {
            return deltas.length == 0;
        }

        long encodedTxIdAt(int index) {
            return deltas[index * STRIDE + TX_ID_OFFSET];
        }

        long txIdAt(int index) {
            return decodeTxId(deltas[index * STRIDE + TX_ID_OFFSET]);
        }

        boolean compactedAt(int index) {
            return (deltas[index * STRIDE + TX_ID_OFFSET] & COMPACTED_BIT) != 0;
        }

        long chunkIdAt(int index) {
            return deltas[index * STRIDE + CHUNK_ID_OFFSET];
        }

        long deltaAt(int index) {
            return deltas[index * STRIDE + DELTA_OFFSET];
        }

        long lastTxId() {
            return txIdAt(size() - 1);
        }

        /**
         * Adds {@code delta} to the entry of {@code transactionId}, inserting one if it is not there yet.
         * An existing entry keeps its compacted flag and takes the higher of the two chunk ids.
         */
        FullDegree with(long transactionId, long chunkId, long delta) {
            int index = indexOf(transactionId);
            if (index >= 0) {
                long[] combined = deltas.clone();
                mergeEntry(combined, index * STRIDE, chunkId, delta);
                return new FullDegree(combined);
            }
            int offset = (-index - 1) * STRIDE;
            long[] combined = new long[deltas.length + STRIDE];
            System.arraycopy(deltas, 0, combined, 0, offset);
            setEntry(combined, offset, encodeTxId(transactionId, false), chunkId, delta);
            System.arraycopy(deltas, offset, combined, offset + STRIDE, deltas.length - offset);
            return new FullDegree(combined);
        }

        /**
         * Adds {@code delta} to the entry of {@code transactionId} and squashes everything at or below
         * {@code horizon} into a single compacted entry.
         * Equivalent to {@link #with(long, long, long)} followed by {@link #compact(long)}.
         */
        FullDegree with(long transactionId, long chunkId, long delta, long horizon) {
            if (transactionId <= horizon) {
                throw new IllegalStateException("Transaction " + transactionId
                        + " is still updating degrees although the visibility horizon " + horizon
                        + " has already moved past it");
            }
            int index = indexOf(transactionId);
            boolean present = index >= 0;
            int belowHorizon = countAtOrBelow(horizon);
            int aboveHorizon = size() - belowHorizon;
            int headEntries = belowHorizon > 0 ? 1 : 0;
            long[] result = new long[(headEntries + aboveHorizon + (present ? 0 : 1)) * STRIDE];
            if (belowHorizon > 0) {
                setCompactedHead(result, belowHorizon);
            }

            int tailOffset = headEntries * STRIDE;
            if (present) {
                copyFrom(belowHorizon, result, tailOffset, aboveHorizon);
                mergeEntry(result, tailOffset + (index - belowHorizon) * STRIDE, chunkId, delta);
            } else {
                int at = -index - 1;
                int beforeIncoming = at - belowHorizon;
                copyFrom(belowHorizon, result, tailOffset, beforeIncoming);
                int incomingOffset = tailOffset + beforeIncoming * STRIDE;
                setEntry(result, incomingOffset, encodeTxId(transactionId, false), chunkId, delta);
                copyFrom(at, result, incomingOffset + STRIDE, size() - at);
            }
            return new FullDegree(result);
        }

        FullDegree without(int index) {
            long[] remaining = new long[deltas.length - STRIDE];
            int offset = index * STRIDE;
            System.arraycopy(deltas, 0, remaining, 0, offset);
            System.arraycopy(deltas, offset + STRIDE, remaining, offset, remaining.length - offset);
            return new FullDegree(remaining);
        }

        FullDegree withDeltaAt(int index, long delta) {
            long[] updated = deltas.clone();
            updated[index * STRIDE + DELTA_OFFSET] = delta;
            return new FullDegree(updated);
        }

        /**
         * Squashes all entries at or below {@code horizon} into a single compacted entry that keeps
         * the highest squashed transaction id and chunk id and the sum of the squashed deltas.
         */
        FullDegree compact(long horizon) {
            if (nothingToCompact(horizon)) {
                return this;
            }
            int belowHorizon = countAtOrBelow(horizon);
            int aboveHorizon = size() - belowHorizon;
            long[] compacted = new long[(1 + aboveHorizon) * STRIDE];
            setCompactedHead(compacted, belowHorizon);
            copyFrom(belowHorizon, compacted, STRIDE, aboveHorizon);
            return new FullDegree(compacted);
        }

        private int countAtOrBelow(long horizon) {
            int index = indexOf(horizon);
            return index >= 0 ? index + 1 : -index - 1;
        }

        private long sumOfFirst(int entries) {
            long sum = 0L;
            for (int i = 0; i < entries; i++) {
                sum += deltaAt(i);
            }
            return sum;
        }

        private void setCompactedHead(long[] target, int entries) {
            setEntry(target, 0, encodeTxId(txIdAt(entries - 1), true), chunkIdAt(entries - 1), sumOfFirst(entries));
        }

        private void copyFrom(int firstEntry, long[] target, int targetOffset, int entries) {
            System.arraycopy(deltas, firstEntry * STRIDE, target, targetOffset, entries * STRIDE);
        }

        private static void mergeEntry(long[] target, int offset, long chunkId, long delta) {
            target[offset + CHUNK_ID_OFFSET] = Long.max(chunkId, target[offset + CHUNK_ID_OFFSET]);
            target[offset + DELTA_OFFSET] += delta;
        }

        /*
         * Either nothing is below the horizon, or exactly one entry is and it is already compacted.
         */
        private boolean nothingToCompact(long horizon) {
            if (isEmpty() || txIdAt(0) > horizon) {
                return true;
            }
            return compactedAt(0) && (size() == 1 || txIdAt(1) > horizon);
        }

        /**
         * Index of {@code txId}, or {@code -(insertionPoint) - 1} when absent
         */
        int indexOf(long txId) {
            int low = 0;
            int high = size() - 1;
            while (low <= high) {
                int mid = (low + high) >>> 1;
                int comparison = Long.compare(txIdAt(mid), txId);
                if (comparison < 0) {
                    low = mid + 1;
                } else if (comparison > 0) {
                    high = mid - 1;
                } else {
                    return mid;
                }
            }
            return -(low + 1);
        }

        boolean isOrdered() {
            for (int i = 1; i < size(); i++) {
                if (txIdAt(i) <= txIdAt(i - 1)) {
                    return false;
                }
            }
            return true;
        }

        private static void setEntry(long[] array, int offset, long encodedTxId, long chunkId, long delta) {
            array[offset + TX_ID_OFFSET] = encodedTxId;
            array[offset + CHUNK_ID_OFFSET] = chunkId;
            array[offset + DELTA_OFFSET] = delta;
        }

        static FullDegree of(SortedMap<Long, DegreeDelta> map) {
            var builder = new Builder(map.size());
            for (var entry : map.entrySet()) {
                var delta = entry.getValue();
                builder.add(encodeTxId(entry.getKey(), delta.compacted()), delta.chunkId(), delta.delta());
            }
            return builder.build();
        }

        NavigableMap<Long, DegreeDelta> asMap() {
            var map = new TreeMap<Long, DegreeDelta>();
            for (int i = 0; i < size(); i++) {
                map.put(txIdAt(i), new DegreeDelta(chunkIdAt(i), deltaAt(i), compactedAt(i)));
            }
            return map;
        }

        @Override
        public boolean equals(Object o) {
            return o instanceof FullDegree other && Arrays.equals(deltas, other.deltas);
        }

        @Override
        public int hashCode() {
            return Arrays.hashCode(deltas);
        }

        @Override
        public String toString() {
            return "FullDegree" + asMap();
        }

        static final class Builder {
            private final long[] deltas;
            private int offset;
            private long previousTxId = -1;

            Builder(int entryCount) {
                this.deltas = new long[entryCount * STRIDE];
            }

            /**
             * @return whether {@code encodedTxId} came after the previously added one.
             */
            boolean add(long encodedTxId, long chunkId, long delta) {
                setEntry(deltas, offset, encodedTxId, chunkId, delta);
                offset += STRIDE;
                long txId = decodeTxId(encodedTxId);
                boolean ordered = txId > previousTxId;
                previousTxId = txId;
                return ordered;
            }

            FullDegree build() {
                assert offset == deltas.length
                        : "Expected " + deltas.length / STRIDE + " entries, got " + offset / STRIDE;
                return new FullDegree(deltas);
            }
        }
    }

    record OffloadedDegree(long totalSum, long maximumTxIdAtOffload, long offloadPointer) implements BlockDegree {}
}
