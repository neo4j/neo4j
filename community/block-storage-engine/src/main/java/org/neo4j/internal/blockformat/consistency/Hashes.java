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
package org.neo4j.internal.blockformat.consistency;

import static java.lang.Math.clamp;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLongArray;
import org.neo4j.hashing.HashFunction;
import org.neo4j.util.Preconditions;

/**
 * Creates, updates and compares hashes. The hashes are divided up into buckets where each bucket has
 * two hashes (two just to reduces the chance of false positives when later comparing) and covers
 * a range of IDs. The two hashes for each bucket are called msb and lsb for most-significant bytes and
 * least-significant bytes.
 * <p>
 * This class is thread-safe.
 */
class Hashes {
    protected static final long SEED1 = Long.MIN_VALUE;
    protected static final long SEED2 = 0xAAAAAAAAAAAAAAAAL;
    private static final int MIN_ENTITIES_PER_RANGE = 100;

    final long highId;
    final int numRanges;
    final long entitiesPerRange;
    private final List<AtomicLongArray> hashes;
    private final List<AtomicLongArray> counts;

    Hashes(int numberOfTypes, long highId, int maxNumberOfRanges) {
        this.highId = highId;
        this.numRanges = clamp(((highId - 1) / MIN_ENTITIES_PER_RANGE + 1), 1, maxNumberOfRanges);
        this.entitiesPerRange = (highId - 1) / numRanges + 1;

        this.hashes = new ArrayList<>();
        this.counts = new ArrayList<>();

        for (var t = 0; t < numberOfTypes; t++) {
            // Two longs per hash plus count
            var hashData = new long[(numRanges + 1) * 2];
            for (var i = 0; i < hashData.length; i += 2) {
                hashData[i] = SEED1;
                hashData[i + 1] = SEED2;
            }
            hashes.add(new AtomicLongArray(hashData));
            counts.add(new AtomicLongArray(numRanges + 1));
        }
    }

    int rangeIndex(long id) {
        return id >= 0 && id < highId ? (int) (id / entitiesPerRange) : numRanges;
    }

    protected static long orderIndependentHashing(long intermediateHash, long value) {
        // We can either do XOR or SUM. XOR has better entropy but does not work if same data is hashed twice so be
        // careful!
        return intermediateHash ^ value;
    }

    protected static long hashMSBDependentData(long... data) {
        return hashDependentData(SEED1, data);
    }

    protected static long hashLSBDependentData(long... data) {
        return hashDependentData(SEED2, data);
    }

    private static long hashDependentData(long seed, long... data) {
        HashFunction function = HashFunction.incrementalXXH64();
        long hash = seed;
        for (long d : data) {
            hash = function.update(hash, d);
        }
        return function.finalise(hash);
    }

    protected void update(int type, int rangeIndex, long msb, long lsb) {
        var hash = hashes.get(type);
        var count = counts.get(type);
        int sourceHashIndex = 2 * rangeIndex;
        atomicallyUpdateHash(hash, sourceHashIndex, msb);
        atomicallyUpdateHash(hash, sourceHashIndex + 1, lsb);
        count.incrementAndGet(rangeIndex);
    }

    private void atomicallyUpdateHash(AtomicLongArray bucket, int index, long hash) {
        long expect;
        long update;
        do {
            expect = bucket.get(index);
            update = orderIndependentHashing(expect, hash);
        } while (!bucket.compareAndSet(index, expect, update));
    }

    private void update(int type, LocalState localState) {
        var hash = hashes.get(type);
        var count = counts.get(type);
        int sourceHashIndex = 2 * localState.rangeIndex;
        atomicallyUpdateHash(hash, sourceHashIndex, localState.msb);
        atomicallyUpdateHash(hash, sourceHashIndex + 1, localState.lsb);
        count.addAndGet(localState.rangeIndex, localState.count);
    }

    synchronized void mergeFrom(Hashes other) {
        Preconditions.checkState(highId == other.highId, "highId differs");
        Preconditions.checkState(numRanges == other.numRanges, "numRanges differs");
        Preconditions.checkState(entitiesPerRange == other.entitiesPerRange, "nodesPerRange differs");
        for (var type = 0; type < hashes.size(); type++) {
            var toHashes = hashes.get(type);
            var fromHashes = other.hashes.get(type);
            for (var i = 0; i < toHashes.length(); i++) {
                toHashes.set(i, orderIndependentHashing(toHashes.get(i), fromHashes.get(i)));
            }
            var toCounts = counts.get(type);
            var fromCounts = other.counts.get(type);
            for (var i = 0; i < toCounts.length(); i++) {
                toCounts.addAndGet(i, fromCounts.get(i));
            }
        }
    }

    boolean hashesMatch(int type, int otherType, int rangeIndex) {
        int hashIndex = 2 * rangeIndex;
        var typeHashes = hashes.get(type);
        var otherTypeHashes = hashes.get(otherType);
        return typeHashes.get(hashIndex) == otherTypeHashes.get(hashIndex)
                && typeHashes.get(hashIndex + 1) == otherTypeHashes.get(hashIndex + 1)
                && counts.get(type).get(rangeIndex) == counts.get(otherType).get(rangeIndex);
    }

    long getNumberOfUpdates(int type, int rangeIndex) {
        return counts.get(type).get(rangeIndex);
    }

    long rangeStartId(int rangeIndex) {
        return entitiesPerRange * rangeIndex;
    }

    long rangeEndId(int rangeIndex) {
        return rangeStartId(rangeIndex) + entitiesPerRange;
    }

    Client newClient() {
        return new Client();
    }

    /**
     * A way to reduce contention in atomicallyUpdateHash, especially useful if a thread expects
     * to see many consecutive hash updates in the same bucket. Data is hashes in a local state
     * for the current bucket and then when moving over to another bucket, only the summed hash of
     * all those same-bucket updates is updated in one operation to the actual hash bucket.
     */
    class Client implements AutoCloseable {
        private final LocalState[] localStates;

        Client() {
            localStates = new LocalState[hashes.size()];
        }

        protected void update(int type, int rangeIndex, long msb, long lsb) {
            var localState = localStates[type];
            if (localState == null) {
                localStates[type] = localState = new LocalState();
            }

            if (localState.rangeIndex != rangeIndex) {
                flush(type, localState);
                localState.rangeIndex = rangeIndex;
            }

            localState.msb = orderIndependentHashing(localState.msb, msb);
            localState.lsb = orderIndependentHashing(localState.lsb, lsb);
            localState.count++;
        }

        private void flush(int type, LocalState localState) {
            if (localState.count > 0) {
                Hashes.this.update(type, localState);
                localState.clear();
            }
        }

        @Override
        public void close() {
            for (var type = 0; type < localStates.length; type++) {
                if (localStates[type] != null) {
                    flush(type, localStates[type]);
                }
            }
        }
    }

    private static class LocalState {
        private long msb;
        private long lsb;
        private long count;
        private int rangeIndex = -1;

        void clear() {
            msb = 0;
            lsb = 0;
            count = 0;
        }
    }

    static int numRanges(int desiredMaxNumberOfRanges, int numTypes, int numThreads, long maxMemory) {
        long bucketSize = 3L * Long.BYTES * numTypes;
        int numPartitions = Math.min(PartitionedHashes.MAX_PARTITIONS, numThreads);
        // Let's ignore clients as they are small enough to be ignored (3*long+int)*numTypes*numThreads
        long maxNumBuckets = maxMemory / ((1 + numPartitions) * bucketSize);
        return Math.toIntExact(Math.max(50, Math.min(desiredMaxNumberOfRanges, maxNumBuckets)));
    }
}
