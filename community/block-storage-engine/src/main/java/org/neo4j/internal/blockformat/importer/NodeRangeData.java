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

import static org.neo4j.util.Preconditions.checkState;

import java.io.Closeable;
import org.neo4j.internal.batchimport.cache.LongArray;
import org.neo4j.internal.batchimport.cache.NumberArrayFactory;
import org.neo4j.memory.EmptyMemoryTracker;
import org.neo4j.util.VisibleForTesting;

/**
 * Temporary data for a node during import for a specific {@link NodeIdRange.Range}.
 * Importing relationships may be divided into multiple of these ranges, where only relationships for nodes
 * (or rather only the node "sides" inside the range) inside the current range will be imported.
 * <p>
 * This data will essentially be a pointer to a linked list of relationship data, where each relationship
 * will then itself point to the next in the list.
 */
class NodeRangeData implements Closeable {
    static final int SIZE_PER_NODE = Long.BYTES;
    private static final int NUMBER_OF_COUNTER_BITS = 12;
    private static final int NUMBER_OF_POINTER_BITS = Long.SIZE - NUMBER_OF_COUNTER_BITS;
    static final int MAX_COUNTER_VALUE = (1 << NUMBER_OF_COUNTER_BITS) - 1;
    static final long MAX_POINTER_VALUE = (1L << NUMBER_OF_POINTER_BITS) - 1 - 1 /*additional -1 since stored as +1*/;
    private static final int NUMBER_OF_RELS_PTR_BITS = Long.SIZE - NUMBER_OF_COUNTER_BITS;
    private final int maxCounter;

    static long relationshipPointerFromRangeData(long rangeData) {
        return relationshipPointerFromRangeData(rangeData, false);
    }

    /**
     * Extract the relationship pointer from the long that represents both relationship pointer and a counter.
     * The pointer inside the {@code rangeData} will hold pointer+1 (since 0 really means NULL) so
     * the returned pointer will be decremented, unless {@code keepRaw} is {@code true}.
     *
     * @param rangeData the long bits representing both relationship pointer and counter.
     * @param keepRaw whether to keep the pointer incremented by one.
     * @return the relationship pointer from this combination of relationship pointer and counter.
     */
    static long relationshipPointerFromRangeData(long rangeData, boolean keepRaw) {
        return ((rangeData << NUMBER_OF_COUNTER_BITS) >>> NUMBER_OF_COUNTER_BITS) - (keepRaw ? 0 : 1);
    }

    static int countFromRangeData(long rangeData) {
        return Math.toIntExact(rangeData >>> NUMBER_OF_RELS_PTR_BITS);
    }

    static long buildNodeRangeData(long pointer, int counter) {
        if (pointer > MAX_POINTER_VALUE || pointer < -1) {
            throw new IllegalStateException("Relationship pointer too big " + pointer);
        }
        if (counter > MAX_COUNTER_VALUE || counter < 0) {
            throw new IllegalStateException("Counter too big " + counter);
        }
        var relsPtrToWrite = pointer + 1;
        // Put together the counter and the pointer
        return ((long) counter << NUMBER_OF_RELS_PTR_BITS) | relsPtrToWrite;
    }

    private final LongArray cache;
    private NodeIdRange.Range range;

    NodeRangeData(NumberArrayFactory numberArrayFactory, NodeIdRange nodeIdRange) {
        this(numberArrayFactory, nodeIdRange, MAX_COUNTER_VALUE);
    }

    @VisibleForTesting
    NodeRangeData(NumberArrayFactory numberArrayFactory, NodeIdRange nodeIdRange, int maxCounter) {
        checkState(maxCounter <= MAX_COUNTER_VALUE && maxCounter > 0, "Invalid maxCounter %d", maxCounter);
        this.cache = numberArrayFactory.newLongArray(nodeIdRange.numNodesPerRange(), 0, EmptyMemoryTracker.INSTANCE);
        this.maxCounter = maxCounter;
    }

    void setRange(NodeIdRange.Range range) {
        this.range = range;
        cache.clear();
    }

    void clear() {
        cache.clear();
    }

    @Override
    public void close() {
        cache.close();
    }

    /**
     * Writes a pointer to the last relationship in a chain of relationships for this node to later apply
     * to the store. The returned value is a {@code long} containing the previous pointer as well as the length
     * of the chain. If the chain length reaches {@link #MAX_COUNTER_VALUE} then instead the returned value
     * will have zero count and a "null" previous pointer, meaning that the caller will need to apply
     * the chain onto the store.
     *
     * @param nodeId node to set a new relationship data pointer for.
     * @param pointer the relationship data pointer (offset into some other data array containing the relationship data).
     * @return the previous relationship data pointer and the chain length up to this point.
     */
    long writeRelationshipPointer(long nodeId, long pointer) {
        long index = range.toRelative(nodeId);
        long prev;
        long update;
        do {
            prev = cache.get(index);
            int counterToWrite = countFromRangeData(prev);
            long pointerToWrite = pointer;
            assert counterToWrite <= maxCounter;
            if (counterToWrite == maxCounter) {
                counterToWrite = 0;
                pointerToWrite = -1;
            } else {
                counterToWrite++;
            }
            update = buildNodeRangeData(pointerToWrite, counterToWrite);
        } while (!cache.compareAndSet(index, prev, update));
        return prev;
    }

    Scanner newScanner(long startInclusive, long endExclusive) {
        if (!range.covers(startInclusive) || !range.covers(endExclusive - 1)) {
            throw new IllegalArgumentException(
                    "Range is " + range + ", but was requested to scan " + startInclusive + "-" + endExclusive);
        }
        return new Scanner(startInclusive, endExclusive);
    }

    class Scanner {
        private final long endExclusive;
        private long currentAbsolute;

        Scanner(long startInclusive, long endExclusive) {
            this.currentAbsolute = startInclusive - 1;
            this.endExclusive = endExclusive;
        }

        boolean next() {
            if (currentAbsolute + 1 < endExclusive) {
                currentAbsolute++;
                return true;
            }
            return false;
        }

        long nodeId() {
            return currentAbsolute;
        }

        long value() {
            return cache.get(range.toRelative(currentAbsolute));
        }
    }
}
