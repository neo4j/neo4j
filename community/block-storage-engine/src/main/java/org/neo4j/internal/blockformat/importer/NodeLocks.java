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

import static java.lang.Long.min;
import static java.lang.Math.ceilDiv;
import static java.lang.Math.toIntExact;
import static org.neo4j.internal.helpers.VarHandleUtils.arrayElementVarHandle;
import static org.neo4j.internal.helpers.VarHandleUtils.consumeLong;

import java.lang.invoke.VarHandle;
import org.neo4j.io.ByteUnit;

/**
 * Simple atomic bitset where a set bit means that the node is "locked".
 * {@link #lock(long) locking} a node busy-waits until it sees a cleared bit and can CAS it to set.
 */
class NodeLocks {
    // 10mn longs results in about 80MiB and can track 640mn different locks
    private static final int DEFAULT_MAX_MEMORY = (int) ByteUnit.mebiBytes(80);

    private static final VarHandle VH_lockBits = arrayElementVarHandle(long[].class);
    private final long[] lockBits;
    private final int numberOfLongs;

    NodeLocks(long highNodeId) {
        this(highNodeId, DEFAULT_MAX_MEMORY);
    }

    /**
     * @param highNodeId highest node ID (+1) that will be locked/unlocked.
     * @param maxMemoryUsage max amount of memory that will be allocated.
     * A value smaller than what's required to hold all lock bits for the {@code highNodeId} will result in locks
     * having a chance of accidentally contending due to fewer lock bits being used.
     */
    NodeLocks(long highNodeId, int maxMemoryUsage) {
        long numLongsDesiredForAllNodes = ceilDiv(highNodeId, Long.BYTES);
        long numLongsMax = maxMemoryUsage / Long.BYTES;
        this.numberOfLongs = toIntExact(min(numLongsDesiredForAllNodes, numLongsMax));
        this.lockBits = new long[numberOfLongs];
    }

    void lock(long nodeId) {
        var index = index(nodeId);
        long mask = mask(nodeId);
        do {
            var expected = (long) VH_lockBits.getAcquire(lockBits, index);
            if ((expected & mask) == 0) {
                var update = expected | mask;
                if (VH_lockBits.weakCompareAndSetRelease(lockBits, index, expected, update)) {
                    return;
                }
            }
            // Already locked, we'll have to wait
            Thread.yield();
        } while (true);
    }

    void unlock(long nodeId) {
        int index = index(nodeId);
        long mask = mask(nodeId);
        consumeLong((long) VH_lockBits.getAndBitwiseAndRelease(lockBits, index, ~mask));
    }

    private int index(long nodeId) {
        return (int) ((nodeId / Long.BYTES) % numberOfLongs);
    }

    private static long mask(long nodeId) {
        return 1L << (nodeId & 63);
    }
}
