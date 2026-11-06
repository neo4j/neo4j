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

import org.neo4j.internal.helpers.ArrayUtil;
import org.neo4j.memory.MemoryTracker;

public class TrackedReusableBlockByteBuffer implements AutoCloseable {
    private final MemoryTracker memoryTracker;
    private BlockByteBuffer buffer;

    public TrackedReusableBlockByteBuffer(MemoryTracker memoryTracker) {
        this.memoryTracker = memoryTracker;
    }

    public BlockByteBuffer buffer(int capacity) {
        if (buffer == null || capacity > buffer.capacity()) {
            var oldCapacity = buffer == null ? 0 : buffer.capacity();
            var newCapacity = calculateNewCapacity(capacity);
            var diff = newCapacity - oldCapacity;
            buffer = null;
            memoryTracker.allocateHeap(diff);
            buffer = BlockByteBuffer.wrap(new byte[newCapacity]);
            return buffer;
        }
        return buffer.clear();
    }

    public BlockByteBuffer grow(int capacity) {
        if (buffer == null) {
            return buffer(capacity);
        }
        if (capacity > buffer.capacity()) {
            var oldCapacity = buffer.capacity();
            var newCapacity = calculateNewCapacity(capacity);
            memoryTracker.allocateHeap(newCapacity);
            var newBuffer = BlockByteBuffer.copyBuffer(buffer, newCapacity);
            newBuffer.position(buffer.position());
            buffer = newBuffer;
            memoryTracker.releaseHeap(oldCapacity);
        }
        return buffer;
    }

    private static int calculateNewCapacity(int capacity) {
        int newCapacity = closestHigherPowerOfTwo(capacity);
        return newCapacity >= 0 ? newCapacity : ArrayUtil.MAX_ARRAY_SIZE;
    }

    private static int closestHigherPowerOfTwo(int capacity) {
        int result = Integer.highestOneBit(capacity);
        return result == capacity ? result : result << 1;
    }

    @Override
    public void close() {
        if (buffer != null) {
            memoryTracker.releaseHeap(buffer.capacity());
        }
    }
}
