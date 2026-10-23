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
package org.neo4j.kernel.impl.index.schema;

import static org.neo4j.io.ByteUnit.kibiBytes;

import java.util.Arrays;
import org.neo4j.index.internal.gbptree.Layout;
import org.neo4j.io.pagecache.ByteArrayPageCursor;
import org.neo4j.io.pagecache.PageCursor;
import org.neo4j.memory.HeapEstimator;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.util.Preconditions;

/**
 * A sparse index over the entries of a sorted block, as it is written: the key, ordinal and position within the block of
 * every {@code interval}-th entry, starting with the first. When the samples would get more than a maximum number, or
 * their keys more than a maximum number of bytes, every other sample is dropped and the interval doubled, so the samples
 * stay evenly spaced within a bounded amount of memory whatever the number and size of the entries.
 * <p>
 * The keys are kept serialized, and the memory is accounted to the {@link MemoryTracker} until {@link #close() closed}.
 */
class BlockEntrySamples<KEY> implements AutoCloseable {
    static final int DEFAULT_MAX_SAMPLES = 4096;
    static final int DEFAULT_MAX_KEY_BYTES = (int) kibiBytes(256);

    private final Layout<KEY, ?> layout;
    private final MemoryTracker memoryTracker;
    private final int maxSamples;
    private final int maxKeyBytes;
    private long interval = 1;
    private long[] ordinals;
    private long[] positions;
    // keyOffsets[i] is where the key of sample i starts in keyBytes, and keyOffsets[size] where the next one would
    // start
    private int[] keyOffsets;
    private byte[] keyBytes;
    private int size;
    private long entryCount;
    private long trackedBytes;
    private boolean completed;

    BlockEntrySamples(Layout<KEY, ?> layout, MemoryTracker memoryTracker) {
        this(layout, memoryTracker, DEFAULT_MAX_SAMPLES, DEFAULT_MAX_KEY_BYTES);
    }

    BlockEntrySamples(Layout<KEY, ?> layout, MemoryTracker memoryTracker, int maxSamples, int maxKeyBytes) {
        Preconditions.checkArgument(maxSamples >= 2, "Need room for at least two samples");
        this.layout = layout;
        this.memoryTracker = memoryTracker;
        this.maxSamples = maxSamples;
        this.maxKeyBytes = maxKeyBytes;
    }

    /**
     * Spaces the samples for a block of {@code entryCount} entries, to be called before the first entry is offered.
     */
    void expectEntries(long entryCount) {
        Preconditions.checkState(size == 0, "Entries have already been sampled");
        interval = Math.max(1, Math.ceilDiv(entryCount, maxSamples));
    }

    /**
     * To be called for every entry of the block in order, where {@code ordinal} counts the entries from zero.
     *
     * @param key the key to sample
     * @param ordinal the position of the entry amongst all entries
     * @param position the position of the entry within the block, relative to the start of its header.
     */
    void offer(KEY key, long ordinal, long position) {
        if (ordinal % interval != 0) {
            return;
        }
        int keySize = layout.keySize(key);
        while (size > 0 && (size == maxSamples || keyOffsets[size] + keySize > maxKeyBytes)) {
            thin();
            if (ordinal % interval != 0) {
                return;
            }
        }
        ensureCapacity(keySize);
        int offset = keyOffsets[size];
        PageCursor cursor = ByteArrayPageCursor.wrap(keyBytes);
        cursor.setOffset(offset);
        layout.writeKey(cursor, key);
        ordinals[size] = ordinal;
        positions[size] = position;
        size++;
        keyOffsets[size] = offset + keySize;
    }

    /**
     * Marks the block as completely written.
     *
     * @param entryCount the number of entries in the block.
     */
    void completed(long entryCount) {
        this.entryCount = entryCount;
        this.completed = true;
    }

    boolean isCompleted() {
        return completed;
    }

    long entryCount() {
        return entryCount;
    }

    /**
     * @return the number of keys in this sample
     */
    int size() {
        return size;
    }

    /**
     * @param sample the sample to check
     * @return the position of the sample provided amongst all the entries
     */
    long ordinal(int sample) {
        return ordinals[sample];
    }

    /**
     * @param sample the sample to check
     * @return the position of the sample provided relative to its containing block
     */
    long position(int sample) {
        return positions[sample];
    }

    /**
     * @return the number of entries from this sample up to the next one, or to the end of the block for the last one.
     */
    long weight(int sample) {
        return (sample + 1 < size ? ordinals[sample + 1] : entryCount) - ordinals[sample];
    }

    /**
     * @param sample the sample whose key should be loaded
     * @param into the key prototype to build for the provided sample
     * @return the key at the provided sample
     */
    KEY key(int sample, KEY into) {
        int offset = keyOffsets[sample];
        PageCursor cursor = ByteArrayPageCursor.wrap(keyBytes);
        cursor.setOffset(offset);
        layout.readKey(cursor, into, keyOffsets[sample + 1] - offset);
        return into;
    }

    /**
     * @return the last sample whose key is lower than {@code key}, or -1 if there is none.
     */
    int lastSampleBefore(KEY key, KEY scratch) {
        int low = 0;
        int high = size - 1;
        int result = -1;
        while (low <= high) {
            int mid = (low + high) >>> 1;
            if (layout.compare(key(mid, scratch), key) < 0) {
                result = mid;
                low = mid + 1;
            } else {
                high = mid - 1;
            }
        }
        return result;
    }

    private void thin() {
        int kept = 0;
        int keyEnd = 0;
        for (int i = 0; i < size; i += 2) {
            int keyStart = keyOffsets[i];
            int keySize = keyOffsets[i + 1] - keyStart;
            System.arraycopy(keyBytes, keyStart, keyBytes, keyEnd, keySize);
            ordinals[kept] = ordinals[i];
            positions[kept] = positions[i];
            keyOffsets[kept] = keyEnd;
            keyEnd += keySize;
            kept++;
        }
        keyOffsets[kept] = keyEnd;
        size = kept;
        interval *= 2;
    }

    private void ensureCapacity(int keySize) {
        if (ordinals == null) {
            ordinals = new long[maxSamples];
            positions = new long[maxSamples];
            keyOffsets = new int[maxSamples + 1];
            keyBytes = new byte[Math.max(keySize, (int) Math.min(kibiBytes(4), maxKeyBytes))];
            track();
        }
        int needed = keyOffsets[size] + keySize;
        if (needed > keyBytes.length) {
            keyBytes =
                    Arrays.copyOf(keyBytes, Math.max(needed, (int) Math.min((long) keyBytes.length * 2, maxKeyBytes)));
            track();
        }
    }

    private void track() {
        long bytes = HeapEstimator.sizeOf(ordinals)
                + HeapEstimator.sizeOf(positions)
                + HeapEstimator.sizeOf(keyOffsets)
                + HeapEstimator.sizeOf(keyBytes);
        memoryTracker.allocateHeap(bytes - trackedBytes);
        trackedBytes = bytes;
    }

    @Override
    public void close() {
        if (trackedBytes > 0) {
            memoryTracker.releaseHeap(trackedBytes);
            trackedBytes = 0;
        }
        ordinals = null;
        positions = null;
        keyOffsets = null;
        keyBytes = null;
        size = 0;
    }
}
