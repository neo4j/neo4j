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
import static org.neo4j.internal.blockformat.counts.DegreeValueOperations.deltaCount;
import static org.neo4j.internal.helpers.VarHandleUtils.consumeLong;

import java.lang.invoke.VarHandle;
import java.util.Arrays;
import org.neo4j.internal.helpers.VarHandleUtils;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.io.pagecache.impl.muninn.VersionStorageAccessor;
import org.neo4j.memory.HeapEstimator;
import org.neo4j.storageengine.api.Degrees.Mutator;
import org.neo4j.storageengine.api.RelationshipDirection;
import org.neo4j.storageengine.api.RelationshipSelection;

/**
 * Per-node cache entry: the {@link BlockDegree} of every (relationship type, direction) slot this node
 * has, plus a dirty marker per slot. Key (relationship type, direction) is encoded into a single long value.
 *
 * Thread safety of this class relies on contracts provided by {@link NodeDegreeCache} with Caffeine as cache implementation and {@link FlushManager}.
 * Mutations serialized by node inside NodeDegreeCache. {@link #readDegrees} and {@link #snapshotDirtySlots} run concurrently with updates.
 * {@link #weight()} either synchronized with updates by Caffeine, or called from FlushManager on evicted entry that is never mutated.
 *
 * The slot arrays are replaced as a whole when a slot is added, and an individual slot value is published with
 * release semantics.
 * Slots are only appended, never moved or removed, so concurrent readers can safely access them.
 */
final class NodeDegreeCacheEntry {

    private static final VarHandle VALUES = VarHandleUtils.arrayElementVarHandle(BlockDegree[].class);
    private static final VarHandle DIRTY_WORDS = VarHandleUtils.arrayElementVarHandle(long[].class);

    private static final BlockDegree[] NO_VALUES = new BlockDegree[0];

    private static final int SLOTS_PER_DIRTY_WORD = Long.SIZE;
    private static final int DIRECTION_BITS = 2;
    private static final long DIRECTION_MASK = (1 << DIRECTION_BITS) - 1;
    private static final long ALL_DIRTY_MASK = 0xffffffffffffffffL;

    private static final int ARRAY_HEADER_BYTES = (int) HeapEstimator.alignObjectSize(HeapEstimator.ARRAY_HEADER_BYTES);
    private static final int SLOT_ARRAY_BYTES = 3 * ARRAY_HEADER_BYTES;
    private static final int BASE_BYTES =
            (int) HeapEstimator.shallowSizeOfInstance(NodeDegreeCacheEntry.class) + SLOT_ARRAY_BYTES;
    private static final int PER_SLOT_BYTES = (int) (Long.BYTES
            + HeapEstimator.OBJECT_REFERENCE_BYTES
            + HeapEstimator.shallowSizeOfInstance(BlockDegree.FullDegree.class)
            + ARRAY_HEADER_BYTES);
    private static final int PER_DELTA_BYTES = BlockDegree.FullDegree.STRIDE * Long.BYTES;

    private volatile long[] keys;
    private volatile BlockDegree[] values;
    private volatile long[] dirtyWords;
    private int totalDeltas;

    private NodeDegreeCacheEntry(long[] keys, BlockDegree[] values, int totalDeltas) {
        this.keys = keys;
        this.values = values;
        this.dirtyWords = new long[dirtyWordsFor(keys.length)];
        this.totalDeltas = totalDeltas;
    }

    boolean isDirty() {
        long[] words = dirtyWords;
        for (int i = 0; i < words.length; i++) {
            if ((long) DIRTY_WORDS.getAcquire(words, i) != 0L) {
                return true;
            }
        }
        return false;
    }

    void markAllDirty() {
        int slots = keys.length;
        var words = dirtyWords;
        int fullWords = slots / SLOTS_PER_DIRTY_WORD;
        for (int word = 0; word < fullWords; word++) {
            DIRTY_WORDS.setVolatile(words, word, ALL_DIRTY_MASK);
        }
        int tailSlots = slots % SLOTS_PER_DIRTY_WORD;
        if (tailSlots != 0) {
            DIRTY_WORDS.setVolatile(words, fullWords, (1L << tailSlots) - 1);
        }
    }

    int weight() {
        int slots = keys.length;
        if (slots == 0) {
            return BASE_BYTES;
        }
        return BASE_BYTES + dirtyWords.length * Long.BYTES + slots * PER_SLOT_BYTES + totalDeltas * PER_DELTA_BYTES;
    }

    void readDegrees(
            Mutator mutator,
            RelationshipSelection selection,
            CursorContext context,
            VersionStorageAccessor versionStorageAccessor) {
        long[] slotKeys = keys;
        var slotValues = values;
        int slots = Math.min(slotKeys.length, slotValues.length);
        for (int slot = 0; slot < slots; slot++) {
            long slotKey = slotKeys[slot];
            int typeId = typeIdOf(slotKey);
            var direction = directionOf(slotKey);
            if (!selection.test(typeId, direction)) {
                continue;
            }
            var value = (BlockDegree) VALUES.getAcquire(slotValues, slot);
            long sum = DegreeValueOperations.calculateDegree(value, context, versionStorageAccessor);
            addToMutator(mutator, typeId, direction, sum);
        }
    }

    void increment(
            int relationshipTypeId,
            RelationshipDirection direction,
            long transactionId,
            long chunkId,
            long horizon,
            long delta,
            VersionStorageAccessor versionStorageAccessor) {
        long slotKey = slotKey(relationshipTypeId, direction);
        int slot = indexOf(keys, slotKey);
        if (slot < 0) {
            var created = DegreeValueOperations.incrementVersionedDelta(
                    null, transactionId, chunkId, horizon, delta, versionStorageAccessor);
            totalDeltas += deltaCount(created);
            markDirty(append(slotKey, created));
            return;
        }
        var current = values[slot];
        replace(
                slot,
                current,
                DegreeValueOperations.incrementVersionedDelta(
                        current, transactionId, chunkId, horizon, delta, versionStorageAccessor));
    }

    void rollback(
            int relationshipTypeId,
            RelationshipDirection direction,
            long transactionId,
            long chunkId,
            long horizon,
            long delta,
            VersionStorageAccessor versionStorageAccessor) {
        int slot = indexOf(keys, slotKey(relationshipTypeId, direction));
        if (slot < 0) {
            return;
        }
        var current = values[slot];
        replace(
                slot,
                current,
                DegreeValueOperations.rollbackVersionedDelta(
                        current, transactionId, chunkId, horizon, delta, versionStorageAccessor));
    }

    /**
     * Returns a new entry with each {@link BlockDegree} compacted to {@code horizon} and all marked dirty.
     * The original entry is not modified.
     */
    NodeDegreeCacheEntry compact(long horizon) {
        var slotKeys = keys;
        var slotValues = values;
        int slots = Math.min(slotKeys.length, slotValues.length);
        var compactedValues = new BlockDegree[slots];
        int total = 0;
        for (int slot = 0; slot < slots; slot++) {
            var compacted = DegreeValueOperations.compactBlockDegree(
                    (BlockDegree) VALUES.getAcquire(slotValues, slot), horizon);
            compactedValues[slot] = compacted;
            total += deltaCount(compacted);
        }
        var result = new NodeDegreeCacheEntry(Arrays.copyOf(slotKeys, slots), compactedValues, total);
        result.markAllDirty();
        return result;
    }

    /**
     * Clears the dirty markers and returns the value of each slot that carried one, or null if the entry
     * was already clean.
     */
    DirtyDegrees snapshotDirtySlots() {
        long[] words = dirtyWords;
        long[] taken = null;
        int count = 0;
        for (int word = 0; word < words.length; word++) {
            long bits = (long) DIRTY_WORDS.getAndSet(words, word, 0L);
            if (bits == 0) {
                continue;
            }
            if (taken == null) {
                taken = new long[words.length];
            }
            taken[word] = bits;
            count += Long.bitCount(bits);
        }
        if (taken == null) {
            return null;
        }

        long[] slotKeys = keys;
        var slotValues = values;
        long[] dirtyKeys = new long[count];
        var dirtyValues = new BlockDegree[count];
        int at = 0;
        for (int word = 0; word < taken.length; word++) {
            long bits = taken[word];
            while (bits != 0) {
                int slot = word * SLOTS_PER_DIRTY_WORD + Long.numberOfTrailingZeros(bits);
                bits &= bits - 1;
                dirtyKeys[at] = slotKeys[slot];
                dirtyValues[at] = (BlockDegree) VALUES.getAcquire(slotValues, slot);
                at++;
            }
        }
        return new DirtyDegrees(dirtyKeys, dirtyValues);
    }

    private void replace(int slot, BlockDegree current, BlockDegree updated) {
        totalDeltas += deltaCount(updated) - deltaCount(current);
        VALUES.setRelease(values, slot, updated);
        markDirty(slot);
    }

    private int append(long slotKey, BlockDegree value) {
        int slot = keys.length;
        int words = dirtyWordsFor(slot + 1);
        if (words > dirtyWords.length) {
            dirtyWords = Arrays.copyOf(dirtyWords, words);
        }
        var grownKeys = Arrays.copyOf(keys, slot + 1);
        grownKeys[slot] = slotKey;
        var grownValues = Arrays.copyOf(values, slot + 1);
        grownValues[slot] = value;
        keys = grownKeys;
        values = grownValues;
        return slot;
    }

    private void markDirty(int slot) {
        consumeLong((long) DIRTY_WORDS.getAndBitwiseOr(
                dirtyWords, slot / SLOTS_PER_DIRTY_WORD, 1L << (slot % SLOTS_PER_DIRTY_WORD)));
    }

    private static int dirtyWordsFor(int slots) {
        return (slots + SLOTS_PER_DIRTY_WORD - 1) / SLOTS_PER_DIRTY_WORD;
    }

    private static int indexOf(long[] slotKeys, long slotKey) {
        for (int slot = 0; slot < slotKeys.length; slot++) {
            if (slotKeys[slot] == slotKey) {
                return slot;
            }
        }
        return -1;
    }

    private static long slotKey(int relationshipTypeId, RelationshipDirection direction) {
        return ((long) relationshipTypeId << DIRECTION_BITS) | direction.id();
    }

    private static int typeIdOf(long slotKey) {
        return (int) (slotKey >>> DIRECTION_BITS);
    }

    private static RelationshipDirection directionOf(long slotKey) {
        return RelationshipDirection.ofId((int) (slotKey & DIRECTION_MASK));
    }

    private static void addToMutator(Mutator mutator, int typeId, RelationshipDirection direction, long sum) {
        switch (direction) {
            case OUTGOING -> mutator.add(typeId, sum, 0, 0);
            case INCOMING -> mutator.add(typeId, 0, sum, 0);
            case LOOP -> mutator.add(typeId, 0, 0, sum);
        }
    }

    record DirtyDegrees(long[] slotKeys, BlockDegree[] degrees) {
        int size() {
            return slotKeys.length;
        }

        int typeIdAt(int index) {
            return typeIdOf(slotKeys[index]);
        }

        RelationshipDirection directionAt(int index) {
            return directionOf(slotKeys[index]);
        }

        BlockDegree degreeAt(int index) {
            return degrees[index];
        }
    }

    static final class Builder {

        private static final int INITIAL_CAPACITY = 4;

        private long[] keys = EMPTY_LONG_ARRAY;
        private BlockDegree[] values = NO_VALUES;
        private int size;

        void add(int relationshipTypeId, RelationshipDirection direction, BlockDegree degree) {
            if (size == keys.length) {
                int capacity = Math.max(INITIAL_CAPACITY, size * 2);
                keys = Arrays.copyOf(keys, capacity);
                values = Arrays.copyOf(values, capacity);
            }
            keys[size] = slotKey(relationshipTypeId, direction);
            values[size] = degree;
            size++;
        }

        NodeDegreeCacheEntry build() {
            int total = 0;
            for (int slot = 0; slot < size; slot++) {
                total += deltaCount(values[slot]);
            }
            return new NodeDegreeCacheEntry(
                    size == keys.length ? keys : Arrays.copyOf(keys, size),
                    size == values.length ? values : Arrays.copyOf(values, size),
                    total);
        }
    }
}
