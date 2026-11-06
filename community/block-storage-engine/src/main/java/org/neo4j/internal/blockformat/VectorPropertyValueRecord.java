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

import org.neo4j.common.EntityType;
import org.neo4j.hashing.HashFunction;
import org.neo4j.internal.blockformat.NonInlineStorageContext.NonInlineValueData;
import org.neo4j.internal.blockformat.NonInlineStorageContext.NonInlineValueRecord;
import org.neo4j.memory.HeapEstimator;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.string.Mask;
import org.neo4j.util.Preconditions;

public record VectorPropertyValueRecord(
        VectorRecordId vectorRecordId,
        long ownerId,
        EntityType ownerType,
        byte specificFormatVersion,
        BlockByteBuffer buffer)
        implements NonInlineValueRecord, NonInlineValueData {
    static final long SHALLOW_SIZE = HeapEstimator.shallowSizeOfInstance(VectorPropertyValueRecord.class);

    public VectorPropertyValueRecord {
        Preconditions.requireNonNull(vectorRecordId, "vectorRecordId must not be null");
        if (ownerId != BlockConstants.NULL) {
            Preconditions.requireNonNull(ownerType, "ownerType must not be null if ownerId != BlockConstants.NULL");
        }
        Preconditions.requireNonNull(buffer, "buffer must not be null");
    }

    @Override
    public BlockByteBuffer buffer() {
        return buffer.slice(0, buffer.limit());
    }

    @Override
    public long id() {
        return vectorRecordId.id;
    }

    @Override
    public VectorStoreIdType idType() {
        return vectorRecordId.idType;
    }

    @Override
    public String toString() {
        return this.toString(Mask.NO);
    }

    @Override
    public String toString(Mask mask) {
        return "VectorPropertyValueRecord{%d, %s, owner:%s{%d}, specificFormatVersion:%s, data:%s}"
                .formatted(
                        id(),
                        idType(),
                        ownerType.name(),
                        ownerId,
                        specificFormatVersion,
                        mask.filter(toString(buffer)));
    }

    private String toString(ReadBuffer buffer) {
        if (buffer == null) {
            return "<null>";
        }
        if (!buffer.hasRemaining()) {
            return "[]";
        }

        final int elements = Math.min(100, buffer.remaining());
        final int position = buffer.position();
        final var sb = new StringBuilder();
        sb.append('[');
        for (int i = 0; i < elements - 1; i++) {
            sb.append(buffer.get()).append(", ");
        }
        if (buffer.hasRemaining()) {
            sb.append("...");
        }
        sb.append(']');

        buffer.position(position);
        return sb.toString();
    }

    public record VectorRecordId(VectorStoreIdType idType, long id) {
        static final long SHALLOW_SIZE = HeapEstimator.shallowSizeOfInstance(VectorRecordId.class);
        private static final HashFunction HASH_FUNCTION = HashFunction.incrementalXXH64();

        /**
         * We use this instead of {@link #hashCode()} for locking in parallel recovery,
         * since we can use a long (instead of an int) as the ID and therefore have less
         * ID conflicts, thus potentially less lock contention.
         */
        public long hash() {
            long intermediateHash = HASH_FUNCTION.initialise(0xBADC0FFEE0DDF00DL);
            intermediateHash =
                    HASH_FUNCTION.update(intermediateHash, idType.coordinate().ordinal());
            intermediateHash = HASH_FUNCTION.update(intermediateHash, idType.dimensions());
            intermediateHash = HASH_FUNCTION.update(intermediateHash, id);
            return HASH_FUNCTION.finalise(intermediateHash);
        }

        @Override
        public int hashCode() {
            return HASH_FUNCTION.toInt(hash());
        }
    }

    @FunctionalInterface
    public interface VectorValueCreations {
        VectorValueCreations NO_CREATIONS = record -> {};

        void create(VectorPropertyValueRecord record);
    }

    @FunctionalInterface
    public interface VectorValueDeletions {
        VectorValueDeletions NO_DELETIONS = (id, memoryTracker) -> {};

        void delete(VectorRecordId id, MemoryTracker memoryTracker);
    }
}
