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
import org.neo4j.internal.blockformat.BigPropertyValueRecord.BigPropertyValueCreations;
import org.neo4j.internal.blockformat.BigPropertyValueRecord.BigPropertyValueDeletions;
import org.neo4j.internal.blockformat.BigPropertyValueRecord.BigPropertyValueRecords;
import org.neo4j.internal.blockformat.PropertyValueFormat.BigPropertyReadPointerValue;
import org.neo4j.internal.blockformat.PropertyValueFormat.ReadPointerValue;
import org.neo4j.internal.blockformat.PropertyValueFormat.VectorPointerArrayReadValue;
import org.neo4j.internal.blockformat.PropertyValueFormat.VectorReadPointerValue;
import org.neo4j.internal.blockformat.VectorPropertyValueRecord.VectorRecordId;
import org.neo4j.internal.blockformat.VectorPropertyValueRecord.VectorValueCreations;
import org.neo4j.internal.blockformat.VectorPropertyValueRecord.VectorValueDeletions;
import org.neo4j.internal.id.IdSequenceProvider;
import org.neo4j.internal.id.IdType;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.memory.HeapEstimator;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.string.Mask;
import org.neo4j.values.storable.Value;
import org.neo4j.values.storable.VectorValue;

public final class NonInlineStorageContext {
    static final long SHALLOW_SIZE = HeapEstimator.shallowSizeOfInstance(NonInlineStorageContext.class);
    static final NonInlineStorageContext EMPTY = noMutations(null, null);

    private final BigPropertyValueStore bigPropertyValueStore;
    private final BigPropertyValueCreations bigPropertyValueCreations;
    private final BigPropertyValueDeletions bigPropertyValueDeletions;
    private final VectorStoreHolder vectorStores;
    private final VectorValueCreations vectorValueCreations;
    private final VectorValueDeletions vectorValueDeletions;

    private NonInlineStorageContext(
            BigPropertyValueStore bigPropertyValueStore,
            BigPropertyValueCreations bigPropertyValueCreations,
            BigPropertyValueDeletions bigPropertyValueDeletions,
            VectorStoreHolder vectorStores,
            VectorValueCreations vectorValueCreations,
            VectorValueDeletions vectorValueDeletions) {
        this.bigPropertyValueStore = bigPropertyValueStore;
        this.bigPropertyValueCreations = bigPropertyValueCreations;
        this.bigPropertyValueDeletions = bigPropertyValueDeletions;
        this.vectorStores = vectorStores;
        this.vectorValueCreations = vectorValueCreations;
        this.vectorValueDeletions = vectorValueDeletions;
    }

    public static NonInlineStorageContext creations(
            BigPropertyValueStore bigPropertyValueStore,
            BigPropertyValueCreations bigPropertyValueCreations,
            VectorStoreHolder vectorStores,
            VectorValueCreations vectorValueCreations) {
        return mutations(
                bigPropertyValueStore,
                bigPropertyValueCreations,
                BigPropertyValueDeletions.NO_DELETIONS,
                vectorStores,
                vectorValueCreations,
                VectorValueDeletions.NO_DELETIONS);
    }

    public static NonInlineStorageContext deletions(
            BigPropertyValueStore bigPropertyValueStore,
            BigPropertyValueDeletions bigPropertyValueDeletions,
            VectorStoreHolder vectorStores,
            VectorValueDeletions vectorValueDeletions) {
        return mutations(
                bigPropertyValueStore,
                BigPropertyValueCreations.NO_CREATIONS,
                bigPropertyValueDeletions,
                vectorStores,
                VectorValueCreations.NO_CREATIONS,
                vectorValueDeletions);
    }

    public static NonInlineStorageContext mutations(
            BigPropertyValueStore bigPropertyValueStore,
            BigPropertyValueCreations bigPropertyValueCreations,
            BigPropertyValueDeletions bigPropertyValueDeletions,
            VectorStoreHolder vectorStores,
            VectorValueCreations vectorValueCreations,
            VectorValueDeletions vectorValueDeletions) {
        return new NonInlineStorageContext(
                bigPropertyValueStore,
                bigPropertyValueCreations,
                bigPropertyValueDeletions,
                vectorStores,
                vectorValueCreations,
                vectorValueDeletions);
    }

    public static NonInlineStorageContext noMutations(
            BigPropertyValueStore bigPropertyValueStore, VectorStoreHolder vectorStores) {
        return new NonInlineStorageContext(
                bigPropertyValueStore,
                BigPropertyValueCreations.NO_CREATIONS,
                BigPropertyValueDeletions.NO_DELETIONS,
                vectorStores,
                VectorValueCreations.NO_CREATIONS,
                VectorValueDeletions.NO_DELETIONS);
    }

    NonInlineValueStore storeForValue(Value value) {
        return switch (value) {
            case final VectorValue vector -> vectorStores.getOrCreateNew(vector.coordinateType(), vector.dimensions());
            default -> bigPropertyValueStore;
        };
    }

    void create(NonInlineValueData nonInlineValueData) {
        switch (nonInlineValueData) {
            case BigPropertyValueRecords records -> bigPropertyValueCreations.create(records);
            case VectorPropertyValueRecord record -> vectorValueCreations.create(record);
        }
    }

    public void create(BigPropertyValueRecord bigPropertyValueRecord) {
        bigPropertyValueCreations.create(bigPropertyValueRecord);
    }

    public void create(VectorPropertyValueRecord record) {
        vectorValueCreations.create(record);
    }

    void delete(ReadPointerValue pointer, MemoryTracker memoryTracker) {
        switch (pointer) {
            case BigPropertyReadPointerValue bigPointer -> delete(bigPointer, memoryTracker);
            case VectorReadPointerValue vectorPointer -> delete(vectorPointer.id(), memoryTracker);
            case VectorPointerArrayReadValue vectorPointerArray -> delete(vectorPointerArray, memoryTracker);
        }
    }

    void delete(BigPropertyReadPointerValue pointerValue, MemoryTracker memoryTracker) {
        bigPropertyValueDeletions.delete(pointerValue.pointer(), memoryTracker);
        if (pointerValue.externalType == PropertyValueFormat.EXTERNAL_TYPE_VECTOR_ARRAY) {
            VectorPointerArrayReadValue value = (VectorPointerArrayReadValue) pointerValue.value(memoryTracker);
            delete(value, memoryTracker);
        }
    }

    void deleteBigValue(long id, MemoryTracker memoryTracker) {
        bigPropertyValueDeletions.delete(id, memoryTracker);
    }

    void delete(VectorRecordId vectorRecordId, MemoryTracker memoryTracker) {
        vectorValueDeletions.delete(vectorRecordId, memoryTracker);
    }

    void delete(VectorPointerArrayReadValue vectorPointerArray, MemoryTracker memoryTracker) {
        for (VectorRecordId id : vectorPointerArray.vectorIds()) {
            delete(id, memoryTracker);
        }
    }

    public BigPropertyValueStore bigPropertyValueStore() {
        return bigPropertyValueStore;
    }

    public VectorStoreHolder vectorStores() {
        return vectorStores;
    }

    sealed interface NonInlineValueStore permits BigPropertyValueStore, VectorStore {
        /**
         * @param data the store takes ownership of the given data when passed into this method.
         *             data should not be used by the caller of this method afterward.
         *             The store must make sure that `releaseHeap` is called when `data` is no longer
         *             referenced.
         */
        NonInlineValueData allocate(
                long ownerId,
                EntityType ownerType,
                BlockByteBuffer data,
                IdSequenceProvider idSequenceProvider,
                CursorContext cursorContext,
                MemoryTracker memoryTracker);
    }

    sealed interface NonInlineValueRecord permits BigPropertyValueRecord, VectorPropertyValueRecord {
        long id();

        byte specificFormatVersion();

        String toString(Mask mask);
    }

    sealed interface NonInlineValueData permits BigPropertyValueRecords, VectorPropertyValueRecord {
        /**
         * @return the ID of the value. In case the data spans multiple records, the ID of the first record is returned.
         */
        long id();

        IdType idType();

        byte specificFormatVersion();
    }
}
