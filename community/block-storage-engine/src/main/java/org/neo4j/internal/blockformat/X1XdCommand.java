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

import static java.lang.String.format;
import static org.neo4j.internal.blockformat.MutableProperties.iterateProperties;
import static org.neo4j.internal.blockformat.PropertyValueFormat.VectorReadPointerValue;

import java.io.IOException;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import org.eclipse.collections.api.factory.primitive.LongObjectMaps;
import org.eclipse.collections.api.map.primitive.MutableLongObjectMap;
import org.neo4j.collection.trackable.HeapTrackingArrayList;
import org.neo4j.collection.trackable.HeapTrackingCollections;
import org.neo4j.common.EntityType;
import org.neo4j.graphdb.Vector;
import org.neo4j.internal.blockformat.NonInlineStorageContext.NonInlineValueRecord;
import org.neo4j.internal.blockformat.PropertyValueFormat.BigPropertyReadPointerValue;
import org.neo4j.internal.blockformat.PropertyValueFormat.VectorPointerArrayReadValue;
import org.neo4j.lock.LockService;
import org.neo4j.lock.LockType;
import org.neo4j.memory.EmptyMemoryTracker;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.storageengine.api.cursor.StoreCursors;
import org.neo4j.string.Mask;
import org.neo4j.values.storable.Value;
import org.neo4j.values.storable.VectorValue;

public abstract class X1XdCommand extends BlockCommand {
    final long nodeId;
    public final Mode mode;
    final MemoryTracker memoryTracker;

    byte[] x1;
    byte[] x1Before;
    DynamicRecord xd;
    DynamicRecord xdBefore;
    long unchangedXdId = BlockConstants.NULL;
    // indicates that there was either:
    // - a smaller XD before these changes and it's now moved to a new ID
    // - a larger XD before these changes where this field will point to the first shrunk record, like this:
    //   before: [][][][][][] (6 record units)
    //   after:  [][][][]     (4 record units)
    //                   └── deletedXdId
    // - X1->XD shrunk so much that XD is no longer needed at all
    long deletedXdId = BlockConstants.NULL;
    // number of record units to delete starting at deletedXdId
    int deletedXdSize;
    // the XD record (in the 'xd' field) gets created with these changes
    boolean xdCreated;
    HeapTrackingArrayList<HugeEntityProperty> hugeEntityProperties;
    HeapTrackingArrayList<BigPropertyValueRecord> createdBigValueRecords;
    HeapTrackingArrayList<BigPropertyValueRecord> deletedBigValueRecords;
    HeapTrackingArrayList<VectorPropertyValueRecord> createdVectorValueRecords;
    HeapTrackingArrayList<VectorPropertyValueRecord> deletedVectorValueRecords;

    X1XdCommand(BlockCommandSerialization serialization, long nodeId, Mode mode, MemoryTracker memoryTracker) {
        super(serialization);
        this.nodeId = nodeId;
        this.mode = mode;
        this.memoryTracker = memoryTracker;
    }

    public DynamicRecord xd() {
        return xd;
    }

    public byte[] x1() {
        return x1;
    }

    long xdId() {
        return xd != null ? xd.id : unchangedXdId;
    }

    public long nodeId() {
        return nodeId;
    }

    public void setX1(byte[] before, byte[] after) {
        assert mode != Mode.DELETE || after == null;
        this.x1 = after;
        this.x1Before = before;
    }

    public void setXD(DynamicRecord before, DynamicRecord after) {
        assert after == null || mode == BlockCommand.Mode.CREATE || mode == BlockCommand.Mode.UPDATE
                : "Not allowed to set 'after' on delete";
        assert before == null || mode == BlockCommand.Mode.UPDATE || mode == BlockCommand.Mode.DELETE;
        assert xd == null && deletedXdId == BlockConstants.NULL : "Should only be called once";
        assert unchangedXdId == BlockConstants.NULL;
        xd = after;
        xdBefore = before;
        xdCreated = after != null;
        if (before != null) {
            // There's an existing XD
            if (after != null && before.id == after.id) {
                // This is an in-place update of an existing XD
                if (after.idSize < before.idSize) {
                    // This update shrinks the XD, but its ID remains the same
                    var size = before.idSize - after.idSize;
                    assert (size & 0xff) == size;
                    deletedXdSize = size;
                    deletedXdId = before.id + after.idSize;
                }
                xdCreated = false;
            } else {
                // This is either a deleted or moved XD
                deletedXdId = before.id;
                assert (before.idSize & 0xff) == before.idSize;
                deletedXdSize = before.idSize;
            }
        }
    }

    public void setXDUnchanged(long xdId) {
        assert xdId != BlockConstants.NULL;
        assert xd == null;
        unchangedXdId = xdId;
        xdCreated = false;
    }

    protected void addHugeEntityProperty(long entityId, int key, byte[] beforeValue, byte[] afterValue) {
        var property = new HugeEntityProperty(entityId, key, beforeValue, afterValue);
        if (hugeEntityProperties == null) {
            hugeEntityProperties = HeapTrackingCollections.newArrayList(memoryTracker);
        }
        hugeEntityProperties.add(property);
    }

    public List<HugeEntityProperty> hugeEntityProperties() {
        return hugeEntityProperties;
    }

    public List<BigPropertyValueRecord> createdBigValueRecords() {
        return createdBigValueRecords;
    }

    void createdBigValueRecord(BigPropertyValueRecord record) {
        if (createdBigValueRecords == null) {
            createdBigValueRecords = HeapTrackingCollections.newArrayList(memoryTracker);
        }
        createdBigValueRecords.add(record);
    }

    void deletedBigValueRecord(BigPropertyValueRecord record) {
        if (deletedBigValueRecords == null) {
            deletedBigValueRecords = HeapTrackingCollections.newArrayList(memoryTracker);
        }
        deletedBigValueRecords.add(record);
    }

    void createdVectorValueRecord(VectorPropertyValueRecord record) {
        if (createdVectorValueRecords == null) {
            createdVectorValueRecords = HeapTrackingCollections.newArrayList(memoryTracker);
        }
        createdVectorValueRecords.add(record);
    }

    void deletedVectorValueRecord(VectorPropertyValueRecord record) {
        if (deletedVectorValueRecords == null) {
            deletedVectorValueRecords = HeapTrackingCollections.newArrayList(memoryTracker);
        }
        deletedVectorValueRecords.add(record);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        var that = (X1XdCommand) o;
        return x1XdEqualsWithoutFutureParts(that)
                && Arrays.equals(x1Before, that.x1Before)
                && Objects.equals(xdBefore, that.xdBefore)
                && Objects.equals(createdVectorValueRecords, that.createdVectorValueRecords)
                && Objects.equals(deletedVectorValueRecords, that.deletedVectorValueRecords);
    }

    @Override
    public boolean equalsDisregatingFutureParts(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        var that = (X1XdCommand) o;
        return x1XdEqualsWithoutFutureParts(that);
    }

    private boolean x1XdEqualsWithoutFutureParts(X1XdCommand that) {
        return nodeId == that.nodeId
                && mode == that.mode
                && Arrays.equals(x1, that.x1)
                && Objects.equals(xd, that.xd)
                && unchangedXdId == that.unchangedXdId
                && deletedXdId == that.deletedXdId
                && deletedXdSize == that.deletedXdSize
                && xdCreated == that.xdCreated
                && Objects.equals(hugeEntityProperties, that.hugeEntityProperties)
                && Objects.equals(createdBigValueRecords, that.createdBigValueRecords)
                && Objects.equals(deletedBigValueRecords, that.deletedBigValueRecords);
    }

    @Override
    public int hashCode() {
        return Objects.hash(
                nodeId,
                mode,
                Arrays.hashCode(x1),
                xd,
                unchangedXdId,
                deletedXdId,
                deletedXdSize,
                xdCreated,
                hugeEntityProperties,
                createdBigValueRecords,
                deletedBigValueRecords,
                createdVectorValueRecords,
                deletedVectorValueRecords);
    }

    void appendX1XdToStringIfPresent(StringBuilder result, Mask mask) {
        if (x1 != null) {
            result.append("\n  X1: ").append(mask.filter(Arrays.toString(x1)));
        }
        if (x1Before != null) {
            result.append("\n  X1Before: ").append(mask.filter(Arrays.toString(x1Before)));
        }
        appendXDIfPresent(result);
    }

    void appendXDIfPresent(StringBuilder result) {
        if (xd != null) {
            result.append("\n  XD: ").append(xdCreated ? "+" : "").append(xd);
        }
        if (xdBefore != null) {
            result.append("\n  XDBefore: ").append(xdBefore);
        }
        if (unchangedXdId != BlockConstants.NULL) {
            result.append("\n  Unchanged XD ").append(unchangedXdId);
        }
        if (deletedXdId != BlockConstants.NULL) {
            result.append("\n  Delete XD ").append(deletedXdId).append(":").append(deletedXdSize);
        }
    }

    void appendHugeEntityPropertiesToString(StringBuilder result, Mask mask) {
        var bigValueReader = localBigValueReader();
        var vectorValueReaders = localVectorValueReaders();
        if (hugeEntityProperties != null) {
            for (var property : hugeEntityProperties) {
                result.append(format(
                        "%n  hugeEntityProperty: %d before:%s after:%s",
                        property.key(),
                        property.beforeValue != null
                                ? valueOf(
                                        BlockByteBuffer.wrap(property.beforeValue),
                                        bigValueReader,
                                        vectorValueReaders,
                                        mask)
                                : "null",
                        property.afterValue != null
                                ? valueOf(
                                        BlockByteBuffer.wrap(property.afterValue),
                                        bigValueReader,
                                        vectorValueReaders,
                                        mask)
                                : "null"));
            }
        }
    }

    void appendNonInlineValuesToString(StringBuilder builder, Mask mask) {
        appendNonInlineRecordsToStringIfPresent(createdBigValueRecords, "+", builder, mask);
        appendNonInlineRecordsToStringIfPresent(deletedBigValueRecords, "-", builder, mask);
        appendNonInlineRecordsToStringIfPresent(createdVectorValueRecords, "+", builder, mask);
        appendNonInlineRecordsToStringIfPresent(deletedVectorValueRecords, "-", builder, mask);
    }

    private static void appendNonInlineRecordsToStringIfPresent(
            Iterable<? extends NonInlineValueRecord> nonInlineValueRecords,
            String type,
            StringBuilder result,
            Mask mask) {
        if (nonInlineValueRecords != null) {
            for (final NonInlineValueRecord record : nonInlineValueRecords) {
                result.append("%n  %s%s".formatted(type, record.toString(mask)));
            }
        }
    }

    protected void lockX1XDAndNonInlineValues(LockService.Client lockService, int lockType) {
        // Lock X1
        lockService.acquireNodeLock(nodeId, LockType.EXCLUSIVE);

        // Also lock XD if it's created or deleted (since that's an owner (X1)  change)
        if (xd != null && xdCreated) {
            for (int i = 0; i < xd.idSize; i++) {
                lockService.acquireCustomLock(lockType, xd.id + i, LockType.EXCLUSIVE);
            }
        } else if (deletedXdId != BlockConstants.NULL) {
            for (int i = 0; i < deletedXdSize; i++) {
                lockService.acquireCustomLock(lockType, deletedXdId + i, LockType.EXCLUSIVE);
            }
        }

        lockBigValues(lockService, createdBigValueRecords);
        lockBigValues(lockService, deletedBigValueRecords);
        lockVectorValues(lockService, createdVectorValueRecords);
        lockVectorValues(lockService, deletedVectorValueRecords);
    }

    protected void lockBigValues(LockService.Client lockService, List<BigPropertyValueRecord> bigValueRecords) {
        if (bigValueRecords == null || bigValueRecords.isEmpty()) {
            return;
        }
        for (var bigValueRecord : bigValueRecords) {
            int idSize = bigValueRecord.idSize();
            for (int i = 0; i < idSize; i++) {
                long id = bigValueRecord.id() + i;
                lockService.acquireCustomLock(RECOVERY_LOCK_TYPE_BIG_VALUE, id, LockType.EXCLUSIVE);
            }
        }
    }

    protected void lockVectorValues(
            LockService.Client lockService, List<VectorPropertyValueRecord> vectorValueRecords) {
        if (vectorValueRecords == null || vectorValueRecords.isEmpty()) {
            return;
        }
        for (var vectorValueRecord : vectorValueRecords) {
            lockService.acquireCustomLock(
                    RECOVERY_LOCK_TYPE_VECTOR_STORE, vectorValueRecord.idType().hashCode(), LockType.SHARED);
            lockService.acquireCustomLock(
                    RECOVERY_LOCK_TYPE_VECTOR_VALUE,
                    vectorValueRecord.vectorRecordId().hash(),
                    LockType.EXCLUSIVE);
        }
    }

    protected String logicalProperties(BlockByteBuffer propertiesBuffer, Mask mask) {
        var result = new StringBuilder();
        var bigValueReader = localBigValueReader();
        var vectorValueReaders = localVectorValueReaders();
        var properties = iterateProperties(propertiesBuffer);
        for (int i = 0; properties.next(); i++) {
            int key = properties.key();
            var value = valueOf(properties.valueBuffer(), bigValueReader, vectorValueReaders, mask);
            if (i > 0) {
                result.append(",");
            }
            result.append(format("%d=%s", key, value));
        }
        return result.toString();
    }

    private String valueOf(
            BlockByteBuffer valueBuffer,
            BigPropertyValueReader bigValueReader,
            VectorValueReaders vectorValueReaders,
            Mask mask) {
        final Value value = PropertyValueFormat.read(valueBuffer, null, null, null, null);
        return switch (value) {
            case VectorReadPointerValue vectorPointer -> readVectorPointer(vectorValueReaders, mask, vectorPointer);
            case BigPropertyReadPointerValue readPointer -> readBigValuePointer(bigValueReader, mask, readPointer);
            case VectorPointerArrayReadValue vectorPointerArray -> readVectorPointerArray(vectorPointerArray);
            default -> mask.lazyFilter(value::toString);
        };
    }

    private String readVectorPointerArray(VectorPointerArrayReadValue vectorPointerArray) {
        // The individual vector items will also be in this command as created vector records
        return String.format("VectorArray[%s]", Arrays.toString(vectorPointerArray.vectorIds()));
    }

    private String readBigValuePointer(
            BigPropertyValueReader bigValueReader, Mask mask, BigPropertyReadPointerValue readPointer) {
        try {
            final BlockReader reader = getPointerValueReader(bigValueReader, readPointer);
            if (reader == null) {
                return "<external big value pointer " + readPointer.pointer() + ">";
            }
            final Value bigValue = PropertyValueFormat.read(reader, null, null, null, null);
            return mask.lazyFilter(bigValue::toString);
        } catch (Exception e) {
            return "<external big value pointer " + readPointer.pointer() + " decode failure: " + e.getMessage() + ">";
        }
    }

    private String readVectorPointer(
            VectorValueReaders vectorValueReaders, Mask mask, VectorReadPointerValue vectorPointer) {
        try {
            final BlockReader reader = getPointerValueReader(vectorValueReaders, vectorPointer);
            if (reader == null) {
                return noValueVectorPointerString(vectorPointer, null);
            }

            if (!(PropertyValueFormat.readRawVector(vectorPointer.idType(), reader)
                    instanceof final VectorValue vectorValue)) {
                return noValueVectorPointerString(vectorPointer, "Invalid pointer value");
            }

            return "VectorPointer{%d, dimensions:%d, value:%s}"
                    .formatted(
                            vectorPointer.pointer(), vectorValue.dimensions(), mask.lazyFilter(vectorValue::toString));
        } catch (Exception e) {
            return noValueVectorPointerString(vectorPointer, e.getMessage());
        }
    }

    private static String noValueVectorPointerString(VectorReadPointerValue vectorPointer, String failure) {
        return "<external %d-d %s vector value pointer %d%s>"
                .formatted(
                        vectorPointer.idType().dimensions(),
                        vectorPointer.idType().coordinate(),
                        vectorPointer.pointer,
                        failure != null ? " decode failure: " + failure : "");
    }

    private BlockReader getPointerValueReader(
            BigPropertyValueReader bigValueReader, BigPropertyReadPointerValue pointer) throws IOException {
        try (var tempBuffer = new TrackedReusableBlockByteBuffer(memoryTracker)) {
            return bigValueReader.read(tempBuffer, BlockConstants.NULL, null, null, pointer.pointer());
        }
    }

    private BlockReader getPointerValueReader(VectorValueReaders vectorValueReaders, VectorReadPointerValue pointer) {
        final VectorPropertyValueRecord record = vectorValueReaders
                .readerFor(pointer.idType())
                .readWithoutOwnerCheck(pointer.pointer(), EmptyMemoryTracker.INSTANCE, null);
        return record != null ? record.buffer() : null;
    }

    /**
     * @param entityId entity ID
     * @param key property key ID
     * @param beforeValue value before this "change". Is null if added just now.
     * @param afterValue value after the "change". Is null if deleted just now.
     */
    public record HugeEntityProperty(long entityId, int key, byte[] beforeValue, byte[] afterValue)
            implements Comparable<X1XdCommand.HugeEntityProperty> {
        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (o == null || getClass() != o.getClass()) {
                return false;
            }
            var that = (HugeEntityProperty) o;
            return entityId == that.entityId
                    && key == that.key
                    && Arrays.equals(beforeValue, that.beforeValue)
                    && Arrays.equals(afterValue, that.afterValue);
        }

        @Override
        public int compareTo(HugeEntityProperty o) {
            var entityIdComparison = Long.compare(entityId, o.entityId);
            return entityIdComparison != 0 ? entityIdComparison : Integer.compare(key, o.key);
        }
    }

    public BigPropertyValueReader localBigValueReader() {
        return localBigValueReader(null);
    }

    /**
     * @return a {@link BigPropertyValueReader} which first looks at the big values inside this command,
     * and if not found there make the read in the provided {@code store}.
     */
    public BigPropertyValueReader localBigValueReader(BigPropertyValueStore store) {
        return new LocalBigValueReader(store, createdBigValueRecords, deletedBigValueRecords);
    }

    private static class LocalBigValueReader implements BigPropertyValueReader {
        private final BigPropertyValueStore store;
        private final Iterable<BigPropertyValueRecord> createdBigValueRecords;
        private final Iterable<BigPropertyValueRecord> deletedBigValueRecords;
        private final MutableLongObjectMap<BigPropertyValueRecord> records = LongObjectMaps.mutable.empty();

        LocalBigValueReader(
                BigPropertyValueStore store,
                Iterable<BigPropertyValueRecord> createdBigValueRecords,
                Iterable<BigPropertyValueRecord> deletedBigValueRecords) {
            this.store = store;
            this.createdBigValueRecords = createdBigValueRecords;
            this.deletedBigValueRecords = deletedBigValueRecords;
        }

        @Override
        public BlockByteBuffer read(
                TrackedReusableBlockByteBuffer reusedBuffer,
                long expectedOwnerId,
                EntityType expectedOwnerType,
                StoreCursors storeCursors,
                long startId)
                throws IOException {
            collect(createdBigValueRecords);
            collect(deletedBigValueRecords);

            final BigPropertyValueRecord firstRecord = records.get(startId);
            if (firstRecord != null) {
                return BigPropertyValueStore.read(firstRecord, records::get);
            }

            if (store == null) {
                return null;
            }

            return store.read(reusedBuffer, expectedOwnerId, expectedOwnerType, storeCursors, startId);
        }

        private void collect(Iterable<BigPropertyValueRecord> records) {
            if (records == null) {
                return;
            }

            for (final BigPropertyValueRecord record : records) {
                this.records.put(record.id(), record);
            }
        }

        @Override
        public boolean validate(
                long expectedOwnerId,
                EntityType expectedOwnerType,
                StoreCursors storeCursors,
                long startId,
                byte maskForFirstDataByte,
                byte valueForFirstDataByte) {
            throw new UnsupportedOperationException();
        }
    }

    public VectorValueReaders localVectorValueReaders() {
        return localVectorValueReaders(null);
    }

    /**
     * @return a {@link VectorValueReaders} which first looks at the vector values inside this command,
     * and if not found there make the read in the provided {@code store}.
     */
    public VectorValueReaders localVectorValueReaders(VectorValueReaders readers) {
        return new LocalVectorValueReaders(readers, createdVectorValueRecords, deletedVectorValueRecords);
    }

    private static class LocalVectorValueReaders implements VectorValueReaders {
        private final Map<VectorStoreIdType, VectorValueReader> localReaders = new HashMap<>();
        private final VectorValueReaders readers;
        private final Iterable<VectorPropertyValueRecord> createdVectorValueRecords;
        private final Iterable<VectorPropertyValueRecord> deletedVectorValueRecords;

        private LocalVectorValueReaders(
                VectorValueReaders readers,
                Iterable<VectorPropertyValueRecord> createdVectorValueRecords,
                Iterable<VectorPropertyValueRecord> deletedVectorValueRecords) {
            this.readers = readers;
            this.createdVectorValueRecords = createdVectorValueRecords;
            this.deletedVectorValueRecords = deletedVectorValueRecords;
        }

        @Override
        public VectorValueReader maybeReaderFor(Vector.CoordinateType coordinateType, int dimensions) {
            return maybeReaderFor(new VectorStoreIdType(coordinateType, dimensions));
        }

        @Override
        public VectorValueReader maybeReaderFor(VectorStoreIdType idType) {
            return localReaders.computeIfAbsent(
                    idType,
                    idType0 -> new LocalVectorValueReader(
                            idType0, readers, createdVectorValueRecords, deletedVectorValueRecords));
        }

        @Override
        public VectorValueReader readerFor(Vector.CoordinateType coordinateType, int dimensions) {
            return maybeReaderFor(coordinateType, dimensions);
        }

        @Override
        public VectorValueReader readerFor(VectorStoreIdType idType) {
            return maybeReaderFor(idType);
        }

        private static class LocalVectorValueReader implements VectorValueReader {
            private final VectorStoreIdType idType;
            private final VectorValueReader reader;
            private final Iterable<VectorPropertyValueRecord> createdVectorValueRecords;
            private final Iterable<VectorPropertyValueRecord> deletedVectorValueRecords;
            private final MutableLongObjectMap<VectorPropertyValueRecord> records = LongObjectMaps.mutable.empty();

            private LocalVectorValueReader(
                    VectorStoreIdType idType,
                    VectorValueReaders readers,
                    Iterable<VectorPropertyValueRecord> createdVectorValueRecords,
                    Iterable<VectorPropertyValueRecord> deletedVectorValueRecords) {
                this.idType = idType;
                this.reader = readers != null ? readers.maybeReaderFor(idType) : null;
                this.createdVectorValueRecords = createdVectorValueRecords;
                this.deletedVectorValueRecords = deletedVectorValueRecords;
            }

            @Override
            public VectorPropertyValueRecord read(
                    long id,
                    long expectedOwnerId,
                    EntityType expectedOwnerType,
                    MemoryTracker memoryTracker,
                    StoreCursors storeCursors)
                    throws IOException {
                collect(createdVectorValueRecords);
                collect(deletedVectorValueRecords);

                final VectorPropertyValueRecord record = records.get(id);
                if (record != null) {
                    return record;
                }

                if (reader == null) {
                    return null;
                }

                return reader.read(id, expectedOwnerId, expectedOwnerType, memoryTracker, storeCursors);
            }

            private void collect(Iterable<VectorPropertyValueRecord> records) {
                if (records == null) {
                    return;
                }

                for (final VectorPropertyValueRecord record : records) {
                    if (record.idType().equals(idType)) {
                        this.records.put(record.id(), record);
                    }
                }
            }

            @Override
            public boolean validate(
                    long id, long expectedOwnerId, EntityType expectedOwnerType, StoreCursors storeCursors) {
                throw new UnsupportedOperationException();
            }
        }
    }
}
