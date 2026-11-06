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

import static org.apache.commons.lang3.ArrayUtils.EMPTY_INT_ARRAY;
import static org.neo4j.internal.blockformat.Properties.MAX_INLINED_VALUE_SIZE;
import static org.neo4j.internal.blockformat.PropertyValueFormat.isReadPointerValue;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.function.Function;
import java.util.function.IntConsumer;
import org.eclipse.collections.api.IntIterable;
import org.eclipse.collections.api.block.procedure.primitive.IntObjectProcedure;
import org.eclipse.collections.api.iterator.IntIterator;
import org.eclipse.collections.api.list.primitive.MutableIntList;
import org.eclipse.collections.api.set.primitive.IntSet;
import org.neo4j.common.EntityType;
import org.neo4j.exceptions.InvalidArgumentException;
import org.neo4j.internal.blockformat.NonInlineStorageContext.NonInlineValueData;
import org.neo4j.internal.blockformat.NonInlineStorageContext.NonInlineValueStore;
import org.neo4j.internal.blockformat.PropertyValueFormat.ReadPointerValue;
import org.neo4j.internal.blockformat.PropertyValueFormat.VectorPointerArrayWriteValue;
import org.neo4j.internal.blockformat.PropertyValueFormat.WritePointerValue;
import org.neo4j.internal.blockformat.VectorPropertyValueRecord.VectorRecordId;
import org.neo4j.internal.blockformat.huge.HugeEntityStore;
import org.neo4j.internal.helpers.ArrayUtil;
import org.neo4j.internal.id.IdSequenceProvider;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.storageengine.api.PropertySelection;
import org.neo4j.storageengine.api.StorageProperty;
import org.neo4j.storageengine.api.cursor.StoreCursors;
import org.neo4j.util.VisibleForTesting;
import org.neo4j.values.AnyValueWriter;
import org.neo4j.values.storable.Value;
import org.neo4j.values.storable.Values;
import org.neo4j.values.storable.VectorArray;
import org.neo4j.values.storable.VectorValue;
import org.neo4j.values.utils.PrettyPrinter;

/**
 * Contains methods to manipulate a set of properties belonging to a node or a relationship and
 * to write that set of properties to one or more records.
 */
public class MutableProperties {
    // TODO validate the assumption that max value size is 30B, otherwise consider either going for 6b value size or
    //  lower max values size down to 31
    static final int SMALL_KEY_DELTA_THRESHOLD = (1 << Short.SIZE - Properties.NUM_PROPERTY_VALUE_SIZE_BITS) - 1;
    static final int SMALL_LENGTH_THRESHOLD = (1 << 6) - 1;
    static final PropertiesIterator NO_PROPERTIES = new ByteBufferPropertiesIterator(null);
    // A size for a buffer where a single inlined value is to be written into. This needs to be somewhat
    // larger than the max inlined size due to the slightly optimistic nature of the value writing code.
    // How large exactly? We should figure this out. TODO
    private static final int PESSIMISTIC_SINGLE_INLINED_VALUE_BUFFER_SIZE = 256;

    private final long ownerId;
    private final EntityType ownerType;
    private final List<Property> changes;
    private final int maxPropertySize;
    private int maxKey;

    public static MutableProperties empty(long ownerId, EntityType ownerType) {
        return empty(ownerId, ownerType, ArrayUtil.MAX_ARRAY_SIZE);
    }

    @VisibleForTesting
    static MutableProperties empty(long ownerId, EntityType ownerType, int maxPropertySize) {
        return new MutableProperties(ownerId, ownerType, new ArrayList<>(5), maxPropertySize);
    }

    private MutableProperties(long ownerId, EntityType ownerType, List<Property> changes, int maxPropertySize) {
        this.ownerId = ownerId;
        this.ownerType = ownerType;
        this.changes = changes;
        this.maxKey = -1;
        assert maxPropertySize >= 8192 : "maxPropertySize must be at least 8192";
        this.maxPropertySize = maxPropertySize;
    }

    static void updateEntityProperties(
            Iterable<StorageProperty> added, IntIterable removed, MutableProperties properties) {
        for (StorageProperty property : added) {
            assert property.value() != Values.NO_VALUE : "Null values not supported on entities";
            properties.addOrUpdate(property.propertyKeyId(), property.value());
        }
        for (IntIterator iter = removed.intIterator(); iter.hasNext(); ) {
            properties.remove(iter.next());
        }
    }

    static void updateEntityProperties(Iterable<Property> modifications, MutableProperties properties) {
        modifications.forEach(properties::insert);
    }

    static void extractPropertyChanges(
            PropertiesIterator before, PropertiesIterator after, int[] unchanged, PropertyChanges changes) {
        boolean hasBeforeProperty = before.next();
        boolean hasAfterProperty = after.next();
        int prevBeforeKey = -1;
        int prevAfterKey = -1;
        int unchangedIndex = 0;
        boolean doContinue = true;
        while (doContinue && (hasBeforeProperty || hasAfterProperty)) {
            int beforeKey = hasBeforeProperty ? before.key() : Integer.MAX_VALUE;
            int afterKey = hasAfterProperty ? after.key() : Integer.MAX_VALUE;

            assert !hasBeforeProperty || prevBeforeKey == -1 || prevBeforeKey <= beforeKey;
            assert !hasAfterProperty || prevAfterKey == -1 || prevAfterKey <= afterKey;
            prevBeforeKey = beforeKey;
            prevAfterKey = afterKey;

            if (beforeKey < afterKey) {
                doContinue = changes.removed(beforeKey);
                hasBeforeProperty = before.next();
            } else if (beforeKey > afterKey) {
                if (unchanged != null && unchangedIndex < unchanged.length && unchanged[unchangedIndex] == afterKey) {
                    doContinue = changes.unchanged(afterKey);
                    unchangedIndex++;
                } else {
                    doContinue = changes.added(afterKey);
                }
                hasAfterProperty = after.next();
            } else {
                assert hasBeforeProperty;
                assert hasAfterProperty;
                doContinue = changes.changed(afterKey);
                hasBeforeProperty = before.next();
                hasAfterProperty = after.next();
            }
        }
    }

    public sealed interface Property {
        int key();

        static boolean isDeleted(Property property) {
            return property instanceof DeletedProperty;
        }
    }

    /**
     * Represents a created/updated property with its new value.
     */
    record DecodedProperty(int key, Value value) implements Property {
        DecodedProperty {
            assert value != null && value != Values.NO_VALUE;
        }
    }

    record EncodedProperty(int key, BlockByteBuffer buffer) implements Property {
        EncodedProperty {
            assert buffer != null && buffer.hasRemaining();
        }
    }

    record DeletedProperty(int key) implements Property {}

    private static int buildPropertyKeyAndValueSize(int key, int valueSize) {
        assert valueSize <= MAX_INLINED_VALUE_SIZE : valueSize;
        return (key << Properties.NUM_PROPERTY_VALUE_SIZE_BITS) | valueSize;
    }

    private static void writePropertyKeyAndValueSize(
            BlockByteBuffer buffer, boolean smallKeys, int propertyKey, int valueSize) {
        if (smallKeys) {
            int carrier = buildPropertyKeyAndValueSize(propertyKey, valueSize);
            assert (carrier & ~0xFFFF) == 0 : carrier;
            buffer.putShort((short) carrier);
        } else {
            buffer.putInt(propertyKey);
            assert (valueSize & ~0xFF) == 0 : valueSize;
            buffer.put((byte) valueSize);
        }
    }

    private static boolean canHaveSmallLengthHeader(int numKeys) {
        return numKeys <= SMALL_LENGTH_THRESHOLD;
    }

    private static void writeKeysHeader(
            BlockByteBuffer buffer, int numKeys, boolean smallLengthHeader, boolean smallKeys, int baseKey) {
        // [esll,llll] ([blll,llll]) (4B base property key)
        // l: number of keys
        // e: extra length (numPropertyKeys) byte needed
        // s: small keys 0: small, 1: large
        // b: has base property key
        smallLengthHeader &= baseKey == 0;
        checkTooManyKeysForX1XD(numKeys, Properties.keySize(smallKeys), buffer, smallLengthHeader, baseKey);

        byte firstByte = (byte) (cutOff(numKeys, 6) | (smallKeys ? 0 : 0x40) | (smallLengthHeader ? 0 : 0x80));
        buffer.put(firstByte);
        if (!smallLengthHeader) {
            assert (numKeys & ~0x3FFF) == 0;
            byte secondByte = (byte) (numKeys >>> 6);
            assert (secondByte & 0x80) == 0;
            secondByte |= baseKey == 0 ? 0 : 0x80;
            buffer.put(secondByte);
            if (baseKey > 0) {
                buffer.putInt(baseKey);
            }
        }
    }

    /**
     * Returns true if there is any modifications to properties.
     */
    public boolean isEmpty() {
        return changes.isEmpty();
    }

    public static void visitProperties(BlockByteBuffer buffer, IntObjectProcedure<BlockByteBuffer> propertyConsumer) {
        PropertiesIterator propertiesIterator = iterateProperties(buffer);
        while (propertiesIterator.next()) {
            propertyConsumer.value(propertiesIterator.key(), propertiesIterator.valueBuffer());
        }
    }

    public static PropertiesIterator iterateProperties(BlockByteBuffer buffer) {
        return buffer != null ? new ByteBufferPropertiesIterator(buffer) : NO_PROPERTIES;
    }

    public static int[] collectKeySizeOffsets(BlockByteBuffer buffer) {
        if (buffer == null || buffer.limit() == 0) {
            return EMPTY_INT_ARRAY;
        }
        // Collect triples of (key, size, offset) for the existing properties
        int pos = buffer.position();
        long header = Properties.readKeysHeader(buffer);
        int numExistingKeys = Properties.numKeysFromKeysHeader(header);
        int[] existingTriples = new int[numExistingKeys * 3];
        boolean usedSmallKeys = Properties.smallKeysFromKeysHeader(header);
        int prevKey = Properties.baseKeyFromKeysHeader(header);
        int keySize = Properties.keySize(usedSmallKeys);
        int valueOffset = buffer.position() + numExistingKeys * keySize;
        for (int i = 0; i < numExistingKeys; i++) {
            long keyDeltaAndValueSize = Properties.readKeyAndValueSize(buffer, usedSmallKeys);
            int key = prevKey + Properties.keyOfKeyAndValueSize(keyDeltaAndValueSize);
            int size = Properties.valueSizeOfKeyAndValueSize(keyDeltaAndValueSize);
            existingTriples[i * 3] = key;
            existingTriples[(i * 3) + 1] = size;
            existingTriples[(i * 3) + 2] = valueOffset;
            valueOffset += size;
            prevKey = key;
        }
        buffer.position(pos);
        return existingTriples;
    }

    // For building up property header dynamically
    static class HeaderState {
        int numKeys;
        boolean largeKeys;
        private int prevKey;
        boolean smallLengthHeader;
        int keySize;

        void evalKey(int key) {
            numKeys++;
            largeKeys |= (key - prevKey) > SMALL_KEY_DELTA_THRESHOLD;
            prevKey = key;
        }

        void eval() {
            smallLengthHeader = canHaveSmallLengthHeader(numKeys);
            keySize = Properties.keySize(!largeKeys);
        }
    }

    private void deleteIfNonInline(
            byte[] buffer,
            int offset,
            int size,
            NonInlineStorageContext context,
            MemoryTracker memoryTracker,
            StoreCursors storeCursors,
            TrackedReusableBlockByteBuffer reusedBuffer) {
        BlockByteBuffer propertyBuffer = BlockByteBuffer.wrap(buffer, offset, size);
        if (isReadPointerValue(propertyBuffer)) {
            ReadPointerValue pointer = (ReadPointerValue) PropertyValueFormat.read(
                    ownerId,
                    ownerType,
                    propertyBuffer,
                    context.bigPropertyValueStore(),
                    context.vectorStores(),
                    storeCursors,
                    reusedBuffer);
            context.delete(pointer, memoryTracker);
        }
    }

    private int writePropertyValue(
            Property property,
            NonInlineStorageContext context,
            PropertyValueFormat format,
            BlockByteBuffer valueBuffer,
            long ownerId,
            EntityType ownerType,
            MemoryTracker memoryTracker,
            CursorContext cursorContext,
            IdSequenceProvider idSequenceProvider) {
        return switch (property) {
            // If the value is big, put into big property store and write a pointer value
            // instead in the property buffer.
            case final DecodedProperty prop ->
                writePropertyValuePotentiallyBig(
                        prop.value,
                        context,
                        format,
                        valueBuffer,
                        ownerId,
                        ownerType,
                        memoryTracker,
                        cursorContext,
                        idSequenceProvider);

            // If the value is already encoded write it into the property buffer.
            case final EncodedProperty prop -> {
                BlockByteBuffer buffer = prop.buffer;
                int initial = buffer.position();
                valueBuffer.put(buffer);
                yield buffer.position() - initial;
            }

            // In incremental import we use NO_VALUE to indicate a deletion, it does not reach the DB itself and will
            // always be inlined. This would otherwise be an illegal state.
            case final DeletedProperty ignored -> writePropertyValue(format, Values.NO_VALUE, valueBuffer);
        };
    }

    private int writePropertyValuePotentiallyBig(
            Value value,
            NonInlineStorageContext context,
            PropertyValueFormat format,
            BlockByteBuffer valueBuffer,
            long ownerId,
            EntityType ownerType,
            MemoryTracker memoryTracker,
            CursorContext cursorContext,
            IdSequenceProvider idSequenceProvider) {
        if (value instanceof VectorArray vectorArray) {
            value = convertVectorArrayToVectorPointerArray(
                    vectorArray, context, format, memoryTracker, cursorContext, idSequenceProvider);
        }

        // TODO we could have a cheaper best/worst estimator that could return YES for primitive types and only for
        //  strings/arrays to more heavy estimation
        long worstCaseSize = format.worstCaseSize(value);
        long bestCaseSize = format.bestCaseSize(value);

        BlockByteBuffer serializedValue;
        if (!format.neverInline(value) && bestCaseSize <= MAX_INLINED_VALUE_SIZE) {
            if (worstCaseSize <= MAX_INLINED_VALUE_SIZE) {
                // This value definitely can be inlined, serialize directly to the value buffer
                return writePropertyValue(format, value, valueBuffer);
            } else {
                // This value could potentially be inlined. Try to encode it and evaluate afterwards
                int positionBeforeTryWrite = valueBuffer.position();
                // Best case is <= MAX_INLINED_VALUE_SIZE. We assume here that, even in the worst case,
                // the value will fit into `valueBuffer`, and that it will be smaller than maxPropertySize.
                int size = writePropertyValue(format, value, valueBuffer);
                if (size <= MAX_INLINED_VALUE_SIZE) {
                    // This value could be inlined
                    return size;
                }
                // We tried to inline this value, but it didn't fit. Take the serialized bytes and copy to a big
                // value buffer
                int capacity = valueBuffer.position() - positionBeforeTryWrite;
                memoryTracker.allocateHeap(capacity);
                serializedValue = BlockByteBuffer.allocate(capacity);
                serializedValue.put(valueBuffer.array(), positionBeforeTryWrite, serializedValue.limit());
                valueBuffer.position(positionBeforeTryWrite);
            }
        } else {
            // This value definitely cannot be inlined.
            // Serialize it to a separate buffer to be put in the relevant store

            // Different cases depending on if the property is too big to be stored at all.
            if (bestCaseSize <= maxPropertySize) {
                if (worstCaseSize <= maxPropertySize) {
                    // just write, it'll fit
                    memoryTracker.allocateHeap(worstCaseSize);
                    serializedValue = BlockByteBuffer.allocate((int) worstCaseSize);
                    format.prepare(serializedValue);
                    value.writeTo(format);
                } else {
                    // might fit, let's try and catch if it is too big
                    memoryTracker.allocateHeap(maxPropertySize);
                    serializedValue = BlockByteBuffer.allocate(maxPropertySize);
                    format.prepare(serializedValue);
                    try {
                        value.writeTo(format);
                    } catch (BufferFullException e) {
                        PrettyPrinter prettyPrinter = new PrettyPrinter("\"", AnyValueWriter.EntityMode.FULL, 100);
                        value.writeTo(prettyPrinter);
                        throw InvalidArgumentException.propertyValueTooBig(
                                value.getTypeName(), maxPropertySize, prettyPrinter.value());
                    }
                }
            } else {
                // We know for sure this will be too big, no need to try encoding it.
                PrettyPrinter prettyPrinter = new PrettyPrinter("\"", AnyValueWriter.EntityMode.FULL, 100);
                value.writeTo(prettyPrinter);
                throw InvalidArgumentException.propertyValueTooBig(
                        value.getTypeName(), maxPropertySize, prettyPrinter.value());
            }
        }

        serializedValue.flip();

        final NonInlineValueStore store = context.storeForValue(value);
        // store takes ownership of serializedValue, thus no `releaseHeap` here.
        final NonInlineValueData data =
                store.allocate(ownerId, ownerType, serializedValue, idSequenceProvider, cursorContext, memoryTracker);
        context.create(data);
        final WritePointerValue pointer = format.createPointerForStore(store, data.id());
        return writePropertyValue(format, pointer, valueBuffer);
    }

    /**
     * {@link VectorArray} is a special type of property, because it involves its own indirection.
     * When encoding a vector array we can't just send the vectors to {@link PropertyValueFormat} because it cannot
     * be responsible for allocating IDs for the individual vectors in the array. Therefore, we need to
     * do this conversion on this level and send an internal {@link VectorPointerArrayWriteValue}, contining the pointers,
     * down to {@link PropertyValueFormat} instead.
     * @param vectorArray the actual array of vectors from the user.
     * @param context for tracking allocation/de-allocation of records.
     * @param format {@link PropertyValueFormat} for encoding of the individual vectors.
     * @param memoryTracker for tracking memory.
     * @param cursorContext context for cursor tracking.
     * @param idSequenceProvider provides ID allocation for the vectors.
     * @return the converted {@link VectorPointerArrayWriteValue} that can be sent down to {@link PropertyValueFormat}.
     */
    private VectorPointerArrayWriteValue convertVectorArrayToVectorPointerArray(
            VectorArray vectorArray,
            NonInlineStorageContext context,
            PropertyValueFormat format,
            MemoryTracker memoryTracker,
            CursorContext cursorContext,
            IdSequenceProvider idSequenceProvider) {
        int length = vectorArray.intSize();
        VectorRecordId[] ids = new VectorRecordId[length];
        for (int i = 0; i < length; i++) {
            VectorValue vector = vectorArray.value(i);
            long worstCaseSize = format.worstCaseSize(vector);
            memoryTracker.allocateHeap(worstCaseSize);
            BlockByteBuffer vectorBuffer = BlockByteBuffer.allocate((int) worstCaseSize);
            format.prepare(vectorBuffer);
            vector.writeTo(format);
            NonInlineValueStore store = context.storeForValue(vector);
            NonInlineValueData data =
                    store.allocate(ownerId, ownerType, vectorBuffer, idSequenceProvider, cursorContext, memoryTracker);
            context.create(data);
            ids[i] = new VectorRecordId(((VectorPropertyValueRecord) data).idType(), data.id());
        }
        return new VectorPointerArrayWriteValue(ids);
    }

    private static int writePropertyValue(PropertyValueFormat format, Value v, BlockByteBuffer to) {
        int pos = to.position();
        format.prepare(to);
        v.writeTo(format);
        return to.position() - pos;
    }

    static void removeAll(
            long ownerId,
            EntityType ownerType,
            BlockByteBuffer buffer,
            MutableIntList removed,
            NonInlineStorageContext context,
            StoreCursors storeCursors,
            MemoryTracker memoryTracker,
            boolean deleteNonInlineValues,
            TrackedReusableBlockByteBuffer reusedBuffer) {
        int[] keySizeOffsetTriplets = collectKeySizeOffsets(buffer);
        for (int i = 0; i < keySizeOffsetTriplets.length; ) {
            int key = keySizeOffsetTriplets[i++];
            int size = keySizeOffsetTriplets[i++];
            int offset = keySizeOffsetTriplets[i++];

            if (deleteNonInlineValues) {
                BlockByteBuffer valueBuffer = BlockByteBuffer.wrap(buffer.array(), buffer.arrayOffset() + offset, size);
                if (isReadPointerValue(valueBuffer)) {
                    ReadPointerValue pointer = (ReadPointerValue) PropertyValueFormat.read(
                            ownerId,
                            ownerType,
                            valueBuffer,
                            context.bigPropertyValueStore(),
                            context.vectorStores(),
                            storeCursors,
                            reusedBuffer);
                    context.delete(pointer, memoryTracker);
                }
            }
            removed.add(key);
        }
    }

    /**
     * Encodes the properties in the 'in' buffer that has a matching key
     * in the filter into the 'out' buffer.
     */
    static boolean filter(BlockByteBuffer in, IntSet filter, BlockByteBuffer out) {
        // Existing properties on the form of (key, size, offset) triplets
        int[] keySizeOffsets = collectKeySizeOffsets(in);
        int numKeys = keySizeOffsets.length / 3;
        if (numKeys == 0) {
            return false;
        }

        HeaderState header = new HeaderState();
        // Check key sizes
        for (int i = 0; i < numKeys; i++) {
            int key = keySizeOffsets[i * 3];
            if (filter.contains(key)) {
                header.evalKey(key);
            }
        }
        header.eval();
        if (header.numKeys == 0) {
            return false;
        }

        writeKeysHeader(out, header.numKeys, header.smallLengthHeader, !header.largeKeys, 0);
        BlockByteBuffer valueBuffer =
                BlockByteBuffer.wrap(out.array()).position(out.position() + (header.keySize * header.numKeys));
        int prevKey = 0;
        for (int i = 0; i < numKeys * 3; ) {
            int key = keySizeOffsets[i++];
            int size = keySizeOffsets[i++];
            int offset = keySizeOffsets[i++];
            if (filter.contains(key)) {
                // Write key id and value size in the header
                writePropertyKeyAndValueSize(out, !header.largeKeys, key - prevKey, size);
                prevKey = key;
                // Copy the property value from the input buffer
                valueBuffer.put(in.array(), in.arrayOffset() + offset, size);
            }
        }
        out.position(valueBuffer.position());
        return true;
    }

    static boolean write(HugeEntityStore.HugeProperties properties, BlockByteBuffer out) {
        return writeBlock(
                new BlockEntries() {
                    @Override
                    public int count() {
                        return properties.keys().length;
                    }

                    @Override
                    public int key(int index) {
                        return properties.keys()[index];
                    }

                    @Override
                    public int valueSize(int index) {
                        return properties.rawValues()[index].limit();
                    }

                    @Override
                    public void writeValue(int index, BlockByteBuffer valueOut) {
                        BlockByteBuffer value = properties.rawValues()[index];
                        valueOut.put(value.array(), value.arrayOffset(), value.limit());
                    }
                },
                out);
    }

    /** Already encoded properties, in ascending key order. */
    public interface BlockEntries {
        int count();

        int key(int index);

        /** At most {@link Properties#MAX_INLINED_VALUE_SIZE}. */
        int valueSize(int index);

        /** Appends exactly {@link #valueSize} bytes. */
        void writeValue(int index, BlockByteBuffer out);
    }

    /**
     * Writes a property block at {@code out}'s position.
     *
     * @return false, having written nothing, when there are no entries.
     */
    public static boolean writeBlock(BlockEntries entries, BlockByteBuffer out) {
        int numKeys = entries.count();
        if (numKeys == 0) {
            return false;
        }
        HeaderState header = new HeaderState();
        for (int i = 0; i < numKeys; i++) {
            header.evalKey(entries.key(i));
        }
        header.eval();
        writeKeysHeader(out, header.numKeys, header.smallLengthHeader, !header.largeKeys, 0);
        BlockByteBuffer valueBuffer =
                BlockByteBuffer.wrap(out.array()).position(out.position() + (header.keySize * header.numKeys));
        int prevKey = 0;
        for (int i = 0; i < numKeys; i++) {
            int key = entries.key(i);
            int size = entries.valueSize(i);
            writePropertyKeyAndValueSize(out, !header.largeKeys, key - prevKey, size);
            prevKey = key;
            int valueStart = valueBuffer.position();
            entries.writeValue(i, valueBuffer);
            assert valueBuffer.position() - valueStart == size
                    : "Value %d wrote %d bytes, not %d".formatted(i, valueBuffer.position() - valueStart, size);
        }
        out.position(valueBuffer.position());
        return true;
    }

    public void create(
            BlockByteBuffer after,
            NonInlineStorageContext context,
            MemoryTracker memoryTracker,
            CursorContext cursorContext,
            IdSequenceProvider idSequenceProvider,
            GraphUpdates.VersionCustomizations versionCustomizations) {
        // Determine if we can use small keys and small length header in the header
        HeaderState header = new HeaderState();
        for (Property prop : changes) {
            header.evalKey(prop.key());
        }
        header.eval();
        if (header.numKeys == 0) {
            return;
        }
        writeKeysHeader(after, header.numKeys, header.smallLengthHeader, !header.largeKeys, 0);
        int totalSizeOfKeys = header.keySize * header.numKeys;
        int valuesStartPosition = after.position() + totalSizeOfKeys;
        if (valuesStartPosition >= after.capacity()) {
            throw new BufferFullException("Not enough space to write keys");
        }
        BlockByteBuffer valueBuffer = BlockByteBuffer.wrap(after.array()).position(valuesStartPosition);
        int prevKey = 0;
        PropertyValueFormat format = new PropertyValueFormat(ownerId, ownerType, versionCustomizations);
        for (Property prop : changes) {
            final int key = prop.key();
            writeAddedProperty(
                    prop,
                    key - prevKey,
                    header,
                    after,
                    valueBuffer,
                    context,
                    format,
                    ownerId,
                    ownerType,
                    memoryTracker,
                    cursorContext,
                    idSequenceProvider);
            prevKey = key;
        }
        // Make sure that the after buffer is positioned after the last value
        after.position(valueBuffer.position());
    }

    private static void checkTooManyKeysForX1XD(
            int numKeys, int keySize, BlockByteBuffer targetBuffer, boolean smallLengthHeader, int baseKey) {
        if (numKeys > 0x1FFF) {
            throw new BufferFullException("Number of properties " + numKeys + " is too large for X1/XD");
        }
        int headerSize = 1 + (smallLengthHeader ? 0 : 1) + (baseKey > 0 ? Integer.BYTES : 0);
        if (headerSize + numKeys * keySize > targetBuffer.remaining()) {
            throw new BufferFullException(
                    "Property key data numKeys:" + numKeys + ", keySize:" + keySize + " is too large for X1/XD");
        }
    }

    private void writeAddedProperty(
            Property property,
            int deltaKey,
            HeaderState header,
            BlockByteBuffer headerBuffer,
            BlockByteBuffer valueBuffer,
            NonInlineStorageContext context,
            PropertyValueFormat format,
            long ownerId,
            EntityType ownerType,
            MemoryTracker memoryTracker,
            CursorContext cursorContext,
            IdSequenceProvider idSequenceProvider) {
        final int key = property.key();
        if (key < 0) {
            throw new IllegalArgumentException("Illegal property key token ID " + key);
        }

        final int size = writePropertyValue(
                property,
                context,
                format,
                valueBuffer,
                ownerId,
                ownerType,
                memoryTracker,
                cursorContext,
                idSequenceProvider);

        // Write key id and value size in the header
        writePropertyKeyAndValueSize(headerBuffer, !header.largeKeys, deltaKey, size);
    }

    void merge(
            BlockByteBuffer before,
            BlockByteBuffer after,
            MutableIntList unchanged,
            MutableIntList changed,
            MutableIntList changedIdentical,
            boolean lenient,
            GraphUpdates.SerializationContext serializationContext,
            NonInlineStorageContext nonInlineStorageContext) {
        // Existing properties on the form of (key, size, offset) triplets
        int[] existingTriplets = collectKeySizeOffsets(before);

        // Determine if we can use small keys and small length header in the new header
        HeaderState header = new HeaderState();
        merger(existingTriplets, changes, lenient, new MergeVisitor() {
            @Override
            public void unmodified(int key, int size, int offset, int deltaKey) {
                header.evalKey(key);
            }

            @Override
            public void updated(Property property, int beforeSize, int beforeOffset, int deltaKey) {
                header.evalKey(property.key());
            }

            @Override
            public void added(Property property, int deltaKey) {
                header.evalKey(property.key());
            }

            @Override
            public void removed(int key, int size, int offset) {}
        });
        header.eval();

        // Write the merged header and values
        // Even when there are no keys we need to do a full merge to detect deleted big properties
        if (header.numKeys > 0) {
            writeKeysHeader(after, header.numKeys, header.smallLengthHeader, !header.largeKeys, 0);
        }
        BlockByteBuffer valueBuffer =
                BlockByteBuffer.wrap(after.array()).position(after.position() + (header.keySize * header.numKeys));
        TrackedReusableBlockByteBuffer reusableBlockByteBuffer =
                new TrackedReusableBlockByteBuffer(serializationContext.memoryTracker());
        GraphUpdates.VersionCustomizations versionCustomizations =
                serializationContext.serialization().versionCustomizations();

        PropertyValueFormat format = new PropertyValueFormat(
                ownerId, ownerType, serializationContext.serialization().versionCustomizations());
        merger(existingTriplets, changes, lenient, new MergeVisitor() {
            @Override
            public void unmodified(int key, int size, int offset, int deltaKey) {
                writePropertyKeyAndValueSize(after, !header.largeKeys, deltaKey, size);
                valueBuffer.put(before.array(), before.arrayOffset() + offset, size);
                unchanged.add(key);
            }

            @Override
            public void updated(Property property, int beforeSize, int beforeOffset, int deltaKey) {
                if (versionCustomizations.supportsIdenticalPropertyValueTracking()
                        && propertyValueUnchanged(
                                before,
                                beforeOffset,
                                beforeSize,
                                property,
                                nonInlineStorageContext,
                                serializationContext.storeCursors(),
                                reusableBlockByteBuffer,
                                serializationContext.memoryTracker())) {
                    writePropertyKeyAndValueSize(after, !header.largeKeys, deltaKey, beforeSize);
                    valueBuffer.put(before.array(), before.arrayOffset() + beforeOffset, beforeSize);
                    unchanged.add(property.key());
                    changedIdentical.add(property.key());
                } else {
                    // Make sure that previous value is removed from big value store, or vector store
                    deleteIfNonInline(
                            before.array(),
                            before.arrayOffset() + beforeOffset,
                            beforeSize,
                            nonInlineStorageContext,
                            serializationContext.memoryTracker(),
                            serializationContext.storeCursors(),
                            serializationContext.reusedBuffer());
                    final int size = writePropertyValue(
                            property,
                            nonInlineStorageContext,
                            format,
                            valueBuffer,
                            ownerId,
                            ownerType,
                            serializationContext.memoryTracker(),
                            serializationContext.cursorContext(),
                            serializationContext.idSequenceProvider());
                    writePropertyKeyAndValueSize(after, !header.largeKeys, deltaKey, size);
                    changed.add(property.key());
                }
            }

            @Override
            public void added(Property property, int deltaKey) {
                writeAddedProperty(
                        property,
                        deltaKey,
                        header,
                        after,
                        valueBuffer,
                        nonInlineStorageContext,
                        format,
                        ownerId,
                        ownerType,
                        serializationContext.memoryTracker(),
                        serializationContext.cursorContext(),
                        serializationContext.idSequenceProvider());
                changed.add(property.key());
            }

            @Override
            public void removed(int key, int size, int offset) {
                deleteIfNonInline(
                        before.array(),
                        before.arrayOffset() + offset,
                        size,
                        nonInlineStorageContext,
                        serializationContext.memoryTracker(),
                        serializationContext.storeCursors(),
                        serializationContext.reusedBuffer());
                changed.add(key);
            }
        });
        // Make sure that the after buffer is positioned after the last value
        after.position(valueBuffer.position());
    }

    /**
     * For a new or existing entity, go through all its properties and tell the command to create them as
     * "huge" properties for this entity.
     */
    public void moveToHuge(
            BlockByteBuffer before,
            NonInlineStorageContext context,
            HugePropertyCommandDataConsumer commandDataConsumer,
            IntConsumer unchanged,
            IntConsumer changed,
            MemoryTracker memoryTracker,
            boolean lenient,
            CursorContext cursorContext,
            IdSequenceProvider idSequenceProvider,
            GraphUpdates.VersionCustomizations versionCustomizations,
            StoreCursors storeCursors,
            TrackedReusableBlockByteBuffer reusedBuffer) {
        merger(collectKeySizeOffsets(before), changes, lenient, new MergeVisitor() {

            @Override
            public void unmodified(int key, int size, int offset, int deltaKey) {
                commandDataConsumer.accept(key, null, beforeValueArray(offset, size));
                unchanged.accept(key);
            }

            private byte[] beforeValueArray(int offset, int size) {
                int from = before.arrayOffset() + offset;
                return Arrays.copyOfRange(before.array(), from, from + size);
            }

            @Override
            public void updated(Property property, int beforeSize, int beforeOffset, int deltaKey) {
                // Make sure that previous value is removed from big value store, or vector store
                deleteIfNonInline(
                        before.array(),
                        before.arrayOffset() + beforeOffset,
                        beforeSize,
                        context,
                        memoryTracker,
                        storeCursors,
                        reusedBuffer);
                final int key = property.key();
                commandDataConsumer.accept(
                        key,
                        null,
                        encodeValueAsArray(
                                property,
                                context,
                                memoryTracker,
                                cursorContext,
                                idSequenceProvider,
                                versionCustomizations));
                changed.accept(key);
            }

            @Override
            public void added(Property property, int deltaKey) {
                final int key = property.key();
                commandDataConsumer.accept(
                        key,
                        null,
                        encodeValueAsArray(
                                property,
                                context,
                                memoryTracker,
                                cursorContext,
                                idSequenceProvider,
                                versionCustomizations));
                changed.accept(key);
            }

            @Override
            public void removed(int key, int size, int offset) {
                deleteIfNonInline(
                        before.array(),
                        before.arrayOffset() + offset,
                        size,
                        context,
                        memoryTracker,
                        storeCursors,
                        reusedBuffer);
                changed.accept(key);
            }
        });
    }

    private byte[] encodeValueAsArray(
            Property property,
            NonInlineStorageContext context,
            MemoryTracker memoryTracker,
            CursorContext cursorContext,
            IdSequenceProvider idSequenceProvider,
            GraphUpdates.VersionCustomizations versionCustomizations) {
        try (MemoryTracker scopedMemoryTracker = memoryTracker.getScopedMemoryTracker()) {
            BlockByteBuffer valueBuffer =
                    switch (property) {
                        case final DecodedProperty prop -> {
                            scopedMemoryTracker.allocateHeap(PESSIMISTIC_SINGLE_INLINED_VALUE_BUFFER_SIZE);
                            BlockByteBuffer buffer =
                                    BlockByteBuffer.allocate(PESSIMISTIC_SINGLE_INLINED_VALUE_BUFFER_SIZE);
                            writePropertyValuePotentiallyBig(
                                    prop.value,
                                    context,
                                    new PropertyValueFormat(ownerId, ownerType, versionCustomizations),
                                    buffer,
                                    ownerId,
                                    ownerType,
                                    scopedMemoryTracker,
                                    cursorContext,
                                    idSequenceProvider);
                            yield buffer.flip();
                        }

                        case final EncodedProperty prop -> prop.buffer;

                        case final DeletedProperty ignored ->
                            throw new IllegalStateException("Cannot write a deleted property");
                    };

            int offset = valueBuffer.arrayOffset();
            memoryTracker.allocateHeap(valueBuffer.remaining());
            return Arrays.copyOfRange(
                    valueBuffer.array(), offset + valueBuffer.position(), offset + valueBuffer.limit());
        }
    }

    /**
     * For an existing node, merge property changes into "huge" updates in the command.
     */
    void mergeHuge(
            long entityId,
            EntityType entityType,
            HugePropertyCommandDataConsumer commandDataConsumer,
            MutableIntList unchangedProperties,
            MutableIntList changedProperties,
            MutableIntList changedIdenticalProperties,
            boolean lenient,
            GraphUpdates.SerializationContext serializationContext,
            NonInlineStorageContext nonInlineStorageContext) {
        HugeEntityStore hugeStore = serializationContext.stores().hugeEntityStore;
        MemoryTracker memoryTracker = serializationContext.memoryTracker();
        StoreCursors storeCursors = serializationContext.storeCursors();
        CursorContext cursorContext = serializationContext.cursorContext();
        IdSequenceProvider idSequenceProvider = serializationContext.idSequenceProvider();
        GraphUpdates.VersionCustomizations versionCustomizations =
                serializationContext.serialization().versionCustomizations();

        TrackedReusableBlockByteBuffer reusableBlockByteBuffer = new TrackedReusableBlockByteBuffer(memoryTracker);

        // TODO better would be to figure out relevant properties from schema cache _before_ doing this
        //  so that we don't have to read all the existing keys, although it may not make much difference
        //  unless there are thousands and thousands of properties on this node
        int[] existingKeys = hugeStore
                .readProperties(
                        entityId,
                        entityType,
                        PropertySelection.ALL_PROPERTY_KEYS,
                        storeCursors,
                        cursorContext,
                        true,
                        reusableBlockByteBuffer)
                .keys();
        int[] addedOrUpdatedKeys = changes.stream().mapToInt(Property::key).toArray();
        HugeEntityStore.HugeProperties matchingValues = hugeStore.readProperties(
                entityId,
                entityType,
                PropertySelection.selection(addedOrUpdatedKeys),
                storeCursors,
                cursorContext,
                true,
                reusableBlockByteBuffer);
        int existingIdx = 0;
        int matchingIdx = 0;
        // Merge the changes with the existing properties
        for (Property property : changes) {
            final int key = property.key();
            // Skip over the existing keys that haven't changed
            while (existingIdx < existingKeys.length && existingKeys[existingIdx] < key) {
                unchangedProperties.add(existingKeys[existingIdx++]);
            }
            if (matchingIdx < matchingValues.keys().length && matchingValues.keys()[matchingIdx] == key) {
                // Here's an updated or removed value, first remove the old big value / vector
                Value beforeValue = matchingValues.values()[matchingIdx];
                if (versionCustomizations.supportsIdenticalPropertyValueTracking()
                        && propertyValueUnchanged(beforeValue, property, memoryTracker)) {
                    unchangedProperties.add(key);
                    changedIdenticalProperties.add(key);
                    if (existingIdx < existingKeys.length && existingKeys[existingIdx] == key) {
                        existingIdx++;
                    }
                    matchingIdx++;
                } else {
                    if (beforeValue instanceof final ReadPointerValue pointer) {
                        nonInlineStorageContext.delete(pointer, memoryTracker);
                    }

                    if (existingIdx < existingKeys.length && existingKeys[existingIdx] == key) {
                        if (Property.isDeleted(property)) {
                            // Deleted
                            commandDataConsumer.accept(key, matchingValues.rawValues()[matchingIdx].array(), null);
                        } else {
                            // Updated
                            commandDataConsumer.accept(
                                    key,
                                    matchingValues.rawValues()[matchingIdx].array(),
                                    encodeValueAsArray(
                                            property,
                                            nonInlineStorageContext,
                                            memoryTracker,
                                            cursorContext,
                                            idSequenceProvider,
                                            serializationContext.serialization().versionCustomizations()));
                        }
                        existingIdx++;
                    }
                    matchingIdx++;
                    changedProperties.add(key);
                }
            } else {
                boolean deleted = Property.isDeleted(property);
                assert lenient || !deleted : "Trying to remove a property with key:" + key + " that doesn't exist";
                if (!deleted) {
                    commandDataConsumer.accept(
                            key,
                            null,
                            encodeValueAsArray(
                                    property,
                                    nonInlineStorageContext,
                                    memoryTracker,
                                    cursorContext,
                                    idSequenceProvider,
                                    serializationContext.serialization().versionCustomizations()));
                    changedProperties.add(key);
                }
            }
        }
        // Add the rest of the unchanged property keys
        while (existingIdx < existingKeys.length) {
            unchangedProperties.add(existingKeys[existingIdx++]);
        }
    }

    private static boolean propertyValueUnchanged(
            BlockByteBuffer before,
            int beforeOffset,
            int beforeSize,
            Property after,
            NonInlineStorageContext context,
            StoreCursors storeCursors,
            TrackedReusableBlockByteBuffer reusableBuffer,
            MemoryTracker memoryTracker) {
        int beforePos = before.position();
        try {
            return switch (after) {
                case DecodedProperty decodedProperty -> {
                    Value beforeValue = PropertyValueFormat.ensureEagerlyRead(
                            PropertyValueFormat.read(
                                    before.position(beforeOffset),
                                    context.bigPropertyValueStore(),
                                    context.vectorStores(),
                                    storeCursors,
                                    reusableBuffer),
                            memoryTracker);
                    yield beforeValue.isSameValueTypeAs(decodedProperty.value())
                            && beforeValue.equals(decodedProperty.value());
                }
                case EncodedProperty encodedProperty -> {
                    boolean beforeIsPointer = PropertyValueFormat.isPointerValue(before.position(beforeOffset));
                    boolean afterIsPointer = PropertyValueFormat.isPointerValue(encodedProperty.buffer);
                    if (beforeIsPointer || afterIsPointer) {
                        if (beforeIsPointer && afterIsPointer) {
                            int afterPos = encodedProperty.buffer.position();
                            try {
                                Value beforeValue = PropertyValueFormat.ensureEagerlyRead(
                                        PropertyValueFormat.read(
                                                before.position(beforeOffset),
                                                context.bigPropertyValueStore(),
                                                context.vectorStores(),
                                                storeCursors,
                                                reusableBuffer),
                                        memoryTracker);
                                Value afterValue = PropertyValueFormat.ensureEagerlyRead(
                                        PropertyValueFormat.read(
                                                encodedProperty.buffer,
                                                context.bigPropertyValueStore(),
                                                context.vectorStores(),
                                                storeCursors,
                                                reusableBuffer),
                                        memoryTracker);
                                yield beforeValue.isSameValueTypeAs(afterValue) && beforeValue.equals(afterValue);
                            } finally {
                                encodedProperty.buffer.position(afterPos);
                            }
                        } else {
                            yield false;
                        }
                    } else {
                        yield Arrays.equals(
                                before.array(),
                                before.arrayOffset() + beforeOffset,
                                before.arrayOffset() + beforeOffset + beforeSize,
                                encodedProperty.buffer.array(),
                                encodedProperty.buffer.arrayOffset(),
                                encodedProperty.buffer.arrayOffset()
                                        + encodedProperty.buffer().limit());
                    }
                }
                case DeletedProperty deletedProperty -> false;
            };
        } finally {
            before.position(beforePos);
        }
    }

    private static boolean propertyValueUnchanged(Value before, Property after, MemoryTracker memoryTracker) {
        if (after instanceof DecodedProperty dp) {
            before = PropertyValueFormat.ensureEagerlyRead(before, memoryTracker);
            return before.isSameValueTypeAs(dp.value()) && before.equals(dp.value());
        }
        return false;
    }

    static void merger(int[] existingTriples, List<Property> listOfUpdates, boolean lenient, MergeVisitor visitor) {
        Property updatedProperty = null;
        Iterator<Property> updates = listOfUpdates.iterator();
        int numExisting = existingTriples.length / 3;
        int prevKey = 0;
        for (int i = 0; i < numExisting; i++) {
            int baseTriplesIndex = i * 3;
            int key = existingTriples[baseTriplesIndex];
            int size = existingTriples[baseTriplesIndex + 1];
            int offset = existingTriples[baseTriplesIndex + 2];

            // Fetch next updated property if there is any
            if (updatedProperty == null && updates.hasNext()) {
                updatedProperty = updates.next();
            }

            // Updated properties with keys lower than current existing key have been added.
            while (updatedProperty != null && updatedProperty.key() < key) {
                prevKey = mergeNewProperty(updatedProperty, lenient, visitor, prevKey);
                updatedProperty = updates.hasNext() ? updates.next() : null;
            }

            // Value for existing key has been updated
            if (updatedProperty != null && updatedProperty.key() == key) {
                if (!Property.isDeleted(updatedProperty)) {
                    visitor.updated(updatedProperty, size, offset, key - prevKey);
                    prevKey = key;
                } else {
                    visitor.removed(key, size, offset);
                }
                updatedProperty = null;
            } else {
                visitor.unmodified(key, size, offset, key - prevKey);
                prevKey = key;
            }
        }

        // Properties with keys larger than the last existing
        if (updatedProperty == null && updates.hasNext()) {
            updatedProperty = updates.next();
        }
        while (updatedProperty != null) {
            prevKey = mergeNewProperty(updatedProperty, lenient, visitor, prevKey);
            updatedProperty = updates.hasNext() ? updates.next() : null;
        }
    }

    /**
     * Merge a new property into the existing properties, basically by calling {@link MergeVisitor#added(Property, int)}
     * and updating the prevKey to the new key. Typically, this shouldn't accept deleted properties because
     * the correctness of updates should be guaranteed by the caller/higher levels of the stack. However, in the vein
     * of being resilient, deleted properties are ignored - but guarded with an assertion.
     *
     * @param property the new property to merge (i.e. this entity doesn't already have it).
     * @param lenient whether to be extra lenient in the form of assertions for unsanitized data
     * e.g., trying to delete a property that doesn't exist.
     * @param visitor the visitor to call when a property is added.
     * @param prevKey key of the previous property.
     * @return the key of the new property, if it was added, otherwise the unchanged {@code prevKey} value.
     */
    private static int mergeNewProperty(Property property, boolean lenient, MergeVisitor visitor, int prevKey) {
        boolean deleted = Property.isDeleted(property);
        int key = property.key();
        assert lenient || !deleted : "Trying to remove a property with key:" + key + " that doesn't exist";
        if (!deleted) {
            visitor.added(property, key - prevKey);
            prevKey = key;
        }
        return prevKey;
    }

    private static boolean isSorted(List<Property> properties) {
        Property previous = null;
        for (Property current : properties) {
            if (previous != null) {
                if (previous.key() > current.key()) {
                    return false;
                }
            }
            previous = current;
        }
        return true;
    }

    private static boolean contains(List<Property> properties, int propertyKey) {
        for (Property property : properties) {
            if (property.key() == propertyKey) {
                return true;
            }
        }
        return false;
    }

    private void insert(Property property) {
        final int key = property.key();
        assert !contains(changes, key);
        if (key > maxKey) {
            changes.add(property);
            maxKey = key;
            return;
        }

        // Insert the property in the list of properties sorted by property key.
        final int size = changes.size();
        for (int i = 0; i < size; i++) {
            if (changes.get(i).key() >= key) {
                changes.add(i, property);
                return;
            }
        }

        changes.add(property);
        assert isSorted(changes);
    }

    public void addOrUpdate(int key, Value value) {
        insert(new DecodedProperty(key, value));
    }

    void remove(int key) {
        insert(new DeletedProperty(key));
    }

    public void process(StorageProperty property) {
        if (property.isDefined()) {
            addOrUpdate(property.propertyKeyId(), property.value());
        } else {
            remove(property.propertyKeyId());
        }
    }

    private static long cutOff(long value, int numBits) {
        return value & ((1L << numBits) - 1);
    }

    @Override
    public int hashCode() {
        final int prime = 31;
        int result = 1;
        result = prime * result + changes.hashCode();
        return result;
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }
        if (obj == null) {
            return false;
        }
        if (getClass() != obj.getClass()) {
            return false;
        }
        MutableProperties other = (MutableProperties) obj;
        return changes.equals(other.changes);
    }

    @Override
    public String toString() {
        return changes.toString();
    }

    public abstract static class PropertiesIterator {
        public abstract boolean next();

        public abstract int key();

        public abstract BlockByteBuffer valueBuffer();

        public Property property() {
            int key = key();
            BlockByteBuffer valueBuffer = valueBuffer();
            return PropertyValueFormat.isNoValue(valueBuffer)
                    ? new DeletedProperty(key)
                    : new EncodedProperty(key, valueBuffer);
        }

        public abstract void reset();
    }

    public static class ByteBufferPropertiesIterator extends PropertiesIterator {
        private final BlockByteBuffer buffer;
        private final int[] keySizeOffsetTriplets;
        private int i = -1;

        ByteBufferPropertiesIterator(BlockByteBuffer buffer) {
            this.buffer = buffer;
            this.keySizeOffsetTriplets = collectKeySizeOffsets(buffer);
        }

        @Override
        public void reset() {
            i = -1;
        }

        @Override
        public boolean next() {
            int nextHighIndex = i + 3;
            if (nextHighIndex < keySizeOffsetTriplets.length) {
                i = nextHighIndex;
                return true;
            }
            return false;
        }

        @Override
        public int key() {
            assert i > -1 : "called w/o call to next";
            return keySizeOffsetTriplets[i - 2];
        }

        @Override
        public BlockByteBuffer valueBuffer() {
            assert i > -1 : "called w/o call to next";
            int size = keySizeOffsetTriplets[i - 1];
            int offset = keySizeOffsetTriplets[i];
            return buffer.slice(offset, size);
        }
    }

    interface MergeVisitor {
        void unmodified(int key, int size, int offset, int deltaKey);

        void updated(Property property, int beforeSize, int beforeOffset, int deltaKey);

        void added(Property property, int deltaKey);

        void removed(int key, int size, int offset);
    }

    @FunctionalInterface
    public interface HugePropertyCommandDataConsumer {
        void accept(int key, byte[] beforeValue, byte[] afterValue);
    }

    // Uses the "after value" so only feed it instances that are added or updated, not deleted
    static class HugeEntityPropertiesIterator extends PropertiesIterator {
        private final List<X1XdCommand.HugeEntityProperty> propertiesSupplier;
        private final Function<X1XdCommand.HugeEntityProperty, byte[]> valueSelector;
        private Iterator<X1XdCommand.HugeEntityProperty> properties;
        private X1XdCommand.HugeEntityProperty current;

        public HugeEntityPropertiesIterator(
                List<X1XdCommand.HugeEntityProperty> propertiesSupplier,
                Function<X1XdCommand.HugeEntityProperty, byte[]> valueSelector) {
            this.propertiesSupplier = propertiesSupplier;
            this.valueSelector = valueSelector;
            reset();
        }

        @Override
        public boolean next() {
            while (properties.hasNext()) {
                current = properties.next();
                if (valueSelector.apply(current) == null) {
                    continue;
                }
                return true;
            }
            return false;
        }

        @Override
        public int key() {
            assert current != null;
            return current.key();
        }

        @Override
        public BlockByteBuffer valueBuffer() {
            assert current != null;
            return BlockByteBuffer.wrap(valueSelector.apply(current));
        }

        @Override
        public void reset() {
            properties = propertiesSupplier.iterator();
        }
    }

    abstract static class PropertyChanges {
        abstract boolean added(int key);

        abstract boolean removed(int key);

        abstract boolean changed(int key);

        abstract boolean unchanged(int key);
    }
}
