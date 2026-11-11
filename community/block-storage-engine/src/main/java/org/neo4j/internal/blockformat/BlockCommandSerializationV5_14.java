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

import java.io.IOException;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.SortedMap;
import org.eclipse.collections.api.PrimitiveIterable;
import org.eclipse.collections.impl.list.mutable.FastList;
import org.neo4j.collection.trackable.HeapTrackingArrayList;
import org.neo4j.collection.trackable.HeapTrackingCollections;
import org.neo4j.collection.trackable.HeapTrackingIntArrayList;
import org.neo4j.collection.trackable.HeapTrackingLongArrayList;
import org.neo4j.internal.blockformat.BlockCommand.BlockCommandType;
import org.neo4j.internal.blockformat.BlockCommand.Mode;
import org.neo4j.internal.kernel.api.exceptions.schema.MalformedSchemaRuleException;
import org.neo4j.internal.schema.SchemaRuleMapifier;
import org.neo4j.io.fs.ReadableChannel;
import org.neo4j.io.fs.WritableChannel;
import org.neo4j.kernel.KernelVersion;
import org.neo4j.memory.EmptyMemoryTracker;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.storageengine.api.enrichment.Enrichment;
import org.neo4j.string.UTF8;
import org.neo4j.token.api.NamedToken;
import org.neo4j.token.api.TokenConstants;
import org.neo4j.values.storable.BooleanValue;
import org.neo4j.values.storable.DoubleArray;
import org.neo4j.values.storable.IntArray;
import org.neo4j.values.storable.IntValue;
import org.neo4j.values.storable.LongValue;
import org.neo4j.values.storable.StringArray;
import org.neo4j.values.storable.TextValue;
import org.neo4j.values.storable.Value;
import org.neo4j.values.storable.ValueGroup;
import org.neo4j.values.storable.Values;
import org.neo4j.wal.entry.LogFormat;

/**
 * This version contains changes to the RelationshipsCommand serialization/deserialization,
 * however given that the command creation doesn't generate data in the style of V5.13 then
 * the format will actually be exactly the same. So really this overridden code _could_ simply move to V5_11 instead,
 * and we could avoid this slight duplication. Command data creation and serialization must go hand in hand
 * anyway, so it could be done.
 */
public class BlockCommandSerializationV5_14 extends BlockCommandSerialization {
    public static final BlockCommandSerializationV5_14 INSTANCE =
            new BlockCommandSerializationV5_14(KernelVersion.V5_14);
    public static final BlockCommandSerializationV5_14 V5_15_INSTANCE =
            new BlockCommandSerializationV5_14(KernelVersion.V5_15);
    public static final BlockCommandSerializationV5_14 V5_18_INSTANCE =
            new BlockCommandSerializationV5_14(KernelVersion.V5_18);
    public static final BlockCommandSerializationV5_14 V5_19_INSTANCE =
            new BlockCommandSerializationV5_14(KernelVersion.V5_19);
    public static final BlockCommandSerializationV5_14 V5_20_INSTANCE =
            new BlockCommandSerializationV5_14(KernelVersion.V5_20);
    public static final BlockCommandSerializationV5_14 V5_22_INSTANCE =
            new BlockCommandSerializationV5_14(KernelVersion.V5_22);
    public static final BlockCommandSerializationV5_14 V5_23_INSTANCE =
            new BlockCommandSerializationV5_14(KernelVersion.V5_23);
    public static final BlockCommandSerializationV5_14 V5_25_INSTANCE =
            new BlockCommandSerializationV5_14(KernelVersion.V5_25);
    public static final BlockCommandSerializationV5_14 V2025_04_INSTANCE =
            new BlockCommandSerializationV5_14(KernelVersion.V2025_04);

    private static final int NODE_HEADER_SIZE = 3;
    protected static final int RELATIONSHIPS_HEADER_TYPE_CREATE = 0b0100_0000;
    protected static final int RELATIONSHIPS_HEADER_TYPE_DELETE = 0b1000_0000;
    protected static final int RELATIONSHIPS_HEADER_EXTENDED_BIT = 0b0010_0000;
    protected static final int RELATIONSHIPS_HEADER_DENSE_BIT = 0b0000_0010;
    protected static final int RELATIONSHIPS_HEADER_SPARSE_BIT = 0b0000_0001;
    private static final int X1XD_FLAG_XD_CREATED = 0x80;
    protected static final int X1XD_MASK_XD_ID_SIZE = 0x7F;
    protected static final int NODE_H1_FLAG_HAS_XD_ID = 0b1000_0000;
    protected static final int NODE_H1_FLAG_HAS_INDEX_DATA = 0b0100_0000;
    protected static final int NODE_H1_FLAG_PROPERTIES_CHANGED = 0b0010_0000;
    protected static final int NODE_H1_FLAG_LABELS_CHANGED = 0b0001_0000;
    protected static final int NODE_H1_FLAG_HAS_XD = 0b0000_1000;
    protected static final int NODE_H1_FLAG_HAS_X1 = 0b0000_0100;
    protected static final int NODE_H3_FLAG_HAD_HUGE_PROPERTIES = 0b100;
    protected static final int NODE_H3_FLAG_HAS_HUGE_PROPERTIES = 0b1000;
    protected static final int NODE_H3_FLAG_HAD_HUGE_LABELS = 0b10000;
    protected static final int NODE_H3_FLAG_HAS_HUGE_LABELS = 0b100000;
    protected static final int NODE_H3_FLAG_HAS_ADDED_HUGE_LABELS = 0b1000000;
    protected static final int NODE_H3_FLAG_HAS_REMOVED_HUGE_LABELS = 0b10000000;
    private static final byte SCHEMA_VALUE_TYPE_STRING = 1;
    private static final byte SCHEMA_VALUE_TYPE_BOOLEAN = 2;
    private static final byte SCHEMA_VALUE_TYPE_INT = 3;
    private static final byte SCHEMA_VALUE_TYPE_LONG = 4;
    private static final byte SCHEMA_VALUE_TYPE_INT_ARRAY = 5;
    private static final byte SCHEMA_VALUE_TYPE_DOUBLE_ARRAY = 6;
    private static final byte SCHEMA_VALUE_TYPE_STRING_ARRAY = 7;

    private final GraphUpdates.VersionCustomizations versionCustomizations = new GraphUpdates.VersionCustomizations() {
        @Override
        public boolean supportsRelationshipPropertiesDataOffload() {
            return true;
        }

        @Override
        public boolean supportsIdenticalPropertyValueTracking() {
            return false;
        }

        @Override
        public boolean supportsUUIDValueType() {
            return false;
        }

        @Override
        public boolean supportsVectorArrayValueType() {
            return false;
        }

        @Override
        public boolean supportsFloat16VectorValueType() {
            return false;
        }
    };

    BlockCommandSerializationV5_14(KernelVersion kernelVersion) {
        super(kernelVersion);
    }

    static void deserializeX1(X1XdCommand into, ReadableChannel channel) throws IOException {
        var size = channel.get();
        into.x1 = new byte[size];
        channel.get(into.x1, size);
    }

    private static void deserializeXdRecord(X1XdCommand into, ReadableChannel channel, boolean hasXd, long xdId)
            throws IOException {
        if (hasXd) {
            var firstXdHeaderByte = channel.get() & 0xff;
            var xdIdSize = firstXdHeaderByte & X1XD_MASK_XD_ID_SIZE;
            var dataLength = channel.getShort();
            var data = BlockByteBuffer.wrap(new byte[dataLength]);
            channel.get(data.array(), dataLength);
            into.xd = new DynamicRecord(xdId, xdIdSize, true, data);
            into.xdCreated = (firstXdHeaderByte & X1XD_FLAG_XD_CREATED) != 0;
        } else {
            into.unchangedXdId = xdId;
        }
    }

    protected static void serializeHugeLabels(WritableChannel channel, int[] labels) throws IOException {
        if (labels != null) {
            channel.putInt(labels.length);
            for (int label : labels) {
                channel.putInt(label);
            }
        }
    }

    static int nullSafeSize(byte[] array) {
        return array != null ? array.length : 0;
    }

    static int nullSafeSize(int[] array) {
        return array != null ? array.length : 0;
    }

    static int nullSafeSize(Collection<?> collection) {
        return collection != null ? collection.size() : 0;
    }

    static int nullSafeSize(PrimitiveIterable iterable) {
        return iterable != null ? iterable.size() : 0;
    }

    static int nullSafeSize(HeapTrackingIntArrayList iterable) {
        return iterable != null ? iterable.size() : 0;
    }

    static byte[] deserializeHugePropertyValue(ReadableChannel channel, int sizeCode) throws IOException {
        var valueLength = getCompactInt(channel, sizeCode);
        if (valueLength == 0) {
            return null;
        }
        byte[] value = new byte[valueLength];
        channel.get(value, valueLength);
        return value;
    }

    static void serializeHugePropertyValue(WritableChannel channel, byte[] value) throws IOException {
        if (value != null) {
            putCompactInt(channel, value.length);
            channel.put(value, value.length);
        }
    }

    static RelationshipsCommand.IndexData deserializeSparseRelationshipsIndexData(ReadableChannel channel)
            throws IOException {
        //  [----,DDCC]
        //
        //  C - Size code number of index changes
        //  D - Size code number of index deleted
        //
        var header = channel.get();
        var sizeCodeNumChanges = header & 0x03;
        var sizeCodeNumDeletes = (header >> 2) & 0x03;
        if (sizeCodeNumChanges == 0 && sizeCodeNumDeletes == 0) {
            return null;
        }
        var numChanges = getCompactInt(channel, sizeCodeNumChanges);
        var numDeletes = getCompactInt(channel, sizeCodeNumDeletes);
        var indexData = new RelationshipsCommand.IndexData();
        indexData.changes = deserializeSparseRelationshipsIndexDataChanges(channel, numChanges);
        indexData.deletes = deserializeSparseRelationshipsIndexDataDeletes(channel, numDeletes);
        return indexData;
    }

    private static FastList<RelationshipsCommand.IndexData.Change> deserializeSparseRelationshipsIndexDataChanges(
            ReadableChannel channel, int num) throws IOException {
        // CREATE
        //    [1-NN,NNII]
        //
        // UPDATE
        //    [0-UU,CCII]
        //
        //   I: Size code of index delta as compared to previous index + 1
        //   N: Number of created changes with index increasing by 1 after this
        //   C: Size code of changed properties buffer
        //   U: Size code of list of unchanged property keys
        //
        //   [--ii,vvuu]
        //
        //   i: index delta size code, assuming increase by 1 -> 0 bytes
        //   v: size code of changed properties
        //   u: size code of unchanged properties
        var changes = new FastList<RelationshipsCommand.IndexData.Change>(num);
        var index = -1;
        while (num-- > 0) {
            var header = channel.get();
            var sizeCodeIndexDelta = header & 0b11;
            var indexDelta = getCompactInt(channel, sizeCodeIndexDelta);
            index += 1 + indexDelta;
            if ((header & 0b1000_0000) != 0) {
                // CREATE
                var numInSequence = ((header >>> 2) & 0b1111) + 1;
                while (numInSequence-- > 0) {
                    changes.add(new RelationshipsCommand.IndexData.Change(index, null, null));
                }
            } else {
                // UPDATE
                var sizeCodeProperties = (header >>> 2) & 0b11;
                var sizeCodeUnchanged = (header >>> 4) & 0b11;
                byte[] properties = null;
                int[] unchangedKeys = null;
                if (sizeCodeProperties != 0) {
                    var sizeProperties = getCompactInt(channel, sizeCodeProperties);
                    properties = new byte[sizeProperties];
                    channel.get(properties, sizeProperties);
                }
                if (sizeCodeUnchanged != 0) {
                    unchangedKeys = readSortedIntArray(channel, sizeCodeUnchanged);
                }
                changes.add(new RelationshipsCommand.IndexData.Change(index, properties, unchangedKeys));
            }
        }
        return changes;
    }

    static FastList<RelationshipsCommand.IndexData.Delete> deserializeSparseRelationshipsIndexDataDeletes(
            ReadableChannel channel, int num) throws IOException {
        //
        // [VVII,OOTT]
        //
        // T: size code of type delta
        // O: size code of delta of other node id as compared to previous in same type
        // I: size code of internal id as compared to previous when other node id is same
        // V: size code of size of values
        //
        var deletes = new FastList<RelationshipsCommand.IndexData.Delete>(num);
        var type = 0;
        var other = 0L;
        var internal = 0L;
        while (num-- > 0) {
            var header = channel.get();
            var sizeCodeTypeDelta = header & 0b11;
            var sizeCodeOtherDelta = (header >> 2) & 0b11;
            var sizeCodeInternalDelta = (header >> 4) & 0b11;
            var sizeCodeValuesSize = (header >> 6) & 0b11;
            if (sizeCodeTypeDelta != 0) {
                type += getCompactInt(channel, sizeCodeTypeDelta);
                other = 0;
                internal = 0;
            }
            if (sizeCodeOtherDelta != 0) {
                other += getCompactLong(channel, sizeCodeOtherDelta);
                internal = 0;
            }
            if (sizeCodeInternalDelta != 0) {
                internal += getCompactLong(channel, sizeCodeInternalDelta);
            }
            byte[] values = null;
            if (sizeCodeValuesSize != 0) {
                int size = getCompactInt(channel, sizeCodeValuesSize);
                values = new byte[size];
                channel.get(values, size);
            }
            deletes.add(new RelationshipsCommand.IndexData.Delete(type, other, internal, values));
        }
        return deletes;
    }

    protected static void deserializeRelationshipIdMap(
            ReadableChannel channel, int num, HeapTrackingArrayList<RelationshipsCommand.IdMap> ids)
            throws IOException {
        while (num-- > 0) {
            var header = channel.get();
            var sizeCodeRelationshipId = header >> 4;
            var sizeCodeType = (header >> 2) & 0b11;
            var sizeCodeOtherNodeId = header & 0b11;
            var relationshipId = getCompactLong(channel, sizeCodeRelationshipId);
            var type = getCompactInt(channel, sizeCodeType);
            var otherNodeId = getCompactLong(channel, sizeCodeOtherNodeId);
            ids.add(new RelationshipsCommand.IdMap(relationshipId, otherNodeId, type));
        }
    }

    static void serializeBigPropertyValueRecord(
            WritableChannel channel, BigPropertyValueRecord record, boolean includeVersion) throws IOException {
        // [    ,llii][ssss,ssss][id compact int]
        // i: size code of record id
        // l: size code of data length
        // s: idSize
        var idHeader = (byte) longSizeCode(record.id());
        idHeader |= intSizeCode(record.buffer().limit()) << 2;
        channel.put(idHeader);
        channel.put((byte) record.idSize());
        putCompactLong(channel, record.id());
        putCompactInt(channel, record.buffer().limit());
        channel.put(record.buffer().array(), record.buffer().limit());
        if (includeVersion) {
            assert record.specificFormatVersion() != BlockFormatVersion.UNKNOWN.versionByte;
            channel.put(record.specificFormatVersion());
        } else {
            assert record.specificFormatVersion() == BlockFormatVersion.UNKNOWN.versionByte;
        }
    }

    static void serializeBigPropertyValueRecordsWithCountHeader(
            WritableChannel channel, List<BigPropertyValueRecord> bigValueRecords, boolean includeVersion)
            throws IOException {
        var count = nullSafeSize(bigValueRecords);
        putCompactInt(channel, count);
        if (count > 0) {
            for (var record : bigValueRecords) {
                serializeBigPropertyValueRecord(channel, record, includeVersion);
            }
        }
    }

    static BigPropertyValueRecord deserializeBigPropertyValueRecord(boolean useIncludedVersion, ReadableChannel channel)
            throws IOException {
        var idHeader = channel.get();
        var idSize = channel.get() & 0xFF;
        var id = getCompactLong(channel, idHeader & 0x3);
        var bufferSize = getCompactInt(channel, (idHeader >>> 2) & 0x3);
        var buffer = BlockByteBuffer.wrap(new byte[bufferSize]);
        channel.get(buffer.array(), bufferSize);
        var specificFormatVersion = useIncludedVersion ? channel.get() : BlockFormatVersion.UNKNOWN.versionByte;
        return new BigPropertyValueRecord(id, idSize, specificFormatVersion, buffer);
    }

    static HeapTrackingArrayList<BigPropertyValueRecord> deserializeBigPropertyValueRecordsWithCountHeader(
            boolean useIncludedVersion, ReadableChannel channel, int sizeCode) throws IOException {
        var num = getCompactInt(channel, sizeCode);
        if (num == 0) {
            return null;
        }
        // Not really tracking this list.. but NodeCommand requires the tracked version.
        HeapTrackingArrayList<BigPropertyValueRecord> records =
                HeapTrackingCollections.newArrayList(EmptyMemoryTracker.INSTANCE);
        while (num-- > 0) {
            records.add(deserializeBigPropertyValueRecord(useIncludedVersion, channel));
        }
        return records;
    }

    protected static void serializeString(WritableChannel channel, String string) throws IOException {
        var data = UTF8.encode(string);
        channel.putInt(data.length);
        channel.put(data, data.length);
    }

    private static String deserializeString(ReadableChannel channel) throws IOException {
        var stringBytes = new byte[channel.getInt()];
        channel.get(stringBytes, stringBytes.length);
        return UTF8.decode(stringBytes);
    }

    static NamedToken deserializeNamedToken(ReadableChannel channel) throws IOException {
        var id = channel.getInt();
        return new NamedToken(deserializeString(channel), id);
    }

    protected Value readSchemaRuleValue(ReadableChannel channel) throws IOException {
        Value value;
        byte type = channel.get();
        switch (type) {
            case SCHEMA_VALUE_TYPE_STRING -> value = Values.stringValue(deserializeString(channel));
            case SCHEMA_VALUE_TYPE_BOOLEAN -> {
                byte booleanValue = channel.get();
                value = Values.booleanValue(booleanValue != 0);
            }
            case SCHEMA_VALUE_TYPE_INT -> value = Values.intValue(channel.getInt());
            case SCHEMA_VALUE_TYPE_LONG -> value = Values.longValue(channel.getLong());
            case SCHEMA_VALUE_TYPE_INT_ARRAY -> {
                int intArrayLength = channel.getInt();
                int[] intArray = new int[intArrayLength];
                for (int i = 0; i < intArrayLength; i++) {
                    intArray[i] = channel.getInt();
                }
                value = Values.intArray(intArray);
            }
            case SCHEMA_VALUE_TYPE_DOUBLE_ARRAY -> {
                int doubleArrayLength = channel.getInt();
                double[] doubleArray = new double[doubleArrayLength];
                for (int i = 0; i < doubleArrayLength; i++) {
                    doubleArray[i] = Double.longBitsToDouble(channel.getLong());
                }
                value = Values.doubleArray(doubleArray);
            }
            case SCHEMA_VALUE_TYPE_STRING_ARRAY -> {
                int stringArrayLength = channel.getInt();
                String[] stringArray = new String[stringArrayLength];
                for (int i = 0; i < stringArrayLength; i++) {
                    stringArray[i] = deserializeString(channel);
                }
                value = Values.stringArray(stringArray);
            }
            default -> throw new UnsupportedOperationException("Unknown type " + type);
        }
        return value;
    }

    protected static void serializeHugeNodeProperties(
            WritableChannel channel, List<X1XdCommand.HugeEntityProperty> properties) throws IOException {
        if (properties != null) {
            for (var property : properties) {
                var propertyKeySizeCode = intSizeCode(property.key());
                byte hugePropertyHeader = (byte) propertyKeySizeCode;
                var before = property.beforeValue();
                var after = property.afterValue();
                hugePropertyHeader |= intSizeCode(nullSafeSize(before)) << 2;
                hugePropertyHeader |= intSizeCode(nullSafeSize(after)) << 4;
                channel.put(hugePropertyHeader);
                putCompactInt(channel, property.key());
                serializeHugePropertyValue(channel, before);
                serializeHugePropertyValue(channel, after);
            }
        }
    }

    protected static void deserializeHugeNodeProperties(
            ReadableChannel channel, NodeCommand node, int numHugeNodePropertiesSizeCode) throws IOException {
        var numHugeNodeProperties = getCompactInt(channel, numHugeNodePropertiesSizeCode);
        for (int i = 0; i < numHugeNodeProperties; i++) {
            var hugePropertyHeader = channel.get();
            var key = getCompactInt(channel, hugePropertyHeader & 0x3);
            var beforeValue = deserializeHugePropertyValue(channel, (hugePropertyHeader >>> 2) & 0x3);
            var afterValue = deserializeHugePropertyValue(channel, (hugePropertyHeader >>> 4) & 0x3);
            node.addHugeNodeProperty(key, beforeValue, afterValue);
        }
    }

    @Override
    protected RelationshipsCommand readRelationshipsCommand(ReadableChannel channel, MemoryTracker memoryTracker)
            throws IOException {
        var header = channel.get();

        var mode = (header & RELATIONSHIPS_HEADER_TYPE_DELETE) != 0
                ? Mode.DELETE
                : (header & RELATIONSHIPS_HEADER_TYPE_CREATE) != 0 ? Mode.CREATE : Mode.UPDATE;
        var sizeCodeNodeId = (header >> 2) & 0x03;
        var hasDense = (header & RELATIONSHIPS_HEADER_DENSE_BIT) != 0;
        var hasSparse = (header & RELATIONSHIPS_HEADER_SPARSE_BIT) != 0;
        var sizeCodeCreatedBig = 0;
        var sizeCodeDeletedBig = mode == Mode.DELETE ? (header >> 4) & 0x03 : 0;
        var sizeCodeCreatedSparseIdMaps = 0;
        if (mode != Mode.DELETE && (header & RELATIONSHIPS_HEADER_EXTENDED_BIT) != 0) {
            var extendedHeader = channel.get();
            sizeCodeCreatedBig = (extendedHeader >> 2) & 0x03;
            sizeCodeCreatedSparseIdMaps = extendedHeader & 0x03;
            sizeCodeDeletedBig = mode == Mode.UPDATE ? (extendedHeader >> 4) & 0x03 : 0;
        }
        var hasHugePropertiesData = (header & hasHugePropertiesMask(mode)) != 0;
        byte hugePropertiesDataHeader = 0;
        if (hasHugePropertiesData) {
            hugePropertiesDataHeader = channel.get();
        }

        // Node id
        var nodeId = getCompactLong(channel, sizeCodeNodeId);
        memoryTracker.allocateHeap(RelationshipsCommand.SHALLOW_SIZE);
        var command = new RelationshipsCommand(this, nodeId, mode, memoryTracker);

        // Created big property records
        var numCreatedBig = getCompactInt(channel, sizeCodeCreatedBig);
        while (numCreatedBig-- > 0) {
            command.createdBigValueRecord(deserializeBigPropertyValueRecord(false, channel));
        }

        // Deleted big property records
        var numDeletedBig = getCompactInt(channel, sizeCodeDeletedBig);
        while (numDeletedBig-- > 0) {
            command.deletedBigValueRecord(deserializeBigPropertyValueRecord(true, channel));
        }

        // Mapped sparse relationship ids
        if (sizeCodeCreatedSparseIdMaps != 0) {
            int numCreatedSparseIdMaps = getCompactInt(channel, sizeCodeCreatedSparseIdMaps);
            command.createdSparseIdMaps = HeapTrackingArrayList.newArrayList(command.memoryTracker);
            deserializeRelationshipIdMap(channel, numCreatedSparseIdMaps, command.createdSparseIdMaps);
        }

        // Sparse data
        if (hasSparse) {
            deserializeSparseRelationships(channel, command);
        }

        // Dense data
        if (hasDense) {
            deserializeDenseRelationships(channel, command, memoryTracker);
        }

        // Huge properties
        if (hasHugePropertiesData) {
            deserializeHugeProperties(channel, command, hugePropertiesDataHeader);
        }
        return command;
    }

    protected static void deserializeHugeProperties(ReadableChannel channel, RelationshipsCommand command, byte header)
            throws IOException {
        var numHugeProperties = getCompactInt(channel, header & 0x3);
        for (var i = 0; i < numHugeProperties; i++) {
            var hugePropertyHeader = channel.get();
            var relationshipId = getCompactLong(channel, (hugePropertyHeader >>> 6) & 0x3);
            var key = getCompactInt(channel, hugePropertyHeader & 0x3);
            var beforeValue = deserializeHugePropertyValue(channel, (hugePropertyHeader >>> 2) & 0x3);
            var afterValue = deserializeHugePropertyValue(channel, (hugePropertyHeader >>> 4) & 0x3);
            command.addHugeRelationshipProperty(relationshipId, key, beforeValue, afterValue);
        }

        command.createdHugeRelationships = deserializeLongList(channel, (header >> 2) & 0x3, command.memoryTracker);
        command.deletedHugeRelationships = deserializeLongList(channel, (header >> 4) & 0x3, command.memoryTracker);
    }

    private static HeapTrackingLongArrayList deserializeLongList(
            ReadableChannel channel, int sizeCode, MemoryTracker memoryTracker) throws IOException {
        var num = getCompactInt(channel, sizeCode);
        if (num == 0) {
            return null;
        }
        var values = HeapTrackingLongArrayList.newLongArrayList(num, memoryTracker);
        for (var i = 0; i < num; i++) {
            values.add(channel.getLong());
        }
        return values;
    }

    protected RelationshipsCommand.DenseRelationship deserializeDenseRelationship(
            ReadableChannel channel, int previousType) throws IOException {
        // [mmTT,NNII]
        // I - size code of internal id
        // N - size code of other node id
        // T - size code of type delta
        // m - mode flags, 11 - created (or moved to dense), 00, ...
        //
        // [oiUU,BBDD]
        // o - outgoing flag
        // i - has index data flag
        // U - size code of list of unchanged properties for index data
        // B - size code of before values for index data
        // D - size code of relationship data
        //
        // .. internal id ..
        // .. other node id ..
        // .. type delta ..
        //
        var header1 = channel.get();
        var header2 = channel.get();
        var outgoing = (header2 & 0x80) != 0;
        var relationshipId = getCompactLong(channel, header1 & 0x3);
        var otherNodeId = getCompactLong(channel, (header1 >>> 2) & 0x3);
        var typeDelta = getCompactInt(channel, (header1 >>> 4) & 0x3);
        var type = previousType + typeDelta;
        var modeBits = (header1 >>> 6) & 0b11;
        Mode mode = null;
        switch (modeBits) {
            case 0b00:
                mode = Mode.DELETE;
                break;
            case 0b01:
                mode = Mode.UPDATE;
                break;
            case 0b11:
                mode = Mode.CREATE;
                break;
            default:
                assert false;
        }
        assert mode != null;

        byte[] data = null;
        RelationshipsCommand.DenseRelationship.IndexData indexData = null;
        var dataLengthAndOffloadMarker = header2 & 0x03;
        var propertiesOffloaded = dataLengthAndOffloadMarker == 0b11;
        var dataLength = !propertiesOffloaded ? getCompactInt(channel, dataLengthAndOffloadMarker) : 0;
        if (dataLength > 0) {
            data = new byte[dataLength];
            channel.get(data, dataLength);
        }
        var indexValuesLength = getCompactInt(channel, (header2 >>> 2) & 0x03);
        byte[] indexValues = null;
        if (indexValuesLength > 0) {
            indexValues = new byte[indexValuesLength];
            channel.get(indexValues, indexValuesLength);
        }
        var indexUnchangedSizeCode = (header2 >>> 4) & 0x03;
        int[] unchangedKeys = null;
        if (indexUnchangedSizeCode != 0) {
            unchangedKeys = readSortedIntArray(channel, indexUnchangedSizeCode);
        }
        if ((header2 & 0x40) != 0) {
            indexData = new RelationshipsCommand.DenseRelationship.IndexData(indexValues, unchangedKeys);
        }
        return new RelationshipsCommand.DenseRelationship(
                type,
                otherNodeId,
                relationshipId,
                outgoing,
                mode,
                false,
                data,
                propertiesOffloaded,
                null,
                false,
                indexData);
    }

    protected static boolean hasHugePropertiesData(RelationshipsCommand command) {
        return nullSafeSize(command.hugeEntityProperties) > 0
                || command.createdHugeRelationships != null
                || command.deletedHugeRelationships != null;
    }

    protected static int hasHugePropertiesMask(Mode mode) {
        return mode == Mode.DELETE ? 0b0100_0000 : 0b0001_0000;
    }

    @Override
    protected void writeRelationshipsCommand(WritableChannel channel, RelationshipsCommand command) throws IOException {
        channel.put(BlockCommandType.RELATIONSHIPS_COMMAND.type);

        writeRelationshipsCommandHeader(channel, command);
        writeRelationshipsCommandData(channel, command);
    }

    protected void writeRelationshipsCommandHeader(WritableChannel channel, RelationshipsCommand command)
            throws IOException {
        // CREATE
        //  [01eh,NNds]
        //  [____,CCMM] :: only if e is set
        //  [__ll,kkmm] :: only if h is set
        //
        // UPDATE
        //  [00eh.NNds]
        //  [__ZZ,CCMM] :: only if e is set
        //  [__ll,kkmm] :: only if h is set
        //
        // DELETE
        //  [1hZZ,NNds]
        //  [__ll,kkmm] :: only if h is set
        //
        //  N: size code of node id
        //  C: size code of number of created big records
        //  Z: size code of number of deleted big records
        //  M: size code of created sparse mapped relationship ids
        //  d: has dense
        //  s: has sparse
        //  e: has extended header
        //  h: has huge properties
        //  k: size code of number of created huge relationships
        //  l: size code of number of deleted huge relationships
        //  m: size code of number of huge relationship properties

        var sizeCodeNodeId = longSizeCode(command.nodeId);
        var sizeCodeDeletedBig = intSizeCode(nullSafeSize(command.deletedBigValueRecords));
        var sizeCodeCreatedBig = intSizeCode(nullSafeSize(command.createdBigValueRecords));
        var sizeCodeCreatedSparseIdMaps = intSizeCode(nullSafeSize(command.createdSparseIdMaps));
        var shouldHaveExtendedHeader = command.mode != Mode.DELETE
                && (sizeCodeCreatedBig + sizeCodeDeletedBig + sizeCodeCreatedSparseIdMaps) > 0;
        var numHugeRelationshipProperties = nullSafeSize(command.hugeEntityProperties);
        var hasHugePropertiesData = hasHugePropertiesData(command);
        var header = (byte) ((command.mode == Mode.DELETE ? RELATIONSHIPS_HEADER_TYPE_DELETE : 0)
                | (command.mode == Mode.CREATE ? RELATIONSHIPS_HEADER_TYPE_CREATE : 0)
                | (shouldHaveExtendedHeader ? RELATIONSHIPS_HEADER_EXTENDED_BIT : 0)
                | (command.mode == Mode.DELETE ? (sizeCodeDeletedBig << 4) : 0)
                | (sizeCodeNodeId << 2)
                | (command.hasDenseChanges() ? RELATIONSHIPS_HEADER_DENSE_BIT : 0)
                | (command.hasSparseChanges() ? RELATIONSHIPS_HEADER_SPARSE_BIT : 0)
                | (hasHugePropertiesData ? hasHugePropertiesMask(command.mode) : 0));
        channel.put(header);
        if (shouldHaveExtendedHeader) {
            byte extendedHeader = (byte) ((command.mode == Mode.UPDATE ? (sizeCodeDeletedBig << 4) : 0)
                    | (sizeCodeCreatedBig << 2)
                    | sizeCodeCreatedSparseIdMaps);
            channel.put(extendedHeader);
        }
        if (hasHugePropertiesData) {
            var numPropertiesSizeCode = intSizeCode(numHugeRelationshipProperties);
            var numCreations = intSizeCode(nullSafeSize(command.createdHugeRelationships));
            var numDeletions = intSizeCode(nullSafeSize(command.deletedHugeRelationships));
            var hugePropertiesDataHeader = (byte) (numPropertiesSizeCode | (numCreations << 2) | (numDeletions << 4));
            channel.put(hugePropertiesDataHeader);
        }
    }

    protected void writeRelationshipsCommandData(WritableChannel channel, RelationshipsCommand command)
            throws IOException {
        // Node id
        putCompactLong(channel, command.nodeId);

        serializeBigPropertyValueRecordsWithCountHeader(channel, command.createdBigValueRecords, false);
        serializeBigPropertyValueRecordsWithCountHeader(channel, command.deletedBigValueRecords, true);

        // Mapped sparse relationship ids
        var numCreatedSparseIdMaps = nullSafeSize(command.createdSparseIdMaps);
        if (numCreatedSparseIdMaps > 0) {
            putCompactInt(channel, numCreatedSparseIdMaps);
            serializeRelationshipIdMap(channel, command.createdSparseIdMaps);
        }

        // Sparse data
        if (command.hasSparseChanges()) {
            serializeSparseRelationships(channel, command);
        }

        // Dense data
        if (command.hasDenseChanges()) {
            serializeDense(channel, command);
        }

        // Huge properties
        if (hasHugePropertiesData(command)) {
            serializeHugePropertiesData(channel, command, nullSafeSize(command.hugeEntityProperties));
        }
    }

    protected void serializeDenseRelationship(
            WritableChannel channel, RelationshipsCommand.DenseRelationship relationship, int previousType)
            throws IOException {
        assert relationship.type >= previousType : "Grouped by type, sorted ascending";
        assert !relationship.propertiesOffloaded || (relationship.data == null || relationship.data.length == 0);
        var typeDelta = relationship.type - previousType;
        var dataLength = nullSafeSize(relationship.data);
        var modeBits = 0;
        switch (relationship.mode) {
            case CREATE:
                modeBits = 0b11;
                break;
            case UPDATE:
                modeBits = 0b01;
                break;
            case DELETE:
                modeBits = 0b00;
                break;
            default:
                assert false;
        }
        var header1 = (byte) (longSizeCode(relationship.compactRelationshipId)
                | (longSizeCode(relationship.otherNodeId) << 2)
                | (intSizeCode(typeDelta) << 4)
                | (modeBits << 6));
        channel.put(header1);

        var indexValuesLength = 0;
        var indexUnchangedKeysLength = 0;
        var indexData = relationship.getIndexData();
        if (indexData != null) {
            indexValuesLength = nullSafeSize(indexData.beforeValues());
            indexUnchangedKeysLength = nullSafeSize(indexData.unchangedKeys());
        }
        // dataLength is the size of the inlined properties, which can max occupy 2B (9 bits to be more precise)
        //  so in order to squeeze "propertiesOffloaded" in here let's use the bit combination 11 as a marker
        //  for this value
        var dataLengthAndOffloadMarker = (byte) (relationship.propertiesOffloaded ? 0b11 : intSizeCode(dataLength));
        var header2 = (byte) ((relationship.outgoing ? 0x80 : 0)
                | (indexData != null ? 0x40 : 0)
                | dataLengthAndOffloadMarker
                | (intSizeCode(indexValuesLength) << 2)
                | (intSizeCode(indexUnchangedKeysLength) << 4));
        channel.put(header2);

        // data for header1
        putCompactLong(channel, relationship.compactRelationshipId);
        putCompactLong(channel, relationship.otherNodeId);
        putCompactInt(channel, typeDelta);

        // data for header2
        if (dataLength > 0) {
            putCompactInt(channel, dataLength);
            channel.put(relationship.data, dataLength);
        }
        if (indexData != null) {
            if (indexValuesLength > 0) {
                putCompactInt(channel, indexValuesLength);
                channel.put(indexData.beforeValues(), indexValuesLength);
            }
            if (indexUnchangedKeysLength > 0) {
                writeSortedIntArray(channel, indexData.unchangedKeys());
            }
        }
    }

    protected static void serializeHugePropertiesData(
            WritableChannel channel, RelationshipsCommand command, int totalNumHugeRelationshipProperties)
            throws IOException {
        if (totalNumHugeRelationshipProperties > 0) {
            putCompactInt(channel, totalNumHugeRelationshipProperties);
            serializeHugeRelationshipProperties(channel, command.hugeEntityProperties);
        }
        serializeLongList(channel, command.createdHugeRelationships);
        serializeLongList(channel, command.deletedHugeRelationships);
    }

    private static void serializeHugeRelationshipProperties(
            WritableChannel channel, List<X1XdCommand.HugeEntityProperty> properties) throws IOException {
        if (properties != null) {
            for (var property : properties) {
                /* [rr_V,vvkk] [relationship ID] [key] [value length+value]
                 *
                 * k: key size code
                 * v: before value size code
                 * v: after value size code
                 * r: relationship ID size code
                 */
                var propertyKeySizeCode = intSizeCode(property.key());
                byte hugePropertyHeader = (byte) propertyKeySizeCode;
                hugePropertyHeader |= intSizeCode(nullSafeSize(property.beforeValue())) << 2;
                hugePropertyHeader |= intSizeCode(nullSafeSize(property.afterValue())) << 4;
                hugePropertyHeader |= longSizeCode(property.entityId()) << 6;
                channel.put(hugePropertyHeader);
                putCompactLong(channel, property.entityId());
                putCompactInt(channel, property.key());
                serializeHugePropertyValue(channel, property.beforeValue());
                serializeHugePropertyValue(channel, property.afterValue());
            }
        }
    }

    private static void serializeLongList(WritableChannel channel, HeapTrackingLongArrayList ids) throws IOException {
        if (ids != null) {
            putCompactInt(channel, ids.size());
            var iterator = ids.longIterator();
            while (iterator.hasNext()) {
                channel.putLong(iterator.next());
            }
        }
    }

    @Override
    public GraphUpdates.VersionCustomizations versionCustomizations() {
        return versionCustomizations;
    }

    @Override
    protected NodeCommand readNodeCommand(ReadableChannel channel, MemoryTracker memoryTracker) throws IOException {
        try (var scopedMemoryTracker = memoryTracker.getScopedMemoryTracker()) {
            var headers = readNodeCommandHeaders(channel, scopedMemoryTracker);
            return readNodeCommandData(channel, headers, memoryTracker);
        }
    }

    /**
     * allocates a {@link BlockByteBuffer} of headers
     */
    protected BlockByteBuffer readNodeCommandHeaders(ReadableChannel channel, MemoryTracker memoryTracker)
            throws IOException {
        return readNodeCommandHeaders(channel, NODE_HEADER_SIZE, memoryTracker);
    }

    // simple read with no logic in the headers
    protected BlockByteBuffer readNodeCommandHeaders(ReadableChannel channel, int size, MemoryTracker memoryTracker)
            throws IOException {
        memoryTracker.allocateHeap(size);
        var buffer = BlockByteBuffer.allocate(size);
        channel.get(buffer.array(), size);
        return buffer;
    }

    protected NodeCommand readNodeCommandData(
            ReadableChannel channel, BlockByteBuffer headers, MemoryTracker memoryTracker) throws IOException {
        var header1 = headers.get();
        var hasX1 = (header1 & NODE_H1_FLAG_HAS_X1) != 0;
        var hasXd = (header1 & NODE_H1_FLAG_HAS_XD) != 0;
        var hasXdIdOnly = (header1 & NODE_H1_FLAG_HAS_XD_ID) != 0;
        var hasIndexData = (header1 & NODE_H1_FLAG_HAS_INDEX_DATA) != 0;
        var labelsChanged = (header1 & NODE_H1_FLAG_LABELS_CHANGED) != 0;
        var propertiesChanged = (header1 & NODE_H1_FLAG_PROPERTIES_CHANGED) != 0;
        var mode = labelsChanged || propertiesChanged ? Mode.UPDATE : hasX1 ? Mode.CREATE : Mode.DELETE;

        var nodeId = getCompactLong(channel, header1 & 0x03);
        memoryTracker.allocateHeap(NodeCommand.SHALLOW_SIZE);
        var node = new NodeCommand(this, nodeId, mode, memoryTracker);
        node.labelsChanged = labelsChanged;
        node.propertiesChanged = propertiesChanged;
        if (hasX1) {
            deserializeX1(node, channel);
        }

        var header2 = headers.get();
        if (hasXd || hasXdIdOnly) {
            int xdIdSize = (header2 >>> 6) & 0b11;
            var xdId = getCompactLong(channel, xdIdSize);
            deserializeXdRecord(node, channel, hasXd, xdId);
        }

        if (hasIndexData) {
            node.indexData = deserializeNodeIndexData(channel);
        }

        node.createdBigValueRecords =
                deserializeBigPropertyValueRecordsWithCountHeader(false, channel, (header2 >>> 2) & 0x03);
        node.deletedBigValueRecords =
                deserializeBigPropertyValueRecordsWithCountHeader(true, channel, (header2 >>> 4) & 0x03);
        // Serialized zero for deleted xd means null, deserialized represented as -1
        node.deletedXdId = getCompactLong(channel, header2 & 0x03) - 1;
        if (node.deletedXdId >= 0) {
            node.deletedXdSize = channel.get() & 0xff;
        }

        var header3 = headers.get();
        node.hadHugeProperties = (header3 & NODE_H3_FLAG_HAD_HUGE_PROPERTIES) != 0;
        node.hasHugeProperties = (header3 & NODE_H3_FLAG_HAS_HUGE_PROPERTIES) != 0;
        var numHugeNodePropertiesSizeCode = header3 & 0x3;
        if (numHugeNodePropertiesSizeCode > 0) {
            deserializeHugeNodeProperties(channel, node, numHugeNodePropertiesSizeCode);
        }

        node.hadHugeLabels = (header3 & NODE_H3_FLAG_HAD_HUGE_LABELS) != 0;
        node.hasHugeLabels = (header3 & NODE_H3_FLAG_HAS_HUGE_LABELS) != 0;
        node.addedHugeLabels = deserializeHugeLabels(channel, (header3 & NODE_H3_FLAG_HAS_ADDED_HUGE_LABELS) != 0);
        node.removedHugeLabels = deserializeHugeLabels(channel, (header3 & NODE_H3_FLAG_HAS_REMOVED_HUGE_LABELS) != 0);

        return node;
    }

    protected static int[] deserializeHugeLabels(ReadableChannel channel, boolean has) throws IOException {
        if (!has) {
            return null;
        }
        var count = channel.getInt();
        var labels = new int[count];
        for (int i = 0; i < count; i++) {
            labels[i] = channel.getInt();
        }
        return labels;
    }

    protected static NodeCommand.IndexData deserializeNodeIndexData(ReadableChannel channel) throws IOException {
        var header = channel.get();
        var indexData = new NodeCommand.IndexData();
        var sizeOfValues = getCompactInt(channel, header & 0x03);
        if (sizeOfValues > 0) {
            indexData.valuesBefore = new byte[sizeOfValues];
            channel.get(indexData.valuesBefore, sizeOfValues);
        }
        var sizeOfLabels = getCompactInt(channel, (header >>> 2) & 0x03);
        if (sizeOfLabels > 0) {
            indexData.labelsBefore = new byte[sizeOfLabels];
            channel.get(indexData.labelsBefore, sizeOfLabels);
        }
        var unchangedSizeCode = (header >>> 4) & 0x03;
        if (unchangedSizeCode != 0) {
            indexData.unchangedProperties = readSortedIntArray(channel, unchangedSizeCode);
        }
        return indexData;
    }

    @Override
    protected void writeNodeCommand(WritableChannel channel, NodeCommand command) throws IOException {
        channel.put(BlockCommandType.NODE_COMMAND.type);
        writeNodeCommandHeader(channel, command);
        writeNodeCommandData(channel, command);
    }

    protected void writeNodeCommandHeader(WritableChannel channel, NodeCommand command) throws IOException {
        // First header byte:
        //   [oepl,xdii]
        //   i: node id size code
        //   x: has x1
        //   d: has xd
        //   o: xd is unchanged, only id provided
        //   l: has label changes
        //   p: has properties changes
        //   e: has index data
        //
        // Second header byte:
        //   [xxdd,cczz]
        //   x: size code of updated/created/unchanged xd id
        //   d: size code of number of deleted big records
        //   c: size code of number of created big records
        //   z: size code of deleted xd id
        //
        // Third header byte:
        //   [nmkj,hwgg]
        //   g: size code for number of huge properties
        //   w: had huge properties
        //   h: has huge properties
        //   j: had huge labels
        //   k: has huge labels
        //   m: has added huge labels
        //   n: has removed huge labels

        // Write first header
        int header = longSizeCode(command.nodeId);
        header |= command.x1 != null ? NODE_H1_FLAG_HAS_X1 : 0;
        header |= command.xd != null ? NODE_H1_FLAG_HAS_XD : 0;
        header |= command.unchangedXdId != BlockConstants.NULL ? NODE_H1_FLAG_HAS_XD_ID : 0;
        header |= command.labelsChanged ? NODE_H1_FLAG_LABELS_CHANGED : 0;
        header |= command.propertiesChanged ? NODE_H1_FLAG_PROPERTIES_CHANGED : 0;
        header |= command.indexData != null ? NODE_H1_FLAG_HAS_INDEX_DATA : 0;
        channel.put((byte) (header & 0xff));

        // Write second header
        header = longSizeCode(command.deletedXdId + 1);
        var numCreatedBig = nullSafeSize(command.createdBigValueRecords);
        var numDeletedBig = nullSafeSize(command.deletedBigValueRecords);
        header |= intSizeCode(numCreatedBig) << 2;
        header |= intSizeCode(numDeletedBig) << 4;
        var xdId = command.xdId();
        if (xdId != BlockConstants.NULL) {
            header |= longSizeCode(xdId) << 6;
        }
        channel.put((byte) (header & 0xff));

        // Write third header
        var numHugeNodeProperties = nullSafeSize(command.hugeEntityProperties);
        header = intSizeCode(numHugeNodeProperties);
        header |= command.hadHugeProperties ? NODE_H3_FLAG_HAD_HUGE_PROPERTIES : 0;
        header |= command.hasHugeProperties ? NODE_H3_FLAG_HAS_HUGE_PROPERTIES : 0;
        header |= command.hadHugeLabels ? NODE_H3_FLAG_HAD_HUGE_LABELS : 0;
        header |= command.hasHugeLabels ? NODE_H3_FLAG_HAS_HUGE_LABELS : 0;
        header |= command.addedHugeLabels != null ? NODE_H3_FLAG_HAS_ADDED_HUGE_LABELS : 0;
        header |= command.removedHugeLabels != null ? NODE_H3_FLAG_HAS_REMOVED_HUGE_LABELS : 0;
        channel.put((byte) header);
    }

    protected void writeNodeCommandData(WritableChannel channel, NodeCommand command) throws IOException {
        var xdId = command.xdId();
        var numHugeNodeProperties = nullSafeSize(command.hugeEntityProperties);

        putCompactLong(channel, command.nodeId);
        serializeX1IfPresent(channel, command);
        if (xdId != BlockConstants.NULL) {
            putCompactLong(channel, xdId);
            serializeXdIfPresent(channel, command);
        }
        if (command.indexData != null) {
            serializeNodeIndexData(channel, command.indexData);
        }
        serializeBigPropertyValueRecordsWithCountHeader(channel, command.createdBigValueRecords, false);
        serializeBigPropertyValueRecordsWithCountHeader(channel, command.deletedBigValueRecords, true);
        if (command.deletedXdId >= 0) {
            putCompactLong(channel, command.deletedXdId + 1);
            channel.put((byte) command.deletedXdSize);
        }
        if (numHugeNodeProperties > 0) {
            putCompactInt(channel, numHugeNodeProperties);
            serializeHugeNodeProperties(channel, command.hugeEntityProperties);
        }
        serializeHugeLabels(channel, command.addedHugeLabels);
        serializeHugeLabels(channel, command.removedHugeLabels);
    }

    protected static void serializeNodeIndexData(WritableChannel channel, NodeCommand.IndexData indexData)
            throws IOException {
        // Write header
        //   [--uu,llvv]
        //   v: number of bits needed for size of property buffer
        //   l: number of bits needed for size of labels buffer
        //   u: number of bits needed for length of list of unchanged properties
        var sizeOfValues = nullSafeSize(indexData.valuesBefore);
        var sizeOfLabels = nullSafeSize(indexData.labelsBefore);
        var sizeOfUnchanged = nullSafeSize(indexData.unchangedProperties);
        var header = intSizeCode(sizeOfValues);
        header |= intSizeCode(sizeOfLabels) << 2;
        header |= intSizeCode(sizeOfUnchanged) << 4;
        channel.put((byte) header);

        // Actual values
        if (sizeOfValues > 0) {
            putCompactInt(channel, sizeOfValues);
            channel.put(indexData.valuesBefore, sizeOfValues);
        }
        if (sizeOfLabels > 0) {
            putCompactInt(channel, sizeOfLabels);
            channel.put(indexData.labelsBefore, sizeOfLabels);
        }
        if (sizeOfUnchanged > 0) {
            writeSortedIntArray(channel, indexData.unchangedProperties);
        }
    }

    private static void serializeX1IfPresent(WritableChannel channel, X1XdCommand command) throws IOException {
        if (command.x1 != null) {
            assert command.x1.length <= Byte.MAX_VALUE;
            channel.put((byte) command.x1.length);
            channel.put(command.x1, command.x1.length);
        }
    }

    private static void serializeXdIfPresent(WritableChannel channel, X1XdCommand command) throws IOException {
        if (command.xd != null) {
            // XD header:
            // [ciii,iiii]
            // c: XD record created
            // i: id size
            //
            // [dddd,dddd][dddd,dddd]
            // d: data size
            assert (command.xd.idSize & X1XD_MASK_XD_ID_SIZE) == command.xd.idSize : command.xd.idSize;
            byte firstHeaderByte = (byte) (command.xd.idSize | (command.xdCreated ? X1XD_FLAG_XD_CREATED : 0));
            channel.put(firstHeaderByte);
            channel.putShort((short) command.xd.data.limit());
            channel.put(command.xd.data.array(), command.xd.data.arrayOffset(), command.xd.data.limit());
        } else {
            assert command.unchangedXdId != BlockConstants.NULL;
        }
    }

    protected void deserializeSparseRelationships(ReadableChannel channel, RelationshipsCommand command)
            throws IOException {
        //    CREATE
        //      [ix--,GGII]
        //
        //    UPDATE
        //      [ixdz,GGPP]
        //
        //      if d or o or z:
        //          [o-mm,DDII]
        //
        //    DELETE
        //      [i-mm,PPDD]
        //
        //    x: has x1
        //    d: has xd changes
        //    o: xd is unchanged, only id provided
        //    i: has sparse index data
        //    I: Size code of updated/created/unchanged XD id
        //    D: Size code of deleted XD id
        //    G: Size code of created types/groups
        //    P: Size code of deleted types groups
        //    m: size code of deleted sparse mapped relationship ids
        //    z: has deleted sparse mapped relationships
        //
        //    if x:
        //      [ size of x1 ]
        //      .. x1 bytes ..
        //
        //    if I != 0:
        //      .. updated xd id ..
        //      [ updated xd data size]
        //      .. xd data ..
        //
        //    if D != 0:
        //      .. deleted xd id ..
        //      [ deleted xd data size]
        //
        var header = channel.get();
        var hasIndexData = (header & 0b1000_0000) != 0;
        var hasX1 = false;
        var sizeCodeXdId = 0;
        var sizeCodeDeletedXdId = 0;
        var sizeCodeCreatedTypes = 0;
        var sizeCodeDeletedTypes = 0;
        var sizeCodeDeletedSparseIdMaps = 0;
        var hasXdIdOnly = false;
        switch (command.mode) {
            case CREATE -> {
                hasX1 = (header & 0b0100_0000) != 0;
                sizeCodeXdId = header & 0x03;
                sizeCodeCreatedTypes = (header >> 2) & 0x03;
            }
            case UPDATE -> {
                hasX1 = (header & 0b0100_0000) != 0;
                sizeCodeCreatedTypes = (header >> 2) & 0x03;
                sizeCodeDeletedTypes = header & 0x03;
                var hasXd = (header & 0b0010_0000) != 0;
                var hasDeletedSparseIdMaps = (header & 0b0001_0000) != 0;
                if (hasXd || hasXdIdOnly || hasDeletedSparseIdMaps) {
                    var extraHeader = channel.get();
                    hasXdIdOnly = (extraHeader & 0b1000_0000) != 0;
                    sizeCodeXdId = extraHeader & 0x03;
                    sizeCodeDeletedXdId = (extraHeader >> 2) & 0x03;
                    sizeCodeDeletedSparseIdMaps = (extraHeader >> 4) & 0x03;
                }
            }
            case DELETE -> {
                sizeCodeDeletedXdId = header & 0x03;
                sizeCodeDeletedTypes = (header >> 2) & 0x03;
                sizeCodeDeletedSparseIdMaps = (header >> 4) & 0x03;
            }
            default -> {}
        }

        // X1
        if (hasX1) {
            deserializeX1(command, channel);
        }

        // XD
        if (sizeCodeXdId != 0) {
            var xdId = getCompactLong(channel, sizeCodeXdId) - 1;
            deserializeXdRecord(command, channel, !hasXdIdOnly, xdId);
        }

        // Deleted XD
        if (sizeCodeDeletedXdId != 0) {
            command.deletedXdId = getCompactLong(channel, sizeCodeDeletedXdId) - 1;
            command.deletedXdSize = channel.get() & 0xff;
        }

        // Sparse index data
        if (hasIndexData) {
            command.sparseIndexData = deserializeSparseRelationshipsIndexData(channel);
        }

        // Created sparse types
        if (sizeCodeCreatedTypes != 0) {
            int[] types = readSortedIntArray(channel, sizeCodeCreatedTypes);
            command.createdSparseOutgoingTypes =
                    HeapTrackingIntArrayList.newIntArrayList(types.length, command.memoryTracker);
            command.createdSparseOutgoingTypes.addAll(types);
        }

        // Deleted sparse types
        if (sizeCodeDeletedTypes != 0) {
            int[] types = readSortedIntArray(channel, sizeCodeDeletedTypes);
            command.deletedSparseOutgoingTypes =
                    HeapTrackingIntArrayList.newIntArrayList(types.length, command.memoryTracker);
            command.deletedSparseOutgoingTypes.addAll(types);
        }

        // Deleted mapped relationship ids from sparse
        if (sizeCodeDeletedSparseIdMaps != 0) {
            command.deletedSparseIdMaps =
                    idMapsWithoutEnds(readSortedLongArray(channel, sizeCodeDeletedSparseIdMaps), command.memoryTracker);
        }
    }

    protected void deserializeDenseRelationships(
            ReadableChannel channel, RelationshipsCommand command, MemoryTracker memoryTracker) throws IOException {
        //    [e---,--RR]
        //    .. dense relationship changes ..
        //
        //    R: Size code number of dense relationship changes
        //    e: dense edge flag
        //
        var header = channel.get();
        command.denseEdge = (header & 0b1000_0000) != 0;
        var num = getCompactInt(channel, header & 0x03);

        // Dense relationships
        if (num > 0) {
            command.denseRelationships = HeapTrackingArrayList.newArrayList(command.memoryTracker);
            var previousType = 0;
            while (num-- > 0) {
                var relationship = deserializeDenseRelationship(channel, previousType);
                memoryTracker.allocateHeap(relationship.heapMemorySize(true));
                command.denseRelationships.add(relationship);
                previousType = relationship.type;
            }
        }
    }

    protected void serializeSparseRelationships(WritableChannel channel, RelationshipsCommand command)
            throws IOException {
        var hasIndexData = command.sparseIndexData != null;
        var hasX1 = command.x1 != null;
        var header = (byte) ((hasIndexData ? 0b1000_0000 : 0) | (hasX1 ? 0b0100_0000 : 0));
        var numCreatedTypes = nullSafeSize(command.createdSparseOutgoingTypes);
        var sizeCodeCreatedTypes = intSizeCode(numCreatedTypes);
        var numDeletedTypes = nullSafeSize(command.deletedSparseOutgoingTypes);
        var sizeCodeDeletedTypes = intSizeCode(numDeletedTypes);
        var xdId = command.xdId();
        var sizeCodeXdId = xdId != BlockConstants.NULL ? longSizeCode(xdId + 1) : 0;
        var sizeCodeDeletedXdId = longSizeCode(command.deletedXdId + 1);
        var numDeletedSparseIdMaps = nullSafeSize(command.deletedSparseIdMaps);
        var sizeCodeDeletedSparseIdMaps = intSizeCode(numDeletedSparseIdMaps);
        var extraHeader = (byte) 0;
        switch (command.mode) {
            case CREATE -> header |= (byte) ((sizeCodeCreatedTypes << 2) | sizeCodeXdId);
            case UPDATE -> {
                var needExtraHeader = sizeCodeDeletedXdId != 0 || sizeCodeXdId != 0 || numDeletedSparseIdMaps > 0;
                header |= (byte) ((needExtraHeader ? 0b0010_0000 : 0)
                        | (numDeletedSparseIdMaps > 0 ? 0b0001_0000 : 0)
                        | (sizeCodeCreatedTypes << 2)
                        | sizeCodeDeletedTypes);
                extraHeader = (byte) ((command.unchangedXdId != BlockConstants.NULL ? 0b1000_0000 : 0)
                        | (sizeCodeDeletedSparseIdMaps << 4)
                        | (sizeCodeDeletedXdId << 2)
                        | sizeCodeXdId);
            }
            case DELETE ->
                header |=
                        (byte) ((sizeCodeDeletedSparseIdMaps << 4) | (sizeCodeDeletedTypes << 2) | sizeCodeDeletedXdId);
            default -> {}
        }
        channel.put(header);
        if (extraHeader != 0) {
            channel.put(extraHeader);
        }

        // X1
        serializeX1IfPresent(channel, command);

        // XD
        if (sizeCodeXdId != 0) {
            putCompactLong(channel, xdId + 1);
            serializeXdIfPresent(channel, command);
        }

        // Deleted XD
        if (sizeCodeDeletedXdId != 0) {
            putCompactLong(channel, command.deletedXdId + 1);
            channel.put((byte) command.deletedXdSize);
        }

        // Sparse index data
        if (hasIndexData) {
            serializeSparseRelationshipsIndexData(channel, command.sparseIndexData);
        }

        // Created sparse types
        if (sizeCodeCreatedTypes != 0) {
            writeSortedIntArray(channel, command.createdSparseOutgoingTypes.toArray());
        }

        // Deleted sparse types
        if (sizeCodeDeletedTypes != 0) {
            writeSortedIntArray(channel, command.deletedSparseOutgoingTypes.toArray());
        }

        // Deleted mapped relationship ids from sparse
        if (numDeletedSparseIdMaps != 0) {
            writeSortedLongArray(channel, sortedRelationshipIds(command.deletedSparseIdMaps));
        }
    }

    protected static long[] sortedRelationshipIds(List<RelationshipsCommand.IdMap> idMaps) {
        return idMaps.stream()
                .mapToLong(RelationshipsCommand.IdMap::relationshipId)
                .sorted()
                .toArray();
    }

    /**
     * Formats before V2026_11 keep only the ids of deleted mappings. Only reverse application for mutliversion needs
     * the other node and type.
     */
    protected static HeapTrackingArrayList<RelationshipsCommand.IdMap> idMapsWithoutEnds(
            long[] relationshipIds, MemoryTracker memoryTracker) {
        HeapTrackingArrayList<RelationshipsCommand.IdMap> idMaps =
                HeapTrackingArrayList.newArrayList(relationshipIds.length, memoryTracker);
        for (long relationshipId : relationshipIds) {
            idMaps.add(new RelationshipsCommand.IdMap(relationshipId, BlockConstants.NULL, TokenConstants.NO_TOKEN));
        }
        return idMaps;
    }

    protected static void serializeSparseRelationshipsIndexData(
            WritableChannel channel, RelationshipsCommand.IndexData indexData) throws IOException {
        var numChanges = nullSafeSize(indexData.changes);
        var numDeletes = nullSafeSize(indexData.deletes);
        var header = (byte) (intSizeCode(numChanges) | intSizeCode(numDeletes) << 2);
        channel.put(header);
        // Serialize the sizes
        putCompactInt(channel, numChanges);
        putCompactInt(channel, numDeletes);
        // Serialize the actual data
        serializeSparseRelationshipsIndexDataChanges(channel, indexData.changes);
        serializeSparseRelationshipsIndexDataDeletes(channel, indexData.deletes);
    }

    private static void serializeSparseRelationshipsIndexDataChanges(
            WritableChannel channel, FastList<RelationshipsCommand.IndexData.Change> changes) throws IOException {
        var index = -1;
        for (var change : changes) {
            assert change.index() > index;
            var sizeUnchangedKeys = nullSafeSize(change.unchangedKeys());
            var sizeValues = nullSafeSize(change.values());
            var isCreate = sizeUnchangedKeys == 0 && sizeValues == 0;
            var indexDelta = change.index() - (index + 1);
            var header = (byte) intSizeCode(indexDelta);
            if (isCreate) {
                // CREATE
                // TODO: Handle sequences to reduce amount of data written
                header |= 0b1000_0000;
            } else {
                // UPDATE
                header |= (intSizeCode(sizeValues) << 2) | (intSizeCode(sizeUnchangedKeys) << 4);
            }
            channel.put(header);
            putCompactInt(channel, indexDelta);
            if (sizeValues != 0) {
                putCompactInt(channel, sizeValues);
                channel.put(change.values(), sizeValues);
            }
            if (sizeUnchangedKeys != 0) {
                writeSortedIntArray(channel, change.unchangedKeys());
            }
            index = change.index();
        }
    }

    private static void serializeSparseRelationshipsIndexDataDeletes(
            WritableChannel channel, FastList<RelationshipsCommand.IndexData.Delete> deletes) throws IOException {
        var previousType = 0;
        var previousOther = 0L;
        var previousCompactRelationshipId = 0L;
        deletes.sortThis();
        for (var delete : deletes) {
            if (previousType != delete.type()) {
                previousOther = 0;
                previousCompactRelationshipId = 0;
            }
            if (previousOther != delete.otherNodeId()) {
                previousCompactRelationshipId = 0;
            }
            var typeDelta = delete.type() - previousType;
            var otherDelta = delete.otherNodeId() - previousOther;
            var compactRelationshipDelta = delete.compactRelationshipId() - previousCompactRelationshipId;
            assert typeDelta >= 0 && otherDelta >= 0 && compactRelationshipDelta >= 0;
            var valuesSize = nullSafeSize(delete.values());
            var header = (byte) (intSizeCode(typeDelta)
                    | (longSizeCode(otherDelta) << 2)
                    | (longSizeCode(compactRelationshipDelta) << 4)
                    | (intSizeCode(valuesSize) << 6));
            channel.put(header);
            putCompactInt(channel, typeDelta);
            putCompactLong(channel, otherDelta);
            putCompactLong(channel, compactRelationshipDelta);
            if (valuesSize != 0) {
                putCompactInt(channel, valuesSize);
                channel.put(delete.values(), valuesSize);
            }
            previousType = delete.type();
            previousOther = delete.otherNodeId();
            previousCompactRelationshipId = delete.compactRelationshipId();
        }
    }

    protected void serializeDense(WritableChannel channel, RelationshipsCommand command) throws IOException {
        var num = nullSafeSize(command.denseRelationships);
        var sizeCodeNum = intSizeCode(num);
        var header = (byte) ((command.denseEdge ? 0b1000_0000 : 0) | sizeCodeNum);
        channel.put(header);

        // Dense relationships
        putCompactInt(channel, num);
        if (command.denseRelationships != null) {
            var previousType = 0;
            for (var relationship : command.denseRelationships) {
                serializeDenseRelationship(channel, relationship, previousType);
                previousType = relationship.type;
            }
        }
    }

    protected static void serializeRelationshipIdMap(
            WritableChannel channel, HeapTrackingArrayList<RelationshipsCommand.IdMap> ids) throws IOException {
        for (var id : ids) {
            // [--rr,ttoo]
            var sizeCodeRelationshipId = longSizeCode(id.relationshipId());
            var sizeCodeType = intSizeCode(id.type());
            var sizeCodeOtherNodeId = longSizeCode(id.otherNodeId());
            var header = (byte) ((sizeCodeRelationshipId << 4) | (sizeCodeType << 2) | sizeCodeOtherNodeId);
            channel.put(header);
            putCompactLong(channel, id.relationshipId());
            putCompactInt(channel, id.type());
            putCompactLong(channel, id.otherNodeId());
        }
    }

    private static void serializeNamedToken(WritableChannel channel, NamedToken token) throws IOException {
        channel.putInt(token.id());
        serializeString(channel, token.name());
    }

    @Override
    protected BlockCommand.LabelToken readLabelTokenCommand(ReadableChannel channel, MemoryTracker memoryTracker)
            throws IOException {
        return BlockCommand.LabelToken.create(this, deserializeNamedToken(channel), memoryTracker);
    }

    @Override
    protected void writeLabelTokenCommand(WritableChannel channel, BlockCommand.LabelToken command) throws IOException {
        channel.put(BlockCommandType.LABEL_TOKEN.type);
        serializeNamedToken(channel, command.token);
    }

    @Override
    protected BlockCommand.RelationshipTypeToken readRelationshipTypeTokenCommand(
            ReadableChannel channel, MemoryTracker memoryTracker) throws IOException {
        return BlockCommand.RelationshipTypeToken.create(this, deserializeNamedToken(channel), memoryTracker);
    }

    @Override
    protected void writeRelationshipTypeTokenCommand(
            WritableChannel channel, BlockCommand.RelationshipTypeToken command) throws IOException {
        channel.put(BlockCommandType.RELATIONSHIP_TYPE_TOKEN.type);
        serializeNamedToken(channel, command.token);
    }

    @Override
    protected BlockCommand.PropertyKeyToken readPropertyKeyTokenCommand(
            ReadableChannel channel, MemoryTracker memoryTracker) throws IOException {
        return BlockCommand.PropertyKeyToken.create(this, deserializeNamedToken(channel), memoryTracker);
    }

    @Override
    protected void writePropertyKeyTokenCommand(WritableChannel channel, BlockCommand.PropertyKeyToken command)
            throws IOException {
        channel.put(BlockCommandType.PROPERTY_KEY_TOKEN.type);
        serializeNamedToken(channel, command.token);
    }

    @Override
    protected BlockCommand.Schema readSchemaCommand(ReadableChannel channel, MemoryTracker memoryTracker)
            throws IOException {
        var descriptorId = channel.getLong();
        var mode = Mode.values()[channel.get()];

        var numProperties = channel.getInt();
        Map<String, Value> properties = HeapTrackingCollections.newMap(memoryTracker);
        for (int i = 0; i < numProperties; i++) {
            String key = deserializeString(channel);
            Value value = readSchemaRuleValue(channel);
            properties.put(key, value);
        }

        try {
            var schemaRule = SchemaRuleMapifier.unmapifySchemaRule(descriptorId, properties);
            return BlockCommand.Schema.createWithoutValidation(this, schemaRule, mode, memoryTracker);
        } catch (MalformedSchemaRuleException e) {
            throw new IOException("Could not read schema", e);
        }
    }

    @Override
    protected void writeSchemaCommand(WritableChannel channel, BlockCommand.Schema command) throws IOException {
        channel.put(BlockCommandType.SCHEMA.type);
        channel.putLong(command.descriptor.getId());
        channel.put((byte) command.mode.ordinal());
        var properties = SchemaRuleMapifier.mapifySchemaRule(command.descriptor);
        channel.putInt(properties.size());
        // The map returned from SchemaRuleMapifier.mapifySchemaRule is sorted to ensure deterministic checksums
        assert properties instanceof SortedMap<String, Value> : "Schema rules must be mapped deterministically";
        for (var property : properties.entrySet()) {
            serializeString(channel, property.getKey());
            writeSchemaRuleValue(channel, property.getValue());
        }
    }

    protected void writeSchemaRuleValue(WritableChannel channel, Value value) throws IOException {
        if (value.valueGroup() == ValueGroup.TEXT) {
            channel.put(SCHEMA_VALUE_TYPE_STRING);
            serializeString(channel, ((TextValue) value).stringValue());
        } else if (value.valueGroup() == ValueGroup.BOOLEAN) {
            channel.put(SCHEMA_VALUE_TYPE_BOOLEAN);
            channel.put((byte) (((BooleanValue) value).booleanValue() ? 1 : 0));
        } else if (value instanceof IntValue) {
            channel.put(SCHEMA_VALUE_TYPE_INT);
            channel.putInt(((IntValue) value).value());
        } else if (value instanceof LongValue) {
            channel.put(SCHEMA_VALUE_TYPE_LONG);
            channel.putLong(((LongValue) value).value());
        } else if (value instanceof IntArray) {
            channel.put(SCHEMA_VALUE_TYPE_INT_ARRAY);
            int[] array = ((IntArray) value).asObjectCopy();
            channel.putInt(array.length);
            for (int item : array) {
                channel.putInt(item);
            }
        } else if (value instanceof DoubleArray) {
            channel.put(SCHEMA_VALUE_TYPE_DOUBLE_ARRAY);
            double[] array = ((DoubleArray) value).asObjectCopy();
            channel.putInt(array.length);
            for (double item : array) {
                channel.putLong(Double.doubleToLongBits(item));
            }
        } else if (value instanceof StringArray) {
            channel.put(SCHEMA_VALUE_TYPE_STRING_ARRAY);
            String[] array = ((StringArray) value).asObjectCopy();
            channel.putInt(array.length);
            for (String item : array) {
                serializeString(channel, item);
            }
        } else {
            throw new UnsupportedOperationException("Unsupported value type " + value + " " + value.getClass());
        }
    }

    @Override
    protected BlockCommand.NodeCount readNodeCountCommand(ReadableChannel channel, MemoryTracker memoryTracker)
            throws IOException {
        var header = channel.get();
        var labelIsAny = (header & 0b100000) != 0;
        var labelId = labelIsAny ? TokenConstants.ANY_LABEL : getCompactInt(channel, header & 0x3);
        var absCount = getCompactLong(channel, (header >>> 2) & 0x3);
        var count = (header & 0b10000) == 0 ? absCount : -absCount;
        return BlockCommand.NodeCount.create(this, labelId, count, memoryTracker);
    }

    @Override
    protected void writeNodeCountCommand(WritableChannel channel, BlockCommand.NodeCount command) throws IOException {
        channel.put(BlockCommandType.NODE_COUNT.type);
        var labelIsAny = command.labelId == TokenConstants.ANY_LABEL;
        var countIsNegative = command.count < 0;
        var absCount = Math.abs(command.count);
        byte header = 0;
        header |= labelIsAny ? 0 : intSizeCode(command.labelId);
        header |= longSizeCode(absCount) << 2;
        header |= countIsNegative ? 0b10000 : 0;
        header |= labelIsAny ? 0b100000 : 0;
        channel.put(header);
        if (!labelIsAny) {
            putCompactInt(channel, command.labelId);
        }
        putCompactLong(channel, absCount);
    }

    @Override
    protected BlockCommand.RelationshipCount readRelationshipCountCommand(
            ReadableChannel channel, MemoryTracker memoryTracker) throws IOException {
        var header1 = channel.get();
        var header2 = channel.get();
        var startLabelIsAny = (header2 & 0b1) != 0;
        var typeIsAny = (header2 & 0b10) != 0;
        var endLabelIsAny = (header2 & 0b100) != 0;
        var countIsNegative = (header2 & 0b1000) != 0;
        var startLabelId = startLabelIsAny ? TokenConstants.ANY_LABEL : getCompactInt(channel, header1 & 0x3);
        var typeId = typeIsAny ? TokenConstants.ANY_RELATIONSHIP_TYPE : getCompactInt(channel, (header1 >>> 2) & 0x3);
        var endLabelId = endLabelIsAny ? TokenConstants.ANY_LABEL : getCompactInt(channel, (header1 >>> 4) & 0x3);
        var absCount = getCompactLong(channel, (header1 >>> 6) & 0x3);
        var count = countIsNegative ? -absCount : absCount;
        return BlockCommand.RelationshipCount.create(this, startLabelId, typeId, endLabelId, count, memoryTracker);
    }

    @Override
    protected void writeRelationshipCountCommand(WritableChannel channel, BlockCommand.RelationshipCount command)
            throws IOException {
        channel.put(BlockCommandType.RELATIONSHIP_COUNT.type);
        var countIsNegative = command.count < 0;
        var absCount = Math.abs(command.count);
        byte header1 = 0;
        header1 |= intSizeCode(command.startLabelId);
        header1 |= intSizeCode(command.typeId) << 2;
        header1 |= intSizeCode(command.endLabelId) << 4;
        header1 |= longSizeCode(absCount) << 6;
        channel.put(header1);
        byte header2 = 0;
        var startLabelIsAny = command.startLabelId == TokenConstants.ANY_LABEL;
        var typeIsAny = command.typeId == TokenConstants.ANY_RELATIONSHIP_TYPE;
        var endLabelIsAny = command.endLabelId == TokenConstants.ANY_LABEL;
        header2 |= startLabelIsAny ? 0b1 : 0;
        header2 |= typeIsAny ? 0b10 : 0;
        header2 |= endLabelIsAny ? 0b100 : 0;
        header2 |= countIsNegative ? 0b1000 : 0;
        channel.put(header2);
        if (!startLabelIsAny) {
            putCompactInt(channel, command.startLabelId);
        }
        if (!typeIsAny) {
            putCompactInt(channel, command.typeId);
        }
        if (!endLabelIsAny) {
            putCompactInt(channel, command.endLabelId);
        }
        putCompactLong(channel, absCount);
    }

    @Override
    protected BlockCommand.UpgradeCommand readUpgradeCommand(ReadableChannel channel, MemoryTracker memoryTracker)
            throws IOException {
        final var from = KernelVersion.getForVersion(channel.get());
        final var to = KernelVersion.getForVersion(channel.get());
        if (from != kernelVersion()) {
            throw new IllegalStateException("%s version, %s, does not match version upgrading from, %s."
                    .formatted(BlockCommand.UpgradeCommand.class.getSimpleName(), kernelVersion(), from));
        }
        return BlockCommand.UpgradeCommand.create(this, from, to, LogFormat.fromKernelVersion(to), memoryTracker);
    }

    @Override
    protected void writeUpgradeCommand(WritableChannel channel, BlockCommand.UpgradeCommand command)
            throws IOException {
        channel.put(BlockCommandType.UPGRADE_COMMAND.type);
        channel.put(command.from.version());
        channel.put(command.to.version());
    }

    @Override
    protected BlockEnrichmentCommand readEnrichmentCommand(ReadableChannel channel, MemoryTracker memoryTracker)
            throws IOException {
        return new BlockEnrichmentCommand(this, Enrichment.Read.deserialize(kernelVersion(), channel, memoryTracker));
    }

    @Override
    protected void writeEnrichmentCommand(WritableChannel channel, BlockEnrichmentCommand command) throws IOException {
        if (command.enrichment == null) {
            throw new IOException("This command is only for reading and contains no enrichment data");
        }

        channel.put(BlockCommandType.BLOCK_ENRICHMENT_COMMAND.type);
        command.enrichment.serialize(channel);
    }
}
