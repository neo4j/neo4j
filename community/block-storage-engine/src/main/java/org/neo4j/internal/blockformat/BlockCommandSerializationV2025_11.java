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
import org.neo4j.collection.trackable.HeapTrackingArrayList;
import org.neo4j.collection.trackable.HeapTrackingIntArrayList;
import org.neo4j.internal.blockformat.RelationshipsCommand.IdMap;
import org.neo4j.io.fs.ReadableChannel;
import org.neo4j.io.fs.WritableChannel;
import org.neo4j.kernel.KernelVersion;
import org.neo4j.memory.MemoryTracker;

public class BlockCommandSerializationV2025_11 extends BlockCommandSerializationV2025_10 {
    static final BlockCommandSerializationV2025_11 INSTANCE =
            new BlockCommandSerializationV2025_11(KernelVersion.V2025_11);

    protected static final int NODE_H4_FLAG_HAS_X1_BEFORE = 0b1000_0000;
    protected static final int NODE_H4_FLAG_HAS_XD_BEFORE = 0b0100_0000;
    private static final int XD_FLAG_XD_DATA_PRESENT = 0b1000_0000;

    private static final int RELATIONSHIP_SPARSE_H1_HAS_INDEX_DATA = 0b1000_0000;
    private static final int RELATIONSHIP_SPARSE_H1_HAS_X1_AFTER = 0b0100_0000;
    private static final int RELATIONSHIP_SPARSE_H1_HAS_XD_AFTER_ID = 0b0010_0000;
    private static final int RELATIONSHIP_SPARSE_H1_HAS_XD_AFTER_FULL_DATA = 0b0001_0000;
    private static final int RELATIONSHIP_SPARSE_H1_XD_AFTER_ID_SIZE_CODE_MASK = 0b0000_0011;
    private static final int RELATIONSHIP_SPARSE_H1_XD_AFTER_ID_SIZE_CODE_SHIFT = 0;
    private static final int RELATIONSHIP_SPARSE_H1_NUM_CREATED_TYPES_SIZE_CODE_MASK = 0b0000_1100;
    private static final int RELATIONSHIP_SPARSE_H1_NUM_CREATED_TYPES_SIZE_CODE_SHIFT = 2;

    private static final int RELATIONSHIP_SPARSE_H2_NUM_DELETED_TYPES_SIZE_CODE_MASK = 0b0000_0011;
    private static final int RELATIONSHIP_SPARSE_H2_NUM_DELETED_TYPES_SIZE_CODE_SHIFT = 0;
    private static final int RELATIONSHIP_SPARSE_H2_NUM_DELETED_SPARSE_ID_MAPS_SIZE_CODE_MASK = 0b0000_1100;
    private static final int RELATIONSHIP_SPARSE_H2_NUM_DELETED_SPARSE_ID_MAPS_SIZE_CODE_SHIFT = 2;
    private static final int RELATIONSHIP_SPARSE_H2_HAS_X1_BEFORE = 0b1000_0000;
    private static final int RELATIONSHIP_SPARSE_H2_HAS_XD_BEFORE = 0b0100_0000;
    private static final int RELATIONSHIP_SPARSE_H2_XD_BEFORE_ID_SIZE_CODE_MASK = 0b0011_0000;
    private static final int RELATIONSHIP_SPARSE_H2_XD_BEFORE_ID_SIZE_CODE_SHIFT = 4;

    protected BlockCommandSerializationV2025_11(KernelVersion kernelVersion) {
        super(kernelVersion);
    }

    @Override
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
        //   x: size code of XD id after state or unchanged XD id
        //   d: size code of number of deleted big records
        //   c: size code of number of created big records
        //   z: size code of XD id before state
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

        // Fourth header byte
        //   [xd__,VVUU]
        //   V: size of number of created vector records
        //   U: size of number of deleted vector records
        //   x: has x1 before state
        //   d: has xd before state

        int header1 = longSizeCode(command.nodeId);
        header1 |= command.x1 != null ? NODE_H1_FLAG_HAS_X1 : 0;
        header1 |= command.xd != null ? NODE_H1_FLAG_HAS_XD : 0;
        header1 |= command.unchangedXdId != BlockConstants.NULL ? NODE_H1_FLAG_HAS_XD_ID : 0;
        header1 |= command.labelsChanged ? NODE_H1_FLAG_LABELS_CHANGED : 0;
        header1 |= command.propertiesChanged ? NODE_H1_FLAG_PROPERTIES_CHANGED : 0;
        header1 |= command.indexData != null ? NODE_H1_FLAG_HAS_INDEX_DATA : 0;
        channel.put((byte) (header1 & 0xff));

        int header2 = command.xdBefore != null ? longSizeCode(command.xdBefore.id) : 0;
        var numCreatedBig = nullSafeSize(command.createdBigValueRecords);
        var numDeletedBig = nullSafeSize(command.deletedBigValueRecords);
        header2 |= intSizeCode(numCreatedBig) << 2;
        header2 |= intSizeCode(numDeletedBig) << 4;
        var xdId = command.xdId();
        if (xdId != BlockConstants.NULL) {
            header2 |= longSizeCode(xdId) << 6;
        }
        channel.put((byte) (header2 & 0xff));

        var numHugeNodeProperties = nullSafeSize(command.hugeEntityProperties);
        int header3 = intSizeCode(numHugeNodeProperties);
        header3 |= command.hadHugeProperties ? NODE_H3_FLAG_HAD_HUGE_PROPERTIES : 0;
        header3 |= command.hasHugeProperties ? NODE_H3_FLAG_HAS_HUGE_PROPERTIES : 0;
        header3 |= command.hadHugeLabels ? NODE_H3_FLAG_HAD_HUGE_LABELS : 0;
        header3 |= command.hasHugeLabels ? NODE_H3_FLAG_HAS_HUGE_LABELS : 0;
        header3 |= command.addedHugeLabels != null ? NODE_H3_FLAG_HAS_ADDED_HUGE_LABELS : 0;
        header3 |= command.removedHugeLabels != null ? NODE_H3_FLAG_HAS_REMOVED_HUGE_LABELS : 0;
        channel.put((byte) (header3 & 0xff));

        int header4 = 0;

        header4 |= intSizeCode(nullSafeSize(command.createdVectorValueRecords)) << 2;
        header4 |= intSizeCode(nullSafeSize(command.deletedVectorValueRecords));
        header4 |= command.x1Before != null ? NODE_H4_FLAG_HAS_X1_BEFORE : 0;
        header4 |= command.xdBefore != null ? NODE_H4_FLAG_HAS_XD_BEFORE : 0;

        channel.put((byte) (header4 & 0xFF));
    }

    @Override
    protected void writeNodeCommandData(WritableChannel channel, NodeCommand command) throws IOException {
        putCompactLong(channel, command.nodeId);
        serializeX1IfPresent(channel, command.x1);
        serializeX1IfPresent(channel, command.x1Before);
        long xdId = command.xdId();
        if (xdId != BlockConstants.NULL) {
            putCompactLong(channel, xdId);
            if (command.xd != null) {
                serializeXd(channel, command.xd);
            }
        }
        if (command.xdBefore != null) {
            putCompactLong(channel, command.xdBefore.id);
            serializeXd(channel, command.xdBefore);
        }
        if (command.indexData != null) {
            serializeNodeIndexData(channel, command.indexData);
        }

        serializeBigPropertyValueRecordsWithCountHeader(channel, command.createdBigValueRecords, false);
        serializeBigPropertyValueRecordsWithCountHeader(channel, command.deletedBigValueRecords, true);

        int numHugeNodeProperties = nullSafeSize(command.hugeEntityProperties);
        if (numHugeNodeProperties > 0) {
            putCompactInt(channel, numHugeNodeProperties);
            serializeHugeNodeProperties(channel, command.hugeEntityProperties);
        }
        serializeHugeLabels(channel, command.addedHugeLabels);
        serializeHugeLabels(channel, command.removedHugeLabels);

        serializeVectorValueRecordsWithCountHeader(channel, command.createdVectorValueRecords, false);
        serializeVectorValueRecordsWithCountHeader(channel, command.deletedVectorValueRecords, true);
    }

    @Override
    protected NodeCommand readNodeCommandData(
            ReadableChannel channel, BlockByteBuffer headers, MemoryTracker memoryTracker) throws IOException {
        byte header1 = headers.get();
        byte header2 = headers.get();
        byte header3 = headers.get();
        byte header4 = headers.get();

        boolean hasX1 = (header1 & NODE_H1_FLAG_HAS_X1) != 0;
        boolean hasXd = (header1 & NODE_H1_FLAG_HAS_XD) != 0;
        boolean hasXdIdOnly = (header1 & NODE_H1_FLAG_HAS_XD_ID) != 0;
        boolean hasIndexData = (header1 & NODE_H1_FLAG_HAS_INDEX_DATA) != 0;
        boolean labelsChanged = (header1 & NODE_H1_FLAG_LABELS_CHANGED) != 0;
        boolean propertiesChanged = (header1 & NODE_H1_FLAG_PROPERTIES_CHANGED) != 0;
        var mode = labelsChanged || propertiesChanged
                ? BlockCommand.Mode.UPDATE
                : hasX1 ? BlockCommand.Mode.CREATE : BlockCommand.Mode.DELETE;

        long nodeId = getCompactLong(channel, header1 & 0x03);
        memoryTracker.allocateHeap(NodeCommand.SHALLOW_SIZE);
        var node = new NodeCommand(this, nodeId, mode, memoryTracker);
        node.labelsChanged = labelsChanged;
        node.propertiesChanged = propertiesChanged;

        if (hasX1) {
            deserializeX1(node, channel);
        }

        boolean hasX1Before = (header4 & NODE_H4_FLAG_HAS_X1_BEFORE) != 0;
        if (hasX1Before) {
            deserializeX1Before(node, channel);
        }

        if (hasXd || hasXdIdOnly) {
            int xdIdSize = (header2 >>> 6) & 0b11;
            var xdId = getCompactLong(channel, xdIdSize);
            deserializeXdRecord(node, channel, hasXd, xdId);
        }
        boolean hasXDBefore = (header4 & NODE_H4_FLAG_HAS_XD_BEFORE) != 0;
        if (hasXDBefore) {
            var xdIdBefore = getCompactLong(channel, header2 & 0b11);
            deserializeXdBefore(node, channel, xdIdBefore);
        }
        calculateDerivedXDData(node);

        if (hasIndexData) {
            node.indexData = deserializeNodeIndexData(channel);
        }

        node.createdBigValueRecords =
                deserializeBigPropertyValueRecordsWithCountHeader(false, channel, (header2 >>> 2) & 0x03);
        node.deletedBigValueRecords =
                deserializeBigPropertyValueRecordsWithCountHeader(true, channel, (header2 >>> 4) & 0x03);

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

        node.createdVectorValueRecords =
                deserializeVectorValueRecordsWithCountHeader(false, channel, (header4 >>> 2) & 0x03);
        node.deletedVectorValueRecords = deserializeVectorValueRecordsWithCountHeader(true, channel, header4 & 0x03);
        return node;
    }

    @Override
    protected void serializeSparseRelationships(WritableChannel channel, RelationshipsCommand command)
            throws IOException {

        // first header
        //    [ixdf,GGII]
        //    i : has index data
        //    x : has x1 after
        //    d : has xd id
        //    f : has xd after full data
        //    GG: Size code of created types/groups
        //    II: Size code of XD after id

        // second header
        //    [abss,mmPP]
        //    mm: size code of deleted sparse mapped relationship ids
        //    PP: Size code of deleted types groups
        //    a - has x1 before
        //    b - has xd before
        //    ss - size code of xd before id

        boolean hasIndexData = command.sparseIndexData != null;
        boolean hasX1After = command.x1 != null;
        long xdIdAfter = command.xdId();
        boolean hasXdIdAfter = xdIdAfter != BlockConstants.NULL;
        boolean hasXdAfertFullData = command.xd != null;
        int sizeCodeXdId = hasXdIdAfter ? longSizeCode(xdIdAfter) : 0;
        int numCreatedTypes = nullSafeSize(command.createdSparseOutgoingTypes);
        int sizeCodeCreatedTypes = intSizeCode(numCreatedTypes);

        byte header1 = (byte) ((hasIndexData ? RELATIONSHIP_SPARSE_H1_HAS_INDEX_DATA : 0)
                | (hasX1After ? RELATIONSHIP_SPARSE_H1_HAS_X1_AFTER : 0)
                | (hasXdIdAfter ? RELATIONSHIP_SPARSE_H1_HAS_XD_AFTER_ID : 0)
                | (hasXdAfertFullData ? RELATIONSHIP_SPARSE_H1_HAS_XD_AFTER_FULL_DATA : 0)
                | (sizeCodeCreatedTypes << RELATIONSHIP_SPARSE_H1_NUM_CREATED_TYPES_SIZE_CODE_SHIFT)
                | sizeCodeXdId << RELATIONSHIP_SPARSE_H1_XD_AFTER_ID_SIZE_CODE_SHIFT);
        channel.put(header1);

        int numDeletedTypes = nullSafeSize(command.deletedSparseOutgoingTypes);
        int sizeCodeDeletedTypes = intSizeCode(numDeletedTypes);
        int numDeletedSparseIdMaps = nullSafeSize(command.deletedSparseIdMaps);
        int sizeCodeDeletedSparseIdMaps = intSizeCode(numDeletedSparseIdMaps);
        boolean hasX1Before = command.x1Before != null;
        boolean hasXDBefore = command.xdBefore != null;
        int xdBeforeIdSizeCode = command.xdBefore != null ? longSizeCode(command.xdBefore.id) : 0;

        byte header2 = (byte)
                ((sizeCodeDeletedSparseIdMaps << RELATIONSHIP_SPARSE_H2_NUM_DELETED_SPARSE_ID_MAPS_SIZE_CODE_SHIFT)
                        | (sizeCodeDeletedTypes << RELATIONSHIP_SPARSE_H2_NUM_DELETED_TYPES_SIZE_CODE_SHIFT)
                        | (hasX1Before ? RELATIONSHIP_SPARSE_H2_HAS_X1_BEFORE : 0)
                        | (hasXDBefore ? RELATIONSHIP_SPARSE_H2_HAS_XD_BEFORE : 0)
                        | (xdBeforeIdSizeCode << RELATIONSHIP_SPARSE_H2_XD_BEFORE_ID_SIZE_CODE_SHIFT));
        channel.put(header2);

        // X1
        serializeX1IfPresent(channel, command.x1);
        serializeX1IfPresent(channel, command.x1Before);

        // XD
        if (hasXdIdAfter) {
            putCompactLong(channel, xdIdAfter);
        }
        if (hasXdAfertFullData) {
            serializeXd(channel, command.xd);
            assert command.xd != null || command.unchangedXdId != BlockConstants.NULL;
        }
        if (command.xdBefore != null) {
            putCompactLong(channel, command.xdBefore.id);
            serializeXd(channel, command.xdBefore);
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
            serializeDeletedSparseIdMaps(channel, command.deletedSparseIdMaps);
        }
    }

    protected void serializeDeletedSparseIdMaps(WritableChannel channel, HeapTrackingArrayList<IdMap> idMaps)
            throws IOException {
        writeSortedLongArray(channel, sortedRelationshipIds(idMaps));
    }

    protected HeapTrackingArrayList<IdMap> deserializeDeletedSparseIdMaps(
            ReadableChannel channel, int sizeCode, MemoryTracker memoryTracker) throws IOException {
        return idMapsWithoutEnds(readSortedLongArray(channel, sizeCode), memoryTracker);
    }

    @Override
    protected void deserializeSparseRelationships(ReadableChannel channel, RelationshipsCommand command)
            throws IOException {

        // first header
        //    [ixdf,GGII]
        //    i : has index data
        //    x : has x1 after
        //    d : has xd id
        //    f : has xd after full data
        //    GG: Size code of created types/groups
        //    II: Size code of XD after id

        // second header
        //    [abss,mmPP]
        //    mm: size code of deleted sparse mapped relationship ids
        //    PP: Size code of deleted types groups
        //    a - has x1 before
        //    b - has xd before
        //    ss - size code of xd before id

        var header1 = channel.get();
        var header2 = channel.get();

        boolean hasIndexData = (header1 & RELATIONSHIP_SPARSE_H1_HAS_INDEX_DATA) != 0;
        boolean hasX1After = (header1 & RELATIONSHIP_SPARSE_H1_HAS_X1_AFTER) != 0;
        boolean hasXdIdAfter = (header1 & RELATIONSHIP_SPARSE_H1_HAS_XD_AFTER_ID) != 0;
        boolean hasXdAfertFullData = (header1 & RELATIONSHIP_SPARSE_H1_HAS_XD_AFTER_FULL_DATA) != 0;
        int sizeCodeCreatedTypes = (header1 & RELATIONSHIP_SPARSE_H1_NUM_CREATED_TYPES_SIZE_CODE_MASK)
                >> RELATIONSHIP_SPARSE_H1_NUM_CREATED_TYPES_SIZE_CODE_SHIFT;
        int sizeCodeXdId = (header1 & RELATIONSHIP_SPARSE_H1_XD_AFTER_ID_SIZE_CODE_MASK)
                >> RELATIONSHIP_SPARSE_H1_XD_AFTER_ID_SIZE_CODE_SHIFT;

        int sizeCodeDeletedTypes = (header2 & RELATIONSHIP_SPARSE_H2_NUM_DELETED_TYPES_SIZE_CODE_MASK)
                >> RELATIONSHIP_SPARSE_H2_NUM_DELETED_TYPES_SIZE_CODE_SHIFT;
        int sizeCodeDeletedSparseIdMaps = (header2 & RELATIONSHIP_SPARSE_H2_NUM_DELETED_SPARSE_ID_MAPS_SIZE_CODE_MASK)
                >> RELATIONSHIP_SPARSE_H2_NUM_DELETED_SPARSE_ID_MAPS_SIZE_CODE_SHIFT;

        boolean hasX1Before = (header2 & RELATIONSHIP_SPARSE_H2_HAS_X1_BEFORE) != 0;
        boolean hasXDBefore = (header2 & RELATIONSHIP_SPARSE_H2_HAS_XD_BEFORE) != 0;
        int xdBeforeIdSizeCode = (header2 & RELATIONSHIP_SPARSE_H2_XD_BEFORE_ID_SIZE_CODE_MASK)
                >> RELATIONSHIP_SPARSE_H2_XD_BEFORE_ID_SIZE_CODE_SHIFT;
        // X1
        if (hasX1After) {
            deserializeX1(command, channel);
        }
        if (hasX1Before) {
            deserializeX1Before(command, channel);
        }

        // XD
        long xdId = readXDId(channel, hasXdIdAfter, sizeCodeXdId);
        deserializeXdRecord(command, channel, hasXdAfertFullData, xdId);

        if (hasXDBefore) {
            long xdBeforeId = getCompactLong(channel, xdBeforeIdSizeCode);
            deserializeXdBefore(command, channel, xdBeforeId);
        }
        calculateDerivedXDData(command);

        // Sparse index data
        if (hasIndexData) {
            command.sparseIndexData = deserializeSparseRelationshipsIndexData(channel);
        }

        // Created sparse types
        if (sizeCodeCreatedTypes != 0) {
            int[] types = readSortedIntArray(channel, sizeCodeCreatedTypes);
            command.createdSparseOutgoingTypes = HeapTrackingIntArrayList.newIntArrayList(command.memoryTracker);
            command.createdSparseOutgoingTypes.addAll(types);
        }

        // Deleted sparse types
        if (sizeCodeDeletedTypes != 0) {
            int[] types = readSortedIntArray(channel, sizeCodeDeletedTypes);
            command.deletedSparseOutgoingTypes = HeapTrackingIntArrayList.newIntArrayList(command.memoryTracker);
            command.deletedSparseOutgoingTypes.addAll(types);
        }

        // Deleted mapped relationship ids from sparse
        if (sizeCodeDeletedSparseIdMaps != 0) {
            command.deletedSparseIdMaps =
                    deserializeDeletedSparseIdMaps(channel, sizeCodeDeletedSparseIdMaps, command.memoryTracker);
        }
    }

    private static long readXDId(ReadableChannel channel, boolean hasXdIdAfter, int sizeCodeXdId) throws IOException {
        if (hasXdIdAfter) {
            return getCompactLong(channel, sizeCodeXdId);
        }
        return BlockConstants.NULL;
    }

    protected static void calculateDerivedXDData(X1XdCommand node) {
        var after = node.xd;
        var before = node.xdBefore;
        node.xdCreated = after != null;
        if (before != null) {
            // There's an existing XD
            if (after != null && before.id == after.id) {
                // This is an in-place update of an existing XD
                if (after.idSize < before.idSize) {
                    // This update shrinks the XD, but its ID remains the same
                    var size = before.idSize - after.idSize;
                    assert (size & 0xff) == size;
                    node.deletedXdSize = size;
                    node.deletedXdId = before.id + after.idSize;
                }
                node.xdCreated = false;
            } else {
                // This is either a deleted or moved XD
                node.deletedXdId = before.id;
                assert (before.idSize & 0xff) == before.idSize;
                node.deletedXdSize = before.idSize;
            }
        }
    }

    private static void serializeX1IfPresent(WritableChannel channel, byte[] x1) throws IOException {
        if (x1 != null) {
            assert x1.length <= Byte.MAX_VALUE;
            channel.put((byte) x1.length);
            channel.put(x1, x1.length);
        }
    }

    protected static void deserializeX1Before(X1XdCommand into, ReadableChannel channel) throws IOException {
        var size = channel.get();
        into.x1Before = new byte[size];
        channel.get(into.x1Before, size);
    }

    protected static void deserializeXdBefore(X1XdCommand into, ReadableChannel channel, long xdId) throws IOException {
        var firstXdHeaderByte = channel.get() & 0xff;
        var xdIdSize = firstXdHeaderByte & X1XD_MASK_XD_ID_SIZE;
        var data = deserializeDataOrNull(channel, firstXdHeaderByte);
        into.xdBefore = new DynamicRecord(xdId, xdIdSize, true, data);
    }

    protected static void deserializeXdRecord(X1XdCommand into, ReadableChannel channel, boolean hasXd, long xdId)
            throws IOException {
        if (hasXd) {
            var firstXdHeaderByte = channel.get() & 0xff;
            var xdIdSize = firstXdHeaderByte & X1XD_MASK_XD_ID_SIZE;
            var data = deserializeDataOrNull(channel, firstXdHeaderByte);
            into.xd = new DynamicRecord(xdId, xdIdSize, true, data);
        } else {
            into.unchangedXdId = xdId;
        }
    }

    private static BlockByteBuffer deserializeDataOrNull(ReadableChannel channel, int firstXdHeaderByte)
            throws IOException {
        boolean dataPresent = (firstXdHeaderByte & XD_FLAG_XD_DATA_PRESENT) != 0;
        if (dataPresent) {
            var dataLength = channel.getShort();
            var data = BlockByteBuffer.wrap(new byte[dataLength]);
            channel.get(data.array(), dataLength);
            return data;
        }
        return null;
    }

    private static void serializeXd(WritableChannel channel, DynamicRecord xd) throws IOException {
        // XD header:
        // [diii,iiii]
        // d: data present
        // i: id size
        //
        // [dddd,dddd][dddd,dddd]
        // d: data size
        assert (xd.idSize & X1XD_MASK_XD_ID_SIZE) == xd.idSize : xd.idSize;
        boolean dataPresent = xd.data != null;
        byte firstHeaderByte = (byte) (xd.idSize | (dataPresent ? XD_FLAG_XD_DATA_PRESENT : 0));
        channel.put(firstHeaderByte);
        if (dataPresent) {
            channel.putShort((short) xd.data.limit());
            channel.put(xd.data.array(), xd.data.arrayOffset(), xd.data.limit());
        }
    }
}
