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
import org.neo4j.io.fs.ReadableChannel;
import org.neo4j.io.fs.WritableChannel;
import org.neo4j.kernel.KernelVersion;
import org.neo4j.memory.MemoryTracker;

public class BlockCommandSerializationV2026_01 extends BlockCommandSerializationV2025_11 {
    static final BlockCommandSerializationV2026_01 V2026_01_INSTANCE =
            new BlockCommandSerializationV2026_01(KernelVersion.V2026_01);
    static final BlockCommandSerializationV2026_01 V2026_02_INSTANCE =
            new BlockCommandSerializationV2026_01(KernelVersion.V2026_02);

    private static final int NODE_H4_MODE_SHIFT = 4;

    private final GraphUpdates.VersionCustomizations versionCustomizations = new GraphUpdates.VersionCustomizations() {
        @Override
        public boolean supportsRelationshipPropertiesDataOffload() {
            return true;
        }

        @Override
        public boolean supportsIdenticalPropertyValueTracking() {
            return true;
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

    protected BlockCommandSerializationV2026_01(KernelVersion kernelVersion) {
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
        //   [xdmm,VVUU]
        //   V: size of number of created vector records
        //   U: size of number of deleted vector records
        //   x: has x1 before state
        //   d: has xd before state
        //   m: mode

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
        header4 |= command.mode.ordinal() << NODE_H4_MODE_SHIFT;

        channel.put((byte) (header4 & 0xFF));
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
        var mode = BlockCommand.MODES[(header4 >>> NODE_H4_MODE_SHIFT) & 0x3];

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
    public GraphUpdates.VersionCustomizations versionCustomizations() {
        return versionCustomizations;
    }
}
