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
import org.neo4j.internal.blockformat.BlockCommand.BlockCommandType;
import org.neo4j.internal.blockformat.BlockCommand.Mode;
import org.neo4j.internal.blockformat.RelationshipsCommand.DenseRelationship;
import org.neo4j.internal.blockformat.RelationshipsCommand.IdMap;
import org.neo4j.io.fs.ReadableChannel;
import org.neo4j.io.fs.WritableChannel;
import org.neo4j.kernel.KernelVersion;
import org.neo4j.memory.MemoryTracker;

public class BlockCommandSerializationV2026_11 extends BlockCommandSerializationV2026_08 {
    static final BlockCommandSerializationV2026_11 V2026_11_INSTANCE =
            new BlockCommandSerializationV2026_11(KernelVersion.V2026_11);

    private static final int RELATIONSHIP_DENSE_MODE_DELETE = 0b00;
    private static final int RELATIONSHIP_DENSE_MODE_UPDATE = 0b01;
    private static final int RELATIONSHIP_DENSE_MODE_EXTENDED = 0b10;
    private static final int RELATIONSHIP_DENSE_MODE_CREATE = 0b11;

    private static final int RELATIONSHIP_DENSE_H1_ID_SIZE_CODE_MASK = 0b0000_0011;
    private static final int RELATIONSHIP_DENSE_H1_ID_SIZE_CODE_SHIFT = 0;
    private static final int RELATIONSHIP_DENSE_H1_OTHER_NODE_SIZE_CODE_MASK = 0b0000_1100;
    private static final int RELATIONSHIP_DENSE_H1_OTHER_NODE_SIZE_CODE_SHIFT = 2;
    private static final int RELATIONSHIP_DENSE_H1_TYPE_DELTA_SIZE_CODE_MASK = 0b0011_0000;
    private static final int RELATIONSHIP_DENSE_H1_TYPE_DELTA_SIZE_CODE_SHIFT = 4;
    private static final int RELATIONSHIP_DENSE_H1_MODE_MASK = 0b1100_0000;
    private static final int RELATIONSHIP_DENSE_H1_MODE_SHIFT = 6;

    private static final int RELATIONSHIP_DENSE_H2_OUTGOING = 0b1000_0000;
    private static final int RELATIONSHIP_DENSE_H2_HAS_INDEX_DATA = 0b0100_0000;
    private static final int RELATIONSHIP_DENSE_H2_UNCHANGED_KEYS_SIZE_CODE_MASK = 0b0011_0000;
    private static final int RELATIONSHIP_DENSE_H2_UNCHANGED_KEYS_SIZE_CODE_SHIFT = 4;
    private static final int RELATIONSHIP_DENSE_H2_INDEX_VALUES_SIZE_CODE_MASK = 0b0000_1100;
    private static final int RELATIONSHIP_DENSE_H2_INDEX_VALUES_SIZE_CODE_SHIFT = 2;
    private static final int RELATIONSHIP_DENSE_H2_DATA_SIZE_CODE_MASK = 0b0000_0011;
    private static final int RELATIONSHIP_DENSE_H2_DATA_SIZE_CODE_SHIFT = 0;
    private static final int RELATIONSHIP_DENSE_H2_DATA_OFFLOADED = 0b11;

    private static final int RELATIONSHIP_DENSE_H3_BEFORE_OFFLOADED = 0b1000_0000;
    private static final int RELATIONSHIP_DENSE_H3_MOVED_FROM_SPARSE = 0b0100_0000;
    private static final int RELATIONSHIP_DENSE_H3_BEFORE_SIZE_CODE_MASK = 0b0000_0011;
    private static final int RELATIONSHIP_DENSE_H3_BEFORE_SIZE_CODE_SHIFT = 0;

    protected BlockCommandSerializationV2026_11(KernelVersion kernelVersion) {
        super(kernelVersion);
    }

    @Override
    protected BlockCommand.GhostWrite readGhostWrite(ReadableChannel channel, MemoryTracker memoryTracker)
            throws IOException {
        //    [----,--PP]
        //    P: size code of the x1 page id
        var header = channel.get();
        var pageId = getCompactLong(channel, header & 0b11);
        return BlockCommand.GhostWrite.create(this, pageId, memoryTracker);
    }

    @Override
    protected void writeGhostWrite(WritableChannel channel, BlockCommand.GhostWrite command) throws IOException {
        channel.put(BlockCommandType.GHOST_WRITE.type());
        channel.put((byte) longSizeCode(command.pageId));
        putCompactLong(channel, command.pageId);
    }

    @Override
    protected void serializeDeletedSparseIdMaps(WritableChannel channel, HeapTrackingArrayList<IdMap> idMaps)
            throws IOException {
        putCompactInt(channel, idMaps.size());
        serializeRelationshipIdMap(channel, idMaps);
    }

    @Override
    protected HeapTrackingArrayList<IdMap> deserializeDeletedSparseIdMaps(
            ReadableChannel channel, int sizeCode, MemoryTracker memoryTracker) throws IOException {
        int num = getCompactInt(channel, sizeCode);
        HeapTrackingArrayList<IdMap> idMaps = HeapTrackingArrayList.newArrayList(num, memoryTracker);
        deserializeRelationshipIdMap(channel, num, idMaps);
        return idMaps;
    }

    @Override
    protected void serializeDenseRelationship(WritableChannel channel, DenseRelationship relationship, int previousType)
            throws IOException {
        // [mmTT,NNII]
        // I - size code of internal id
        // N - size code of other node id
        // T - size code of type delta
        // m - mode: 11 created, 01 updated, 00 deleted (data is the before-image), 10 extended (third header)
        //
        // [oiUU,BBDD]
        // o - outgoing flag
        // i - has index data flag
        // U - size code of list of unchanged properties for index data
        // B - size code of before values for index data
        // D - size code of relationship data, 11 if offloaded
        //
        // [om--,--SS] only when extended
        // o - before properties offloaded
        // m - created by a move from sparse, otherwise updated with before-image
        // S - size code of before data
        //
        // .. internal id ..
        // .. other node id ..
        // .. type delta ..
        // .. data ..
        // .. index data ..
        // .. before data ..
        assert relationship.type >= previousType : "Grouped by type, sorted ascending";
        assert !relationship.propertiesOffloaded || (relationship.data == null || relationship.data.length == 0);
        boolean withBefore = relationship.mode == Mode.UPDATE && relationship.beforeData != null;
        boolean extended = withBefore || relationship.movedFromSparse;
        int typeDelta = relationship.type - previousType;
        int dataLength = nullSafeSize(relationship.data);
        int modeBits = denseRelationshipModeToBits(relationship.mode, extended);
        channel.put(denseRelationshipHeader1(
                modeBits, typeDelta, relationship.otherNodeId, relationship.compactRelationshipId));

        var indexData = relationship.getIndexData();
        int indexValuesLength = indexData != null ? nullSafeSize(indexData.beforeValues()) : 0;
        int indexUnchangedKeysLength = indexData != null ? nullSafeSize(indexData.unchangedKeys()) : 0;
        int dataSizeCode =
                relationship.propertiesOffloaded ? RELATIONSHIP_DENSE_H2_DATA_OFFLOADED : intSizeCode(dataLength);
        channel.put(denseRelationshipHeader2(
                relationship.outgoing, indexData, indexUnchangedKeysLength, indexValuesLength, dataSizeCode));

        int beforeLength = withBefore ? relationship.beforeData.length : 0;
        if (extended) {
            channel.put(denseRelationshipHeader3(relationship, beforeLength));
        }

        putCompactLong(channel, relationship.compactRelationshipId);
        putCompactLong(channel, relationship.otherNodeId);
        putCompactInt(channel, typeDelta);
        if (dataLength > 0) {
            putCompactInt(channel, dataLength);
            channel.put(relationship.data, dataLength);
        }
        if (indexValuesLength > 0) {
            putCompactInt(channel, indexValuesLength);
            channel.put(indexData.beforeValues(), indexValuesLength);
        }
        if (indexUnchangedKeysLength > 0) {
            writeSortedIntArray(channel, indexData.unchangedKeys());
        }
        if (beforeLength > 0) {
            putCompactInt(channel, beforeLength);
            channel.put(relationship.beforeData, beforeLength);
        }
    }

    private static byte denseRelationshipHeader1(
            int modeBits, int typeDelta, long otherNodeId, long compactRelationshipId) {
        return (byte) ((longSizeCode(compactRelationshipId) << RELATIONSHIP_DENSE_H1_ID_SIZE_CODE_SHIFT)
                | (longSizeCode(otherNodeId) << RELATIONSHIP_DENSE_H1_OTHER_NODE_SIZE_CODE_SHIFT)
                | (intSizeCode(typeDelta) << RELATIONSHIP_DENSE_H1_TYPE_DELTA_SIZE_CODE_SHIFT)
                | (modeBits << RELATIONSHIP_DENSE_H1_MODE_SHIFT));
    }

    private static byte denseRelationshipHeader2(
            boolean outgoing,
            DenseRelationship.IndexData indexData,
            int indexUnchangedKeysLength,
            int indexValuesLength,
            int dataSizeCode) {
        return (byte) ((outgoing ? RELATIONSHIP_DENSE_H2_OUTGOING : 0)
                | (indexData != null ? RELATIONSHIP_DENSE_H2_HAS_INDEX_DATA : 0)
                | (intSizeCode(indexUnchangedKeysLength) << RELATIONSHIP_DENSE_H2_UNCHANGED_KEYS_SIZE_CODE_SHIFT)
                | (intSizeCode(indexValuesLength) << RELATIONSHIP_DENSE_H2_INDEX_VALUES_SIZE_CODE_SHIFT)
                | (dataSizeCode << RELATIONSHIP_DENSE_H2_DATA_SIZE_CODE_SHIFT));
    }

    private static byte denseRelationshipHeader3(DenseRelationship relationship, int beforeLength) {
        return (byte) ((relationship.beforePropertiesOffloaded ? RELATIONSHIP_DENSE_H3_BEFORE_OFFLOADED : 0)
                | (relationship.movedFromSparse ? RELATIONSHIP_DENSE_H3_MOVED_FROM_SPARSE : 0)
                | (intSizeCode(beforeLength) << RELATIONSHIP_DENSE_H3_BEFORE_SIZE_CODE_SHIFT));
    }

    private static int denseRelationshipModeToBits(Mode mode, boolean extended) {
        if (extended) {
            return RELATIONSHIP_DENSE_MODE_EXTENDED;
        }
        return switch (mode) {
            case CREATE -> RELATIONSHIP_DENSE_MODE_CREATE;
            case UPDATE -> RELATIONSHIP_DENSE_MODE_UPDATE;
            case DELETE -> RELATIONSHIP_DENSE_MODE_DELETE;
        };
    }

    @Override
    protected DenseRelationship deserializeDenseRelationship(ReadableChannel channel, int previousType)
            throws IOException {
        byte header1 = channel.get();
        byte header2 = channel.get();
        int modeBits = (header1 & RELATIONSHIP_DENSE_H1_MODE_MASK) >> RELATIONSHIP_DENSE_H1_MODE_SHIFT;
        boolean extended = modeBits == RELATIONSHIP_DENSE_MODE_EXTENDED;
        byte header3 = extended ? channel.get() : 0;
        boolean movedFromSparse = (header3 & RELATIONSHIP_DENSE_H3_MOVED_FROM_SPARSE) != 0;
        boolean withBefore = extended && !movedFromSparse;

        int idSizeCode =
                (header1 & RELATIONSHIP_DENSE_H1_ID_SIZE_CODE_MASK) >> RELATIONSHIP_DENSE_H1_ID_SIZE_CODE_SHIFT;
        int otherNodeSizeCode = (header1 & RELATIONSHIP_DENSE_H1_OTHER_NODE_SIZE_CODE_MASK)
                >> RELATIONSHIP_DENSE_H1_OTHER_NODE_SIZE_CODE_SHIFT;
        int typeDeltaSizeCode = (header1 & RELATIONSHIP_DENSE_H1_TYPE_DELTA_SIZE_CODE_MASK)
                >> RELATIONSHIP_DENSE_H1_TYPE_DELTA_SIZE_CODE_SHIFT;
        boolean outgoing = (header2 & RELATIONSHIP_DENSE_H2_OUTGOING) != 0;
        boolean hasIndexData = (header2 & RELATIONSHIP_DENSE_H2_HAS_INDEX_DATA) != 0;
        int unchangedKeysSizeCode = (header2 & RELATIONSHIP_DENSE_H2_UNCHANGED_KEYS_SIZE_CODE_MASK)
                >> RELATIONSHIP_DENSE_H2_UNCHANGED_KEYS_SIZE_CODE_SHIFT;
        int indexValuesSizeCode = (header2 & RELATIONSHIP_DENSE_H2_INDEX_VALUES_SIZE_CODE_MASK)
                >> RELATIONSHIP_DENSE_H2_INDEX_VALUES_SIZE_CODE_SHIFT;
        int dataSizeCode =
                (header2 & RELATIONSHIP_DENSE_H2_DATA_SIZE_CODE_MASK) >> RELATIONSHIP_DENSE_H2_DATA_SIZE_CODE_SHIFT;
        boolean propertiesOffloaded = dataSizeCode == RELATIONSHIP_DENSE_H2_DATA_OFFLOADED;
        boolean beforePropertiesOffloaded = (header3 & RELATIONSHIP_DENSE_H3_BEFORE_OFFLOADED) != 0;
        int beforeSizeCode =
                (header3 & RELATIONSHIP_DENSE_H3_BEFORE_SIZE_CODE_MASK) >> RELATIONSHIP_DENSE_H3_BEFORE_SIZE_CODE_SHIFT;

        long compactRelationshipId = getCompactLong(channel, idSizeCode);
        long otherNodeId = getCompactLong(channel, otherNodeSizeCode);
        int type = previousType + getCompactInt(channel, typeDeltaSizeCode);
        var mode = denseRelationshipModeFromBits(modeBits, movedFromSparse);

        int dataLength = propertiesOffloaded ? 0 : getCompactInt(channel, dataSizeCode);
        var data = dataLength > 0 ? readBytes(channel, dataLength) : null;

        int indexValuesLength = getCompactInt(channel, indexValuesSizeCode);
        var indexValues = indexValuesLength > 0 ? readBytes(channel, indexValuesLength) : null;
        var unchangedKeys = unchangedKeysSizeCode != 0 ? readSortedIntArray(channel, unchangedKeysSizeCode) : null;
        var indexData = hasIndexData ? new DenseRelationship.IndexData(indexValues, unchangedKeys) : null;

        var beforeData = withBefore ? readBytes(channel, getCompactInt(channel, beforeSizeCode)) : null;
        return new DenseRelationship(
                type,
                otherNodeId,
                compactRelationshipId,
                outgoing,
                mode,
                movedFromSparse,
                data,
                propertiesOffloaded,
                beforeData,
                beforePropertiesOffloaded,
                indexData);
    }

    private static Mode denseRelationshipModeFromBits(int modeBits, boolean movedFromSparse) {
        return switch (modeBits) {
            case RELATIONSHIP_DENSE_MODE_DELETE -> Mode.DELETE;
            case RELATIONSHIP_DENSE_MODE_UPDATE -> Mode.UPDATE;
            case RELATIONSHIP_DENSE_MODE_EXTENDED -> movedFromSparse ? Mode.CREATE : Mode.UPDATE;
            case RELATIONSHIP_DENSE_MODE_CREATE -> Mode.CREATE;
            default -> throw new IllegalStateException("Unknown dense relationship mode " + modeBits);
        };
    }

    private static byte[] readBytes(ReadableChannel channel, int length) throws IOException {
        var bytes = new byte[length];
        if (length > 0) {
            channel.get(bytes, length);
        }
        return bytes;
    }
}
