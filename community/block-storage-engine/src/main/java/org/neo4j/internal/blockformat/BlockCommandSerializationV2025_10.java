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

import static org.neo4j.values.storable.VectorValue.bytesPerDimension;

import java.io.IOException;
import java.util.List;
import org.neo4j.collection.trackable.HeapTrackingArrayList;
import org.neo4j.collection.trackable.HeapTrackingCollections;
import org.neo4j.common.EntityType;
import org.neo4j.graphdb.Vector;
import org.neo4j.internal.blockformat.BlockCommand.BlockCommandType;
import org.neo4j.internal.blockformat.BlockCommand.Mode;
import org.neo4j.internal.blockformat.VectorPropertyValueRecord.VectorRecordId;
import org.neo4j.io.fs.ReadableChannel;
import org.neo4j.io.fs.WritableChannel;
import org.neo4j.kernel.KernelVersion;
import org.neo4j.memory.EmptyMemoryTracker;
import org.neo4j.memory.MemoryTracker;

public class BlockCommandSerializationV2025_10 extends BlockCommandSerializationV2025_07 {
    public static final BlockCommandSerializationV2025_10 INSTANCE =
            new BlockCommandSerializationV2025_10(KernelVersion.V2025_10);

    private static final int NODE_HEADER_SIZE = 4;
    private static final byte VECTOR_OWNER_TYPE_MASK = 0b0000_1000;

    BlockCommandSerializationV2025_10(KernelVersion kernelVersion) {
        super(kernelVersion);
    }

    @Override
    protected void writeNodeCommandHeader(WritableChannel channel, NodeCommand command) throws IOException {
        super.writeNodeCommandHeader(channel, command);

        // Fourth header byte
        //   [____,VVUU]
        //   V: size of number of created vector records
        //   U: size of number of deleted vector records

        int header4 = 0;

        header4 |= intSizeCode(nullSafeSize(command.createdVectorValueRecords)) << 2;
        header4 |= intSizeCode(nullSafeSize(command.deletedVectorValueRecords));

        channel.put((byte) (header4 & 0xFF));
    }

    @Override
    protected void writeNodeCommandData(WritableChannel channel, NodeCommand command) throws IOException {
        super.writeNodeCommandData(channel, command);

        serializeVectorValueRecordsWithCountHeader(channel, command.createdVectorValueRecords, false);
        serializeVectorValueRecordsWithCountHeader(channel, command.deletedVectorValueRecords, true);
    }

    @Override
    protected BlockByteBuffer readNodeCommandHeaders(ReadableChannel channel, MemoryTracker memoryTracker)
            throws IOException {
        return readNodeCommandHeaders(channel, NODE_HEADER_SIZE, memoryTracker);
    }

    @Override
    protected NodeCommand readNodeCommandData(
            ReadableChannel channel, BlockByteBuffer headers, MemoryTracker memoryTracker) throws IOException {
        final NodeCommand node = super.readNodeCommandData(channel, headers, memoryTracker);

        final byte header = headers.get();
        node.createdVectorValueRecords =
                deserializeVectorValueRecordsWithCountHeader(false, channel, (header >>> 2) & 0x03);
        node.deletedVectorValueRecords = deserializeVectorValueRecordsWithCountHeader(true, channel, header & 0x03);
        return node;
    }

    @Override
    protected void writeRelationshipsCommandHeader(WritableChannel channel, RelationshipsCommand command)
            throws IOException {
        // CREATE
        //  [01eh,NNds]
        //  [VV__,CCMM] :: only if e is set
        //  [__ll,kkmm] :: only if h is set
        //
        // UPDATE
        //  [00eh.NNds]
        //  [VVZZ,CCMM] :: only if e is set
        //  [UUll,kkmm] :: only if h is set
        //
        // DELETE
        //  [1hZZ,NNds]
        //  [UUll,kkmm] :: only if h is set
        //
        //  N: size code of node id
        //  C: size code of number of created big records
        //  Z: size code of number of deleted big records
        //  V: size code of number of created vector records
        //  U: size code of number of deleted vector records
        //  M: size code of created sparse mapped relationship ids
        //  d: has dense
        //  s: has sparse
        //  e: has extended header
        //  h: has huge properties (or vector deletes for UPDATE / DELETE)
        //  k: size code of number of created huge relationships
        //  l: size code of number of deleted huge relationships
        //  m: size code of number of huge relationship properties

        final int sizeCodeDeletedBig = intSizeCode(nullSafeSize(command.deletedBigValueRecords));
        final int sizeCodeCreatedBig = intSizeCode(nullSafeSize(command.createdBigValueRecords));
        final int sizeCodeCreatedSparseIdMaps = intSizeCode(nullSafeSize(command.createdSparseIdMaps));
        final int sizeCodeCreatedVectors = intSizeCode(nullSafeSize(command.createdVectorValueRecords));
        final int sizeCodeDeletedVectors = intSizeCode(nullSafeSize(command.deletedVectorValueRecords));
        final boolean shouldHaveExtendedHeader = command.mode != Mode.DELETE
                && (sizeCodeCreatedBig + sizeCodeDeletedBig + sizeCodeCreatedSparseIdMaps + sizeCodeCreatedVectors) > 0;
        final boolean hasHugePropertiesDataOrVectorDeletes = hasHugePropertiesDataOrVectorDeletes(command);

        {
            int header = 0;

            // first nibble
            switch (command.mode) {
                case CREATE:
                    header |= RELATIONSHIPS_HEADER_TYPE_CREATE;
                // fallthrough
                case UPDATE:
                    if (shouldHaveExtendedHeader) {
                        header |= RELATIONSHIPS_HEADER_EXTENDED_BIT;
                    }
                    if (hasHugePropertiesDataOrVectorDeletes) {
                        header |= hasHugePropertiesMask(command.mode);
                    }
                    break;
                case DELETE:
                    header |= RELATIONSHIPS_HEADER_TYPE_DELETE;
                    header |= sizeCodeDeletedBig << 4;
                    if (hasHugePropertiesDataOrVectorDeletes) {
                        header |= hasHugePropertiesMask(command.mode);
                    }
                    break;
            }

            // second nibble
            header |= longSizeCode(command.nodeId) << 2;
            if (command.hasDenseChanges()) {
                header |= RELATIONSHIPS_HEADER_DENSE_BIT;
            }
            if (command.hasSparseChanges()) {
                header |= RELATIONSHIPS_HEADER_SPARSE_BIT;
            }

            channel.put((byte) header);
        }

        if (shouldHaveExtendedHeader) {
            int header = 0;

            // first nibble
            header |= sizeCodeCreatedVectors << 6;
            if (command.mode == Mode.UPDATE) {
                header |= sizeCodeDeletedBig << 4;
            }

            // second nibble
            header |= sizeCodeCreatedBig << 2;
            header |= sizeCodeCreatedSparseIdMaps;

            channel.put((byte) header);
        }

        if (hasHugePropertiesDataOrVectorDeletes) {
            int header = 0;

            // first nibble
            header |= sizeCodeDeletedVectors << 6;
            header |= intSizeCode(nullSafeSize(command.deletedHugeRelationships)) << 4;

            // second nibble
            header |= intSizeCode(nullSafeSize(command.createdHugeRelationships)) << 2;
            header |= intSizeCode(nullSafeSize(command.hugeEntityProperties));

            channel.put((byte) header);
        }
    }

    @Override
    protected void writeRelationshipsCommandData(WritableChannel channel, RelationshipsCommand command)
            throws IOException {
        super.writeRelationshipsCommandData(channel, command);

        serializeVectorValueRecordsWithCountHeader(channel, command.createdVectorValueRecords, false);
        serializeVectorValueRecordsWithCountHeader(channel, command.deletedVectorValueRecords, true);
    }

    protected static boolean hasHugePropertiesDataOrVectorDeletes(RelationshipsCommand command) {
        return hasHugePropertiesData(command)
                || (command.mode != Mode.CREATE && command.deletedVectorValueRecords != null);
    }

    @Override
    protected RelationshipsCommand readRelationshipsCommand(ReadableChannel channel, MemoryTracker memoryTracker)
            throws IOException {
        final byte header = channel.get();
        final Mode mode;
        if ((header & RELATIONSHIPS_HEADER_TYPE_DELETE) != 0) {
            mode = Mode.DELETE;
        } else if ((header & RELATIONSHIPS_HEADER_TYPE_CREATE) != 0) {
            mode = Mode.CREATE;
        } else {
            mode = Mode.UPDATE;
        }

        final boolean hasExtendedHeader = mode != Mode.DELETE && (header & RELATIONSHIPS_HEADER_EXTENDED_BIT) != 0;
        final byte extendedHeader = hasExtendedHeader ? channel.get() : 0;

        final boolean hasHugePropertiesDataOrVectorDeletes = (header & hasHugePropertiesMask(mode)) != 0;
        final byte hugePropertiesDataOrVectorDeletesHeader = hasHugePropertiesDataOrVectorDeletes ? channel.get() : 0;

        final int sizeCodeNodeId = (header >> 2) & 0x03;
        final boolean hasDense = (header & RELATIONSHIPS_HEADER_DENSE_BIT) != 0;
        final boolean hasSparse = mode != Mode.UPDATE || (header & RELATIONSHIPS_HEADER_SPARSE_BIT) != 0;

        // Node id
        final long nodeId = getCompactLong(channel, sizeCodeNodeId);
        memoryTracker.allocateHeap(RelationshipsCommand.SHALLOW_SIZE);
        final RelationshipsCommand command = new RelationshipsCommand(this, nodeId, mode, memoryTracker);

        final int sizeCodeCreatedBig = (extendedHeader >> 2) & 0x03;
        final byte sizeCodeDeletedBigHeader;
        if (mode == Mode.DELETE) {
            sizeCodeDeletedBigHeader = header;
        } else if (hasExtendedHeader && mode == Mode.UPDATE) {
            sizeCodeDeletedBigHeader = extendedHeader;
        } else {
            sizeCodeDeletedBigHeader = 0;
        }
        final int sizeCodeDeletedBig = (sizeCodeDeletedBigHeader >> 4) & 0x03;
        final int sizeCodeCreatedSparseIdMaps = extendedHeader & 0x03;
        final int sizeCodeCreatedVectors = (extendedHeader >>> 6) & 0x03;

        // Created big property records
        int numberCreatedBigPropertyRecords = getCompactInt(channel, sizeCodeCreatedBig);
        while (numberCreatedBigPropertyRecords-- > 0) {
            command.createdBigValueRecord(deserializeBigPropertyValueRecord(false, channel));
        }

        // Deleted big property records
        int numberDeletedBigPropertyRecords = getCompactInt(channel, sizeCodeDeletedBig);
        while (numberDeletedBigPropertyRecords-- > 0) {
            command.deletedBigValueRecord(deserializeBigPropertyValueRecord(true, channel));
        }

        // Mapped sparse relationship ids
        if (sizeCodeCreatedSparseIdMaps != 0) {
            final int numCreatedSparseIdMaps = getCompactInt(channel, sizeCodeCreatedSparseIdMaps);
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

        // Huge properties and vector deletes
        int sizeCodeDeletedVectors = 0;
        if (hasHugePropertiesDataOrVectorDeletes) {
            sizeCodeDeletedVectors = mode != Mode.CREATE ? (hugePropertiesDataOrVectorDeletesHeader >>> 6) & 0x03 : 0;
            deserializeHugeProperties(channel, command, hugePropertiesDataOrVectorDeletesHeader);
        }

        // Created vector property records
        int numberCreatedVectorPropertyRecord = getCompactInt(channel, sizeCodeCreatedVectors);
        while (numberCreatedVectorPropertyRecord-- > 0) {
            command.createdVectorValueRecord(deserializeVectorValueRecord(false, channel));
        }

        // Delete vector property records
        int numberDeletedVectorPropertyRecord = getCompactInt(channel, sizeCodeDeletedVectors);
        while (numberDeletedVectorPropertyRecord-- > 0) {
            command.deletedVectorValueRecord(deserializeVectorValueRecord(true, channel));
        }

        return command;
    }

    protected void serializeVectorValueRecordsWithCountHeader(
            WritableChannel channel, List<VectorPropertyValueRecord> vectorRecords, boolean includeVersion)
            throws IOException {
        final int count = nullSafeSize(vectorRecords);
        putCompactInt(channel, count);
        if (count > 0) {
            for (final VectorPropertyValueRecord record : vectorRecords) {
                serializeVectorValueRecord(channel, record, includeVersion);
            }
        }
    }

    private void serializeVectorValueRecord(
            WritableChannel channel, VectorPropertyValueRecord record, boolean includeVersion) throws IOException {
        // [iioo,t___][ll__,_ccc]
        // [id compact long][owner id compact long][num_bytes compact int][vector payload...] [includeVersion ? version]
        //
        // i: size code of record id
        // o: size code of owner id
        // t: owner type
        // l: size code of data length
        // c: coordinate type

        int idHeader = 0;
        idHeader |= longSizeCode(record.id()) << 6;
        idHeader |= longSizeCode(record.ownerId()) << 4;
        idHeader |= record.ownerType() == EntityType.RELATIONSHIP ? VECTOR_OWNER_TYPE_MASK : 0;
        channel.put((byte) (idHeader & 0xFF));

        int typeHeader = 0;
        final BlockByteBuffer buffer = record.buffer();
        typeHeader |= intSizeCode(buffer.limit()) << 6;
        typeHeader |= vectorCoordinateTypeCode(record.idType().coordinate());
        channel.put((byte) (typeHeader & 0xFF));

        putCompactLong(channel, record.id());
        putCompactLong(channel, record.ownerId());
        putCompactInt(channel, buffer.limit());
        channel.put(buffer.array(), buffer.limit());

        if (includeVersion) {
            assert record.specificFormatVersion() != BlockFormatVersion.UNKNOWN.versionByte;
            channel.put(record.specificFormatVersion());
        } else {
            assert record.specificFormatVersion() == BlockFormatVersion.UNKNOWN.versionByte;
        }
    }

    protected HeapTrackingArrayList<VectorPropertyValueRecord> deserializeVectorValueRecordsWithCountHeader(
            boolean useIncludedVersion, ReadableChannel channel, int sizeCode) throws IOException {
        int numberOfRecords = getCompactInt(channel, sizeCode);
        if (numberOfRecords == 0) {
            return null;
        }
        // Not really tracking this list.. but NodeCommand requires the tracked version.
        final HeapTrackingArrayList<VectorPropertyValueRecord> records =
                HeapTrackingCollections.newArrayList(EmptyMemoryTracker.INSTANCE);
        while (numberOfRecords-- > 0) {
            records.add(deserializeVectorValueRecord(useIncludedVersion, channel));
        }
        return records;
    }

    private VectorPropertyValueRecord deserializeVectorValueRecord(boolean useIncludedVersion, ReadableChannel channel)
            throws IOException {
        final byte idHeader = channel.get();
        final byte typeHeader = channel.get();

        final long id = getCompactLong(channel, (idHeader >>> 6) & 0x3);
        final long ownerId = getCompactLong(channel, (idHeader >> 4) & 0x3);
        final EntityType ownerType =
                (idHeader & VECTOR_OWNER_TYPE_MASK) == 0 ? EntityType.NODE : EntityType.RELATIONSHIP;

        final int bufferSize = getCompactInt(channel, (typeHeader >>> 6) & 0x3);
        final Vector.CoordinateType coordinateType = vectorCoordinateType((byte) (typeHeader & 0x7));
        final int dimensions = bufferSize / bytesPerDimension(coordinateType);
        final VectorStoreIdType idType = new VectorStoreIdType(coordinateType, dimensions);

        final BlockByteBuffer buffer = BlockByteBuffer.allocate(bufferSize);
        channel.get(buffer.array(), bufferSize);
        final byte specificFormatVersion = useIncludedVersion ? channel.get() : BlockFormatVersion.UNKNOWN.versionByte;
        return new VectorPropertyValueRecord(
                new VectorRecordId(idType, id), ownerId, ownerType, specificFormatVersion, buffer);
    }

    @Override
    public BlockCommand.VectorStoreCreateCommand readVectorStoreCreateCommand(
            ReadableChannel channel, MemoryTracker memoryTracker) throws IOException {
        final Vector.CoordinateType coordinate = vectorCoordinateType(channel.get());
        final int dimensions = channel.getInt();
        return BlockCommand.VectorStoreCreateCommand.create(this, coordinate, dimensions, memoryTracker);
    }

    @Override
    public void writeVectorStoreCreateCommand(
            WritableChannel channel, BlockCommand.VectorStoreCreateCommand vectorStoreCreateCommand)
            throws IOException {
        channel.put(BlockCommandType.VECTOR_STORE_CREATE_COMMAND.type());
        channel.put(vectorCoordinateTypeCode(vectorStoreCreateCommand.coordinate));
        channel.putInt(vectorStoreCreateCommand.dimensions);
    }

    /**
     * This is to not rely on {@link Enum#ordinal()} and making clear that
     * we do not expect more than what can fit into a byte. And also we don't want this mapping to
     * exist in {@link org.neo4j.graphdb.Vector.CoordinateType} itself because it's public API.
     */
    protected byte vectorCoordinateTypeCode(Vector.CoordinateType coordinateType) {
        return switch (coordinateType) {
            case INTEGER8 -> 0;
            case INTEGER16 -> 1;
            case INTEGER32 -> 2;
            case INTEGER64 -> 3;
            case FLOAT32 -> 4;
            case FLOAT64 -> 5;
            default -> throw new IllegalStateException("Unsupported vector coordinate type: " + coordinateType);
        };
    }

    protected Vector.CoordinateType vectorCoordinateType(byte coordinateType) {
        return switch (coordinateType) {
            case 0 -> Vector.CoordinateType.INTEGER8;
            case 1 -> Vector.CoordinateType.INTEGER16;
            case 2 -> Vector.CoordinateType.INTEGER32;
            case 3 -> Vector.CoordinateType.INTEGER64;
            case 4 -> Vector.CoordinateType.FLOAT32;
            case 5 -> Vector.CoordinateType.FLOAT64;
            default -> throw new IllegalStateException("Unknown vector coordinate type code: " + coordinateType);
        };
    }
}
