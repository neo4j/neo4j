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

import static org.neo4j.internal.blockformat.BlockConstants.NULL;
import static org.neo4j.internal.blockformat.BlockConstants.NULL_OFFSET;
import static org.neo4j.internal.blockformat.BlockLimitations.MAX_COLOCATED_RELATIONSHIP_PROPERTIES_DATA_BYTE_SIZE;
import static org.neo4j.internal.blockformat.VByte.decodeIntValue;
import static org.neo4j.internal.blockformat.VByte.decodeLongValue;
import static org.neo4j.internal.blockformat.VByte.encodeIntValue;
import static org.neo4j.internal.blockformat.VByte.encodeLongValue;
import static org.neo4j.internal.blockformat.VByte.intValueSizeCode;
import static org.neo4j.internal.blockformat.VByte.longValueSizeCode;
import static org.neo4j.internal.blockformat.VByte.sizeOfLongSizeIndex;
import static org.neo4j.storageengine.api.RelationshipDirection.INCOMING;
import static org.neo4j.storageengine.api.RelationshipDirection.LOOP;
import static org.neo4j.storageengine.api.RelationshipDirection.OUTGOING;

import org.neo4j.io.pagecache.PageCursor;
import org.neo4j.storageengine.api.RelationshipDirection;

/**
 * Design of sparse relationship data:
 *
 * <pre>
 * [Group1][Group2][Group3]...
 *
 * Group:
 * [GroupHeader][RelationshipData]
 *
 * GroupHeader:
 * [iiio,oott][iiii,iiii][iiii,oooo][oooo,oooo][type...]
 * t: type size code
 * o: outSize bits
 * i: inAndLoopSize bits
 *
 * RelationshipData:
 * [Relationship][Relationship][Relationship]...
 *
 * Relationship:
 * [dPpi,iinn][pppp,pppp][other node...][relationship id...][properties (if P=1)...]
 * i: relationship id marker
 * n: other node size code
 * P: has properties
 * p: properties size
 * // TODO later on see P+p as a group so that we can get 4 variants of e.g. pointer to external properties or something
 * d: direction (0:outgoing, 1:incoming)
 * </pre>
 */
public class SparseRelationshipsFormat {
    public static final int GROUP_HEADER_SIZE = Integer.BYTES;

    private static final int GROUP_HEADER_OUT_SIZE_BITS = 15;
    private static final int GROUP_HEADER_OUT_SIZE_MASK = (1 << GROUP_HEADER_OUT_SIZE_BITS) - 1;
    private static final int GROUP_HEADER_IN_AND_LOOP_SIZE_BITS = 15;
    private static final int GROUP_HEADER_IN_AND_LOOP_SIZE_MASK = (1 << GROUP_HEADER_IN_AND_LOOP_SIZE_BITS) - 1;
    private static final int GROUP_HEADER_IN_AND_LOOP_SIZE_SHIFT = GROUP_HEADER_OUT_SIZE_BITS;
    static final int GROUP_HEADER_TYPE_SIZE_CODE_SHIFT =
            GROUP_HEADER_OUT_SIZE_BITS + GROUP_HEADER_IN_AND_LOOP_SIZE_BITS;

    private static final int RELATIONSHIP_HEADER_RELATIONSHIP_MARKER_SHIFT = 2;
    private static final int RELATIONSHIP_HEADER_HAS_PROPERTIES_MASK = 0x40;
    private static final int RELATIONSHIP_HEADER_DIRECTION_MASK = 0x80;
    private static final int RELATIONSHIP_HEADER_HIGH_PROPERTIES_BITS_MASK = 0x20;
    private static final int RELATIONSHIP_HEADER_HIGH_PROPERTIES_BITS_SHIFT = 3;
    private static final int PROPERTIES_SIZE_HIGH_BITS_MASK = 0x100;

    // Markers 0 - 3 is reserved for size code
    private static final byte RELATIONSHIP_ID_MARKER_FIRST = 4;
    private static final byte RELATIONSHIP_ID_MARKER_NEXT = 5;
    private static final byte RELATIONSHIP_ID_MARKER_DELTA_POS = 6;
    private static final byte RELATIONSHIP_ID_MARKER_DELTA_NEG = 7;
    private static final byte RELATIONSHIP_ID_MARKER_NULL = -1;
    // Bitmask for relationship id marker
    private static final byte RELATIONSHIP_ID_MARKER_MASK = 7;
    private static final int RELATIONSHIP_ID_DELTA_LIMIT = 0xff;
    // 01 combination (of Pp) is otherwise unused, so use it for the "offloaded" mark
    private static final int PROPERTIES_OFFLOADED_MASK = 0b0010_0000;

    private static int sizeOfRelationshipIdMarker(byte marker) {
        return switch (marker) {
            case RELATIONSHIP_ID_MARKER_FIRST, RELATIONSHIP_ID_MARKER_NEXT -> 0;
            case RELATIONSHIP_ID_MARKER_DELTA_POS, RELATIONSHIP_ID_MARKER_DELTA_NEG -> 1;
            default -> sizeOfLongSizeIndex(marker);
        };
    }

    public static class Writer {
        private BlockByteBuffer targetBuf;
        private int typePos;
        private int currentType;
        private int previousType;
        private int outgoingSize;
        private int dirPos;
        private RelationshipDirection currentDirection;
        private long previousOtherNode;
        private byte sizeOfTypeDelta;
        int numRelsForCurrType;
        private long previousRelationshipId;

        public void initialize(BlockByteBuffer target) {
            targetBuf = target;
            currentType = -1;
            previousType = 0;
        }

        private boolean beginType(int type) {
            endCurrentGroupIfAny();
            // Remember position on where the new type started
            typePos = targetBuf.position();
            // Step past first part of the type header before writing the type number
            int typeDelta = type - previousType;
            sizeOfTypeDelta = intValueSizeCode(typeDelta);
            int newPosition = typePos + GROUP_HEADER_SIZE;
            if ((newPosition + VByte.INT_CODE_SIZES[sizeOfTypeDelta]) > targetBuf.limit()) {
                return false;
            }
            targetBuf.position(newPosition);
            encodeIntValue(typeDelta, sizeOfTypeDelta, targetBuf);
            outgoingSize = -1;
            dirPos = targetBuf.position();
            currentDirection = null;
            numRelsForCurrType = 0;
            currentType = type;
            previousRelationshipId = NULL;
            return true;
        }

        private void endType() {
            int currPos = targetBuf.position();
            if (outgoingSize == -1) {
                outgoingSize = currPos - dirPos;
                dirPos = currPos;
            }
            int inAndLoopSize = currPos - dirPos;
            previousType = currentType;
            writeTypeHeader(targetBuf, typePos, sizeOfTypeDelta, outgoingSize, inAndLoopSize);
        }

        private byte encodeLocalRelationshipId(
                int type, RelationshipDirection direction, long otherNodeId, long relationshipId) {
            // Nothing to do on mapped relationship ids
            if (RelationshipId.isMapped(relationshipId)) {
                return RELATIONSHIP_ID_MARKER_NULL;
            }
            var scheme = RelationshipId.LocalScheme.decode(relationshipId);
            // Is this the first relationship on this type?
            if (previousRelationshipId == NULL) {
                // First relationship on this type or direction
                var owningNodeId = scheme.nodeId(relationshipId);
                if (owningNodeId != otherNodeId) {
                    // The current node is owning.
                    var localId = scheme.localId(relationshipId);
                    if (localId == 0) {
                        // If this matches the default scheme we indicate that with marker
                        // and nothing more needs to be written.
                        var defaultScheme = RelationshipId.LocalScheme.get(owningNodeId, type, direction != INCOMING);
                        if (defaultScheme != null && defaultScheme.id() == scheme.id()) {
                            return RELATIONSHIP_ID_MARKER_FIRST;
                        }
                    }
                }
                return RELATIONSHIP_ID_MARKER_NULL;
            }
            // Noting to do when previous relationship was mapped
            if (RelationshipId.isMapped(previousRelationshipId)) {
                return RELATIONSHIP_ID_MARKER_NULL;
            }
            // Not first. Take advantage of when there is just an increase by 1 as compared to previous
            var previousScheme = RelationshipId.LocalScheme.decode(previousRelationshipId);
            if (previousScheme != null && previousScheme.id() == scheme.id()) {
                var previousLocalId = previousScheme.localId(previousRelationshipId);
                var localId = scheme.localId(relationshipId);
                var delta = localId - previousLocalId;
                if (delta == 1) {
                    return RELATIONSHIP_ID_MARKER_NEXT;
                }
            }
            return RELATIONSHIP_ID_MARKER_NULL;
        }

        private boolean beginWrite(
                int type,
                RelationshipDirection direction,
                long otherNodeId,
                long relationshipId,
                int propertiesSize,
                boolean propertiesOffloaded) {
            // Begin new type and end previous type if any
            if (type != currentType) {
                if (!beginType(type)) {
                    return false;
                }
            }
            // Change in direction?
            if (currentDirection != direction) {
                // Reset previous node used for delta encoding.
                previousOtherNode = 0;
                // Track size of outgoing
                if (outgoingSize == -1 && direction != OUTGOING) {
                    int currPos = targetBuf.position();
                    outgoingSize = targetBuf.position() - dirPos;
                    dirPos = currPos;
                    // Needs to be reset when switching to incoming or loop to disable encoding based
                    // on previous relationship id. This is needed since it is possible to skip all
                    // outgoing relationships when decoding from cursors.
                    previousRelationshipId = NULL;
                }
                currentDirection = direction;
            }
            numRelsForCurrType++;
            // Encode relationship id. Try efficient encoding for local relationship ids first and
            // resort to delta encoding if not possible or full vbyte encode as last resort.
            var relationshipIdMarker = encodeLocalRelationshipId(type, direction, otherNodeId, relationshipId);
            var relationshipIdToWrite = 0L;
            if (relationshipIdMarker == RELATIONSHIP_ID_MARKER_NULL) {
                var compactRelationshipId = RelationshipId.toCompact(relationshipId);
                var previousCompactRelationshipId =
                        previousRelationshipId == NULL ? 0L : RelationshipId.toCompact(previousRelationshipId);
                var delta = compactRelationshipId - previousCompactRelationshipId;
                if (delta < 0 && delta >= -RELATIONSHIP_ID_DELTA_LIMIT) {
                    // Negative relationship id delta. Use 1 byte
                    relationshipIdMarker = RELATIONSHIP_ID_MARKER_DELTA_NEG;
                    relationshipIdToWrite = -delta;
                } else if (delta >= 0 && delta <= RELATIONSHIP_ID_DELTA_LIMIT) {
                    // Positive relationship id delta. Use 1 byte
                    relationshipIdMarker = RELATIONSHIP_ID_MARKER_DELTA_POS;
                    relationshipIdToWrite = delta;
                } else {
                    // Last resort. Will require at least 2 bytes.
                    relationshipIdMarker = longValueSizeCode(compactRelationshipId);
                    relationshipIdToWrite = compactRelationshipId;
                }
            }
            previousRelationshipId = relationshipId;

            if (propertiesSize > MAX_COLOCATED_RELATIONSHIP_PROPERTIES_DATA_BYTE_SIZE) {
                throw new IllegalStateException("Properties too big");
            }
            var hasProperties = propertiesSize > 0;
            // Make sure that loops are encoded as 0 delta and that 0 is not used for other cases.
            long otherNodeIdDelta = direction != LOOP ? (otherNodeId - previousOtherNode) + 1 : 0;
            var otherNodeDeltaSizeCode = longValueSizeCode(otherNodeIdDelta);
            int relationshipIdSize = sizeOfRelationshipIdMarker(relationshipIdMarker);
            int size = 1 // Header
                    + propertiesSize
                    + (hasProperties ? 1 : 0)
                    + VByte.LONG_CODE_SIZES[otherNodeDeltaSizeCode]
                    + relationshipIdSize;

            if (size > targetBuf.remaining()) {
                return false;
            }
            byte header = 0;
            header |= otherNodeDeltaSizeCode;
            header |= relationshipIdMarker << RELATIONSHIP_HEADER_RELATIONSHIP_MARKER_SHIFT;
            if (propertiesOffloaded) {
                header |= PROPERTIES_OFFLOADED_MASK;
            } else {
                header |= hasProperties ? RELATIONSHIP_HEADER_HAS_PROPERTIES_MASK : 0;
                // the highest bit in the properties size (do we even support 512B properties for a relationship?)
                header |= (propertiesSize & PROPERTIES_SIZE_HIGH_BITS_MASK)
                        >>> RELATIONSHIP_HEADER_HIGH_PROPERTIES_BITS_SHIFT;
            }
            header |= direction == RelationshipDirection.INCOMING ? RELATIONSHIP_HEADER_DIRECTION_MASK : 0;
            targetBuf.put(header);
            if (hasProperties) {
                targetBuf.put((byte) propertiesSize);
            }
            encodeLongValue(otherNodeIdDelta, otherNodeDeltaSizeCode, targetBuf);
            // Either write nothing for the relationship id when it has been encoded optimally or a byte for
            // delta or write it as a vbyte.
            if (relationshipIdSize == 1) {
                targetBuf.put((byte) relationshipIdToWrite);
            } else if (relationshipIdSize > 1) {
                encodeLongValue(relationshipIdToWrite, relationshipIdMarker, targetBuf);
            }
            previousOtherNode = otherNodeId;
            return true;
        }

        public boolean write(
                int type,
                RelationshipDirection direction,
                long otherNodeId,
                long relationshipId,
                byte[] properties,
                boolean propertiesOffloaded) {
            int propertiesSize = properties == null ? 0 : properties.length;
            if (!beginWrite(type, direction, otherNodeId, relationshipId, propertiesSize, propertiesOffloaded)) {
                return false;
            }
            if (propertiesSize > 0) {
                targetBuf.put(properties);
            }
            return true;
        }

        boolean copy(Reader reader) {
            if (!beginWrite(
                    reader.currentType(),
                    reader.currentDirection(),
                    reader.currentOtherNodeId(),
                    reader.currentRelationshipId(),
                    reader.currentPropertiesSize(),
                    reader.currentPropertiesOffloaded())) {
                return false;
            }
            reader.copyPropertiesBuffer(targetBuf);
            return true;
        }

        boolean copyGroup(Reader reader) {
            endCurrentGroupIfAny();
            try {
                // Write the existing header, but with the patched size code for the new type delta
                int groupHeader = reader.groupHeader;
                int typeDelta = reader.currentType() - previousType;
                byte typeDeltaSizeCode = intValueSizeCode(typeDelta);
                groupHeader &= ~(VByte.MASK << GROUP_HEADER_TYPE_SIZE_CODE_SHIFT);
                groupHeader |= typeDeltaSizeCode << GROUP_HEADER_TYPE_SIZE_CODE_SHIFT;
                if (targetBuf.position() + GROUP_HEADER_SIZE + VByte.sizeOfIntSizeIndex(typeDeltaSizeCode)
                        > targetBuf.limit()) {
                    return false;
                }
                targetBuf.putInt(groupHeader);
                VByte.encodeIntValue(typeDelta, typeDeltaSizeCode, targetBuf);

                // Copy the group data
                int groupSize = reader.groupEndOffset - reader.groupStartOffset;
                if (targetBuf.position() + groupSize > targetBuf.limit()) {
                    return false;
                }
                targetBuf.put(reader.buffer.array(), reader.groupStartOffset, groupSize);
                previousType = reader.currentType();
                // set to -1 to avoid next write updating the header of this type (we've already copied it fully)
                currentType = -1;
                return true;
            } finally {
                // Make it so that nextRelationship returns false after this so that the whole group is seen as fully
                // read
                numRelsForCurrType = reader.countAndSkipGroup();
            }
        }

        public void done() {
            endCurrentGroupIfAny();
        }

        private void endCurrentGroupIfAny() {
            if (currentType != -1) {
                endType();
            }
        }

        private static void writeTypeHeader(
                BlockByteBuffer buffer, int position, byte typeSizeCode, int outSize, int inAndLoopSize) {
            int groupHeader = 0;
            groupHeader |= outSize;
            groupHeader |= inAndLoopSize << GROUP_HEADER_IN_AND_LOOP_SIZE_SHIFT;
            groupHeader |= typeSizeCode << GROUP_HEADER_TYPE_SIZE_CODE_SHIFT;
            buffer.putInt(position, groupHeader);
        }
    }

    public static class Reader {
        // state given to initialize
        private BlockByteBuffer buffer;
        private long nodeId;

        // global read state
        private int globalEndOffset;

        // group state
        private int groupHeader;
        int type;
        private int outSize;
        private int totalSize;
        private int groupStartOffset;
        private int groupEndOffset;

        // relationship state
        long otherNodeId;
        RelationshipDirection direction;
        long relationshipId;
        private int propertiesOffset;
        private int propertiesSize;
        private int nextRelationshipOffset;
        private boolean propertiesOffloaded;

        public void initialize(BlockByteBuffer buffer, long nodeId, int relationshipDataSize) {
            this.nodeId = nodeId;
            this.buffer = buffer;
            globalEndOffset = buffer.position() + relationshipDataSize;
            groupEndOffset = buffer.position();
            type = 0;
            relationshipId = NULL;
        }

        public boolean nextGroup() {
            if (groupEndOffset < globalEndOffset) {
                buffer.position(groupEndOffset);
                groupHeader = buffer.getInt();
                type += decodeTypeDelta(groupHeader, buffer);
                outSize = outSizeFromHeader(groupHeader);
                totalSize = outSize + inAndLoopSizeFromHeader(groupHeader);
                groupEndOffset = buffer.position() + totalSize;
                if (groupEndOffset > globalEndOffset) {
                    throw new IllegalStateException(String.format(
                            "Group too large for node:%d, type:%d, groupEndOffset:%d, groupSize:%d, globalEndOffset:%d",
                            nodeId, type, groupEndOffset, totalSize, globalEndOffset));
                }

                // reset delta state for next()
                groupStartOffset = buffer.position();
                nextRelationshipOffset = groupStartOffset;
                direction = null;
                relationshipId = NULL;
                return true;
            }
            return false;
        }

        public boolean hasIncoming() {
            return totalSize > outSize;
        }

        public boolean hasOutgoing() {
            return outSize > 0;
        }

        void clearData() {
            globalEndOffset = 0;
            groupHeader = 0;
            type = 0;
            outSize = 0;
            totalSize = 0;
            groupEndOffset = 0;
            direction = null;
            relationshipId = NULL;
            propertiesOffset = 0;
            propertiesSize = 0;
            nextRelationshipOffset = 0;
            propertiesOffloaded = false;
        }

        void skipToIncoming() {
            // Assumed that this will be called right after nextGroup
            assert groupStartOffset == nextRelationshipOffset;
            relationshipId = NULL;
            nextRelationshipOffset += outSize;
        }

        /**
         * Skips the current group as efficiently as possible, by doing minimal reading, while still counting the
         * number of relationships in the group. The group will be skipped in its entirety, i.e. from its group start
         * till its group end.
         */
        int countAndSkipGroup() {
            // Reads through the whole group with as minimal effort as possible, returning number of relationships in
            // the group
            buffer.position(groupStartOffset);
            nextRelationshipOffset = groupStartOffset;
            int numRels = 0;
            while (nextRelationshipOffset < groupEndOffset) {
                byte relHeader = buffer.get();
                readPropertiesSize(relHeader);
                int toSkip = propertiesSize
                        + sizeOfLongSizeIndex(otherNodeSizeCode(relHeader))
                        + sizeOfRelationshipIdMarker(relationshipIdMarker(relHeader));
                buffer.position(buffer.position() + toSkip);
                nextRelationshipOffset = buffer.position();
                numRels++;
            }
            return numRels;
        }

        /**
         * Reads data for the next relationship in the current group. If there are no more relationships in this group
         * then {@code false} will be returned, otherwise {@code true}. If {@code false} is returned the next group
         * can be reached by calling {@link #nextGroup()} so that the relationships in that group can be read.
         */
        public boolean nextRelationship() {
            if (nextRelationshipOffset < groupEndOffset) {
                // reset the position here if user of this reader have done something with the buffer, e.g. reading
                // properties
                // slightly defensive and we'll see if we can get rid of it
                buffer.position(nextRelationshipOffset);
                byte relHeader = buffer.get();
                readPropertiesSize(relHeader);
                var otherNodeIdDelta = decodeLongValue(otherNodeSizeCode(relHeader), buffer);
                var localDirection = otherNodeIdDelta == 0
                        ? LOOP
                        : (relHeader & RELATIONSHIP_HEADER_DIRECTION_MASK) == 0 ? OUTGOING : INCOMING;
                if (localDirection != direction) {
                    // Reset previous otherNodeId to 0 when changing direction
                    otherNodeId = 0;
                    // Reset previous relationship id used for delta encoding when switching to INCOMING or LOOP,
                    // or a bit cheaper expressed as switching from OUTGOING.
                    if (direction == OUTGOING) {
                        relationshipId = NULL;
                    }
                }
                otherNodeId = localDirection == LOOP ? nodeId : otherNodeId + (otherNodeIdDelta - 1);
                direction = localDirection;
                var relationshipIdMarker = relationshipIdMarker(relHeader);
                switch (relationshipIdMarker) {
                    case RELATIONSHIP_ID_MARKER_FIRST -> {
                        var defaultScheme = RelationshipId.LocalScheme.get(nodeId, type, direction != INCOMING);
                        relationshipId = defaultScheme.encode(nodeId, type, 0);
                    }
                    case RELATIONSHIP_ID_MARKER_DELTA_NEG, RELATIONSHIP_ID_MARKER_DELTA_POS -> {
                        var delta = (long) (buffer.get() & 0xff);
                        var previousCompactRelationshipId =
                                relationshipId == NULL ? 0 : RelationshipId.toCompact(relationshipId);
                        relationshipId = RelationshipId.fromCompact(
                                previousCompactRelationshipId
                                        + (relationshipIdMarker == RELATIONSHIP_ID_MARKER_DELTA_POS ? delta : -delta),
                                nodeId,
                                otherNodeId,
                                type,
                                direction != INCOMING);
                    }
                    case RELATIONSHIP_ID_MARKER_NEXT -> {
                        // Relies on previous relationship id
                        var scheme = RelationshipId.LocalScheme.decode(relationshipId);
                        var localId = scheme.localId(relationshipId);
                        var owningNodeId = scheme.isOutgoing()
                                ? (direction != INCOMING ? nodeId : otherNodeId)
                                : (direction == INCOMING ? nodeId : otherNodeId);
                        relationshipId = scheme.encode(owningNodeId, type, localId + 1);
                    }
                    default -> {
                        var compactRelationshipId = decodeLongValue(relationshipIdMarker, buffer);
                        relationshipId = RelationshipId.fromCompact(
                                compactRelationshipId, nodeId, otherNodeId, type, direction != INCOMING);
                    }
                }
                // read at least the properties size, but not the properties tho
                propertiesOffset = propertiesSize == 0 ? NULL_OFFSET : buffer.position();
                nextRelationshipOffset = buffer.position() + propertiesSize;
                return true;
            }
            return false;
        }

        private static byte otherNodeSizeCode(byte relHeader) {
            return (byte) (relHeader & VByte.MASK);
        }

        private static byte relationshipIdMarker(byte relHeader) {
            return (byte) ((relHeader >>> RELATIONSHIP_HEADER_RELATIONSHIP_MARKER_SHIFT) & RELATIONSHIP_ID_MARKER_MASK);
        }

        private void readPropertiesSize(byte relHeader) {
            var hasProperties = (relHeader & RELATIONSHIP_HEADER_HAS_PROPERTIES_MASK) != 0;
            var hasLargePropertiesSize = (relHeader & RELATIONSHIP_HEADER_HIGH_PROPERTIES_BITS_MASK) != 0;
            if (hasProperties) {
                propertiesOffloaded = false;
                propertiesSize = buffer.get() & 0xFF
                        | ((relHeader & RELATIONSHIP_HEADER_HIGH_PROPERTIES_BITS_MASK)
                                << RELATIONSHIP_HEADER_HIGH_PROPERTIES_BITS_SHIFT);
            } else {
                // Since this combination of these two bits cannot otherwise happen then this is the "offloaded" mark
                propertiesSize = 0;
                propertiesOffloaded = hasLargePropertiesSize;
            }
        }

        public int currentType() {
            return type;
        }

        public long currentOtherNodeId() {
            return otherNodeId;
        }

        public long currentRelationshipId() {
            return relationshipId;
        }

        public RelationshipDirection currentDirection() {
            return direction;
        }

        public int currentPropertiesOffset() {
            return propertiesOffset;
        }

        public int currentPropertiesSize() {
            return propertiesSize;
        }

        public void copyPropertiesBuffer(BlockByteBuffer target) {
            target.put(buffer.array(), propertiesOffset, propertiesSize);
        }

        public BlockByteBuffer currentPropertiesBuffer() {
            if (propertiesSize == 0) {
                return null;
            }
            return BlockByteBuffer.wrap(buffer.array(), propertiesOffset, propertiesSize);
        }

        public boolean currentPropertiesOffloaded() {
            return propertiesOffloaded;
        }
    }

    public static int decodeTypeDelta(int groupHeader, BlockByteBuffer buffer) {
        return decodeIntValue((byte) ((groupHeader >>> GROUP_HEADER_TYPE_SIZE_CODE_SHIFT) & VByte.MASK), buffer);
    }

    public static int decodeTypeDelta(int groupHeader, PageCursor buffer) {
        return decodeIntValue((byte) ((groupHeader >>> GROUP_HEADER_TYPE_SIZE_CODE_SHIFT) & VByte.MASK), buffer);
    }

    public static int totalSizeFromHeader(int groupHeader) {
        return outSizeFromHeader(groupHeader) + inAndLoopSizeFromHeader(groupHeader);
    }

    static int outSizeFromHeader(int groupHeader) {
        return groupHeader & GROUP_HEADER_OUT_SIZE_MASK;
    }

    static int inAndLoopSizeFromHeader(int groupHeader) {
        return (groupHeader >>> GROUP_HEADER_IN_AND_LOOP_SIZE_BITS) & GROUP_HEADER_IN_AND_LOOP_SIZE_MASK;
    }
}
