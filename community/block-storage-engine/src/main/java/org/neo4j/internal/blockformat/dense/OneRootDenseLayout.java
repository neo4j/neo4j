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
package org.neo4j.internal.blockformat.dense;

import static org.neo4j.internal.blockformat.BlockLimitations.MAX_NODE_ID;
import static org.neo4j.internal.blockformat.VByte.decodeIntValue;
import static org.neo4j.internal.blockformat.VByte.encodeIntValue;
import static org.neo4j.internal.blockformat.VByte.intValueSizeCode;
import static org.neo4j.internal.blockformat.VByte.sizeOfIntSizeIndex;
import static org.neo4j.io.pagecache.PageCursorUtil.byteCount;
import static org.neo4j.io.pagecache.PageCursorUtil.getBytes;
import static org.neo4j.io.pagecache.PageCursorUtil.putBytes;

import org.neo4j.index.internal.gbptree.Layout;
import org.neo4j.internal.blockformat.BlockLayoutVersion;
import org.neo4j.io.pagecache.PageCursor;

/**
 * Key layout, widths in bytes:
 *
 *   [HEADER][NODE_ID][TYPE_ID][NEIGHBOUR_NODE_ID][COMPACT_RELATIONSHIP_ID]
 *       1      3-6      1-4           3-6          0-8, rest of keySize
 *
 * Header byte, most significant bit first:
 *
 *   [AABBCCDD]
 *   AA  direction: 01 outgoing, 10 incoming, 11 loop, 00 node id only key
 *   BB  NEIGHBOUR_NODE_ID width - 3
 *   CC  TYPE_ID width as a VByte size code, 0-3 for 1-4 bytes
 *   DD  NODE_ID width - 3
 *
 * A node id is at least 3 bytes wide, and its two header bits add 0-3 bytes on top of that,
 * up to the 6 bytes of MAX_NODE_ID.
 *
 * A node id only key is just [HEADER][NODE_ID], with AABBCC all zero.
 *
 * For example an outgoing relationship of type 5 from node 0x123456 to node 0x100000000,
 * with compact relationship id 0x1234, takes 12 bytes:
 *
 *   [01 10 00 00][0x123456][5][0x100000000][0x1234]
 *         1          3      1       5         2
 *
 * The value, see {@link DenseStoreUtil#writeValue}, is empty for a relationship without properties. Otherwise it is
 * one version byte, with the top bit set when the properties are offloaded, followed by the inlined property data.
 */
public class OneRootDenseLayout extends Layout.Adapter<NodeRelationshipKey, DenseValue> {
    private static final int MIN_NODE_ID_BYTES = 3;
    private static final int HEADER_BYTES = 1;
    private static final int HEADER_FIELD_MASK = 0x3;
    private static final int TYPE_ID_SIZE_CODE_SHIFT = 2;
    private static final int NEIGHBOUR_NODE_ID_SIZE_SHIFT = 4;
    private static final int DIRECTION_BITS_SHIFT = 6;

    private final BlockLayoutVersion blockLayoutVersion;

    public OneRootDenseLayout(BlockLayoutVersion blockLayoutVersion) {
        super(false, 0xDE45E, 0, 4);
        this.blockLayoutVersion = blockLayoutVersion;
    }

    @Override
    public NodeRelationshipKey newKey() {
        return new NodeRelationshipKey();
    }

    @Override
    public NodeRelationshipKey copyKey(NodeRelationshipKey key, NodeRelationshipKey into) {
        into.nodeId = key.nodeId;
        into.nodeIdOnly = key.nodeIdOnly;
        into.typeId = key.typeId;
        into.directionBits = key.directionBits;
        into.compactRelationshipId = key.compactRelationshipId;
        into.neighbourNodeId = key.neighbourNodeId;
        into.cachedKeySize = key.cachedKeySize;
        return into;
    }

    @Override
    public void minimalSplitter(NodeRelationshipKey left, NodeRelationshipKey right, NodeRelationshipKey into) {
        if (left.nodeId != right.nodeId) {
            into.initializeNodeIdOnly(right.nodeId);
        } else {
            copyKey(right, into);
        }
    }

    @Override
    public DenseValue newValue() {
        return new DenseValue();
    }

    @Override
    public int keySize(NodeRelationshipKey key) {
        if (key.cachedKeySize == 0) {
            key.cachedKeySize = calculateKeySize(key);
        }
        return key.cachedKeySize;
    }

    private static int calculateKeySize(NodeRelationshipKey key) {
        int keySize = HEADER_BYTES + nodeIdBytes(key.nodeId);
        if (!key.nodeIdOnly) {
            keySize += sizeOfIntSizeIndex(intValueSizeCode(key.typeId))
                    + nodeIdBytes(key.neighbourNodeId)
                    + byteCount(key.compactRelationshipId);
        }
        return keySize;
    }

    @Override
    public int valueSize(DenseValue value) {
        return DenseStoreUtil.valueSize(value);
    }

    @Override
    public void writeKey(PageCursor cursor, NodeRelationshipKey key) {
        int nodeIdBytes = nodeIdBytes(key.nodeId);
        if (key.nodeIdOnly) {
            cursor.putByte((byte) (nodeIdBytes - MIN_NODE_ID_BYTES));
            putBytes(cursor, key.nodeId, nodeIdBytes);
        } else {
            assert key.directionBits != 0 : "Direction bits 00 mark a node id only key";
            byte typeIdSizeCode = intValueSizeCode(key.typeId);
            int neighbourNodeIdBytes = nodeIdBytes(key.neighbourNodeId);
            cursor.putByte((byte) ((nodeIdBytes - MIN_NODE_ID_BYTES)
                    | (typeIdSizeCode << TYPE_ID_SIZE_CODE_SHIFT)
                    | ((neighbourNodeIdBytes - MIN_NODE_ID_BYTES) << NEIGHBOUR_NODE_ID_SIZE_SHIFT)
                    | (key.directionBits << DIRECTION_BITS_SHIFT)));
            putBytes(cursor, key.nodeId, nodeIdBytes);
            encodeIntValue(key.typeId, cursor);
            putBytes(cursor, key.neighbourNodeId, neighbourNodeIdBytes);
            putBytes(cursor, key.compactRelationshipId, byteCount(key.compactRelationshipId));
        }
    }

    @Override
    public void readKey(PageCursor cursor, NodeRelationshipKey into, int keySize) {
        byte header = cursor.getByte();
        into.nodeId = getBytes(cursor, decodeNodeIdBytes(header));
        into.directionBits = (header >>> DIRECTION_BITS_SHIFT) & HEADER_FIELD_MASK;
        into.nodeIdOnly = into.directionBits == 0;
        if (!into.nodeIdOnly) {
            into.typeId = decodeIntValue((byte) typeIdSizeCode(header), cursor);
            into.neighbourNodeId = getBytes(cursor, decodeNodeIdBytes(header >>> NEIGHBOUR_NODE_ID_SIZE_SHIFT));
            int compactRelationshipIdBytes = compactRelationshipIdBytes(keySize, header);
            if (compactRelationshipIdBytes < 0 || compactRelationshipIdBytes > Long.BYTES) {
                cursor.setCursorException("Unexpected key size " + keySize + " for header " + header);
                return;
            }
            into.compactRelationshipId = getBytes(cursor, compactRelationshipIdBytes);
        }
        into.cachedKeySize = keySize;
    }

    // The compact relationship id has no size code, it takes the rest of the key
    private static int compactRelationshipIdBytes(int keySize, byte header) {
        return keySize
                - HEADER_BYTES
                - decodeNodeIdBytes(header)
                - sizeOfIntSizeIndex(typeIdSizeCode(header))
                - decodeNodeIdBytes(header >>> NEIGHBOUR_NODE_ID_SIZE_SHIFT);
    }

    private static int typeIdSizeCode(byte header) {
        return (header >>> TYPE_ID_SIZE_CODE_SHIFT) & HEADER_FIELD_MASK;
    }

    private static int nodeIdBytes(long nodeId) {
        assert nodeId >= 0 && nodeId <= MAX_NODE_ID : nodeId;
        return Math.max(byteCount(nodeId), MIN_NODE_ID_BYTES);
    }

    private static int decodeNodeIdBytes(int sizeBits) {
        return (sizeBits & HEADER_FIELD_MASK) + MIN_NODE_ID_BYTES;
    }

    @Override
    public void writeValue(PageCursor cursor, DenseValue value) {
        DenseStoreUtil.writeValue(cursor, value);
    }

    @Override
    public void readValue(PageCursor cursor, DenseValue into, int valueSize) {
        DenseStoreUtil.readValue(cursor, into, valueSize, blockLayoutVersion);
    }

    @Override
    public void initializeAsLowest(NodeRelationshipKey key) {
        key.initializeNodeIdOnly(Long.MIN_VALUE);
    }

    @Override
    public void initializeAsHighest(NodeRelationshipKey key) {
        key.initializeNodeIdOnly(Long.MAX_VALUE);
    }

    @Override
    public int compare(NodeRelationshipKey o1, NodeRelationshipKey o2) {
        int nodeIdComparison = Long.compare(o1.nodeId, o2.nodeId);
        if (nodeIdComparison != 0) {
            return nodeIdComparison;
        }
        if (o1.nodeIdOnly || o2.nodeIdOnly) {
            return Boolean.compare(o2.nodeIdOnly, o1.nodeIdOnly);
        }
        int typeIdComparison = Integer.compare(o1.typeId, o2.typeId);
        if (typeIdComparison != 0) {
            return typeIdComparison;
        }
        int directionComparison = DenseStoreUtil.compareDirectionBits(o1.directionBits, o2.directionBits);
        if (directionComparison != 0) {
            return directionComparison;
        }
        int neighbourComparison = Long.compare(o1.neighbourNodeId, o2.neighbourNodeId);
        if (neighbourComparison != 0) {
            return neighbourComparison;
        }
        return Long.compare(o1.compactRelationshipId, o2.compactRelationshipId);
    }
}
