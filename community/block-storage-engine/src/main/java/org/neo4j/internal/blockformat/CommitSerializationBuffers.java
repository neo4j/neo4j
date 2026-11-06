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

import static org.neo4j.internal.blockformat.NodeFormat.XD_NODE_DATA_HEADER_SIZE;
import static org.neo4j.internal.blockformat.NodeRelsFormat.XD_RELATIONSHIP_DATA_HEADER_SIZE;

// TODO: We do not need all of these buffers since serialization of nodes and relationships
//       do not overlap so some of the buffers can be repurposed.
public class CommitSerializationBuffers {
    private final X1Record nodeX1;
    private final DynamicRecord nodeDynamicRecord;
    private final X1Record relationshipRecord;
    private final DynamicRecord relationshipDynamicRecord;
    private final BlockByteBuffer nodeMaxBuffer;
    private final BlockByteBuffer nodeLabelsBuffer;
    private final BlockByteBuffer relationshipSmallBuffer;
    private final BlockByteBuffer relationshipMaxBuffer;
    private final BlockByteBuffer nodePropertiesBuffer;
    private final BlockByteBuffer relationshipsBuffer;
    private final int xdNodeMaxEffectiveSize;

    public CommitSerializationBuffers(Stores stores) {
        nodeMaxBuffer = stores.dynamicNodeStore.allocateMaxWriteBuffer();
        xdNodeMaxEffectiveSize = xdNodeBufferSize(stores);
        nodeLabelsBuffer = BlockByteBuffer.wrap(new byte[xdNodeMaxEffectiveSize]);
        nodePropertiesBuffer = BlockByteBuffer.wrap(new byte[xdNodeMaxEffectiveSize]);
        nodeX1 = stores.x1Store.node.newRecord();
        nodeDynamicRecord = stores.dynamicNodeStore.newRecord();

        relationshipSmallBuffer = BlockByteBuffer.wrap(new byte[stores.recordSizes.x1RelationshipsRecordUnitSize]);
        relationshipMaxBuffer = stores.dynamicRelationshipStore.allocateMaxWriteBuffer();
        int xdRelMaxEffectiveSize =
                relationshipMaxBuffer.capacity() - XD_RELATIONSHIP_DATA_HEADER_SIZE - DynamicRecord.OWNER_ID_SIZE;
        relationshipsBuffer = BlockByteBuffer.wrap(new byte[xdRelMaxEffectiveSize]);
        relationshipRecord = stores.x1Store.relationships.newRecord();
        relationshipDynamicRecord = stores.dynamicRelationshipStore.newRecord();
    }

    public static int xdNodeBufferSize(Stores stores) {
        return stores.dynamicNodeStore.maxDataSize() - XD_NODE_DATA_HEADER_SIZE - DynamicRecord.OWNER_ID_SIZE;
    }

    public X1Record nodeX1() {
        return nodeX1;
    }

    public DynamicRecord nodeDynamicRecord() {
        return nodeDynamicRecord;
    }

    public X1Record relationshipsX1() {
        return relationshipRecord;
    }

    public DynamicRecord relationshipDynamicRecord() {
        return relationshipDynamicRecord;
    }

    public BlockByteBuffer nodeMaxBuffer() {
        return nodeMaxBuffer.clear();
    }

    public BlockByteBuffer nodeLabelsBuffer() {
        return nodeLabelsBuffer.clear();
    }

    public BlockByteBuffer propertiesBuffer() {
        return nodePropertiesBuffer.clear();
    }

    public BlockByteBuffer relationshipSmallBuffer() {
        return relationshipSmallBuffer.clear();
    }

    public BlockByteBuffer relationshipMaxBuffer() {
        return relationshipMaxBuffer.clear();
    }

    public BlockByteBuffer relationshipsBuffer() {
        return relationshipsBuffer.clear();
    }

    public int xdNodeMaxEffectiveSize() {
        return xdNodeMaxEffectiveSize;
    }
}
