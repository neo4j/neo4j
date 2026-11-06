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
package org.neo4j.internal.blockformat.counts;

import org.neo4j.index.internal.gbptree.Layout;
import org.neo4j.io.pagecache.PageCursor;
import org.neo4j.storageengine.api.RelationshipDirection;

public class BlockDegreeLayout extends Layout.Adapter<BlockDegreeKey, TreeDegreeValue> {

    protected BlockDegreeLayout() {
        super(false, Layout.namedIdentifier("BDL", 123456), 1, 1);
    }

    @Override
    public TreeDegreeValue newValue() {
        return new TreeDegreeValue();
    }

    @Override
    public int valueSize(TreeDegreeValue blockDeltas) {
        if (blockDeltas.data == null) {
            return 0;
        }
        return blockDeltas.data.limit();
    }

    @Override
    public void writeValue(PageCursor cursor, TreeDegreeValue value) {
        if (value.data == null) {
            return;
        }
        cursor.putBytes(value.data.array(), value.data.arrayOffset(), value.data.limit());
    }

    @Override
    public void readValue(PageCursor cursor, TreeDegreeValue into, int valueSize) {
        into.ensureCapacity(valueSize);
        into.data.clear();
        if (valueSize > 0) {
            cursor.getBytes(into.data.array(), 0, valueSize);
            into.data.position(valueSize);
        }
        into.data.flip();
    }

    @Override
    public BlockDegreeKey newKey() {
        return new BlockDegreeKey();
    }

    @Override
    public BlockDegreeKey copyKey(BlockDegreeKey key, BlockDegreeKey into) {
        return into.initialize(key.nodeId, key.relationshipTypeId, key.direction);
    }

    @Override
    public int keySize(BlockDegreeKey key) {
        return BlockDegreeKey.SIZE;
    }

    @Override
    public void writeKey(PageCursor cursor, BlockDegreeKey key) {
        cursor.putLong(key.nodeId);
        cursor.putInt(key.relationshipTypeId);
        cursor.putByte(key.direction.id());
    }

    @Override
    public void readKey(PageCursor cursor, BlockDegreeKey into, int keySize) {
        long nodeId = cursor.getLong();
        int relationshipTypeId = cursor.getInt();
        byte directionId = cursor.getByte();
        into.initialize(nodeId, relationshipTypeId, RelationshipDirection.ofId(directionId));
    }

    @Override
    public int compare(BlockDegreeKey key1, BlockDegreeKey key2) {
        int nodeIdCompare = Long.compare(key1.nodeId, key2.nodeId);
        if (nodeIdCompare != 0) {
            return nodeIdCompare;
        }
        int relationshipTypeCompare = Integer.compare(key1.relationshipTypeId, key2.relationshipTypeId);
        if (relationshipTypeCompare != 0) {
            return relationshipTypeCompare;
        }
        return Byte.compare(key1.direction.id(), key2.direction.id());
    }

    @Override
    public void initializeAsLowest(BlockDegreeKey key) {
        key.initialize(Long.MIN_VALUE, Integer.MIN_VALUE, RelationshipDirection.MIN_VALUE);
    }

    @Override
    public void initializeAsHighest(BlockDegreeKey key) {
        key.initialize(Long.MAX_VALUE, Integer.MAX_VALUE, RelationshipDirection.MAX_VALUE);
    }
}
