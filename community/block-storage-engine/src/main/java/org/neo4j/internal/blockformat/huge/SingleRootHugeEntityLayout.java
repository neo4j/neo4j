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
package org.neo4j.internal.blockformat.huge;

import static org.neo4j.io.pagecache.PageCursorUtil.byteCount;
import static org.neo4j.io.pagecache.PageCursorUtil.getBytes;
import static org.neo4j.io.pagecache.PageCursorUtil.putBytes;

import org.neo4j.index.internal.gbptree.Layout;
import org.neo4j.internal.blockformat.BlockLayoutVersion;
import org.neo4j.io.pagecache.PageCursor;

/**
 * Layout for {@link SingleRootHugeEntityStore}: stores all entity properties and labels in a single GBPTree,
 * using a composite key of (type, entityId, elementKey).
 *
 * Key layout, widths in bytes:
 *
 *   [HEADER][ENTITY_ID][ELEMENT_KEY]
 *       1       1-8     0-4, rest of keySize
 *
 * Header byte, most significant bit first:
 *
 *   [000TTEEE]
 *   TT   type: 01 node properties, 10 relationship properties, 11 node labels
 *   EEE  ENTITY_ID width - 1
 *
 * ELEMENT_KEY, a property key or label id, compares unsigned. Element key 0 is therefore the lowest key of an
 * entity and takes no bytes, which makes [HEADER][ENTITY_ID] the minimal splitter between two entities.
 *
 * For example property key 5 of node 0x123456 takes 5 bytes:
 *
 *   [000 01 010][0x123456][5]
 *        1          3     1
 */
class SingleRootHugeEntityLayout extends Layout.Adapter<HugeEntityKey, HugeEntityValue> {
    private static final int HEADER_BYTES = 1;
    private static final int MIN_ENTITY_ID_BYTES = 1;
    private static final int ENTITY_ID_SIZE_MASK = 0x7;
    private static final int TYPE_SHIFT = 3;
    private static final int TYPE_MASK = 0x3;

    private final BlockLayoutVersion blockLayoutVersion;

    SingleRootHugeEntityLayout(BlockLayoutVersion blockLayoutVersion) {
        super(false, Layout.namedIdentifier("hugS", 0xB160B16A), 1, 1);
        this.blockLayoutVersion = blockLayoutVersion;
    }

    @Override
    public HugeEntityKey newKey() {
        return new HugeEntityKey();
    }

    @Override
    public HugeEntityKey copyKey(HugeEntityKey key, HugeEntityKey into) {
        into.type = key.type;
        into.entityId = key.entityId;
        into.elementKey = key.elementKey;
        return into;
    }

    @Override
    public void minimalSplitter(HugeEntityKey left, HugeEntityKey right, HugeEntityKey into) {
        copyKey(right, into);
        if (left.type != right.type || left.entityId != right.entityId) {
            into.elementKey = 0;
        }
    }

    @Override
    public int keySize(HugeEntityKey key) {
        return HEADER_BYTES + entityIdBytes(key.entityId) + elementKeyBytes(key.elementKey);
    }

    @Override
    public void writeKey(PageCursor cursor, HugeEntityKey key) {
        assert (key.type & ~TYPE_MASK) == 0 : "Type " + key.type + " does not fit the header";
        int entityIdBytes = entityIdBytes(key.entityId);
        cursor.putByte((byte) ((key.type << TYPE_SHIFT) | (entityIdBytes - MIN_ENTITY_ID_BYTES)));
        putBytes(cursor, key.entityId, entityIdBytes);
        putBytes(cursor, Integer.toUnsignedLong(key.elementKey), elementKeyBytes(key.elementKey));
    }

    @Override
    public void readKey(PageCursor cursor, HugeEntityKey into, int keySize) {
        byte header = cursor.getByte();
        int entityIdBytes = (header & ENTITY_ID_SIZE_MASK) + MIN_ENTITY_ID_BYTES;
        int elementKeyBytes = keySize - HEADER_BYTES - entityIdBytes;
        if (elementKeyBytes < 0 || elementKeyBytes > Integer.BYTES) {
            cursor.setCursorException("Unexpected key size " + keySize + " for header " + header);
            return;
        }
        into.type = (byte) ((header >>> TYPE_SHIFT) & TYPE_MASK);
        into.entityId = getBytes(cursor, entityIdBytes);
        into.elementKey = (int) getBytes(cursor, elementKeyBytes);
    }

    private static int entityIdBytes(long entityId) {
        return Math.max(byteCount(entityId), MIN_ENTITY_ID_BYTES);
    }

    private static int elementKeyBytes(int elementKey) {
        return byteCount(Integer.toUnsignedLong(elementKey));
    }

    @Override
    public void initializeAsLowest(HugeEntityKey key) {
        key.type = 0;
        key.entityId = 0;
        key.elementKey = 0;
    }

    @Override
    public void initializeAsHighest(HugeEntityKey key) {
        key.type = Byte.MAX_VALUE;
        key.entityId = Long.MAX_VALUE;
        //noinspection NumericOverflow
        key.elementKey = Integer.MAX_VALUE + 1; // overflows to Integer.MIN_VALUE, treated as unsigned max
    }

    @Override
    public int compare(HugeEntityKey o1, HugeEntityKey o2) {
        int typeComparison = Byte.compareUnsigned(o1.type, o2.type);
        if (typeComparison != 0) {
            return typeComparison;
        }
        int entityIdComparison = Long.compare(o1.entityId, o2.entityId);
        if (entityIdComparison != 0) {
            return entityIdComparison;
        }
        return Integer.compareUnsigned(o1.elementKey, o2.elementKey);
    }

    @Override
    public HugeEntityValue newValue() {
        return new HugeEntityValue();
    }

    @Override
    public int valueSize(HugeEntityValue value) {
        return HugeEntityStoreUtil.valueSize(value);
    }

    @Override
    public void writeValue(PageCursor cursor, HugeEntityValue value) {
        HugeEntityStoreUtil.writeValue(cursor, value);
    }

    @Override
    public void readValue(PageCursor cursor, HugeEntityValue into, int valueSize) {
        HugeEntityStoreUtil.readValue(cursor, into, valueSize, blockLayoutVersion);
    }
}
