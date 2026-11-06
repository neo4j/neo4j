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

import org.neo4j.index.internal.gbptree.KeyLayout;
import org.neo4j.io.pagecache.PageCursor;

class HugeEntityRootLayout extends KeyLayout.Adapter<HugeEntityRootKey> {
    private static final int KEY_SIZE = Byte.BYTES + Long.BYTES;

    HugeEntityRootLayout() {
        super(true, 27589234, 1, 0);
    }

    @Override
    public HugeEntityRootKey newKey() {
        return new HugeEntityRootKey();
    }

    @Override
    public HugeEntityRootKey copyKey(HugeEntityRootKey key, HugeEntityRootKey into) {
        into.type = key.type;
        into.entityId = key.entityId;
        return into;
    }

    @Override
    public int keySize(HugeEntityRootKey key) {
        return KEY_SIZE;
    }

    @Override
    public void writeKey(PageCursor cursor, HugeEntityRootKey key) {
        assert key.type == HugeEntityRootKey.TYPE_NODE_PROPERTIES
                || key.type == HugeEntityRootKey.TYPE_RELATIONSHIP_PROPERTIES
                || key.type == HugeEntityRootKey.TYPE_NODE_LABELS;
        cursor.putByte(key.type);
        cursor.putLong(key.entityId);
    }

    @Override
    public void readKey(PageCursor cursor, HugeEntityRootKey into, int keySize) {
        into.type = cursor.getByte();
        into.entityId = cursor.getLong();
    }

    @Override
    public void initializeAsLowest(HugeEntityRootKey key) {
        key.type = 0;
        key.entityId = 0;
    }

    @Override
    public void initializeAsHighest(HugeEntityRootKey key) {
        key.type = Byte.MAX_VALUE;
        key.entityId = Long.MAX_VALUE;
    }

    @Override
    public int compare(HugeEntityRootKey o1, HugeEntityRootKey o2) {
        var typeComparison = Byte.compare(o1.type, o2.type);
        return typeComparison != 0 ? typeComparison : Long.compare(o1.entityId, o2.entityId);
    }
}
