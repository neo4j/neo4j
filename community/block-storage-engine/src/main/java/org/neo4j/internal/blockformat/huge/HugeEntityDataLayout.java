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

import org.neo4j.index.internal.gbptree.Layout;
import org.neo4j.internal.blockformat.BlockLayoutVersion;
import org.neo4j.io.pagecache.PageCursor;

class HugeEntityDataLayout extends Layout.Adapter<HugeEntityDataKey, HugeEntityValue> {
    private final BlockLayoutVersion blockLayoutVersion;

    HugeEntityDataLayout(BlockLayoutVersion blockLayoutVersion) {
        super(false, Layout.namedIdentifier("huge", 99887766), 2, 0);
        this.blockLayoutVersion = blockLayoutVersion;
    }

    @Override
    public HugeEntityDataKey newKey() {
        return new HugeEntityDataKey();
    }

    @Override
    public HugeEntityDataKey copyKey(HugeEntityDataKey key, HugeEntityDataKey into) {
        into.key = key.key;
        return into;
    }

    @Override
    public int keySize(HugeEntityDataKey key) {
        return Integer.BYTES;
    }

    @Override
    public void writeKey(PageCursor cursor, HugeEntityDataKey key) {
        cursor.putInt(key.key);
    }

    @Override
    public void readKey(PageCursor cursor, HugeEntityDataKey into, int keySize) {
        into.key = cursor.getInt();
    }

    @Override
    public void initializeAsLowest(HugeEntityDataKey key) {
        key.key = 0;
    }

    @Override
    public void initializeAsHighest(HugeEntityDataKey key) {
        key.key = Integer.MAX_VALUE + 1;
    }

    @Override
    public int compare(HugeEntityDataKey o1, HugeEntityDataKey o2) {
        return Integer.compareUnsigned(o1.key, o2.key);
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
