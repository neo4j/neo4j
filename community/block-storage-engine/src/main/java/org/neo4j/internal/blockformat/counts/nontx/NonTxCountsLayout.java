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
package org.neo4j.internal.blockformat.counts.nontx;

import java.util.Comparator;
import org.neo4j.index.internal.gbptree.Layout;
import org.neo4j.io.pagecache.PageCursor;

/**
 * Key {@code [isNode:1][startLabel:4][type:4][endLabel:4]}, value {@code [count:8]}.
 */
final class NonTxCountsLayout extends Layout.Adapter<NonTxCountTreeKey, NonTxCountValue> {
    static final int KEY_SIZE = Byte.BYTES + 3 * Integer.BYTES;
    static final NonTxCountKey LOWEST =
            new NonTxCountKey(false, Integer.MIN_VALUE, Integer.MIN_VALUE, Integer.MIN_VALUE);
    static final NonTxCountKey HIGHEST =
            new NonTxCountKey(true, Integer.MAX_VALUE, Integer.MAX_VALUE, Integer.MAX_VALUE);

    private static final Comparator<NonTxCountKey> ORDER = Comparator.comparing(NonTxCountKey::isNode)
            .thenComparingInt(NonTxCountKey::startLabel)
            .thenComparingInt(NonTxCountKey::type)
            .thenComparingInt(NonTxCountKey::endLabel);

    NonTxCountsLayout() {
        super(true, Layout.namedIdentifier("MvCn", KEY_SIZE * 31 + Long.BYTES), 1, 0);
    }

    @Override
    public NonTxCountTreeKey newKey() {
        return new NonTxCountTreeKey();
    }

    @Override
    public NonTxCountTreeKey copyKey(NonTxCountTreeKey key, NonTxCountTreeKey into) {
        into.key = key.key;
        return into;
    }

    @Override
    public NonTxCountValue newValue() {
        return new NonTxCountValue();
    }

    @Override
    public int keySize(NonTxCountTreeKey key) {
        return KEY_SIZE;
    }

    @Override
    public int valueSize(NonTxCountValue value) {
        return Long.BYTES;
    }

    @Override
    public void writeKey(PageCursor cursor, NonTxCountTreeKey key) {
        var k = key.key;
        cursor.putByte((byte) (k.isNode() ? 1 : 0));
        cursor.putInt(k.startLabel());
        cursor.putInt(k.type());
        cursor.putInt(k.endLabel());
    }

    @Override
    public void writeValue(PageCursor cursor, NonTxCountValue value) {
        cursor.putLong(value.count);
    }

    @Override
    public void readKey(PageCursor cursor, NonTxCountTreeKey into, int keySize) {
        into.key = new NonTxCountKey(cursor.getByte() != 0, cursor.getInt(), cursor.getInt(), cursor.getInt());
    }

    @Override
    public void readValue(PageCursor cursor, NonTxCountValue into, int valueSize) {
        into.count = cursor.getLong();
    }

    @Override
    public int compare(NonTxCountTreeKey k1, NonTxCountTreeKey k2) {
        return ORDER.compare(k1.key, k2.key);
    }

    @Override
    public void initializeAsLowest(NonTxCountTreeKey key) {
        key.key = LOWEST;
    }

    @Override
    public void initializeAsHighest(NonTxCountTreeKey key) {
        key.key = HIGHEST;
    }
}
