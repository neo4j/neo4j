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

import org.neo4j.io.pagecache.PageCursor;

public final class Bytes {
    public static void put6BLong(BlockByteBuffer buffer, long value, int atPosition) {
        int prevPosition = buffer.position();
        try {
            buffer.position(atPosition);
            put6BLong(buffer, value);
        } finally {
            buffer.position(prevPosition);
        }
    }

    static void put6BLong(BlockByteBuffer buffer, long value) {
        buffer.putInt((int) value);
        buffer.putShort((short) (value >>> Integer.SIZE));
    }

    static void put6BLong(PageCursor cursor, long value) {
        cursor.putInt((int) value);
        cursor.putShort((short) (value >>> Integer.SIZE));
    }

    static long get6BLong(BlockByteBuffer buffer) {
        long lsb = buffer.getInt() & 0xFFFFFFFFL;
        long msb = buffer.getShort() & 0xFFFFL;
        return lsb | (msb << Integer.SIZE);
    }

    public static long get6BLong(PageCursor cursor) {
        long lsb = cursor.getInt() & 0xFFFFFFFFL;
        long msb = cursor.getShort() & 0xFFFFL;
        return lsb | (msb << Integer.SIZE);
    }

    static void put3BInt(BlockByteBuffer buffer, int value) {
        buffer.put((byte) value);
        buffer.put((byte) (value >>> 8));
        buffer.put((byte) (value >>> 16));
    }

    static int get3BInt(PageCursor cursor) {
        byte b1 = cursor.getByte();
        byte b2 = cursor.getByte();
        byte b3 = cursor.getByte();
        return (b1 & 0xFF) | ((b2 & 0xFF) << 8) | ((b3 & 0xFF) << 16);
    }

    static int get3BInt(BlockByteBuffer buffer) {
        byte b1 = buffer.get();
        byte b2 = buffer.get();
        byte b3 = buffer.get();
        return (b1 & 0xFF) | ((b2 & 0xFF) << 8) | ((b3 & 0xFF) << 16);
    }
}
