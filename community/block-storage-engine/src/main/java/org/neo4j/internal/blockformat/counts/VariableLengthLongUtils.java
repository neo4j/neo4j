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

import java.nio.ByteBuffer;
import org.neo4j.io.pagecache.PageCursor;

/**
 * VLQ encoding for longs: 7 bits per byte, high bit marks continuation. Non-negative values only.
 *
 * Zig-zag variants first map signed longs into unsigned by moving the sign bit to the right end. Then apply regular VLQ encoding.
 *
 * A plain encoding is at most {@link #MAX_VLONG_SIZE} bytes, a zig-zag one at most
 * {@link #MAX_ZIGZAG_VLONG_SIZE}. Readers reject longer encodings rather than decoding corrupt bytes.
 */
public class VariableLengthLongUtils {

    public static final int MAX_VLONG_SIZE = VariableLengthLongUtils.vLongSize(Long.MAX_VALUE);
    public static final int MIN_VLONG_SIZE = VariableLengthLongUtils.vLongSize(0);
    public static final int MAX_ZIGZAG_VLONG_SIZE = VariableLengthLongUtils.vLongSize(-1L);

    private static final int MAX_VLONG_SHIFT = (MAX_VLONG_SIZE - 1) * 7;
    private static final int MAX_ZIGZAG_VLONG_SHIFT = (MAX_ZIGZAG_VLONG_SIZE - 1) * 7;

    public static void writeVLong(ByteBuffer buffer, long value) {
        if (value < 0) {
            throw new IllegalArgumentException("Value must be positive: " + value);
        }
        writeVLongBits(buffer, value);
    }

    public static void writeVLong(PageCursor cursor, long value) {
        if (value < 0) {
            throw new IllegalArgumentException("Value must be positive: " + value);
        }
        writeVLongBits(cursor, value);
    }

    private static void writeVLongBits(ByteBuffer buffer, long value) {
        while ((value & ~0x7FL) != 0L) {
            buffer.put((byte) ((value & 0x7FL) | 0x80L));
            value >>>= 7;
        }
        buffer.put((byte) value);
    }

    private static void writeVLongBits(PageCursor cursor, long value) {
        while ((value & ~0x7FL) != 0L) {
            cursor.putByte((byte) ((value & 0x7FL) | 0x80L));
            value >>>= 7;
        }
        cursor.putByte((byte) value);
    }

    public static long readVLong(ByteBuffer buffer) {
        return readVLongBits(buffer, MAX_VLONG_SHIFT, MAX_VLONG_SIZE);
    }

    public static long readVLong(PageCursor cursor) {
        return readVLongBits(cursor, MAX_VLONG_SHIFT, MAX_VLONG_SIZE);
    }

    private static long readVLongBits(ByteBuffer buffer, int maxShift, int maxSize) {
        byte b = buffer.get();
        long i = b & 0x7F;
        int shift = 7;
        while ((b & 0x80) != 0) {
            if (shift > maxShift) {
                throw new IllegalStateException(malformedMessage(maxSize));
            }
            b = buffer.get();
            i |= (b & 0x7FL) << shift;
            shift += 7;
        }
        return i;
    }

    private static long readVLongBits(PageCursor cursor, int maxShift, int maxSize) {
        byte b = cursor.getByte();
        long i = b & 0x7F;
        int shift = 7;
        while ((b & 0x80) != 0) {
            if (shift > maxShift) {
                cursor.setCursorException(malformedMessage(maxSize));
                return 0;
            }
            b = cursor.getByte();
            i |= (b & 0x7FL) << shift;
            shift += 7;
        }
        return i;
    }

    private static String malformedMessage(int maxSize) {
        return "Malformed VLong: continuation bit set past " + maxSize + " bytes";
    }

    public static int vLongSize(long value) {
        return Integer.max(1, (Long.SIZE - Long.numberOfLeadingZeros(value) + 6) / 7);
    }

    public static int maxVLongSizeForBits(int bits) {
        return Integer.max(1, (bits + 6) / 7);
    }

    public static void writeZigZagVLong(ByteBuffer buffer, long value) {
        writeVLongBits(buffer, zigZagEncode(value));
    }

    public static void writeZigZagVLong(PageCursor cursor, long value) {
        writeVLongBits(cursor, zigZagEncode(value));
    }

    public static long readZigZagVLong(ByteBuffer buffer) {
        return zigZagDecode(readVLongBits(buffer, MAX_ZIGZAG_VLONG_SHIFT, MAX_ZIGZAG_VLONG_SIZE));
    }

    public static long readZigZagVLong(PageCursor cursor) {
        return zigZagDecode(readVLongBits(cursor, MAX_ZIGZAG_VLONG_SHIFT, MAX_ZIGZAG_VLONG_SIZE));
    }

    public static int zigZagVLongSize(long value) {
        return vLongSize(zigZagEncode(value));
    }

    private static long zigZagEncode(long value) {
        return (value << 1) ^ (value >> 63);
    }

    private static long zigZagDecode(long value) {
        return (value >>> 1) ^ -(value & 1);
    }
}
