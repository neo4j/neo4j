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

import java.nio.ByteBuffer;
import org.neo4j.io.pagecache.PageCursor;

public class VByte {
    static final int[] INT_CODE_SIZES = {1, 2, 3, 4};
    static final int[] LONG_CODE_SIZES = {2, 4, 5, 7};
    private static final long LONG_BYTE_SIZE_0 = 1L << (LONG_CODE_SIZES[0] * Byte.SIZE);
    private static final long LONG_BYTE_SIZE_1 = 1L << (LONG_CODE_SIZES[1] * Byte.SIZE);
    private static final long LONG_BYTE_SIZE_2 = 1L << (LONG_CODE_SIZES[2] * Byte.SIZE);
    private static final long LONG_BYTE_SIZE_3 = 1L << (LONG_CODE_SIZES[3] * Byte.SIZE);
    static final long MAX_LONG = LONG_BYTE_SIZE_3 - 1;
    public static final byte MASK = 3;

    public static int maxBytesForIntCodes() {
        return INT_CODE_SIZES[INT_CODE_SIZES.length - 1];
    }

    public static int maxBytesForLongCodes() {
        return LONG_CODE_SIZES[LONG_CODE_SIZES.length - 1];
    }

    // ==========
    // == INTS ==
    // ==========

    public static byte intValueSizeCode(int value) {
        if (value < (1 << 8)) { // 1 byte
            return 0;
        } else if (value < (1 << 16)) { // 2 bytes
            return 1;
        } else if (value < (1 << 24)) { // 3 bytes
            return 2;
        } else { // 4 bytes
            return 3;
        }
    }

    public static int sizeOfIntSizeIndex(int code) {
        return INT_CODE_SIZES[code];
    }

    public static void encodeIntValue(int value, byte sizeCode, BlockWriter buffer) {
        switch (sizeCode) {
            case 0 -> buffer.put((byte) value); // 1 byte
            case 1 -> buffer.putShort((short) value); // 2 bytes
            case 2 -> { // 3 bytes
                buffer.putShort((short) value);
                buffer.put((byte) (value >>> Short.SIZE));
            }
            default -> buffer.putInt(value); // 4 bytes
        }
    }

    public static void encodeIntValue(int value, byte sizeCode, ByteBuffer buffer, int offset) {
        switch (sizeCode) {
            case 0 -> buffer.put(offset, (byte) value); // 1 byte
            case 1 -> buffer.putShort(offset, (short) value); // 2 bytes
            case 2 -> { // 3 bytes
                buffer.putShort(offset, (short) value);
                buffer.put(offset + Short.BYTES, (byte) (value >>> Short.SIZE));
            }
            default -> buffer.putInt(offset, value); // 4 bytes
        }
    }

    public static void encodeIntValue(int value, byte sizeCode, BlockByteBuffer buffer, int offset) {
        switch (sizeCode) {
            case 0 -> buffer.put(offset, (byte) value); // 1 byte
            case 1 -> buffer.putShort(offset, (short) value); // 2 bytes
            case 2 -> { // 3 bytes
                buffer.putShort(offset, (short) value);
                buffer.put(offset + Short.BYTES, (byte) (value >>> Short.SIZE));
            }
            default -> buffer.putInt(offset, value); // 4 bytes
        }
    }

    public static void encodeIntValue(int value, byte sizeCode, ByteBuffer buffer) {
        switch (sizeCode) {
            case 0 -> buffer.put((byte) value); // 1 byte
            case 1 -> buffer.putShort((short) value); // 2 bytes
            case 2 -> { // 3 bytes
                buffer.putShort((short) value);
                buffer.put((byte) (value >>> Short.SIZE));
            }
            default -> buffer.putInt(value); // 4 bytes
        }
    }

    public static void encodeIntValue(int value, PageCursor cursor) {
        byte sizeCode = intValueSizeCode(value);
        switch (sizeCode) {
            case 0 -> cursor.putByte((byte) value); // 1 byte
            case 1 -> cursor.putShort((short) value); // 2 bytes
            case 2 -> { // 3 bytes
                cursor.putShort((short) value);
                cursor.putByte((byte) (value >>> Short.SIZE));
            }
            default -> cursor.putInt(value); // 4 bytes
        }
    }

    public static int decodeIntValue(byte sizeCode, BlockReader buffer) {
        return switch (sizeCode) {
            case 0 -> buffer.get() & 0xFF; // 1 byte
            case 1 -> buffer.getShort() & 0xFFFF; // 2 bytes
            case 2 -> (buffer.getShort() & 0xFFFF) | ((buffer.get() & 0xFF) << Short.SIZE); // 3 bytes
            default -> buffer.getInt(); // 4 bytes
        };
    }

    public static int decodeIntValue(byte sizeCode, ByteBuffer buffer) {
        return switch (sizeCode) {
            case 0 -> buffer.get() & 0xFF; // 1 byte
            case 1 -> buffer.getShort() & 0xFFFF; // 2 bytes
            case 2 -> (buffer.getShort() & 0xFFFF) | ((buffer.get() & 0xFF) << Short.SIZE); // 3 bytes
            default -> buffer.getInt(); // 4 bytes
        };
    }

    public static int decodeIntValue(byte sizeCode, ByteBuffer buffer, int offset) {
        return switch (sizeCode) {
            case 0 -> buffer.get(offset) & 0xFF; // 1 byte
            case 1 -> buffer.getShort(offset) & 0xFFFF; // 2 bytes
            case 2 ->
                (buffer.getShort(offset) & 0xFFFF)
                        | ((buffer.get(offset + Short.BYTES) & 0xFF) << Short.SIZE); // 3 bytes
            default -> buffer.getInt(offset); // 4 bytes
        };
    }

    public static int decodeIntValue(byte sizeCode, PageCursor cursor) {
        return switch (sizeCode) {
            case 0 -> cursor.getByte() & 0xFF; // 1 byte
            case 1 -> cursor.getShort() & 0xFFFF; // 2 bytes
            case 2 -> (cursor.getShort() & 0xFFFF) | ((cursor.getByte() & 0xFF) << Short.SIZE); // 3 bytes
            default -> cursor.getInt(); // 4 bytes
        };
    }

    // ===========
    // == LONGS ==
    // ===========

    public static byte longValueSizeCode(long value) {
        if (value < LONG_BYTE_SIZE_0) {
            return 0;
        } else if (value < LONG_BYTE_SIZE_1) {
            return 1;
        } else if (value < LONG_BYTE_SIZE_2) {
            return 2;
        }
        assert value < LONG_BYTE_SIZE_3;
        return 3;
    }

    public static int sizeOfLongSizeIndex(int code) {
        return LONG_CODE_SIZES[code];
    }

    public static void encodeLongValue(long value, byte sizeCode, ByteBuffer buffer) {
        switch (sizeCode) {
            case 0 -> buffer.putShort((short) value);
            case 1 -> buffer.putInt((int) value);
            case 2 -> {
                buffer.putInt((int) value);
                buffer.put((byte) (value >>> Integer.SIZE));
            }
            default -> {
                buffer.putInt((int) value);
                buffer.putShort((short) (value >>> Integer.SIZE));
                buffer.put((byte) (value >>> (Integer.SIZE + Short.SIZE)));
            }
        }
    }

    public static void encodeLongValue(long value, byte sizeCode, BlockWriter buffer) {
        switch (sizeCode) {
            case 0 -> buffer.putShort((short) value);
            case 1 -> buffer.putInt((int) value);
            case 2 -> {
                buffer.putInt((int) value);
                buffer.put((byte) (value >>> Integer.SIZE));
            }
            default -> {
                buffer.putInt((int) value);
                buffer.putShort((short) (value >>> Integer.SIZE));
                buffer.put((byte) (value >>> (Integer.SIZE + Short.SIZE)));
            }
        }
    }

    public static void encodeLongValue(long value, byte sizeCode, ByteBuffer buffer, int offset) {
        switch (sizeCode) {
            case 0 -> buffer.putShort(offset, (short) value);
            case 1 -> buffer.putInt(offset, (int) value);
            case 2 -> {
                buffer.putInt(offset, (int) value);
                buffer.put(offset + Integer.BYTES, (byte) (value >>> Integer.SIZE));
            }
            default -> {
                buffer.putInt(offset, (int) value);
                buffer.putShort(offset + Integer.BYTES, (short) (value >>> Integer.SIZE));
                buffer.put(offset + Integer.BYTES + Short.BYTES, (byte) (value >>> (Integer.SIZE + Short.SIZE)));
            }
        }
    }

    public static void encodeLongValue(long value, byte sizeCode, PageCursor cursor) {
        switch (sizeCode) {
            case 0 -> cursor.putShort((short) value);
            case 1 -> cursor.putInt((int) value);
            case 2 -> {
                cursor.putInt((int) value);
                cursor.putByte((byte) (value >>> Integer.SIZE));
            }
            default -> {
                cursor.putInt((int) value);
                cursor.putShort((short) (value >>> Integer.SIZE));
                cursor.putByte((byte) (value >>> (Integer.SIZE + Short.SIZE)));
            }
        }
    }

    public static void encodeLongValue(long value, PageCursor cursor) {
        encodeLongValue(value, longValueSizeCode(value), cursor);
    }

    public static long decodeLongValue(byte sizeCode, BlockReader buffer) {
        return switch (sizeCode) {
            case 0 -> buffer.getShort() & 0xFFFF;
            case 1 -> buffer.getInt() & 0xFFFFFFFFL;
            case 2 -> (buffer.getInt() & 0xFFFFFFFFL) | ((buffer.get() & 0xFFL) << Integer.SIZE);
            default ->
                (buffer.getInt() & 0xFFFFFFFFL)
                        | ((buffer.getShort() & 0xFFFFL) << Integer.SIZE)
                        | ((buffer.get() & 0xFFL) << (Integer.SIZE + Short.SIZE));
        };
    }

    public static long decodeLongValue(byte sizeCode, ByteBuffer buffer) {
        return switch (sizeCode) {
            case 0 -> buffer.getShort() & 0xFFFF;
            case 1 -> buffer.getInt() & 0xFFFFFFFFL;
            case 2 -> (buffer.getInt() & 0xFFFFFFFFL) | ((buffer.get() & 0xFFL) << Integer.SIZE);
            default ->
                (buffer.getInt() & 0xFFFFFFFFL)
                        | ((buffer.getShort() & 0xFFFFL) << Integer.SIZE)
                        | ((buffer.get() & 0xFFL) << (Integer.SIZE + Short.SIZE));
        };
    }

    public static long decodeLongValue(byte sizeCode, ByteBuffer buffer, int offset) {
        return switch (sizeCode) {
            case 0 -> buffer.getShort(offset) & 0xFFFF;
            case 1 -> buffer.getInt(offset) & 0xFFFFFFFFL;
            case 2 ->
                (buffer.getInt(offset) & 0xFFFFFFFFL) | ((buffer.get(offset + Integer.BYTES) & 0xFFL) << Integer.SIZE);
            default ->
                (buffer.getInt(offset) & 0xFFFFFFFFL)
                        | ((buffer.getShort(offset + Integer.BYTES) & 0xFFFFL) << Integer.SIZE)
                        | ((buffer.get(offset + Integer.BYTES + Short.BYTES) & 0xFFL) << (Integer.SIZE + Short.SIZE));
        };
    }

    public static long decodeLongValue(byte sizeCode, PageCursor cursor) {
        return switch (sizeCode) {
            case 0 -> cursor.getShort() & 0xFFFF;
            case 1 -> cursor.getInt() & 0xFFFFFFFFL;
            case 2 -> (cursor.getInt() & 0xFFFFFFFFL) | ((cursor.getByte() & 0xFFL) << Integer.SIZE);
            default ->
                (cursor.getInt() & 0xFFFFFFFFL)
                        | ((cursor.getShort() & 0xFFFFL) << Integer.SIZE)
                        | ((cursor.getByte() & 0xFFL) << (Integer.SIZE + Short.SIZE));
        };
    }
}
