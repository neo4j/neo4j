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

/**
 * Contains static methods for reading properties from nodes, sparse or dense relationships.
 *
 * TODO: Make more of a generic read function here, now this is just a bunch of utility functions related to reading.
 */
public class Properties {
    public static final int NUM_PROPERTY_VALUE_SIZE_BITS = 5;
    static final int SIZE_SMALL_PROPERTY_KEY = Short.BYTES;
    static final int SIZE_LARGE_PROPERTY_KEY = Integer.BYTES + 1; // the int key and 5 more bits for the value size
    public static final int MAX_INLINED_VALUE_SIZE = (1 << NUM_PROPERTY_VALUE_SIZE_BITS) - 1;

    static long readKeyAndValueSize(BlockByteBuffer buffer, boolean smallKeys) {
        if (smallKeys) {
            return buffer.getShort() & 0xFFFF;
        }
        long propertyKey = buffer.getInt() & 0xFFFFFFFFL;
        return buffer.get() & 0xFF | (propertyKey << NUM_PROPERTY_VALUE_SIZE_BITS);
    }

    static long readKeyAndValueSize(ReadBuffer buffer, boolean smallKeys) {
        if (smallKeys) {
            return buffer.getShort() & 0xFFFF;
        }
        long propertyKey = buffer.getInt() & 0xFFFFFFFFL;
        return buffer.get() & 0xFF | (propertyKey << NUM_PROPERTY_VALUE_SIZE_BITS);
    }

    static int valueSizeOfKeyAndValueSize(long keyAndValueSize) {
        return (int) cutOff(keyAndValueSize, NUM_PROPERTY_VALUE_SIZE_BITS);
    }

    static int keyOfKeyAndValueSize(long keyAndValueSize) {
        return (int) (keyAndValueSize >>> NUM_PROPERTY_VALUE_SIZE_BITS);
    }

    public static int keySize(boolean smallKeys) {
        return smallKeys ? SIZE_SMALL_PROPERTY_KEY : SIZE_LARGE_PROPERTY_KEY;
    }

    private static long cutOff(long value, int numBits) {
        return value & ((1L << numBits) - 1);
    }

    static int numKeysFromKeysHeader(long keysHeader) {
        return (int) cutOff(keysHeader, Integer.SIZE - 1);
    }

    /**
     * Reads the 1-or-2B header into a more consumable format:
     * <pre>
     * [bbbb,bbbb][bbbb,bbbb][bbbb,bbbb][bbbb,bbbb] [slll,llll][llll,llll][llll,llll][llll,llll]
     * s: smallKeys 0: small, 1: large
     * l: length, i.e. numKeys
     * b: base property key
     * </pre>
     */
    public static long readKeysHeader(BlockByteBuffer buffer) {
        byte firstHeaderByte = buffer.get();
        int numKeys = firstHeaderByte & 0x3F;
        boolean smallKeys = (firstHeaderByte & 0x40) == 0;
        long basePropertyKey = 0;
        if ((firstHeaderByte & 0x80) != 0) {
            int secondByte = buffer.get() & 0xFF;
            numKeys |= (secondByte & 0x7F) << 6;
            if ((secondByte & 0x80) != 0) {
                basePropertyKey = buffer.getInt();
            }
        }
        long result = numKeys | (smallKeys ? 0 : 0x80000000L);
        result |= basePropertyKey << Integer.SIZE;
        return result;
    }

    /**
     * Reads the 1-or-2B header into a more consumable format:
     * <pre>
     * [bbbb,bbbb][bbbb,bbbb][bbbb,bbbb][bbbb,bbbb] [slll,llll][llll,llll][llll,llll][llll,llll]
     * s: smallKeys 0: small, 1: large
     * l: length, i.e. numKeys
     * b: base property key
     * </pre>
     */
    static long readKeysHeader(ReadBuffer buffer) {
        byte firstHeaderByte = buffer.get();
        int numKeys = firstHeaderByte & 0x3F;
        boolean smallKeys = (firstHeaderByte & 0x40) == 0;
        long basePropertyKey = 0;
        if ((firstHeaderByte & 0x80) != 0) {
            int secondByte = buffer.get() & 0xFF;
            numKeys |= (secondByte & 0x7F) << 6;
            if ((secondByte & 0x80) != 0) {
                basePropertyKey = buffer.getInt();
            }
        }
        long result = numKeys | (smallKeys ? 0 : 0x80000000L);
        result |= basePropertyKey << Integer.SIZE;
        return result;
    }

    public static boolean smallKeysFromKeysHeader(long keysHeader) {
        return (keysHeader & 0x80000000L) == 0;
    }

    static int baseKeyFromKeysHeader(long keysHeader) {
        return (int) (keysHeader >>> Integer.SIZE);
    }
}
