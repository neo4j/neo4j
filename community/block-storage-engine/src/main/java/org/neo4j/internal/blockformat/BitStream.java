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

class BitStream {
    static short readShort(Bits bits, BlockReader buffer) {
        return switch ((byte) bits.readRaw(buffer, 1)) {
            case 0 -> bits.readByte(buffer);
            case 1 -> bits.readShort(buffer);
            default -> throw new IllegalArgumentException("Unknown control code");
        };
    }

    static void writeShort(short value, Bits bits, BlockWriter buffer) {
        if (value <= Byte.MAX_VALUE && value >= Byte.MIN_VALUE) {
            bits.writeRaw(buffer, 0, 1);
            bits.writeByte(buffer, (byte) value);
        } else {
            bits.writeRaw(buffer, 1, 1);
            bits.writeShort(buffer, value);
        }
    }

    static int readInteger(Bits bits, BlockReader buffer) {
        return switch ((byte) bits.readRaw(buffer, 2)) {
            case 1 -> bits.readByte(buffer);
            case 2 -> bits.readShort(buffer);
            case 3 -> bits.readInt(buffer);
            default -> 0;
        };
    }

    static void writeInteger(int value, Bits bits, BlockWriter buffer) {
        switch (numberOfBytesForLong(value)) {
            case 0 -> bits.writeRaw(buffer, 0, 2);
            case 1 -> {
                bits.writeRaw(buffer, 1, 2);
                bits.writeByte(buffer, (byte) value);
            }
            case 2 -> {
                bits.writeRaw(buffer, 2, 2);
                bits.writeShort(buffer, (short) value);
            }
            case 3, 4 -> {
                bits.writeRaw(buffer, 3, 2);
                bits.writeInt(buffer, value);
            }
            default -> {}
        }
    }

    static int numberOfBitsForInteger(int value) {
        return 2
                + switch (numberOfBytesForLong(value)) {
                    case 0 -> 0;
                    case 1 -> Byte.SIZE;
                    case 2 -> Short.SIZE;
                    default -> Integer.SIZE;
                };
    }

    static long readLong(Bits bits, BlockReader buffer) {
        return switch ((byte) bits.readRaw(buffer, 2)) {
            case 0 -> bits.readByte(buffer);
            case 1 -> bits.readShort(buffer);
            case 2 -> bits.readInt(buffer);
            case 3 -> bits.readLong(buffer);
            default -> 0;
        };
    }

    static void writeLong(long value, Bits bits, BlockWriter buffer) {
        switch (numberOfBytesForLong(value)) {
            case 0, 1 -> {
                bits.writeRaw(buffer, 0, 2);
                bits.writeByte(buffer, (byte) value);
            }
            case 2 -> {
                bits.writeRaw(buffer, 1, 2);
                bits.writeShort(buffer, (short) value);
            }
            case 3, 4 -> {
                bits.writeRaw(buffer, 2, 2);
                bits.writeInt(buffer, (int) value);
            }
            case 5, 6, 8 -> {
                bits.writeRaw(buffer, 3, 2);
                bits.writeLong(buffer, value);
            }
            default -> {}
        }
    }

    static int numberOfBitsForLong(long value) {
        return 2
                + switch (numberOfBytesForLong(value)) {
                    case 0, 1 -> Byte.SIZE;
                    case 2 -> Short.SIZE;
                    case 3, 4 -> Integer.SIZE;
                    default -> Long.SIZE;
                };
    }

    static int numberOfBytesForLong(long v) {
        if (v == 0) {
            return 0;
        }
        if (v < 0) {
            if (v >= Byte.MIN_VALUE) {
                return 1;
            }
            if (v >= Short.MIN_VALUE) {
                return 2;
            }
            if (v >= -8_388_608) {
                return 3;
            }
            if (v >= Integer.MIN_VALUE) {
                return 4;
            }
            if (v >= -549_755_813_888L) {
                return 5;
            }
            if (v >= -140_737_488_355_328L) {
                return 6;
            }
            return 8;
        }
        if (v <= Byte.MAX_VALUE) {
            return 1;
        }
        if (v <= Short.MAX_VALUE) {
            return 2;
        }
        if (v <= 8_388_607) {
            return 3;
        }
        if (v <= Integer.MAX_VALUE) {
            return 4;
        }
        if (v <= 549_755_813_887L) {
            return 5;
        }
        if (v <= 140_737_488_355_327L) {
            return 6;
        }
        return 8;
    }
}
