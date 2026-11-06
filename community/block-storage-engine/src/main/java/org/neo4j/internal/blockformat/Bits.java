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

class Bits {
    private int numBits; // Number of bits left from previous operation, max 7
    private byte bits; // Bits from previous operation kept at most significant positions

    private static long alignedReadMultiplesOf8(BlockReader buffer, int numBitsToRead) {
        assert numBitsToRead % 8 == 0;

        long scrap;

        switch (numBitsToRead) {
            case 8:
                return Byte.toUnsignedLong(buffer.get());
            case 16:
                return Short.toUnsignedLong(buffer.getShort());
            case 24:
                scrap = Short.toUnsignedLong(buffer.getShort()) << 8;
                return scrap | Byte.toUnsignedLong(buffer.get());
            case 32:
                return Integer.toUnsignedLong(buffer.getInt());
            case 40:
                scrap = Integer.toUnsignedLong(buffer.getInt()) << 8;
                return scrap | Byte.toUnsignedLong(buffer.get());
            case 48:
                scrap = Integer.toUnsignedLong(buffer.getInt()) << 16;
                return scrap | Short.toUnsignedLong(buffer.getShort());
            case 56:
                scrap = Integer.toUnsignedLong(buffer.getInt()) << 24;
                scrap |= Short.toUnsignedLong(buffer.getShort()) << 8;
                return scrap | Byte.toUnsignedLong(buffer.get());
            case 64:
                return buffer.getLong();
            default:
                return 0;
        }
    }

    byte readByte(BlockReader buffer) {
        return (byte) readRaw(buffer, 8);
    }

    short readShort(BlockReader buffer) {
        long l = readRaw(buffer, 16);
        return (short) l;
    }

    int readInt(BlockReader buffer) {
        return (int) readRaw(buffer, 32);
    }

    long readLong(BlockReader buffer) {
        return readRaw(buffer, 64);
    }

    long readRaw(BlockReader buffer, int numToRead) {
        assert numToRead <= 64;

        long result = 0;

        if (numBits > 0) {
            // All needed bits are already available from a previous read.
            if (numToRead <= numBits) {
                result = (bits & 0xff) >>> (8 - numToRead);
                bits = (byte) (bits << numToRead);
                numBits -= numToRead;
                return result;
            }

            // Use all bits from previous read and continue reading
            result = (bits & 0xff) >> (8 - numBits);
            numToRead -= numBits;
            // Make room for more bits
            bits = 0;
            numBits = 0;
        }

        int num8Multiples = numToRead & (0xff - 0x07);
        if (num8Multiples > 0) {
            result = (result << num8Multiples) | alignedReadMultiplesOf8(buffer, num8Multiples);
            numToRead = numToRead - num8Multiples;
        }
        if (numToRead > 0) {
            bits = buffer.get();
            numBits = (byte) (8 - numToRead);
            result = (result << numToRead) | ((bits & 0xff) >>> numBits);
            bits = (byte) ((bits & 0xff) << numToRead);
        }

        return result;
    }

    private static void alignedWriteMultiplesOf8(BlockWriter buffer, long value, int numBitsToWrite) {
        assert numBitsToWrite % 8 == 0;

        switch (numBitsToWrite) {
            case 8 -> buffer.put((byte) (value & 0xff));
            case 16 -> buffer.putShort((short) (value & 0xffff));
            case 24 -> {
                buffer.putShort((short) (value >>> 8));
                buffer.put((byte) (value & 0xff));
            }
            case 32 -> buffer.putInt((int) value);
            case 40 -> {
                buffer.putInt((int) (value >>> 8));
                buffer.put((byte) (value & 0xff));
            }
            case 48 -> {
                buffer.putInt((int) (value >>> 16));
                buffer.putShort((short) (value & 0xffff));
            }
            case 56 -> {
                buffer.putInt((int) (value >>> 24));
                buffer.putShort((short) ((value >>> 8) & 0xffff));
                buffer.put((byte) (value & 0xff));
            }
            case 64 -> buffer.putLong(value);
            default -> {}
        }
    }

    void writeByte(BlockWriter buffer, byte value) {
        writeRaw(buffer, Byte.toUnsignedLong(value), 8);
    }

    void writeShort(BlockWriter buffer, short value) {
        writeRaw(buffer, Short.toUnsignedLong(value), 16);
    }

    void writeInt(BlockWriter buffer, int value) {
        writeRaw(buffer, Integer.toUnsignedLong(value), 32);
    }

    void writeLong(BlockWriter buffer, long value) {
        writeRaw(buffer, value, 64);
    }

    // value should contain zeroes for all bits that are not to be written.

    /**
     * @param buffer the buffer into which to write
     * @param bitsWrite the bits to write into to buffer
     * @param numToWrite how many bits of {@code bitsWrite} to write into the buffer.
     *                   We write the least significant bits if this is less than 64.
     */
    void writeRaw(BlockWriter buffer, long bitsWrite, int numToWrite) {
        assert numToWrite <= 64;

        if (numBits > 0) {
            // Number of bits to add to currently collected bits.
            int numMax = 8 - numBits;

            // Perfect match, all bits to write fits in what is left.
            // bitsWrite can not be two's complement since it is at most 8 bits.
            if (numMax == numToWrite) {
                bits |= bitsWrite;
                buffer.put(bits);
                bits = 0;
                numBits = 0;
                return;
            }

            // Still room in current bits for this write.
            // bitsWrite can not be two's complement since it is less than 8 bits.
            if (numMax > numToWrite) {
                bits |= bitsWrite << (numMax - numToWrite);
                numBits += numToWrite;
                return;
            }

            // Wants to write more than what fits in the buffered bits.
            // Make a full byte by merging most significant bits from value and
            // write it to the buffer.
            bits |= bitsWrite >>> (numToWrite - numMax);
            buffer.put(bits);
            numToWrite -= numMax;
            bits = 0;
            numBits = 0;
            // Keep track of how many bits that has been merged and fix the
            // value so only the bits left contains any data.
            int shiftAway = 64 - numToWrite;
            bitsWrite = (bitsWrite << shiftAway) >>> shiftAway;
        }
        // Count number of full bytes (in bits).
        int num8Multiples = numToWrite & (0xff - 0x07);
        if (num8Multiples > 0) {
            // Number of bits left when full bits has been written, need this to
            // down shift value to make sure that bytes are written using most
            // significant bits of the value.
            numToWrite -= num8Multiples;
            alignedWriteMultiplesOf8(buffer, bitsWrite >>> numToWrite, num8Multiples);
        }
        if (numToWrite > 0) {
            // We can safely assume that only least significant bits
            // are of interest here since all full bytes have been written before.
            bits = (byte) (bitsWrite << (8 - numToWrite));
            numBits = numToWrite;
        }
    }

    /**
     * @return whether writing {@code numToWrite} more bits, and flushing them, stays within the limit of the buffer.
     */
    boolean fits(BlockByteBuffer buffer, int numToWrite) {
        return numBits + numToWrite <= buffer.remaining() * Byte.SIZE;
    }

    void flush(BlockWriter buffer) {
        if (numBits > 0) {
            buffer.put(bits);
        }
        reset();
    }

    void reset() {
        numBits = 0;
        bits = 0;
    }

    boolean isReset() {
        return numBits == 0 && bits == 0;
    }

    @Override
    public String toString() {
        StringBuilder s = new StringBuilder();
        byte b = bits;
        for (int i = 0; i < 8; i++) {
            if (i < numBits) {
                s.append((b & 0x80) > 0 ? '1' : '0');
            } else {
                s.append((b & 0x80) > 0 ? 'X' : '_');
            }
            b <<= 1;
        }
        return s.toString();
    }
}
