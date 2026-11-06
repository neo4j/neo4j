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

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class BitsTest {
    @Test
    void readMultiplesOf8() {
        // Tests byte aligned reads in isolation (writes with BlockByteBuffer).
        BlockByteBuffer buffer = BlockByteBuffer.allocate(100);
        Bits bitReader = new Bits();

        // Bytes
        buffer.position(0);
        byte[] bytes = new byte[] {0, Byte.MAX_VALUE, Byte.MIN_VALUE, 1};
        for (byte b : bytes) {
            buffer.put(b);
        }
        buffer.position(0);
        for (byte b : bytes) {
            assertThat(bitReader.readByte(buffer)).isEqualTo(b);
        }

        // Shorts
        buffer.position(0);
        short[] shorts = new short[] {0, Short.MAX_VALUE, Short.MIN_VALUE, 1};
        for (short s : shorts) {
            buffer.putShort(s);
        }
        buffer.position(0);
        for (short s : shorts) {
            assertThat(bitReader.readShort(buffer)).isEqualTo(s);
        }

        // Ints
        buffer.position(0);
        int[] ints = new int[] {0, Integer.MAX_VALUE, Integer.MIN_VALUE, 1};
        for (int i : ints) {
            buffer.putInt(i);
        }
        buffer.position(0);
        for (int i : ints) {
            assertThat(bitReader.readInt(buffer)).isEqualTo(i);
        }

        // Longs
        buffer.position(0);
        long[] longs = new long[] {0, Long.MAX_VALUE, Long.MIN_VALUE, 1};
        for (long l : longs) {
            buffer.putLong(l);
        }
        buffer.position(0);
        for (long l : longs) {
            assertThat(bitReader.readRaw(buffer, 64)).isEqualTo(l);
        }
    }

    @Test
    void readFlags() {
        // Tests reading one bit at the time in isolation (writes with BlockByteBuffer).
        // Most significant bit set and two least significant bits set
        byte theByte = (byte) 0x83;
        BlockByteBuffer buffer = BlockByteBuffer.allocate(2);
        buffer.put(theByte);

        buffer.position(0);
        Bits bits = new Bits();
        long val = 0;
        for (int i = 0; i < 8; i++) {
            val = val << 1;
            val |= bits.readRaw(buffer, 1);
        }
        assertThat(val).isEqualTo(0x83L);
    }

    @Test
    void readMixed() {
        // Tests reading mixed small bit numbers in isolation (writes with BlockByteBuffer).
        BlockByteBuffer buffer = BlockByteBuffer.allocate(4);
        int write = 0b1010_1010_1010_1010_1010_1010_1010_1010;
        buffer.putInt(write);
        buffer.position(0);
        Bits bits = new Bits();
        int read = 0;
        read |= bits.readRaw(buffer, 3);
        read = read << 2;
        read |= bits.readRaw(buffer, 2);
        read = read << 1;
        read |= bits.readRaw(buffer, 1);
        read = read << 3;
        read |= bits.readRaw(buffer, 3);
        read = read << 8;
        read |= bits.readRaw(buffer, 8);
        read = read << 2;
        read |= bits.readRaw(buffer, 2);
        read = read << 1;
        read |= bits.readRaw(buffer, 1);
        read = read << 4;
        read |= bits.readRaw(buffer, 4);
        read = read << 8;
        read |= bits.readRaw(buffer, 8);

        assertThat(read).isEqualTo(write);
    }

    @Test
    void writeAndReadBytes() {
        BlockByteBuffer buffer = BlockByteBuffer.allocate(100);
        Bits bits = new Bits();
        bits.writeRaw(buffer, 1, 2);
        bits.writeByte(buffer, Byte.MAX_VALUE);
        bits.writeRaw(buffer, 1, 2);
        bits.writeByte(buffer, Byte.MIN_VALUE);
        bits.flush(buffer);
        buffer.position(0);
        bits.reset();

        assertThat(bits.readRaw(buffer, 2)).isEqualTo(1);
        assertThat(bits.readByte(buffer)).isEqualTo(Byte.MAX_VALUE);
        assertThat(bits.readRaw(buffer, 2)).isEqualTo(1);
        assertThat(bits.readByte(buffer)).isEqualTo(Byte.MIN_VALUE);
    }

    @Test
    void writeAndReadShorts() {
        BlockByteBuffer buffer = BlockByteBuffer.allocate(100);
        Bits bits = new Bits();
        bits.writeRaw(buffer, 1, 1);
        bits.writeShort(buffer, Short.MAX_VALUE);
        bits.writeRaw(buffer, 1, 1);
        bits.writeShort(buffer, Short.MIN_VALUE);
        bits.writeRaw(buffer, 0, 1);
        bits.writeShort(buffer, Short.MIN_VALUE);
        bits.writeRaw(buffer, 1, 1);
        bits.writeShort(buffer, (short) 0);
        bits.writeRaw(buffer, 0, 1);
        bits.writeShort(buffer, (short) 1);
        bits.flush(buffer);
        buffer.position(0);
        bits.reset();

        assertThat(bits.readRaw(buffer, 1)).isEqualTo(1);
        assertThat(bits.readShort(buffer)).isEqualTo(Short.MAX_VALUE);
        assertThat(bits.readRaw(buffer, 1)).isEqualTo(1);
        assertThat(bits.readShort(buffer)).isEqualTo(Short.MIN_VALUE);
        assertThat(bits.readRaw(buffer, 1)).isEqualTo(0);
        assertThat(bits.readShort(buffer)).isEqualTo(Short.MIN_VALUE);
        assertThat(bits.readRaw(buffer, 1)).isEqualTo(1);
        assertThat(bits.readShort(buffer)).isEqualTo((short) 0);
        assertThat(bits.readRaw(buffer, 1)).isEqualTo(0);
        assertThat(bits.readShort(buffer)).isEqualTo((short) 1);
    }

    @Test
    void writeMultiplesOf8() {
        // Tests byte aligned writes in isolation (reads with BlockByteBuffer).
        BlockByteBuffer buffer = BlockByteBuffer.allocate(15);
        Bits bits = new Bits();
        byte theByte = 0x01;
        bits.writeRaw(buffer, (long) theByte & 0xff, 8);
        short theShort = 0x0203;
        bits.writeRaw(buffer, (long) theShort & 0xffff, 16);
        int theInt = 0x4050607;
        bits.writeRaw(buffer, theInt, 32);
        long theLong = 0x08090a0b0c0d0e0fL;
        bits.writeRaw(buffer, theLong, 64);

        buffer.position(0);
        assertThat(buffer.get()).isEqualTo(theByte);
        assertThat(buffer.getShort()).isEqualTo(theShort);
        assertThat(buffer.getInt()).isEqualTo(theInt);
        assertThat(buffer.getLong()).isEqualTo(theLong);
    }

    @Test
    void writeFlags() {
        // Tests writes of one bit in isolation (reads with BlockByteBuffer).
        // Most significant bit set and two least significant bits set
        short theByte = 0x83;
        BlockByteBuffer buffer = BlockByteBuffer.allocate(1);
        Bits bits = new Bits();
        for (int i = 0; i < 8; i++) {
            bits.writeRaw(buffer, (theByte >>> (7 - i)) & 0xff, 1);
        }
        bits.flush(buffer);

        buffer.position(0);
        assertThat((short) (buffer.get() & 0xff)).isEqualTo(theByte);
    }

    @Test
    void writeMixed() {
        // Tests writing mixed small number of bits in isolation (writes with BlockByteBuffer).
        BlockByteBuffer buffer = BlockByteBuffer.allocate(2);
        short written = (short) 0b1010101010101010;
        Bits bits = new Bits();
        bits.writeRaw(buffer, 0b101, 3);
        bits.writeRaw(buffer, 0b1, 2);
        bits.writeRaw(buffer, 0b0, 1);
        bits.writeRaw(buffer, 0b101, 3);
        bits.writeRaw(buffer, 0b1, 2);
        bits.writeRaw(buffer, 0b0, 1);
        bits.writeRaw(buffer, 0b1010, 4);
        bits.flush(buffer);

        buffer.position(0);
        assertThat(buffer.getShort()).isEqualTo(written);
    }
}
