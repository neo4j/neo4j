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

import java.nio.BufferOverflowException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.CharBuffer;
import java.nio.DoubleBuffer;
import java.nio.FloatBuffer;
import java.nio.IntBuffer;
import java.nio.LongBuffer;
import java.nio.ShortBuffer;
import org.apache.commons.lang3.ArrayUtils;
import org.neo4j.io.memory.ByteBuffers;
import org.neo4j.io.pagecache.PageCacheOpenOptions;
import org.neo4j.memory.HeapEstimator;
import org.neo4j.memory.MemoryTracker;

public final class BlockByteBuffer implements ReadBuffer, BlockWriter {
    public static final BlockByteBuffer EMPTY = BlockByteBuffer.wrap(ArrayUtils.EMPTY_BYTE_ARRAY);
    public static final long SHALLOW_HEAP_SIZE = HeapEstimator.shallowSizeOfInstance(BlockByteBuffer.class);
    private static final ByteOrder byteOrder =
            BlockOpenOptions.DEFAULT_OPEN_OPTIONS.contains(PageCacheOpenOptions.BIG_ENDIAN)
                    ? ByteOrder.BIG_ENDIAN
                    : ByteOrder.LITTLE_ENDIAN;

    private final ByteBuffer buffer;

    private BlockByteBuffer(ByteBuffer buffer) {
        this(buffer, true);
    }

    private BlockByteBuffer(ByteBuffer buffer, boolean enforceDefaultByteOrder) {
        this.buffer = enforceDefaultByteOrder ? buffer.order(byteOrder) : buffer;
    }

    public BlockByteBuffer slice() {
        return new BlockByteBuffer(buffer.slice());
    }

    public BlockByteBuffer slice(int index, int length) {
        return new BlockByteBuffer(buffer.slice(index, length));
    }

    public BlockByteBuffer duplicate() {
        return new BlockByteBuffer(buffer.duplicate());
    }

    public BlockByteBuffer asReadOnlyBuffer() {
        return new BlockByteBuffer(buffer.asReadOnlyBuffer());
    }

    public BlockByteBuffer deepCopy() {
        return new BlockByteBuffer(cloneByteBuffer(buffer));
    }

    private static ByteBuffer cloneByteBuffer(ByteBuffer source) {
        var readOnly = source.asReadOnlyBuffer();
        var result = ByteBuffer.allocate(readOnly.limit());
        readOnly.rewind();
        result.put(readOnly);
        return result;
    }

    @Override
    public byte get() {
        return buffer.get();
    }

    @Override
    public BlockByteBuffer put(byte value) throws BufferFullException {
        try {
            buffer.put(value);
        } catch (BufferOverflowException e) {
            throw new BufferFullException(e, toString());
        }
        return this;
    }

    @Override
    public byte get(int index) {
        return buffer.get(index);
    }

    public BlockByteBuffer put(int index, byte value) throws BufferFullException {
        try {
            buffer.put(index, value);
        } catch (BufferOverflowException | IndexOutOfBoundsException e) {
            throw new BufferFullException(e, "index:%d %s", index, toString());
        }
        return this;
    }

    @Override
    public BlockByteBuffer get(byte[] dst, int offset, int length) {
        buffer.get(dst, offset, length);
        return this;
    }

    @Override
    public BlockByteBuffer get(byte[] dst) {
        buffer.get(dst);
        return this;
    }

    public BlockByteBuffer get(int index, byte[] dst, int offset, int length) {
        buffer.get(index, dst, offset, length);
        return this;
    }

    public BlockByteBuffer get(int index, byte[] dst) {
        buffer.get(index, dst);
        return this;
    }

    public BlockByteBuffer put(BlockByteBuffer src) throws BufferFullException {
        try {
            buffer.put(src.raw());
        } catch (BufferOverflowException e) {
            throw new BufferFullException(e, toString());
        }
        return this;
    }

    public BlockByteBuffer put(int index, BlockByteBuffer src, int offset, int length) throws BufferFullException {
        try {
            buffer.put(index, src.raw(), offset, length);
        } catch (BufferOverflowException | IndexOutOfBoundsException e) {
            throw new BufferFullException(
                    e, "index:%d src:%s offset:%d length:%d %s", index, src, offset, length, toString());
        }
        return this;
    }

    @Override
    public BlockByteBuffer put(byte[] src, int offset, int length) throws BufferFullException {
        try {
            buffer.put(src, offset, length);
        } catch (BufferOverflowException e) {
            throw new BufferFullException(e, "length:%d %s", length, toString());
        }
        return this;
    }

    @Override
    public BlockByteBuffer put(byte[] src) throws BufferFullException {
        try {
            buffer.put(src);
        } catch (BufferOverflowException e) {
            throw new BufferFullException(e, "length:%d %s", src.length, toString());
        }
        return this;
    }

    public BlockByteBuffer put(int index, byte[] src, int offset, int length) throws BufferFullException {
        try {
            buffer.put(index, src, offset, length);
        } catch (BufferOverflowException | IndexOutOfBoundsException e) {
            throw new BufferFullException(e, "index:%d length:%d %s", index, length, toString());
        }
        return this;
    }

    public BlockByteBuffer put(int index, byte[] src) throws BufferFullException {
        try {
            buffer.put(index, src);
        } catch (BufferOverflowException | IndexOutOfBoundsException e) {
            throw new BufferFullException(e, "index:%d length:%d %s", index, src.length, toString());
        }
        return this;
    }

    public boolean hasArray() {
        return buffer.hasArray();
    }

    public byte[] array() {
        return buffer.array();
    }

    public int arrayOffset() {
        return buffer.arrayOffset();
    }

    @Override
    public BlockByteBuffer position(int newPosition) {
        try {
            buffer.position(newPosition);
        } catch (IllegalArgumentException e) {
            throw new BufferFullException(e, e.getMessage());
        }
        return this;
    }

    public BlockByteBuffer limit(int newLimit) {
        try {
            buffer.limit(newLimit);
        } catch (IllegalArgumentException e) {
            throw new BufferFullException(e, e.getMessage());
        }
        return this;
    }

    public BlockByteBuffer mark() {
        buffer.mark();
        return this;
    }

    public BlockByteBuffer reset() {
        buffer.reset();
        return this;
    }

    public BlockByteBuffer clear() {
        buffer.clear();
        return this;
    }

    public BlockByteBuffer flip() {
        buffer.flip();
        return this;
    }

    public BlockByteBuffer rewind() {
        buffer.rewind();
        return this;
    }

    public BlockByteBuffer compact() {
        buffer.compact();
        return this;
    }

    public boolean isDirect() {
        return buffer.isDirect();
    }

    public int compareTo(BlockByteBuffer that) {
        return buffer.compareTo(that.raw());
    }

    public int mismatch(BlockByteBuffer that) {
        return buffer.mismatch(that.raw());
    }

    public ByteOrder order() {
        return buffer.order();
    }

    @Override
    public char getChar() {
        return buffer.getChar();
    }

    @Override
    public BlockByteBuffer putChar(char value) throws BufferFullException {
        try {
            buffer.putChar(value);
        } catch (BufferOverflowException e) {
            throw new BufferFullException(e, toString());
        }
        return this;
    }

    @Override
    public char getChar(int index) {
        return buffer.getChar(index);
    }

    public BlockByteBuffer putChar(int index, char value) throws BufferFullException {
        try {
            buffer.putChar(index, value);
        } catch (BufferOverflowException | IndexOutOfBoundsException e) {
            throw new BufferFullException(e, "index:%d %s", index, toString());
        }
        return this;
    }

    public CharBuffer asCharBuffer() {
        return buffer.asCharBuffer();
    }

    @Override
    public short getShort() {
        return buffer.getShort();
    }

    @Override
    public BlockByteBuffer putShort(short value) throws BufferFullException {
        try {
            buffer.putShort(value);
        } catch (BufferOverflowException e) {
            throw new BufferFullException(e, toString());
        }
        return this;
    }

    @Override
    public short getShort(int index) {
        return buffer.getShort(index);
    }

    public BlockByteBuffer putShort(int index, short value) throws BufferFullException {
        try {
            buffer.putShort(index, value);
        } catch (BufferOverflowException | IndexOutOfBoundsException e) {
            throw new BufferFullException(e, "index:%d %s", index, toString());
        }
        return this;
    }

    public ShortBuffer asShortBuffer() {
        return buffer.asShortBuffer();
    }

    @Override
    public int getInt() {
        return buffer.getInt();
    }

    @Override
    public BlockByteBuffer putInt(int value) throws BufferFullException {
        try {
            buffer.putInt(value);
        } catch (BufferOverflowException e) {
            throw new BufferFullException(e, toString());
        }
        return this;
    }

    @Override
    public int getInt(int index) {
        return buffer.getInt(index);
    }

    public BlockByteBuffer putInt(int index, int value) throws BufferFullException {
        try {
            buffer.putInt(index, value);
        } catch (BufferOverflowException | IndexOutOfBoundsException e) {
            throw new BufferFullException(e, "index:%d %s", index, toString());
        }
        return this;
    }

    public IntBuffer asIntBuffer() {
        return buffer.asIntBuffer();
    }

    @Override
    public long getLong() {
        return buffer.getLong();
    }

    @Override
    public BlockByteBuffer putLong(long value) throws BufferFullException {
        try {
            buffer.putLong(value);
        } catch (BufferOverflowException e) {
            throw new BufferFullException(e, toString());
        }
        return this;
    }

    @Override
    public long getLong(int index) {
        return buffer.getLong(index);
    }

    public BlockByteBuffer putLong(int index, long value) throws BufferFullException {
        try {
            buffer.putLong(index, value);
        } catch (BufferOverflowException | IndexOutOfBoundsException e) {
            throw new BufferFullException(e, "index:%d %s", index, toString());
        }
        return this;
    }

    public LongBuffer asLongBuffer() {
        return buffer.asLongBuffer();
    }

    public float getFloat() {
        return buffer.getFloat();
    }

    public BlockByteBuffer putFloat(float value) throws BufferFullException {
        try {
            buffer.putFloat(value);
        } catch (BufferOverflowException e) {
            throw new BufferFullException(e, toString());
        }
        return this;
    }

    public float getFloat(int index) {
        return buffer.getFloat(index);
    }

    public BlockByteBuffer putFloat(int index, float value) throws BufferFullException {
        try {
            buffer.putFloat(index, value);
        } catch (BufferOverflowException | IndexOutOfBoundsException e) {
            throw new BufferFullException(e, "index:%d %s", index, toString());
        }
        return this;
    }

    public FloatBuffer asFloatBuffer() {
        return buffer.asFloatBuffer();
    }

    public double getDouble() {
        return buffer.getDouble();
    }

    public BlockByteBuffer putDouble(double value) throws BufferFullException {
        try {
            buffer.putDouble(value);
        } catch (BufferOverflowException e) {
            throw new BufferFullException(e, toString());
        }
        return this;
    }

    public double getDouble(int index) {
        return buffer.getDouble(index);
    }

    public BlockByteBuffer putDouble(int index, double value) throws BufferFullException {
        try {
            buffer.putDouble(index, value);
        } catch (BufferOverflowException | IndexOutOfBoundsException e) {
            throw new BufferFullException(e, "index:%d %s", index, toString());
        }
        return this;
    }

    public DoubleBuffer asDoubleBuffer() {
        return buffer.asDoubleBuffer();
    }

    public int capacity() {
        return buffer.capacity();
    }

    @Override
    public int position() {
        return buffer.position();
    }

    @Override
    public int limit() {
        return buffer.limit();
    }

    @Override
    public int remaining() {
        return buffer.remaining();
    }

    @Override
    public boolean hasRemaining() {
        return buffer.hasRemaining();
    }

    public boolean isReadOnly() {
        return buffer.isReadOnly();
    }

    public static BlockByteBuffer wrap(byte[] array) {
        return new BlockByteBuffer(ByteBuffer.wrap(array));
    }

    public static BlockByteBuffer wrap(ByteBuffer buffer) {
        return new BlockByteBuffer(buffer);
    }

    public static BlockByteBuffer wrapAndRetainByteOrder(ByteBuffer buffer) {
        return new BlockByteBuffer(buffer, false);
    }

    public static BlockByteBuffer wrap(byte[] array, int offset, int length) {
        return new BlockByteBuffer(ByteBuffer.wrap(array, offset, length));
    }

    public static BlockByteBuffer allocate(int capacity) {
        return new BlockByteBuffer(ByteBuffer.allocate(capacity));
    }

    public static BlockByteBuffer allocate(int capacity, MemoryTracker memoryTracker) {
        return new BlockByteBuffer(ByteBuffers.allocate(capacity, byteOrder, memoryTracker));
    }

    public static BlockByteBuffer allocateDirect(int capacity) {
        return new BlockByteBuffer(ByteBuffer.allocateDirect(capacity));
    }

    public static BlockByteBuffer allocateDirect(int capacity, MemoryTracker memoryTracker) {
        return new BlockByteBuffer(ByteBuffers.allocateDirect(capacity, byteOrder, memoryTracker));
    }

    public static void releaseBuffer(BlockByteBuffer buffer, MemoryTracker memoryTracker) {
        ByteBuffers.releaseBuffer(buffer.raw(), memoryTracker);
    }

    public ByteBuffer raw() {
        return buffer;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        BlockByteBuffer that = (BlockByteBuffer) o;

        ByteBuffer thisDuplicate = buffer.duplicate();
        ByteBuffer thatDuplicate = that.buffer.duplicate();
        thisDuplicate.position(0);
        thatDuplicate.position(0);
        return thisDuplicate.equals(thatDuplicate);
    }

    @Override
    public int hashCode() {
        return buffer.hashCode();
    }

    @Override
    public String toString() {
        return buffer.toString();
    }

    /**
     * Returns a String representation of the buffer in binary format.
     * Assumes that this buffer is array backed and not read-only,
     * i.e. {@link #hasArray()} must return true, otherwise this method will throw an exception.
     */
    public String prettyPrint() {
        StringBuilder buffer = new StringBuilder();
        buffer.append("[");
        final var array = array();
        for (int index = 0; index < array.length; index++) {
            final var b = array[index];
            final var binary =
                    String.format("%8s", Integer.toBinaryString(b & 0xFF)).replace(' ', '0');
            buffer.append(binary);
            if (index < array.length - 1) {
                buffer.append(", ");
            }
        }
        buffer.append("]\n");

        final var arrayOffsetPosition = arrayOffset() * (Byte.SIZE + 2);
        final var whiteSpacesBetweenArrayOffsetAndPosition = position() * (Byte.SIZE + 2);
        final var whiteSpacesBetweenPositionAndLimit =
                limit() == position() ? 0 : (limit() - position()) * (Byte.SIZE + 2) - 3;

        buffer.repeat(" ", arrayOffsetPosition)
                .append('|')
                .repeat(" ", whiteSpacesBetweenArrayOffsetAndPosition)
                .append('^')
                .repeat(" ", whiteSpacesBetweenPositionAndLimit)
                .append('|');

        return buffer.toString();
    }

    // To make it a ReadBuffer

    @Override
    public void skip(int bytes) {
        position(position() + bytes);
    }

    @Override
    public boolean isUnsafe() {
        return false;
    }

    @Override
    public void handleException(String message) {
        throw new IllegalStateException(message);
    }

    public static BlockByteBuffer copyBuffer(BlockByteBuffer buffer) {
        return copyBuffer(buffer, buffer.limit());
    }

    public static BlockByteBuffer copyBuffer(BlockByteBuffer buffer, int limit) {
        assert limit >= buffer.limit();
        var copy = BlockByteBuffer.wrap(new byte[limit]);
        System.arraycopy(buffer.array(), buffer.arrayOffset(), copy.array(), 0, buffer.limit());
        return copy;
    }

    static long estimateMemory(int byteArrayCapacity) {
        return SHALLOW_HEAP_SIZE + HeapEstimator.sizeOfByteArray(byteArrayCapacity);
    }
}
