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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.neo4j.internal.blockformat.counts.VariableLengthLongUtils.readVLong;
import static org.neo4j.internal.blockformat.counts.VariableLengthLongUtils.readZigZagVLong;
import static org.neo4j.internal.blockformat.counts.VariableLengthLongUtils.vLongSize;
import static org.neo4j.internal.blockformat.counts.VariableLengthLongUtils.writeVLong;
import static org.neo4j.internal.blockformat.counts.VariableLengthLongUtils.writeZigZagVLong;
import static org.neo4j.internal.blockformat.counts.VariableLengthLongUtils.zigZagVLongSize;

import java.nio.ByteBuffer;
import org.junit.jupiter.api.Test;
import org.neo4j.io.pagecache.ByteArrayPageCursor;
import org.neo4j.io.pagecache.CursorException;
import org.neo4j.test.RandomSupport;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.RandomSupportExtension;

@RandomSupportExtension
class VariableLengthLongUtilsTest {

    @Inject
    private RandomSupport random;

    @Test
    void shouldEncodeAndDecode() {
        int capacity = 1000;
        int entries = capacity / VariableLengthLongUtils.MAX_VLONG_SIZE;
        var bb = ByteBuffer.allocate(capacity);
        long[] expected = new long[entries];
        for (int i = 0; i < entries; i++) {
            long value = random.nextLong(Long.MAX_VALUE);
            expected[i] = value;
            writeVLong(bb, value);
        }
        bb.rewind();
        long[] actual = new long[entries];
        for (int i = 0; i < entries; i++) {
            actual[i] = readVLong(bb);
        }
        assertThat(actual).isEqualTo(expected);
    }

    @Test
    void shouldEncodeAndDecodeWithPageCursor() {
        int capacity = 1000;
        int entries = capacity / VariableLengthLongUtils.MAX_VLONG_SIZE;
        var cursor = new ByteArrayPageCursor(ByteBuffer.allocate(capacity));
        cursor.next(0);
        long[] expected = new long[entries];
        for (int i = 0; i < entries; i++) {
            long value = random.nextLong(Long.MAX_VALUE);
            expected[i] = value;
            writeVLong(cursor, value);
        }
        cursor.setOffset(0);
        long[] actual = new long[entries];
        for (int i = 0; i < entries; i++) {
            actual[i] = readVLong(cursor);
        }
        assertThat(actual).isEqualTo(expected);
    }

    @Test
    void shouldCalculateVLongSize() {
        assertThat(vLongSize(0)).isEqualTo(1);
        assertThat(vLongSize(0x7f)).isEqualTo(1);
        assertThat(vLongSize(0x80)).isEqualTo(2);
        assertThat(vLongSize(16383)).isEqualTo(2);
        assertThat(vLongSize(16384)).isEqualTo(3);
        assertThat(vLongSize(2097151)).isEqualTo(3);
        assertThat(vLongSize(2097152)).isEqualTo(4);
        assertThat(vLongSize(268435455)).isEqualTo(4);
        assertThat(vLongSize(268435456)).isEqualTo(5);
        assertThat(vLongSize(34359738367L)).isEqualTo(5);
        assertThat(vLongSize(34359738368L)).isEqualTo(6);
        assertThat(vLongSize(4398046511103L)).isEqualTo(6);
        assertThat(vLongSize(4398046511104L)).isEqualTo(7);
        assertThat(vLongSize(562949953421311L)).isEqualTo(7);
        assertThat(vLongSize(562949953421312L)).isEqualTo(8);
        assertThat(vLongSize(72057594037927935L)).isEqualTo(8);
        assertThat(vLongSize(72057594037927936L)).isEqualTo(9);
        assertThat(vLongSize(Long.MAX_VALUE)).isEqualTo(9);
    }

    @Test
    void shouldEncodeAndDecodeZigZag() {
        int capacity = 1000;
        int entries = capacity / VariableLengthLongUtils.MAX_ZIGZAG_VLONG_SIZE;
        var bb = ByteBuffer.allocate(capacity);
        long[] expected = new long[entries];
        for (int i = 0; i < entries; i++) {
            long value = random.nextLong();
            expected[i] = value;
            writeZigZagVLong(bb, value);
        }
        bb.rewind();
        long[] actual = new long[entries];
        for (int i = 0; i < entries; i++) {
            actual[i] = readZigZagVLong(bb);
        }
        assertThat(actual).isEqualTo(expected);
    }

    @Test
    void shouldEncodeAndDecodeZigZagWithPageCursor() {
        int capacity = 1000;
        int entries = capacity / VariableLengthLongUtils.MAX_ZIGZAG_VLONG_SIZE;
        var cursor = new ByteArrayPageCursor(ByteBuffer.allocate(capacity));
        cursor.next(0);
        long[] expected = new long[entries];
        for (int i = 0; i < entries; i++) {
            long value = random.nextLong();
            expected[i] = value;
            writeZigZagVLong(cursor, value);
        }
        cursor.setOffset(0);
        long[] actual = new long[entries];
        for (int i = 0; i < entries; i++) {
            actual[i] = readZigZagVLong(cursor);
        }
        assertThat(actual).isEqualTo(expected);
    }

    @Test
    void shouldRoundTripZigZagBoundaryValues() {
        for (long value : new long[] {0, 1, -1, 63, -64, 64, -65, Long.MAX_VALUE, Long.MIN_VALUE}) {
            var bb = ByteBuffer.allocate(VariableLengthLongUtils.MAX_ZIGZAG_VLONG_SIZE);
            writeZigZagVLong(bb, value);
            bb.rewind();
            assertThat(readZigZagVLong(bb)).isEqualTo(value);
        }
    }

    @Test
    void shouldRejectPlainEncodingLongerThanNineBytes() {
        var bb = continuationBytes(VariableLengthLongUtils.MAX_VLONG_SIZE + 1);
        assertThatThrownBy(() -> readVLong(bb)).isInstanceOf(IllegalStateException.class);

        var cursor = continuationCursor(VariableLengthLongUtils.MAX_VLONG_SIZE + 1);
        readVLong(cursor);
        assertThatThrownBy(cursor::checkAndClearCursorException).isInstanceOf(CursorException.class);
    }

    @Test
    void shouldRejectZigZagEncodingLongerThanTenBytes() {
        var bb = continuationBytes(VariableLengthLongUtils.MAX_ZIGZAG_VLONG_SIZE + 1);
        assertThatThrownBy(() -> readZigZagVLong(bb)).isInstanceOf(IllegalStateException.class);

        var cursor = continuationCursor(VariableLengthLongUtils.MAX_ZIGZAG_VLONG_SIZE + 1);
        readZigZagVLong(cursor);
        assertThatThrownBy(cursor::checkAndClearCursorException).isInstanceOf(CursorException.class);
    }

    @Test
    void shouldRejectAllContinuationBytes() {
        int size = 32;
        assertThatThrownBy(() -> readVLong(continuationBytes(size))).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> readZigZagVLong(continuationBytes(size))).isInstanceOf(IllegalStateException.class);

        var plainCursor = continuationCursor(size);
        readVLong(plainCursor);
        assertThatThrownBy(plainCursor::checkAndClearCursorException).isInstanceOf(CursorException.class);

        var zigZagCursor = continuationCursor(size);
        readZigZagVLong(zigZagCursor);
        assertThatThrownBy(zigZagCursor::checkAndClearCursorException).isInstanceOf(CursorException.class);
    }

    @Test
    void shouldAcceptLongestLegitimateEncodings() {
        var plain = ByteBuffer.allocate(VariableLengthLongUtils.MAX_VLONG_SIZE);
        writeVLong(plain, Long.MAX_VALUE);
        assertThat(plain.position()).isEqualTo(VariableLengthLongUtils.MAX_VLONG_SIZE);
        assertThat(readVLong(plain.rewind())).isEqualTo(Long.MAX_VALUE);

        for (long value : new long[] {Long.MAX_VALUE, Long.MIN_VALUE}) {
            var zigZag = ByteBuffer.allocate(VariableLengthLongUtils.MAX_ZIGZAG_VLONG_SIZE);
            writeZigZagVLong(zigZag, value);
            assertThat(zigZag.position()).isEqualTo(VariableLengthLongUtils.MAX_ZIGZAG_VLONG_SIZE);
            assertThat(readZigZagVLong(zigZag.rewind())).isEqualTo(value);

            var cursor = new ByteArrayPageCursor(ByteBuffer.allocate(VariableLengthLongUtils.MAX_ZIGZAG_VLONG_SIZE));
            cursor.next(0);
            writeZigZagVLong(cursor, value);
            cursor.setOffset(0);
            assertThat(readZigZagVLong(cursor)).isEqualTo(value);
        }
    }

    private static ByteBuffer continuationBytes(int size) {
        var bb = ByteBuffer.allocate(size);
        for (int i = 0; i < size; i++) {
            bb.put((byte) 0x80);
        }
        return bb.rewind();
    }

    private static ByteArrayPageCursor continuationCursor(int size) {
        var cursor = new ByteArrayPageCursor(continuationBytes(size));
        cursor.next(0);
        return cursor;
    }

    @Test
    void shouldCalculateZigZagVLongSize() {
        assertThat(zigZagVLongSize(0)).isEqualTo(1);
        assertThat(zigZagVLongSize(-1)).isEqualTo(1);
        assertThat(zigZagVLongSize(63)).isEqualTo(1);
        assertThat(zigZagVLongSize(-64)).isEqualTo(1);
        assertThat(zigZagVLongSize(64)).isEqualTo(2);
        assertThat(zigZagVLongSize(-65)).isEqualTo(2);
        assertThat(zigZagVLongSize(Long.MAX_VALUE)).isEqualTo(VariableLengthLongUtils.MAX_ZIGZAG_VLONG_SIZE);
        assertThat(zigZagVLongSize(Long.MIN_VALUE)).isEqualTo(VariableLengthLongUtils.MAX_ZIGZAG_VLONG_SIZE);
    }

    @Test
    void shouldEncodeZigZagIntoExpectedValues() {
        assertThat(zigZagEncodedValueOf(0)).isEqualTo(0);
        assertThat(zigZagEncodedValueOf(-1)).isEqualTo(1);
        assertThat(zigZagEncodedValueOf(1)).isEqualTo(2);
        assertThat(zigZagEncodedValueOf(-2)).isEqualTo(3);
        assertThat(zigZagEncodedValueOf(2)).isEqualTo(4);
        assertThat(zigZagEncodedValueOf(-3)).isEqualTo(5);
        assertThat(zigZagEncodedValueOf(3)).isEqualTo(6);
        assertThat(zigZagEncodedValueOf(100)).isEqualTo(200);
        assertThat(zigZagEncodedValueOf(-100)).isEqualTo(199);
    }

    private static long zigZagEncodedValueOf(long value) {
        var bb = ByteBuffer.allocate(VariableLengthLongUtils.MAX_ZIGZAG_VLONG_SIZE);
        writeZigZagVLong(bb, value);
        return readVLong(bb.rewind());
    }
}
