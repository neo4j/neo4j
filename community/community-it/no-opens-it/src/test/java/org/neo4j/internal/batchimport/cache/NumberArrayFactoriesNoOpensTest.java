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
package org.neo4j.internal.batchimport.cache;

import static org.assertj.core.api.Assertions.assertThat;
import static org.neo4j.internal.batchimport.cache.NumberArrayFactories.clearBufferWithUnsafeFallback;

import java.nio.ByteBuffer;
import org.junit.jupiter.api.Test;
import org.neo4j.internal.unsafe.UnsafeUtil;

class NumberArrayFactoriesNoOpensTest {
    @Test
    void unsafeByteBufferAccessShouldNotBeAvailable() {
        assertThat(UnsafeUtil.unsafeByteBufferAccessAvailable()).isFalse();
    }

    @Test
    void clearDirectBufferWithoutUnsafeAccess() {
        var buffer = ByteBuffer.allocateDirect(64);
        try {
            fill(buffer, (byte) 1);
            clearBufferWithUnsafeFallback(buffer, (byte) 7);
            assertAllEqual(buffer, (byte) 7);
        } finally {
            buffer.clear();
        }
    }

    @Test
    void clearHeapBufferWithoutUnsafeAccess() {
        var buffer = ByteBuffer.allocate(64);
        fill(buffer, (byte) 1);
        clearBufferWithUnsafeFallback(buffer, (byte) 3);
        assertAllEqual(buffer, (byte) 3);
    }

    @Test
    void clearWholeCapacityRegardlessOfLimit() {
        var buffer = ByteBuffer.allocateDirect(32);
        fill(buffer, (byte) 1);
        buffer.limit(8);

        clearBufferWithUnsafeFallback(buffer, (byte) 5);

        buffer.limit(buffer.capacity());
        assertAllEqual(buffer, (byte) 5);
    }

    @Test
    void preserveLimitAndPosition() {
        var buffer = ByteBuffer.allocateDirect(32);
        buffer.position(4).limit(10);

        clearBufferWithUnsafeFallback(buffer, (byte) 9);

        assertThat(buffer.position()).isEqualTo(4);
        assertThat(buffer.limit()).isEqualTo(10);
    }

    @Test
    void clearWithZeroDefault() {
        var buffer = ByteBuffer.allocateDirect(16);
        fill(buffer, (byte) -1);
        clearBufferWithUnsafeFallback(buffer, (byte) 0);
        assertAllEqual(buffer, (byte) 0);
    }

    @Test
    void clearEmptyBuffer() {
        var buffer = ByteBuffer.allocateDirect(0);
        clearBufferWithUnsafeFallback(buffer, (byte) 1);
        assertThat(buffer.limit()).isZero();
    }

    private static void fill(ByteBuffer buffer, byte value) {
        for (int i = 0; i < buffer.capacity(); i++) {
            buffer.put(i, value);
        }
    }

    private static void assertAllEqual(ByteBuffer buffer, byte expected) {
        for (int i = 0; i < buffer.capacity(); i++) {
            assertThat(buffer.get(i)).as("byte at index %d", i).isEqualTo(expected);
        }
    }
}
