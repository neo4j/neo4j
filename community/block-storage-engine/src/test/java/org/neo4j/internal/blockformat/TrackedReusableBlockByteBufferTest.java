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
import static org.neo4j.memory.EmptyMemoryTracker.INSTANCE;

import org.junit.jupiter.api.Test;

class TrackedReusableBlockByteBufferTest {
    @Test
    void shouldReuseBuffer() {
        TrackedReusableBlockByteBuffer reusableBuffer = new TrackedReusableBlockByteBuffer(INSTANCE);
        BlockByteBuffer firstBuffer = reusableBuffer.buffer(100);
        firstBuffer.putInt(10);
        BlockByteBuffer secondBuffer = reusableBuffer.buffer(100);
        assertThat(firstBuffer).isSameAs(secondBuffer);
        assertThat(secondBuffer.position()).isZero();
    }

    @Test
    void shouldIncreasedCapacityInPowerOf2() {
        TrackedReusableBlockByteBuffer reusableBuffer = new TrackedReusableBlockByteBuffer(INSTANCE);
        BlockByteBuffer firstBuffer = reusableBuffer.buffer(100);
        assertThat(firstBuffer.capacity()).isEqualTo(128);
        BlockByteBuffer secondBuffer = reusableBuffer.buffer(150);
        assertThat(firstBuffer).isNotSameAs(secondBuffer);
        assertThat(secondBuffer.capacity()).isEqualTo(256);
    }

    @Test
    void shouldGrowInPowerOf2() {
        TrackedReusableBlockByteBuffer reusableBuffer = new TrackedReusableBlockByteBuffer(INSTANCE);
        BlockByteBuffer buffer = reusableBuffer.buffer(100);
        assertThat(buffer.capacity()).isEqualTo(128);
        buffer.putInt(1);
        buffer.putInt(2);
        buffer.putInt(3);
        assertThat(buffer.capacity()).isEqualTo(128);
        assertThat(buffer.position()).isEqualTo(3 * Integer.BYTES);

        BlockByteBuffer growBuffer = reusableBuffer.grow(110);
        assertThat(growBuffer).isSameAs(buffer);
        assertThat(growBuffer.position()).isEqualTo(3 * Integer.BYTES);

        growBuffer = reusableBuffer.grow(200);
        assertThat(growBuffer).isNotSameAs(buffer);
        assertThat(growBuffer.capacity()).isEqualTo(256);
        assertThat(growBuffer.position()).isEqualTo(3 * Integer.BYTES);

        growBuffer.position(0);
        assertThat(growBuffer.getInt()).isEqualTo(1);
        assertThat(growBuffer.getInt()).isEqualTo(2);
        assertThat(growBuffer.getInt()).isEqualTo(3);
    }
}
