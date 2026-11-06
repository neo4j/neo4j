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
package org.neo4j.internal.blockformat.importer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatNoException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.neo4j.internal.blockformat.importer.ByteBuffersObjectPool.MAX_BORROW_WAIT;

import java.nio.ByteBuffer;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.neo4j.internal.blockformat.importer.ByteBuffersObjectPool.BorrowFromPoolException;
import org.neo4j.logging.NullLog;
import org.neo4j.memory.MemoryTracker;

class ByteBuffersObjectPoolTest {

    // max pool wait with some padding
    private static final long MAX_WAIT = MAX_BORROW_WAIT.toMillis() + 666;

    @Test
    void borrowReleaseObjectFromPoolIsMemoryTracked() throws Exception {
        int bufferSize = 42;
        var memoryTracker = mock(MemoryTracker.class);
        try (var objectPool =
                new ByteBuffersObjectPool(bufferSize, 1, new ImportError(NullLog.getInstance()), memoryTracker)) {
            var buffer = objectPool.borrowObject();
            verify(memoryTracker, times(1)).allocateNative(bufferSize);

            assertThat(buffer).isNotNull();
            assertThat(buffer.capacity())
                    .as("buffer should have the correct size")
                    .isEqualTo(bufferSize);
            assertThat(buffer.position()).as("buffer should be ready to use").isEqualTo(0);
            assertThat(buffer.limit()).as("buffer should be ready to use").isEqualTo(bufferSize);

            // do something with the buffer
            objectPool.returnObject(buffer.putLong(1).putLong(2));
            verify(memoryTracker, never()).releaseNative(bufferSize);

            buffer = objectPool.borrowObject();
            verify(memoryTracker, times(1)).allocateNative(bufferSize);
            assertThat(buffer).isNotNull();
            assertThat(buffer.capacity())
                    .as("buffer should have the correct size")
                    .isEqualTo(bufferSize);
            assertThat(buffer.position()).as("buffer should be ready to use").isEqualTo(0);
            assertThat(buffer.limit()).as("buffer should be ready to use").isEqualTo(bufferSize);

            objectPool.returnObject(buffer);
            verify(memoryTracker, never()).releaseNative(bufferSize);
        }

        verify(memoryTracker, times(1)).releaseNative(bufferSize);
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 2, 4, 8})
    void borrowObjectBlocksUntilOneFreeInPool(int poolSize) throws Exception {
        int bufferSize = 42;
        var borrowWait = ByteBuffersObjectPool.MIN_BORROW_WAIT.multipliedBy(2);

        var memoryTracker = mock(MemoryTracker.class);
        try (var objectPool = new ByteBuffersObjectPool(
                bufferSize, poolSize, borrowWait.dividedBy(2), new ImportError(NullLog.getInstance()), memoryTracker)) {
            var buffers = new ByteBuffer[poolSize];
            for (var i = 0; i < buffers.length; i++) {
                buffers[i] = objectPool.borrowObject();
                verify(memoryTracker, times(i + 1)).allocateNative(bufferSize);
            }

            try (var executorService = Executors.newFixedThreadPool(1)) {
                var future = executorService.submit(() -> objectPool.borrowObject());

                assertThatThrownBy(() -> future.get(MAX_WAIT, TimeUnit.MILLISECONDS))
                        .as("should timeout when trying to get an object from a max'd out pool")
                        .isInstanceOf(TimeoutException.class);

                objectPool.returnObject(buffers[0]);

                assertThatNoException()
                        .as("releasing a buffer will now allow the previously blocked one to complete")
                        .isThrownBy(() -> buffers[0] = future.get(MAX_WAIT, TimeUnit.MILLISECONDS));
            }

            for (var buffer : buffers) {
                objectPool.returnObject(buffer);
            }

            verify(memoryTracker, never()).releaseNative(bufferSize);
        }

        verify(memoryTracker, times(poolSize)).releaseNative(bufferSize);
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 2, 4, 8, 16})
    void borrowObjectBlocksUnlessThereIsAnError(int poolSize) throws Exception {
        int bufferSize = 42;
        var borrowWait = ByteBuffersObjectPool.MIN_BORROW_WAIT.multipliedBy(2);

        var errors = new ImportError(NullLog.getInstance());
        var memoryTracker = mock(MemoryTracker.class);
        try (var objectPool =
                new ByteBuffersObjectPool(bufferSize, poolSize, borrowWait.dividedBy(2), errors, memoryTracker)) {
            var buffers = new ByteBuffer[poolSize];
            for (var i = 0; i < buffers.length; i++) {
                buffers[i] = objectPool.borrowObject();
                verify(memoryTracker, times(i + 1)).allocateNative(bufferSize);
            }

            try (var executorService = Executors.newFixedThreadPool(1)) {
                var future = executorService.submit(() -> objectPool.borrowObject());

                assertThatThrownBy(() -> future.get(MAX_WAIT, TimeUnit.MILLISECONDS))
                        .as("should timeout when trying to get an object from a max'd out pool")
                        .isInstanceOf(TimeoutException.class);

                var boom = new IllegalStateException("boom");
                errors.error(boom);

                assertThatThrownBy(() -> future.get(MAX_WAIT, TimeUnit.MILLISECONDS))
                        .as("should fail if there have been other errors observed")
                        .isInstanceOf(ExecutionException.class)
                        .cause()
                        .isInstanceOf(BorrowFromPoolException.class)
                        .cause()
                        .isEqualTo(boom);
            }

            for (var buffer : buffers) {
                objectPool.returnObject(buffer);
            }

            verify(memoryTracker, never()).releaseNative(bufferSize);
        }

        verify(memoryTracker, times(poolSize)).releaseNative(bufferSize);
    }
}
