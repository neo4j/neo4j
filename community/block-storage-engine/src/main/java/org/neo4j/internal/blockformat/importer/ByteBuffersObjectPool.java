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

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.time.Duration;
import java.util.NoSuchElementException;
import org.apache.commons.pool2.PooledObject;
import org.apache.commons.pool2.PooledObjectFactory;
import org.apache.commons.pool2.impl.DefaultPooledObject;
import org.apache.commons.pool2.impl.GenericObjectPool;
import org.neo4j.io.memory.ByteBuffers;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.util.Preconditions;
import org.neo4j.util.VisibleForTesting;

/**
 * Object pool that provides access to {@link ByteBuffer} objects. The {@link #borrowObject()} call will block until a
 * {@link ByteBuffer} becomes available <strong>unless</strong> there has been an error captured by the {@link ImportError}
 * and the a {@link BorrowFromPoolException} will be thrown.
 * <br>
 * As this pool is thread-safe, {@link MemoryTracker}s passed into this pool must also be thread-safe.
 */
class ByteBuffersObjectPool extends GenericObjectPool<ByteBuffer> {

    static final Duration MIN_BORROW_WAIT = Duration.ofMillis(8);
    static final Duration MAX_BORROW_WAIT = Duration.ofMillis(8192);

    private final Duration maxBorrowWait;

    private final ImportError errors;

    ByteBuffersObjectPool(int bufferSize, int maxPoolSize, ImportError errors, MemoryTracker memoryTracker) {
        this(bufferSize, maxPoolSize, MAX_BORROW_WAIT, errors, memoryTracker);
    }

    @VisibleForTesting
    ByteBuffersObjectPool(
            int bufferSize, int maxPoolSize, Duration maxBorrowWait, ImportError errors, MemoryTracker memoryTracker) {
        super(new ByteBufferPoolFactory(bufferSize, memoryTracker));

        Preconditions.checkArgument(maxPoolSize > 0, "maxPoolSize must be greater than 0");
        Preconditions.checkArgument(
                maxBorrowWait.compareTo(MIN_BORROW_WAIT) >= 0,
                "maxBorrowWait must be greater or equal to the minBorrow wait");

        this.maxBorrowWait = maxBorrowWait;
        this.errors = errors;

        setMaxTotal(maxPoolSize);
        setMaxIdle(maxPoolSize);
        setDurationBetweenEvictionRuns(Duration.ofMillis(-1));
    }

    @Override
    public ByteBuffer borrowObject() throws BorrowFromPoolException {
        var waitPeriod = MIN_BORROW_WAIT;
        while (true) {
            try {
                return borrowObject(waitPeriod);
            } catch (NoSuchElementException ex) {
                // nothing available in pool - too busy
                if (errors.hasError()) {
                    // abort if errors elsewhere
                    throw new BorrowFromPoolException(errors.error());
                }

                var nextWait = waitPeriod.multipliedBy(2);
                waitPeriod = nextWait.compareTo(maxBorrowWait) < 0 ? nextWait : maxBorrowWait;
            } catch (Exception ex) {
                errors.error(ex);
                throw new BorrowFromPoolException(ex);
            }
        }
    }

    /**
     * Exception used to indicate that the pool was unable to provide a {@link ByteBuffer} object. This will either
     * be thrown in response to the {@link ImportError} having captured an exception or a pool failure - in which
     * case the {@link ImportError} would also be notified before this exception is thrown, i.e. clients that catch
     * this exception should <strong>not</strong> track this error in their own {@link ImportError}
     */
    public static class BorrowFromPoolException extends IOException {
        public BorrowFromPoolException(Throwable cause) {
            super(cause);
        }
    }

    private record ByteBufferPoolFactory(int bufferSize, MemoryTracker memoryTracker)
            implements PooledObjectFactory<ByteBuffer> {

        @Override
        public PooledObject<ByteBuffer> makeObject() {
            return new DefaultPooledObject<>(
                    ByteBuffers.allocateDirect(bufferSize, ByteOrder.LITTLE_ENDIAN, memoryTracker));
        }

        @Override
        public boolean validateObject(PooledObject<ByteBuffer> p) {
            return p.getObject().capacity() > 0;
        }

        @Override
        public void activateObject(PooledObject<ByteBuffer> p) {
            p.getObject().clear();
        }

        @Override
        public void passivateObject(PooledObject<ByteBuffer> p) {
            p.getObject().clear();
        }

        @Override
        public void destroyObject(PooledObject<ByteBuffer> p) {
            ByteBuffers.releaseBuffer(p.getObject(), memoryTracker);
        }
    }
}
