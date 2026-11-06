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
package org.neo4j.internal.blockformat.consistency;

import static java.lang.Long.min;

import java.util.ArrayList;
import java.util.Collection;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.Callable;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import org.neo4j.consistency.checking.ConsistencyCheckIncompleteException;
import org.neo4j.function.ThrowingAction;
import org.neo4j.internal.blockformat.consistency.BlockConsistencyChecker.ContextTag;
import org.neo4j.internal.helpers.NamedThreadFactory;
import org.neo4j.internal.helpers.collection.LongRange;
import org.neo4j.util.concurrent.Futures;

class ParallelExecution {
    static final int DEFAULT_IDS_PER_CHUNK = 1_000_000;

    private final int numberOfThreads;
    private final Consumer<Throwable> errorHandler;
    private final int idsPerChunk;

    ParallelExecution(int numberOfThreads, Consumer<Throwable> errorHandler, int idsPerChunk) {
        this.numberOfThreads = numberOfThreads;
        this.errorHandler = errorHandler;
        this.idsPerChunk = idsPerChunk;
    }

    /**
     * Runs the given tasks with a thread pool with a fixed number of threads, which is the number of threads given to this
     * {@link ParallelExecution} instance at construction time. The number of jobs may exceed this number.
     *
     * @param contextTag name that the spawned threads will get.
     * @param runnables jobs to run.
     * @throws ConsistencyCheckIncompleteException on any job exception.
     */
    void run(ContextTag contextTag, Collection<ThrowingAction<Exception>> runnables)
            throws ConsistencyCheckIncompleteException {
        try (var pool = Executors.newFixedThreadPool(numberOfThreads, threadFactory(contextTag))) {
            var tasks = runnables.stream().map(r -> new Task(r, errorHandler)).toList();
            Futures.getAllResults(pool.invokeAll(tasks));
        } catch (Exception e) {
            throw new ConsistencyCheckIncompleteException(e);
        }
    }

    Collection<ThrowingAction<Exception>> partition(LongRange range, RangeOperation rangeOperation) {
        return partition(range, rangeOperation, idsPerChunk);
    }

    Collection<ThrowingAction<Exception>> partition(LongRange range, RangeOperation rangeOperation, int idsPerChunk) {
        var partitions = new ArrayList<ThrowingAction<Exception>>();
        for (var id = range.from(); id < range.to(); id += idsPerChunk) {
            var to = min(id + idsPerChunk, range.to());
            var last = to == range.to();
            partitions.add(rangeOperation.operation(id, to, last));
        }
        return partitions;
    }

    private static NamedThreadFactory threadFactory(ContextTag contextTag) {
        return new NamedThreadFactory(ParallelExecution.class.getSimpleName() + "-" + contextTag);
    }

    CheckerExecutor executor(ContextTag contextTag) {
        return new CheckerExecutor(numberOfThreads, contextTag, errorHandler);
    }

    record Task(ThrowingAction<Exception> action, Consumer<Throwable> errorHandler) implements Callable<Void> {
        @Override
        public Void call() throws Exception {
            try {
                action.apply();
            } catch (Throwable t) {
                errorHandler.accept(t);
                throw t;
            }
            return null;
        }
    }

    interface RangeOperation {
        ThrowingAction<Exception> operation(long from, long to, boolean last);
    }

    /**
     * Just a convenience wrapper for a fixed {@link java.util.concurrent.ExecutorService} with a
     * {@link java.util.concurrent.ThreadPoolExecutor.CallerRunsPolicy}, it being an {@link AutoCloseable}
     * and throwing the "right" exception type. Useful for when there's an unknown amount of tasks being parallelized.
     */
    static class CheckerExecutor implements AutoCloseable {
        private final ThreadPoolExecutor pool;
        private final ContextTag contextTag;
        private final Consumer<Throwable> exceptionHandler;

        CheckerExecutor(int numberOfThreads, ContextTag contextTag, Consumer<Throwable> exceptionHandler) {
            this.contextTag = contextTag;
            this.exceptionHandler = exceptionHandler;
            pool = new ThreadPoolExecutor(
                    numberOfThreads,
                    numberOfThreads,
                    10,
                    TimeUnit.MINUTES,
                    new ArrayBlockingQueue<>(numberOfThreads * 2),
                    threadFactory(contextTag),
                    new ThreadPoolExecutor.CallerRunsPolicy());
        }

        void submit(ThrowingAction<Exception> runnable) {
            pool.submit(new Task(runnable, exceptionHandler));
        }

        @Override
        public void close() throws ConsistencyCheckIncompleteException {
            pool.shutdown();
            try {
                if (!pool.awaitTermination(2, TimeUnit.DAYS)) {
                    throw new ConsistencyCheckIncompleteException(
                            new RuntimeException(contextTag.name() + " didn't finish all tasks"));
                }
            } catch (InterruptedException e) {
                throw new ConsistencyCheckIncompleteException(e);
            }
        }
    }
}
