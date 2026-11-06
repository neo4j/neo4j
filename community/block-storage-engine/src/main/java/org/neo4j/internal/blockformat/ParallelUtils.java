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

import static java.lang.Math.ceilDiv;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.eclipse.collections.api.factory.Lists;
import org.neo4j.internal.helpers.NamedThreadFactory;
import org.neo4j.util.concurrent.Futures;

public interface ParallelUtils {
    static <RESULT> List<RESULT> runAllTasks(String name, List<Callable<RESULT>> partitions) throws IOException {
        return runAllTasks(name, partitions, partitions.size());
    }

    static <RESULT> List<RESULT> runAllTasks(String name, List<Callable<RESULT>> partitions, int numberOfThreads)
            throws IOException {
        if (partitions.isEmpty()) {
            return Collections.emptyList();
        }

        try (var executorService = Executors.newFixedThreadPool(numberOfThreads, new NamedThreadFactory(name))) {
            return Futures.getAllResults(executorService.invokeAll(partitions));
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new IOException(ex);
        } catch (ExecutionException ex) {
            if (ex.getCause() instanceof IOException ioException) {
                throw ioException;
            }
            throw new IOException(ex.getCause());
        }
    }

    static List<Partition> partitionIdSpace(long highId, int numPartitions, int minPartitionSize) {
        return partitionIdSpace(highId, numPartitions, minPartitionSize, 1);
    }

    static List<Partition> partitionIdSpace(
            long highId, int numPartitions, int minPartitionSize, int partitionSizeMultiple) {
        var idsPerPartition = Math.max(minPartitionSize, ceilDiv(highId, numPartitions));
        var rest = idsPerPartition % partitionSizeMultiple;
        if (rest > 0) {
            idsPerPartition += partitionSizeMultiple - rest;
        }

        var partitions = new ArrayList<Partition>();
        var fromId = 0L;
        for (var i = 0; i < numPartitions && fromId < highId; i++) {
            var toId = Math.min(fromId + idsPerPartition, highId);
            partitions.add(new Partition(fromId, toId, i));
            fromId = toId;
        }
        return partitions;
    }

    static void runAll(String name, List<Runnable> jobs, int workerPoolSize) throws IOException {
        if (jobs.isEmpty()) {
            return;
        }

        var tasks = Lists.mutable.<Future<?>>empty();
        try (var executorService = Executors.newFixedThreadPool(workerPoolSize, new NamedThreadFactory(name))) {
            jobs.forEach(executorService::submit);
        }

        try {
            Futures.getAll(tasks);
        } catch (ExecutionException ex) {
            var cause = ex.getCause();
            if (cause instanceof IOException ioException) {
                throw ioException;
            } else if (cause instanceof UncheckedIOException ioException) {
                throw ioException.getCause();
            } else {
                throw new IOException(cause);
            }
        }
    }

    record Partition(long fromId, long toId, int partitionId) {}
}
