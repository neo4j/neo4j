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

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

class PartitionedHashes<T extends Hashes> {
    static final int MAX_PARTITIONS = 20;
    private final List<T> partitions = new ArrayList<>();
    private final AtomicInteger nextIndex = new AtomicInteger();

    PartitionedHashes(Supplier<T> factory, int numberOfThreads) {
        var numberOfPartitions = Math.min(MAX_PARTITIONS, numberOfThreads);
        for (var i = 0; i < numberOfPartitions; i++) {
            partitions.add(factory.get());
        }
    }

    T nextPartition() {
        return partitions.get(nextIndex.getAndIncrement() % partitions.size());
    }

    T merged() {
        var iterator = partitions.iterator();
        T main = iterator.next();
        while (iterator.hasNext()) {
            main.mergeFrom(iterator.next());
        }
        return main;
    }
}
