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

import org.neo4j.memory.DefaultScopedMemoryTracker;
import org.neo4j.memory.MemoryTracker;

/**
 * Scoped memory tracker for one {@link StoreWritingStep} worker's relationship buffer, capped at the worker's slice of
 * the JVM heap. {@link #canAllocate} tells the worker when buffering more would cross the threshold, i.e. when it must
 * flush; {@link #reset} returns the flushed buffer's heap to the delegate.
 */
class RelationshipsWorkerMemoryTracker extends DefaultScopedMemoryTracker {
    private final long workerMemoryThreshold;

    RelationshipsWorkerMemoryTracker(MemoryTracker delegate, long workerMemoryThreshold) {
        super(delegate);
        this.workerMemoryThreshold = workerMemoryThreshold;
    }

    boolean canAllocate(long moreHeap) {
        return estimatedHeapMemory() + moreHeap <= workerMemoryThreshold;
    }
}
