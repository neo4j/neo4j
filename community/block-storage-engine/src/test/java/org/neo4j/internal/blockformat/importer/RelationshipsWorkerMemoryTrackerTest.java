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

import org.junit.jupiter.api.Test;
import org.neo4j.memory.LocalMemoryTracker;

class RelationshipsWorkerMemoryTrackerTest {

    @Test
    void shouldAllowAllocationsUpToExactlyTheThreshold() {
        var tracker = new RelationshipsWorkerMemoryTracker(new LocalMemoryTracker(), 100);

        assertThat(tracker.canAllocate(100)).isTrue();
        assertThat(tracker.canAllocate(101)).isFalse();

        tracker.allocateHeap(60);
        assertThat(tracker.canAllocate(40)).isTrue();
        assertThat(tracker.canAllocate(41)).isFalse();
    }

    @Test
    void shouldPropagateAllocationsToDelegate() {
        LocalMemoryTracker delegate = new LocalMemoryTracker();
        var tracker = new RelationshipsWorkerMemoryTracker(delegate, 100);

        tracker.allocateHeap(60);
        tracker.allocateHeap(30);

        assertThat(tracker.estimatedHeapMemory()).isEqualTo(90);
        assertThat(delegate.estimatedHeapMemory()).isEqualTo(90);
    }

    @Test
    void shouldReleaseAllTrackedHeapToDelegateOnReset() {
        LocalMemoryTracker delegate = new LocalMemoryTracker();
        var tracker = new RelationshipsWorkerMemoryTracker(delegate, 100);
        tracker.allocateHeap(90);
        assertThat(tracker.canAllocate(20)).isFalse();

        tracker.reset();

        assertThat(tracker.estimatedHeapMemory()).isEqualTo(0);
        assertThat(delegate.estimatedHeapMemory()).isEqualTo(0);
        assertThat(tracker.canAllocate(100)).isTrue();
    }
}
