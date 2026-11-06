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
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.neo4j.internal.blockformat.BlockConstants.NULL;
import static org.neo4j.internal.blockformat.importer.NodeRangeData.MAX_COUNTER_VALUE;
import static org.neo4j.internal.blockformat.importer.NodeRangeData.countFromRangeData;
import static org.neo4j.internal.blockformat.importer.NodeRangeData.relationshipPointerFromRangeData;
import static org.neo4j.io.pagecache.PageCache.PAGE_SIZE;

import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicLong;
import org.eclipse.collections.api.factory.primitive.LongLists;
import org.eclipse.collections.api.list.primitive.MutableLongList;
import org.junit.jupiter.api.Test;
import org.neo4j.internal.batchimport.cache.NumberArrayFactories;
import org.neo4j.test.Race;
import org.neo4j.test.RandomSupport;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.RandomSupportExtension;

@RandomSupportExtension
class NodeRangeDataTest {
    private static final int NUM_NODES = 10_000;

    @Inject
    private RandomSupport random;

    @Test
    void shouldReadWriteAndScanData() {
        var nodeIdRange = NodeIdRange.fromPageCacheSize(NUM_NODES * 1000, NUM_NODES, 0, 2, PAGE_SIZE);
        try (var nodeRangeData = new NodeRangeData(NumberArrayFactories.OFF_HEAP, nodeIdRange)) {
            for (int rangeIndex = 0; rangeIndex < nodeIdRange.numRanges(); rangeIndex++) {
                var range = nodeIdRange.range(rangeIndex);
                shouldReadWriteAndScanData(nodeRangeData, range);
            }
        }
    }

    @Test
    void shouldWrapAroundAndResetOnMaxCounter() {
        // given
        var nodeIdRange = NodeIdRange.fromNumRanges(100, 2);
        try (var nodeRangeData = new NodeRangeData(NumberArrayFactories.OFF_HEAP, nodeIdRange)) {
            long nodeId = 5;
            nodeRangeData.setRange(nodeIdRange.range(0));
            for (int i = 0; i <= NodeRangeData.MAX_COUNTER_VALUE; i++) {
                var prev = nodeRangeData.writeRelationshipPointer(nodeId, (i + 1) * 10);
                assertThat(countFromRangeData(prev)).isEqualTo(i);
                assertThat(relationshipPointerFromRangeData(prev)).isEqualTo(i == 0 ? -1 : i * 10);
            }

            // when
            var prev = nodeRangeData.writeRelationshipPointer(nodeId, 99999999);

            // then
            assertThat(countFromRangeData(prev)).isEqualTo(0);
            assertThat(relationshipPointerFromRangeData(prev)).isEqualTo(-1);
        }
    }

    @Test
    void shouldReadWriteConcurrently() {
        // given
        var nodeIdRange = NodeIdRange.fromNumRanges(100, 2);
        try (var nodeRangeData = new NodeRangeData(NumberArrayFactories.OFF_HEAP, nodeIdRange)) {
            nodeRangeData.setRange(nodeIdRange.range(0));

            // when
            var race = new Race();
            int numThreads = 4;
            long nodeId = 7;
            var expectedPointers = new MutableLongList[numThreads];
            var seenPointers = new MutableLongList[numThreads];
            for (int i = 0; i < numThreads; i++) {
                expectedPointers[i] = LongLists.mutable.empty();
                seenPointers[i] = LongLists.mutable.empty();
            }
            var nextPointer = new AtomicLong(0);
            race.addContestants(numThreads, c -> () -> {
                var localExpectedPointers = expectedPointers[c];
                var localSeenPointers = seenPointers[c];
                var rng = ThreadLocalRandom.current();
                for (int i = 0; i < 100; i++) {
                    long pointer = nextPointer.getAndAdd(rng.nextInt(1, 10_000));
                    var prev = nodeRangeData.writeRelationshipPointer(nodeId, pointer);
                    assertThat(countFromRangeData(prev)).isLessThan(MAX_COUNTER_VALUE);
                    long prevPointer = relationshipPointerFromRangeData(prev);
                    localExpectedPointers.add(pointer);
                    if (prevPointer != -1) {
                        localSeenPointers.add(prevPointer);
                    }
                }
            });
            race.goUnchecked();

            // then
            var allExpectedPointers = LongLists.mutable.empty();
            for (var localExpectedPointers : expectedPointers) {
                allExpectedPointers.addAll(localExpectedPointers);
            }
            allExpectedPointers.sortThis();
            var allSeenPointers = LongLists.mutable.empty();
            for (var localSeenPointer : seenPointers) {
                allSeenPointers.addAll(localSeenPointer);
            }
            var scanner = nodeRangeData.newScanner(nodeId, nodeId + 1);
            assertThat(scanner.next()).isTrue();
            allSeenPointers.add(relationshipPointerFromRangeData(scanner.value()));
            allSeenPointers.sortThis();
            assertThat(allSeenPointers).isEqualTo(allExpectedPointers);
        }
    }

    private void shouldReadWriteAndScanData(NodeRangeData nodeRangeData, NodeIdRange.Range range) {
        // given
        nodeRangeData.setRange(range);
        long[] values = new long[Math.toIntExact(range.toExclusive() - range.fromInclusive())];
        for (long nodeId = range.fromInclusive(); nodeId < range.toExclusive(); nodeId++) {
            long firstPointer = random.nextLong(NodeRangeData.MAX_POINTER_VALUE);
            long prev1 = nodeRangeData.writeRelationshipPointer(nodeId, firstPointer);
            assertThat(countFromRangeData(prev1)).isZero();
            assertThat(relationshipPointerFromRangeData(prev1)).isEqualTo(-1);

            long secondPointer = random.nextLong(NodeRangeData.MAX_POINTER_VALUE);
            long prev2 = nodeRangeData.writeRelationshipPointer(nodeId, secondPointer);
            assertThat(countFromRangeData(prev2)).isOne();
            assertThat(relationshipPointerFromRangeData(prev2)).isEqualTo(firstPointer);

            int index = Math.toIntExact(range.toRelative(nodeId));
            values[index] = NodeRangeData.buildNodeRangeData(secondPointer, 2);
        }

        // when/then
        for (int i = 0; i < 10; i++) {
            int start = random.nextInt(values.length - 1);
            int end = start + random.nextInt(1, values.length - start);
            var scanner = nodeRangeData.newScanner(range.toAbsolute(start), range.toAbsolute(end));
            while (scanner.next()) {
                assertThat(scanner.value()).isEqualTo(values[(int) range.toRelative(scanner.nodeId())]);
            }
        }
    }

    @Test
    void shouldPreventBuildingTooLargeRelationshipPointer() {
        // given
        long relationshipPointer = NodeRangeData.MAX_POINTER_VALUE + 1;

        // then
        assertThatThrownBy(() -> NodeRangeData.buildNodeRangeData(relationshipPointer, 0))
                .isInstanceOf(IllegalStateException.class);
        long combined = NodeRangeData.buildNodeRangeData(relationshipPointer - 1, 0);
        assertThat(NodeRangeData.relationshipPointerFromRangeData(combined)).isEqualTo(relationshipPointer - 1);
    }

    @Test
    void shouldPreventBuildingTooLargeCounter() {
        // given
        int counter = MAX_COUNTER_VALUE + 1;

        // then
        assertThatThrownBy(() -> NodeRangeData.buildNodeRangeData(NULL, counter))
                .isInstanceOf(IllegalStateException.class);
        long combined = NodeRangeData.buildNodeRangeData(NULL, counter - 1);
        assertThat(NodeRangeData.countFromRangeData(combined)).isEqualTo(counter - 1);
    }
}
