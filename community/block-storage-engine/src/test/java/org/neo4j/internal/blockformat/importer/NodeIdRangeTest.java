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
import static org.neo4j.internal.blockformat.importer.NodeIdRange.MAX_NUM_RANGES;
import static org.neo4j.internal.blockformat.importer.NodeIdRange.MAX_RANGE_THRESHOLD_WORKER_MULTIPLIER;
import static org.neo4j.internal.blockformat.importer.NodeIdRange.MIN_RANGE_THRESHOLD_WORKER_MULTIPLIER;
import static org.neo4j.io.ByteUnit.mebiBytes;
import static org.neo4j.io.pagecache.PageCache.PAGE_SIZE;

import org.junit.jupiter.api.Test;
import org.neo4j.batchimport.api.input.Estimates;
import org.neo4j.internal.batchimport.cache.idmapping.string.EncodingIdMapper;
import org.neo4j.internal.blockformat.Stores;

class NodeIdRangeTest {
    static final int TOTAL_X1_RECORD_SIZE = Stores.DEFAULT_RECORD_SIZES.nodeRecordUnitSize()
            + Stores.DEFAULT_RECORD_SIZES.relationshipsRecordUnitSize();

    static final long JVM_COST_PER_BARE_NODE = NodeIdRange.PER_NODE_HEAP_COST;
    static final long JVM_COST_PER_BARE_REL = 2 * NodeIdRange.PER_RELATIONSHIP_HEAP_COST;

    @Test
    void shouldCalculateAppropriateNumberOfRangesForNodeData() {
        // given
        int numNodesPerPage = PAGE_SIZE / TOTAL_X1_RECORD_SIZE;

        // when
        var nodeIdRange = NodeIdRange.fromPageCacheSize(PAGE_SIZE, 10 * numNodesPerPage, 0, 1, PAGE_SIZE);

        // then
        assertThat(nodeIdRange.numRanges()).isEqualTo(20);
    }

    @Test
    void shouldCalculateAppropriateNumberOfRangesForRelationshipData() {
        // given
        int numNodesPerPage = PAGE_SIZE / TOTAL_X1_RECORD_SIZE;
        int numRelationships = 10_000;
        int estimatedSizePerRel = 10;

        // when
        var nodeIdRange = NodeIdRange.fromPageCacheSize(
                PAGE_SIZE, 10 * numNodesPerPage, estimatedSizePerRel * numRelationships, 1, PAGE_SIZE);

        // then
        assertThat(nodeIdRange.numRanges()).isEqualTo(46);
    }

    @Test
    void shouldClampNumRangesDictatedByNodeData() {
        // given
        int numNodesPerPage = PAGE_SIZE / TOTAL_X1_RECORD_SIZE;

        // when
        var nodeIdRange = NodeIdRange.fromPageCacheSize(PAGE_SIZE, 10_000 * numNodesPerPage, 0, 1, PAGE_SIZE);

        // then
        assertThat(nodeIdRange.numRanges()).isLessThanOrEqualTo(MAX_NUM_RANGES);
    }

    @Test
    void shouldClampNumRangesDictatedByRelationshipData() {
        // given
        int numNodesPerPage = PAGE_SIZE / TOTAL_X1_RECORD_SIZE;
        int numRelationships = 10_000;
        int estimatedSizePerRel = 100;

        // when
        var nodeIdRange = NodeIdRange.fromPageCacheSize(
                PAGE_SIZE, 10 * numNodesPerPage, estimatedSizePerRel * numRelationships, 1, PAGE_SIZE);

        // then
        assertThat(nodeIdRange.numRanges()).isLessThanOrEqualTo(MAX_NUM_RANGES);
    }

    @Test
    void shouldScaleRangesWithAvailableRam() {
        long oneBillionNodes = 1_000_000_000L;
        long threeBillionRelationships = 3_000_000_000L;

        long offHeapForOneRange =
                EncodingIdMapper.estimateMemory(oneBillionNodes, 1) + 2 * oneBillionNodes * TOTAL_X1_RECORD_SIZE;
        assertThat(NodeIdRange.fromRamBudget(
                                estimates(oneBillionNodes, threeBillionRelationships, 0, 0),
                                offHeapForOneRange / 16,
                                Long.MAX_VALUE,
                                0,
                                1,
                                1)
                        .numRanges())
                .isEqualTo(MIN_RANGE_THRESHOLD_WORKER_MULTIPLIER * 4);

        assertThat(NodeIdRange.fromRamBudget(
                                estimates(oneBillionNodes, threeBillionRelationships, 0, 0),
                                offHeapForOneRange,
                                Long.MAX_VALUE,
                                0,
                                1,
                                1)
                        .numRanges())
                .isEqualTo(MIN_RANGE_THRESHOLD_WORKER_MULTIPLIER);
    }

    @Test
    void shouldScaleRangesWithAvailableJvmMemory() {
        long oneBillionNodes = 1_000_000_000L;
        long jvmRamThatFitsAllNodes = oneBillionNodes * JVM_COST_PER_BARE_NODE;
        var estimates = estimates(oneBillionNodes, 0, 0, 0);

        assertThat(NodeIdRange.fromRamBudget(estimates, Long.MAX_VALUE, jvmRamThatFitsAllNodes, 0, 1, 1)
                        .numRanges())
                .isEqualTo(MIN_RANGE_THRESHOLD_WORKER_MULTIPLIER);

        assertThat(NodeIdRange.fromRamBudget(estimates, Long.MAX_VALUE, jvmRamThatFitsAllNodes / 16, 0, 1, 1)
                        .numRanges())
                .isEqualTo(MIN_RANGE_THRESHOLD_WORKER_MULTIPLIER * 2);

        // tiny JVM ram → MAX_NUM_RANGES
        assertThat(NodeIdRange.fromRamBudget(estimates, Long.MAX_VALUE, mebiBytes(1), 0, 1, 1)
                        .numRanges())
                .isEqualTo(MAX_RANGE_THRESHOLD_WORKER_MULTIPLIER);
    }

    @Test
    void shouldScaleRangesWithPropertySize() {
        long oneBillionNodes = 1_000_000_000L;
        long jvmRamForBareNodes = oneBillionNodes * JVM_COST_PER_BARE_NODE;

        int rangesBareNodes = NodeIdRange.fromRamBudget(
                        estimates(oneBillionNodes, 0, 0, 0), Long.MAX_VALUE, jvmRamForBareNodes, 0, 1, 1)
                .numRanges();
        // node properties add per-node heap cost → more ranges needed
        int rangesWithNodeProperties = NodeIdRange.fromRamBudget(
                        estimates(oneBillionNodes, 0, 10000 * oneBillionNodes, oneBillionNodes),
                        Long.MAX_VALUE,
                        jvmRamForBareNodes,
                        0,
                        1,
                        1)
                .numRanges();
        // relationships with properties add cost on top → even more ranges
        int rangesWithRelationshipProperties = NodeIdRange.fromRamBudget(
                        estimates(
                                oneBillionNodes,
                                oneBillionNodes,
                                10000 * oneBillionNodes,
                                oneBillionNodes,
                                10000 * oneBillionNodes,
                                oneBillionNodes),
                        Long.MAX_VALUE,
                        jvmRamForBareNodes,
                        0,
                        1,
                        1)
                .numRanges();
        assertThat(rangesBareNodes).isEqualTo(MIN_RANGE_THRESHOLD_WORKER_MULTIPLIER);
        assertThat(rangesWithNodeProperties).isGreaterThan(rangesBareNodes);
        assertThat(rangesWithRelationshipProperties).isGreaterThan(rangesWithNodeProperties);
    }

    @Test
    void shouldGuardAgainstZeroPropertyCountsWhenComputingAvgPropertySize() {
        long oneBillionNodes = 1_000_000_000L;
        long jvmRam = oneBillionNodes * NodeIdRange.NODE_COMMAND_HEAP_SIZE;

        // zero property counts with non-zero property sizes must not throw ArithmeticException
        int ranges = NodeIdRange.fromRamBudget(
                        estimates(oneBillionNodes, oneBillionNodes, 12345, 0, 12345, 0),
                        Long.MAX_VALUE,
                        jvmRam,
                        0,
                        1,
                        1)
                .numRanges();
        assertThat(ranges).isGreaterThan(0);
    }

    @Test
    void shouldMultiplyOffHeapRangesByNumWorkers() {
        long oneBillionNodes = 1_000_000_000L;
        long ramThatFitsAllNodes =
                EncodingIdMapper.estimateMemory(oneBillionNodes, 1) + oneBillionNodes * TOTAL_X1_RECORD_SIZE;

        int worker1 = 1;
        int worker4 = 4;
        int rangesOneWorker = NodeIdRange.fromRamBudget(
                        estimates(oneBillionNodes * 2, 0, 0, 0), ramThatFitsAllNodes, Long.MAX_VALUE, 0, worker1, 1)
                .numRanges();

        int rangesFourWorkers = NodeIdRange.fromRamBudget(
                        estimates(oneBillionNodes * 2, 0, 0, 0), ramThatFitsAllNodes, Long.MAX_VALUE, 0, worker4, 1)
                .numRanges();
        assertThat(rangesOneWorker).isEqualTo(worker1 * MIN_RANGE_THRESHOLD_WORKER_MULTIPLIER);
        assertThat(rangesFourWorkers).isEqualTo(worker4 * MIN_RANGE_THRESHOLD_WORKER_MULTIPLIER);
    }

    @Test
    void shouldCreateAtLeastOneRangePerWorker() {
        // memory fits everything in a single range, but every worker should still get some ranges to process
        int workers = 8;
        assertThat(NodeIdRange.fromRamBudget(
                                estimates(1_000_000, 0, 0, 0), Long.MAX_VALUE, Long.MAX_VALUE, 0, workers, 1)
                        .numRanges())
                .isEqualTo(workers * MIN_RANGE_THRESHOLD_WORKER_MULTIPLIER);
    }

    @Test
    void shouldClampOffHeapRangesToMaxNumRanges() {
        long oneBillionNodes = 1_000_000_000L;
        long tinyOffHeap = EncodingIdMapper.estimateMemory(oneBillionNodes, 1) + mebiBytes(1);
        assertThat(NodeIdRange.fromRamBudget(estimates(oneBillionNodes, 0, 0, 0), tinyOffHeap, Long.MAX_VALUE, 0, 1, 1)
                        .numRanges())
                .isEqualTo(MAX_RANGE_THRESHOLD_WORKER_MULTIPLIER);
    }

    @Test
    void shouldThrowWhenBothBudgetsAreUnset() {
        assertThatThrownBy(() -> NodeIdRange.fromRamBudget(estimates(1_000_000_000L, 0, 0, 0), 0, 0, 0, 1, 1))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Cannot size node id ranges");
        assertThatThrownBy(() -> NodeIdRange.fromRamBudget(estimates(1_000_000_000L, 0, 0, 0), -1, -1, 0, 1, 1))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void shouldHandleZeroNodes() {
        assertThat(NodeIdRange.fromRamBudget(estimates(0, 0, 0, 0), 0, 0, 0, 1, 1)
                        .numRanges())
                .isEqualTo(1);
    }

    @Test
    void shouldThrowWhenOffHeapCannotFitIdMapper() {
        long oneBillionNodes = 1_000_000_000L;
        long idMapperOffHeap = EncodingIdMapper.estimateMemory(oneBillionNodes, 1);
        assertThatThrownBy(() -> NodeIdRange.fromRamBudget(
                        estimates(oneBillionNodes, 0, 0, 0), idMapperOffHeap - 1, Long.MAX_VALUE, 0, 1, 1))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("OOM");
    }

    @Test
    void shouldTakeWorstCaseOfOffHeapAndJvmConstraints() {
        long oneBillionNodes = 1_000_000_000L;
        long threeBillionRelationships = 3_000_000_000L;
        long offHeapRamForAllNodes =
                EncodingIdMapper.estimateMemory(oneBillionNodes, 1) + oneBillionNodes * TOTAL_X1_RECORD_SIZE;
        long jvmRamForAllNodes =
                oneBillionNodes * JVM_COST_PER_BARE_NODE + threeBillionRelationships * JVM_COST_PER_BARE_REL;

        assertThat(NodeIdRange.fromRamBudget(
                                estimates(oneBillionNodes, threeBillionRelationships, 0, 0),
                                offHeapRamForAllNodes,
                                jvmRamForAllNodes / 2,
                                0,
                                1,
                                1)
                        .numRanges())
                .isEqualTo(MIN_RANGE_THRESHOLD_WORKER_MULTIPLIER);

        assertThat(NodeIdRange.fromRamBudget(
                                estimates(oneBillionNodes, threeBillionRelationships, 0, 0),
                                offHeapRamForAllNodes / 8,
                                jvmRamForAllNodes,
                                0,
                                1,
                                1)
                        .numRanges())
                .isEqualTo(MAX_RANGE_THRESHOLD_WORKER_MULTIPLIER);
    }

    @Test
    void shouldHandleVariousOffInputs() {
        // zero page cache
        assertThat(NodeIdRange.fromPageCacheSize(0, 100, 100, 1, PAGE_SIZE).numRanges())
                .isGreaterThan(1);

        // negative page cache
        assertThat(NodeIdRange.fromPageCacheSize(-1000, 100, 100, 1, PAGE_SIZE).numRanges())
                .isGreaterThan(1);

        // zero nodeHighId
        assertThat(NodeIdRange.fromPageCacheSize(100, 0, 100, 1, PAGE_SIZE).numRanges())
                .isGreaterThan(1);

        // zero relationship data size
        assertThat(NodeIdRange.fromPageCacheSize(100, 100, 0, 1, PAGE_SIZE).numRanges())
                .isGreaterThan(1);

        // very high ratio between node high ID and page cache size
        assertThat(NodeIdRange.fromPageCacheSize(1, 100L * Integer.MAX_VALUE, 0, 1, PAGE_SIZE)
                        .numRanges())
                .isEqualTo(MAX_NUM_RANGES);

        // very high ratio between relationship temp data size and page cache size
        assertThat(NodeIdRange.fromPageCacheSize(1, 10_000, 100L * Integer.MAX_VALUE, 1, PAGE_SIZE)
                        .numRanges())
                .isEqualTo(MAX_NUM_RANGES);
    }

    @Test
    void doesNotProduceEmptyRangesAtTheEnd() {
        NodeIdRange nodeIdRange = NodeIdRange.fromNumRanges(100, 22);
        for (int i = 0; i < nodeIdRange.numRanges(); i++) {
            NodeIdRange.Range range = nodeIdRange.range(i);
            long size = range.toExclusive() - range.fromInclusive();
            assertThat(size).as("size of range " + i).isGreaterThan(0);
        }
    }

    private static Estimates estimates(
            long numNodes, long numRelationships, long sizeOfNodeProperties, long numNodeProperties) {
        return estimates(numNodes, numRelationships, sizeOfNodeProperties, numNodeProperties, 0, 0);
    }

    private static Estimates estimates(
            long numNodes,
            long numRelationships,
            long sizeOfNodeProperties,
            long numNodeProperties,
            long sizeOfRelationshipProperties,
            long numRelationshipProperties) {
        return Estimates.knownEstimates(
                numNodes,
                numRelationships,
                numNodeProperties,
                numRelationshipProperties,
                sizeOfNodeProperties,
                sizeOfRelationshipProperties,
                0);
    }
}
