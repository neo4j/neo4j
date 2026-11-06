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

import static java.lang.Math.ceilDiv;
import static java.lang.Math.clamp;
import static org.neo4j.memory.HeapEstimator.ARRAY_HEADER_BYTES;
import static org.neo4j.memory.HeapEstimator.OBJECT_REFERENCE_BYTES;
import static org.neo4j.memory.HeapEstimator.shallowSizeOfInstance;

import org.eclipse.collections.impl.list.mutable.FastList;
import org.eclipse.collections.impl.list.mutable.primitive.IntArrayList;
import org.neo4j.batchimport.api.input.Estimates;
import org.neo4j.internal.batchimport.cache.idmapping.string.EncodingIdMapper;
import org.neo4j.internal.blockformat.MutableRelationships;
import org.neo4j.internal.blockformat.MutableRelationships.Relationship;
import org.neo4j.internal.blockformat.NodeCommand;
import org.neo4j.internal.blockformat.RelationshipsCommand;
import org.neo4j.internal.blockformat.Stores;
import org.neo4j.util.FeatureToggles;

public class NodeIdRange {

    static final int MAX_NUM_RANGES = FeatureToggles.getInteger(NodeIdRange.class, "maxNumberOfRanges", 100);
    static final int MIN_RANGE_THRESHOLD_WORKER_MULTIPLIER =
            FeatureToggles.getInteger(NodeIdRange.class, "minRangeThresholdWorkerMultiplier", 8);
    static final int MAX_RANGE_THRESHOLD_WORKER_MULTIPLIER =
            FeatureToggles.getInteger(NodeIdRange.class, "maxRangeThresholdWorkerMultiplier", 32);

    static final long NODE_COMMAND_HEAP_SIZE = NodeCommand.SHALLOW_SIZE;
    static final long RELATIONSHIP_COMMAND_HEAP_SIZE = RelationshipsCommand.SHALLOW_SIZE;
    static final long RELATIONSHIP_CONTAINER_HEAP_SIZE = shallowSizeOfInstance(MutableRelationships.class);
    // Open-addressing primitive maps (mutableRelsByNodeId, labelIdsByNodeId) keep capacity >= 2x size.
    private static final long MAP_ENTRY_HEAP_SIZE = 2L * (Long.BYTES + OBJECT_REFERENCE_BYTES);

    // Heap held per in-range node for the duration of a whole range in StoreWritingStep: node and relationships
    // commands, the MutableRelationships container with its backing list, one entry each in mutableRelsByNodeId
    // and labelIdsByNodeId, and the per-node label id list with its backing array (label ints are counted
    // separately from the input estimates).
    static final long PER_NODE_HEAP_COST = NODE_COMMAND_HEAP_SIZE
            + RELATIONSHIP_COMMAND_HEAP_SIZE
            + RELATIONSHIP_CONTAINER_HEAP_SIZE
            + shallowSizeOfInstance(FastList.class)
            + 2 * MAP_ENTRY_HEAP_SIZE
            + shallowSizeOfInstance(IntArrayList.class)
            + ARRAY_HEADER_BYTES;

    // Heap per tracked relationship: the Relationship record, its list slot (2x since FastList doubles on growth,
    // leaving up to half the backing array as slack), and the properties byte[] header (property bytes themselves
    // are counted separately from the input estimates).
    static final long PER_RELATIONSHIP_HEAP_COST =
            Relationship.SHALLOW_SIZE + 2L * OBJECT_REFERENCE_BYTES + ARRAY_HEADER_BYTES;

    private final int numRanges;
    private final long numNodesPerRange;
    private final long nodeHighId;

    private NodeIdRange(int numRanges, long numNodesPerRange, long nodeHighId) {
        this.numRanges = numRanges;
        this.numNodesPerRange = numNodesPerRange;
        this.nodeHighId = nodeHighId;
    }

    private static NodeIdRange fromNumRangesAndHighId(int numRanges, long nodeHighId) {
        long numNodesPerRange = ceilDiv(nodeHighId, numRanges);
        // The actual number of ranges may be less than requested, otherwise some ranges could be empty at the end.
        int actualNumRanges = numNodesPerRange > 0 ? (int) ceilDiv(nodeHighId, numNodesPerRange) : numRanges;
        return new NodeIdRange(actualNumRanges, numNodesPerRange, nodeHighId);
    }

    /**
     * Builds a range partitioning with a fixed number of nodes per range, deriving the number of ranges from the
     * given (real) node high id. Unlike {@link #fromRamBudget}, which sizes ranges from estimates, this must be
     * called once the real high id is known so that no input node ends up outside the partitioning.
     */
    static NodeIdRange fromRangeSize(long numNodesPerRange, long nodeHighId) {
        if (nodeHighId <= 0) {
            return new NodeIdRange(1, 0, 0);
        }
        int numRanges = (int) ceilDiv(nodeHighId, numNodesPerRange);
        return new NodeIdRange(numRanges, numNodesPerRange, nodeHighId);
    }

    static NodeIdRange fromPageCacheSize(
            long pageCacheSize,
            long nodeHighId,
            long estimatedTotalRelationshipTempSize,
            int atLeastNumRanges,
            int payloadSize) {
        // Node veto
        var numPageCachePages = Math.max(1, pageCacheSize / payloadSize);
        var numNodesThatFitInCache =
                numPageCachePages * Stores.DEFAULT_RECORD_SIZES.nodeRecordUnitSize() / 2; // Handwavy magic constant
        var numRangesByNodeData = clamp(ceilDiv(nodeHighId, numNodesThatFitInCache), atLeastNumRanges, MAX_NUM_RANGES);

        // Relationship veto
        int numRangesByRelationshipData = clamp(
                ceilDiv(estimatedTotalRelationshipTempSize * 4, Math.max(1, pageCacheSize)),
                atLeastNumRanges,
                MAX_NUM_RANGES);

        // There's some amount of data that the importer needs to cache, which is based on number of nodes per range
        // This is why we increment number of ranges with 1, to accommodate for this.
        int desiredNumRanges =
                Math.max(numRangesByNodeData, numRangesByRelationshipData) + (atLeastNumRanges > 1 ? 1 : 0);
        int numRanges = clamp(desiredNumRanges, atLeastNumRanges, MAX_NUM_RANGES);
        return fromNumRangesAndHighId(numRanges, nodeHighId);
    }

    public static NodeIdRange fromRamBudget(
            Estimates estimates, long offHeapMax, long jvmMaxMemory, long numIndexes, int numWorkers, int numGroups) {
        long numNodes = estimates.numberOfNodes();
        long numNodeProperties = estimates.numberOfNodeProperties();
        long sizeOfNodeProperties = estimates.sizeOfNodeProperties();
        long numRelationshipProperties = estimates.numberOfRelationshipProperties();
        long sizeOfRelationshipProperties = estimates.sizeOfRelationshipProperties();

        if (numNodes <= 0) {
            return fromNumRangesUnchecked(numNodes, 1);
        }
        if (offHeapMax <= 0 && jvmMaxMemory <= 0) {
            throw new IllegalArgumentException(String.format(
                    "Cannot size node id ranges: neither off-heap (%d bytes) nor JVM heap (%d bytes) budget is "
                            + "positive. At least one must be configured.",
                    offHeapMax, jvmMaxMemory));
        }
        long avgNodePropertyDiskSize = numNodeProperties > 0 ? sizeOfNodeProperties / numNodeProperties : 0L;
        long avgRelPropertyDiskSize =
                numRelationshipProperties > 0 ? sizeOfRelationshipProperties / numRelationshipProperties : 0L;
        // Each worker processes one range at a time, so effective capacity scales with worker count.
        int maxRanges = MAX_RANGE_THRESHOLD_WORKER_MULTIPLIER * numWorkers;
        int numRangesFromOffHeap = 1;
        if (offHeapMax > 0) {
            long numRangesForParallelWorkers =
                    getNumRangesForParallelWorkers(numNodes, offHeapMax, numWorkers, numGroups);
            numRangesFromOffHeap = clamp(numRangesForParallelWorkers, 1, maxRanges);
        }

        int numRangesFromJvm = 1;
        if (jvmMaxMemory > 0) {
            long numRangesForJvmHeap = getNumRangesForJvmHeap(
                    estimates, jvmMaxMemory, avgNodePropertyDiskSize, avgRelPropertyDiskSize, numWorkers);
            numRangesFromJvm = clamp(numRangesForJvmHeap, 1, maxRanges);
        }

        // At least numWorkers ranges so that every worker has a range to process.
        int numRanges = clamp(
                Math.max(numRangesFromOffHeap, numRangesFromJvm),
                numWorkers * MIN_RANGE_THRESHOLD_WORKER_MULTIPLIER,
                maxRanges);
        return fromNumRangesUnchecked(numNodes, numRanges);
    }

    /**
     * Number of node-id ranges needed so the on-heap import buffers stay within the JVM heap.
     *
     * <p>While a range is processed, its nodes' relationships are buffered on the heap (grouped by node id) and only
     * flushed and freed once that whole range completes. So the heap a range needs is proportional to how much of
     * the import that range covers.
     *
     * <p>The sizing targets PEAK heap (what is resident at once), not total work:
     * <ol>
     *   <li>{@code heapForWholeImport} is the cost of buffering the <em>entire</em> import at once. It is fixed —
     *       splitting into more ranges does not change the total, only how thinly it is spread over time.
     *   <li>Splitting into {@code R} ranges makes each range buffer {@code heapForWholeImport / R}.
     *   <li>At most {@code numWorkers} ranges run concurrently, so peak heap is
     *       {@code numWorkers * (heapForWholeImport / R)} — neither the whole-import cost nor a single range.
     * </ol>
     *
     * <p>Requiring that peak to fit in the heap and solving for the range count:
     * <pre>
     *     numWorkers * heapForWholeImport / R  &lt;=  jvmMaxMemory
     *     R                                    &gt;=  numWorkers * heapForWholeImport / jvmMaxMemory
     * </pre>
     *
     * <p>The code computes that bound as two plain divisions, which is how it is easiest to reason about:
     * <ol>
     *   <li>{@code heapBudgetPerRange = jvmMaxMemory / numWorkers} — each of the {@code numWorkers} concurrent
     *       ranges may use only a {@code 1/numWorkers} slice of the heap.
     *   <li>{@code R = ceil(heapForWholeImport / heapBudgetPerRange)} — how many such ranges the whole import
     *       splits into.
     * </ol>
     * Adding workers therefore asks for more (and smaller) ranges, never for more total heap.
     */
    private static long getNumRangesForJvmHeap(
            Estimates estimates,
            long jvmMaxMemory,
            long avgNodePropertyDiskSize,
            long avgRelPropertyDiskSize,
            int numWorkers) {
        long labelCost = estimates.numberOfNodeLabels() * Integer.BYTES;
        long nodeCost = estimates.numberOfNodes() * (PER_NODE_HEAP_COST + avgNodePropertyDiskSize);
        // x2 because each relationship is buffered from both its start-node and end-node side.
        long relCost = estimates.numberOfRelationships() * 2 * (PER_RELATIONSHIP_HEAP_COST + avgRelPropertyDiskSize);
        long heapForWholeImport = nodeCost + relCost + labelCost;

        // Two divisions, on purpose:
        // 1. numWorkers ranges are buffered concurrently, so a single range may use only a 1/numWorkers slice
        //    of the heap.
        long heapBudgetPerRange = jvmMaxMemory / numWorkers;
        // 2. split the whole-import buffering into ranges that each fit within one range's budget.
        return ceilDiv(heapForWholeImport, Math.max(1, heapBudgetPerRange));
    }

    private static long getNumRangesForParallelWorkers(long numNodes, long offHeapMax, int numWorkers, int numGroups) {
        long idMapperOffHeap = EncodingIdMapper.estimateMemory(numNodes, numGroups);
        if (offHeapMax < idMapperOffHeap) {
            throw new IllegalArgumentException("Can't import with these settings, high likelihood that the "
                    + "process will be OOM killed due to too low off heap memory available");
        }
        // X1 records share the page cache with the rest of the store. The id-mapper stays live for
        // relationship writes, so subtract it first. Of the remaining off-heap, reserve 50% for X1
        // pages and leave 50% for other store files.
        long pageCacheBudgetForX1 = (offHeapMax - idMapperOffHeap) / 2;
        long totalX1RecordsBytes = numNodes
                * (Stores.DEFAULT_RECORD_SIZES.nodeRecordUnitSize()
                        + Stores.DEFAULT_RECORD_SIZES.relationshipsRecordUnitSize());
        // numWorkers ranges run concurrently; each holds totalX1/numRanges bytes of X1 pages at once.
        return ceilDiv(numWorkers * totalX1RecordsBytes, Math.max(1, pageCacheBudgetForX1));
    }

    static NodeIdRange fromNumRanges(long nodeHighId, int numRanges) {
        numRanges = clamp(numRanges, 1, MAX_NUM_RANGES);
        return fromNumRangesAndHighId(numRanges, nodeHighId);
    }

    static NodeIdRange singleRange(long nodeHighId) {
        return fromNumRangesAndHighId(1, nodeHighId);
    }

    /**
     * Doesn't clamp the number of ranges to otherwise reasonable min/max.
     */
    static NodeIdRange fromNumRangesUnchecked(long nodeHighId, int numRanges) {
        return fromNumRangesAndHighId(numRanges, nodeHighId);
    }

    long nodeHighId() {
        return nodeHighId;
    }

    int numRanges() {
        return numRanges;
    }

    boolean hasMultipleRanges() {
        return numRanges > 1;
    }

    int rangeForNodeId(long nodeId) {
        return Math.toIntExact(nodeId / numNodesPerRange);
    }

    Range range(int rangeIndex) {
        long fromInclusive = numNodesPerRange * rangeIndex;
        long toExclusive = Math.min(fromInclusive + numNodesPerRange, nodeHighId);
        return new Range(fromInclusive, toExclusive);
    }

    public long numNodesPerRange() {
        return numNodesPerRange;
    }

    @Override
    public String toString() {
        return String.format("NodeIdRange[numRanges:%d, numNodesPerRange:%d]", numRanges, numNodesPerRange);
    }

    public record Range(long fromInclusive, long toExclusive) {
        boolean covers(long nodeId) {
            return nodeId >= fromInclusive && nodeId < toExclusive;
        }

        boolean isAbove(long nodeId) {
            return nodeId >= toExclusive;
        }

        long toRelative(long nodeId) {
            return nodeId - fromInclusive;
        }

        long toAbsolute(long relativeNodeId) {
            return relativeNodeId + fromInclusive;
        }

        int size() {
            return Math.toIntExact(toExclusive - fromInclusive);
        }
    }
}
