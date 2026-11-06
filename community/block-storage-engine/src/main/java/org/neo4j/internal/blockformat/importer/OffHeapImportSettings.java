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
import static java.lang.Math.toIntExact;
import static org.neo4j.internal.blockformat.importer.RelationshipsIRGrouping.MAX_BUFFER_SIZE;
import static org.neo4j.internal.helpers.Numbers.ceilingPowerOfTwo;
import static org.neo4j.io.ByteUnit.gibiBytes;
import static org.neo4j.io.ByteUnit.kibiBytes;
import static org.neo4j.io.ByteUnit.mebiBytes;

import org.neo4j.batchimport.api.input.Estimates;
import org.neo4j.io.ByteUnit;
import org.neo4j.util.FeatureToggles;

/**
 * @param workers                The number of workers to be used when building the stores
 * @param numberOfRanges         The number of ranges that can be processed concurrently when building the stores
 * @param nodesPerRange          The number of nodes in a range that can be processed concurrently when building the stores
 * @param pageCacheMemory        The memory to be reserved for the {@link org.neo4j.io.pagecache.PageCache} when applying
 *                               changes to the stores
 * @param irTrackingPerRange     The size of off heap memory to be used per range for the IR tracking
 * @param irBufferSize           The size of the buffers to be used when building the relationships IR - see {@link RelationshipsIR}
 * @param irPropertiesBufferSize The size of the buffers to be used when tracking the properties of relationships in a
 *                               {@link NodeIdRange.Range}
 * @param maxIrPropertiesBuffers The number of the buffers to be used when tracking the properties of relationships in a
 *                               {@link NodeIdRange.Range}
 * @param totalOffHeap           The total off heap that will be consumed by all the workers running concurrently
 */
public record OffHeapImportSettings(
        int workers,
        int numberOfRanges,
        int nodesPerRange,
        long pageCacheMemory,
        int irTrackingPerRange,
        int irBufferSize,
        int irPropertiesBufferSize,
        int maxIrPropertiesBuffers,
        long totalOffHeap) {

    private static final int MIN_NODES_IN_RANGE = 1024;
    private static final int MAX_NODES_IN_RANGE = 2 * MIN_NODES_IN_RANGE * MIN_NODES_IN_RANGE;
    private static final int MIN_IR_BUFFER_SIZE = (int) kibiBytes(4);
    private static final int MAX_IR_BUFFER_SIZE = (int) kibiBytes(128);
    private static final int MIN_IR_PROPERTIES_BUFFER_SIZE = (int) kibiBytes(128);
    private static final int MAX_IR_PROPERTIES_BUFFER_SIZE = (int) mebiBytes(2);
    private static final int MIN_IR_PROPERTIES_BUFFERS = 16;
    private static final int MAX_IR_PROPERTIES_BUFFERS = 1024;
    private static final int NODE_COUNT_PAGE_CACHE_SCALE_FACTER = 32;

    private static final long MIN_PAGE_CACHE_PER_WORKER = mebiBytes(1);
    private static final long MAX_PAGE_CACHE_PER_WORKER =
            ByteUnit.parse(FeatureToggles.getString(OffHeapImportSettings.class, "pageCachePerWorker", "64m"));

    private static final long SINGLE_RANGE_OFF_HEAP_THRESHOLD = gibiBytes(1);

    private static final long OFF_HEAP_FUDGE =
            ByteUnit.parse(FeatureToggles.getString(OffHeapImportSettings.class, "offHeapFudgeFactor", "2g"));

    /**
     * @param highNodeId the high node ID found by the {@link org.neo4j.internal.batchimport.cache.idmapping.IdMapper}
     * @return the {@link NodeIdRange} for the provided high node ID, using the configuration previously calculated by
     * these settings
     */
    public NodeIdRange nodeIdRangeForHighId(long highNodeId) {
        return NodeIdRange.fromRangeSize(nodesPerRange, highNodeId);
    }

    /**
     * @param estimates the estimated number and sizes of entities in the import
     * @return whether it is likely that the import could run within a single range
     */
    public static boolean isSingleRangePossible(Estimates estimates) {
        long nodes = estimates.numberOfNodes();
        long relationships = estimates.numberOfRelationships();
        if (nodes <= 0 || relationships <= 0) {
            return true;
        }

        return RelationshipsIRGroupedByNode.memoryRequirementsPerRange(nodes, relationships)
                < SINGLE_RANGE_OFF_HEAP_THRESHOLD;
    }

    /**
     * Calculate the best memory/buffer settings to be used during an import, taking into account the available memory,
     * the number and size of ranges and the number of workers that will be processing these ranges concurrently.
     *
     * @param estimates     the estimated number and sizes of entities in the import
     * @param offHeapBudget the amount of off-heap memory available <strong>EXCLUDING</strong> the amount used by the
     *                      {@link org.neo4j.internal.batchimport.cache.idmapping.IdMapper}
     * @param numWorkers    the number of workers that are available to process the import
     * @return the predicted memory and buffer settings that should be used during the import
     */
    public static OffHeapImportSettings offHeapImportSettingsPrediction(
            Estimates estimates, long offHeapBudget, int numWorkers) {
        if (offHeapBudget <= 0) {
            throw new IllegalArgumentException(String.format(
                    "Cannot size node id ranges: off-heap (%d bytes) budget must be positive.", offHeapBudget));
        }

        int workers = Math.max(1, numWorkers);
        long nodes = estimates.numberOfNodes();
        long relationships = estimates.numberOfRelationships();
        long relationshipsPropertiesSize = estimates.sizeOfRelationshipProperties();
        for (int nodesPerRange = MAX_NODES_IN_RANGE; nodesPerRange >= MIN_NODES_IN_RANGE; nodesPerRange /= 2) {
            var settings = internalOffHeapImportSettings(
                    nodes, relationships, relationshipsPropertiesSize, offHeapBudget, workers, nodesPerRange);
            if (settings != null) {
                return settings;
            }
        }

        throw new IllegalArgumentException(
                "Unable to calculate the node ID ranges with the provided off-heap: " + offHeapBudget);
    }

    /**
     *
     * @param nodes                       the actual number of nodes to be created during an import, i.e. the node high ID
     * @param relationships               the (estimated) number of relationships in the import
     * @param relationshipsPropertiesSize the (estimated) size of all the relationship properties
     * @param offHeapBudget               the amount of off-heap memory available <strong>EXCLUDING</strong> the amount
     *                                    used by the {@link org.neo4j.internal.batchimport.cache.idmapping.IdMapper}
     * @param numWorkers                  the number of workers that are available to process the import
     * @param nodesPerRange               the number of node to be processed in a single range. This would usually be calculated by
     *                                    calling {@link OffHeapImportSettings#offHeapImportSettingsPrediction(Estimates, long, int)}
     * @return the memory and buffer settings that should be used during the import
     */
    public static OffHeapImportSettings offHeapImportSettings(
            long nodes,
            long relationships,
            long relationshipsPropertiesSize,
            long offHeapBudget,
            int numWorkers,
            int nodesPerRange) {
        var settings = internalOffHeapImportSettings(
                nodes,
                relationships,
                relationshipsPropertiesSize,
                offHeapBudget,
                Math.max(1, numWorkers),
                nodesPerRange);
        if (settings != null) {
            return settings;
        }

        throw new IllegalArgumentException(
                "Unable to calculate the node ID ranges with the provided off-heap: " + offHeapBudget);
    }

    private static OffHeapImportSettings internalOffHeapImportSettings(
            long nodes,
            long relationships,
            long relationshipsPropertiesSize,
            long offHeapBudget,
            int numWorkers,
            int nodesPerRange) {
        long pageCachePerWorker = pageCachePerWorker(nodes);
        int numberOfRanges = Math.max(1, toIntExact(ceilDiv(nodes, nodesPerRange)));
        long propertiesPerRange = ceilDiv(relationshipsPropertiesSize, numberOfRanges);
        int propertiesBuffersPerRangeOffMax = toIntExact(
                Math.max(MIN_IR_PROPERTIES_BUFFERS, ceilDiv(propertiesPerRange, MAX_IR_PROPERTIES_BUFFER_SIZE)));
        int maxIrPropertiesBuffers =
                Math.min(MAX_IR_PROPERTIES_BUFFERS, ceilingPowerOfTwo(propertiesBuffersPerRangeOffMax));
        long irTrackingPerRange =
                RelationshipsIRGroupedByNode.memoryRequirementsPerRange(nodesPerRange, relationships / numberOfRanges);
        for (int workers = numWorkers; workers > 0; workers /= 2) {
            long offHeapForPageCache = pageCachePerWorker * workers;
            long offHeapForIrTracking = irTrackingPerRange * workers;

            for (int irBufferSize = MAX_IR_BUFFER_SIZE; irBufferSize >= MIN_IR_BUFFER_SIZE; irBufferSize /= 2) {
                long offHeapForInitialPass = (long) irBufferSize * workers * numberOfRanges;
                for (int irPropertiesBuffersSize = MAX_IR_PROPERTIES_BUFFER_SIZE;
                        irPropertiesBuffersSize >= MIN_IR_PROPERTIES_BUFFER_SIZE;
                        irPropertiesBuffersSize /= 2) {
                    for (int irPropertiesBuffers = maxIrPropertiesBuffers;
                            irPropertiesBuffers >= MIN_IR_PROPERTIES_BUFFERS;
                            irPropertiesBuffers /= 2) {
                        long offHeapForIrProperties = (long) irPropertiesBuffersSize * irPropertiesBuffers * workers;
                        long totalOffHeapRequired = offHeapForPageCache
                                + offHeapForInitialPass
                                + offHeapForIrProperties
                                + offHeapForIrTracking;
                        if (totalOffHeapRequired > 0 && totalOffHeapRequired <= offHeapBudget) {
                            long spare = offHeapBudget - totalOffHeapRequired;
                            if (spare > OFF_HEAP_FUDGE) {
                                // boost the threshold just in case - for the memory tracker basically
                                totalOffHeapRequired += OFF_HEAP_FUDGE;
                                spare -= OFF_HEAP_FUDGE;
                            }

                            if (spare > 0) {
                                // boost the IR tracking budget with whatever is left over
                                long extraForIrTracking = spare / workers;
                                long previousIrTracking = irTrackingPerRange;
                                irTrackingPerRange = Math.min(MAX_BUFFER_SIZE, previousIrTracking + extraForIrTracking);
                                totalOffHeapRequired += ((irTrackingPerRange - previousIrTracking) * workers);
                            }

                            return new OffHeapImportSettings(
                                    workers,
                                    numberOfRanges,
                                    nodesPerRange,
                                    offHeapForPageCache,
                                    (int) irTrackingPerRange,
                                    irBufferSize,
                                    irPropertiesBuffersSize,
                                    irPropertiesBuffers,
                                    totalOffHeapRequired);
                        }
                    }
                }
            }
        }

        return null;
    }

    private static long pageCachePerWorker(long nodes) {
        // TODO maybe factor in node/relationship properties sizes too?
        return clamp(nodes / NODE_COUNT_PAGE_CACHE_SCALE_FACTER, MIN_PAGE_CACHE_PER_WORKER, MAX_PAGE_CACHE_PER_WORKER);
    }
}
