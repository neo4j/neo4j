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

import static java.lang.Math.max;
import static org.neo4j.internal.blockformat.BlockConstants.NULL;
import static org.neo4j.util.SimpleHistogram.combine;

import java.util.Collection;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.function.Function;
import java.util.function.ToLongFunction;
import org.neo4j.util.FeatureToggles;
import org.neo4j.util.SimpleHistogram;

/**
 * Traces how storage cursors are accessed, both which ways are mostly preferred (by reference or direct).
 * The focus is on cursors that spawn from the node cursor, because you reach nodes by reference always (well, except scan).
 * <ul>
 *     <li>node --> property</li>
 *     <li>node --> relationships</li>
 *     <li>relationship -> property</li>
 * </ul>
 */
public interface CursorAccessPatternTracer extends AutoCloseable {
    static CursorAccessPatternTracer decidedByFeatureToggle() {
        return FeatureToggles.flag(CursorAccessPatternTracer.class, "enabled", false)
                ? new TracingCursorAccessPatternTracer()
                : NO_TRACING;
    }

    ThreadAccess access();

    void clear();

    void printSummary();

    @Override
    void close();

    interface ThreadAccess {
        void registerNode(long nodeId);

        void registerNodeLabels();

        void registerNodeProperties(int numProperties);

        void registerNodeRelationships(long originNodeId, boolean forNeighbour);

        void registerRelationshipPropertiesDirect(int numProperties);

        void registerRelationshipPropertiesByReference(int numProperties);

        void registerRelationshipByReference(long relationshipId, boolean withMetaData);

        void registerRelationshipGroupRead(int numRelationships, boolean dense);

        void registerDenseNodeSeek();

        void registerRelationships(boolean xDread);

        void registerNumRelationshipsSkippedForSingleRelationshipIdLookup(int numRelationshipsSkipped);

        void registerSkipXDWhenNoLabels();
    }

    ThreadAccess EMPTY_ACCESS = new ThreadAccess() {
        @Override
        public void registerNode(long nodeId) {}

        @Override
        public void registerNodeLabels() {}

        @Override
        public void registerNodeProperties(int numProperties) {}

        @Override
        public void registerNodeRelationships(long originNodeId, boolean forNeighbour) {}

        @Override
        public void registerRelationshipPropertiesDirect(int numProperties) {}

        @Override
        public void registerRelationshipPropertiesByReference(int numProperties) {}

        @Override
        public void registerRelationshipByReference(long relationshipId, boolean withMetaData) {}

        @Override
        public void registerRelationshipGroupRead(int numRelationships, boolean dense) {}

        @Override
        public void registerDenseNodeSeek() {}

        @Override
        public void registerRelationships(boolean xDread) {}

        @Override
        public void registerNumRelationshipsSkippedForSingleRelationshipIdLookup(int numRelationshipsSkipped) {}

        @Override
        public void registerSkipXDWhenNoLabels() {}
    };

    CursorAccessPatternTracer NO_TRACING = new CursorAccessPatternTracer() {
        @Override
        public ThreadAccess access() {
            return EMPTY_ACCESS;
        }

        @Override
        public void clear() {}

        @Override
        public void printSummary() {}

        @Override
        public void close() {}
    };

    class TracingCursorAccessPatternTracer implements CursorAccessPatternTracer {
        final Collection<TracingThreadAccess> allTracers = new ConcurrentLinkedQueue<>();
        private final ThreadLocal<ThreadAccess> threadLocalAccess = ThreadLocal.withInitial(() -> {
            TracingThreadAccess access = new TracingThreadAccess();
            allTracers.add(access);
            return access;
        });
        private final boolean printSummaryOnClose;

        TracingCursorAccessPatternTracer() {
            this(true);
        }

        TracingCursorAccessPatternTracer(boolean printSummaryOnClose) {
            this.printSummaryOnClose = printSummaryOnClose;
        }

        @Override
        public ThreadAccess access() {
            return threadLocalAccess.get();
        }

        @Override
        public void clear() {
            allTracers.forEach(TracingThreadAccess::clear);
        }

        @Override
        public void printSummary() {
            System.out.printf(
                    "Summary of Block storage cursor access patterns (disable with %s):%n",
                    CursorAccessPatternTracer.class.getName() + ".enabled=false");
            printHistogram("Node -> property", a -> a.nodeProperties);
            print("Node -> relationships w/  neighbour", a -> a.nodeToRelationshipsWithNeighbour);
            print("Node -> relationships w/o neighbour", a -> a.nodeToRelationshipsWithoutNeighbour);
            printHistogram("Relationship -> property direct", a -> a.relationshipPropertiesDirect);
            printHistogram("Relationship -> property by reference", a -> a.relationshipPropertiesByReference);
            print("Relationship by reference w/  metadata", a -> a.relationshipByReferenceWithMetaData);
            print("Relationship by reference w/o metadata", a -> a.relationshipByReferenceWithoutMetaData);
            System.out.println("  Highest consecutive loads for same node: "
                    + allTracers.stream()
                            .mapToInt(a -> a.highestNumberOfConsecutiveNodeLoads)
                            .max()
                            .orElse(-1));
            System.out.println("  Highest consecutive accesses for same node: "
                    + allTracers.stream()
                            .mapToInt(a -> a.highestNumberOfConsecutiveNodeAccesses)
                            .max()
                            .orElse(-1));
            System.out.println("  Avg consecutive loads for same node: "
                    + (double) sum(a -> a.numberOfNodeLoads) / sum(a -> a.numberOfConsecutivelyDifferentNodeLoads));
            System.out.println("  Avg consecutive accesses for same node: "
                    + (double) sum(a -> a.numberOfAccesses) / sum(a -> a.numberOfConsecutivelyDifferentNodeLoads));

            // Relationship accesses
            System.out.printf(
                    "Relationship groups sparse histogram: %s%n",
                    combine(allTracers.stream().map(a -> a.relationshipGroupsSparse)));
            System.out.printf(
                    "Relationship groups dense histogram: %s%n",
                    combine(allTracers.stream().map(a -> a.relationshipGroupsDense)));
            System.out.printf(
                    "Number of X1->XD ref skipped for nodes w/o labels %d",
                    allTracers.stream()
                            .mapToLong(a -> a.numSkippedXdWhenNoLabels)
                            .sum());
        }

        @Override
        public void close() {
            if (printSummaryOnClose) {
                printSummary();
            }
        }

        long sum(ToLongFunction<TracingThreadAccess> valueGetter) {
            return allTracers.stream().mapToLong(valueGetter).sum();
        }

        private void print(String description, ToLongFunction<TracingThreadAccess> mapper) {
            long sum = allTracers.stream().mapToLong(mapper).sum();
            if (sum > 0) {
                System.out.printf("  %s: %d%n", description, sum);
            }
        }

        private void printHistogram(String description, Function<TracingThreadAccess, SimpleHistogram> mapper) {
            System.out.printf(
                    "  %s: %s%n", description, combine(allTracers.stream().map(mapper)));
        }
    }

    class TracingThreadAccess implements ThreadAccess {
        public static final int[] PROPERTIES_HISTO_LIMITS = {0, 1, 2, 3, 5, 7, 10};
        public static final int[] RELATIONSHIP_GROUPS_HISTO_LIMITS = {0, 1, 5, 10, 100};

        private long lastLoadedNodeId = NULL;
        private int numberOfLoadsForSameNode;
        private int numberOfAccessesForSameNode;
        private long numberOfNodeLoads;
        private long numberOfAccesses;
        private long numberOfConsecutivelyDifferentNodeLoads;
        private int highestNumberOfConsecutiveNodeLoads;
        private int highestNumberOfConsecutiveNodeAccesses;

        private final SimpleHistogram nodeProperties = new SimpleHistogram(PROPERTIES_HISTO_LIMITS);
        private long nodeToRelationshipsWithNeighbour;
        private long nodeToRelationshipsWithoutNeighbour;
        private final SimpleHistogram relationshipPropertiesDirect = new SimpleHistogram(PROPERTIES_HISTO_LIMITS);
        private final SimpleHistogram relationshipPropertiesByReference = new SimpleHistogram(PROPERTIES_HISTO_LIMITS);
        private long relationshipByReferenceWithoutMetaData;
        private long relationshipByReferenceWithMetaData;
        private final SimpleHistogram relationshipGroupsSparse = new SimpleHistogram(RELATIONSHIP_GROUPS_HISTO_LIMITS);
        private final SimpleHistogram relationshipGroupsDense = new SimpleHistogram(RELATIONSHIP_GROUPS_HISTO_LIMITS);
        private long denseNodeSeeks;
        private long relationshipsX1Loads;
        private long relationshipsXDLoads;
        private long numRelationshipsSkippedForSingleRelationshipIdLookup;
        private long lastNodeRelationshipsOriginNodeId;
        private long numSkippedXdWhenNoLabels;

        @Override
        public void registerNode(long nodeId) {
            if (nodeId != lastLoadedNodeId) {
                highestNumberOfConsecutiveNodeLoads =
                        max(highestNumberOfConsecutiveNodeLoads, numberOfLoadsForSameNode);
                highestNumberOfConsecutiveNodeAccesses =
                        max(highestNumberOfConsecutiveNodeAccesses, numberOfAccessesForSameNode);
                numberOfLoadsForSameNode = 0;
                numberOfAccessesForSameNode = 0;
                lastLoadedNodeId = nodeId;
                numberOfConsecutivelyDifferentNodeLoads++;
            }
            numberOfLoadsForSameNode++;
            numberOfAccessesForSameNode++;
            numberOfNodeLoads++;
            numberOfAccesses++;
        }

        @Override
        public void registerNodeLabels() {
            numberOfAccessesForSameNode++;
            numberOfAccesses++;
        }

        @Override
        public void registerNodeProperties(int numProperties) {
            numberOfAccessesForSameNode++;
            nodeProperties.register(numProperties);
            numberOfAccesses++;
        }

        @Override
        public void registerNodeRelationships(long originNodeId, boolean forNeighbour) {
            numberOfAccessesForSameNode++;
            if (forNeighbour) {
                nodeToRelationshipsWithNeighbour++;
            } else {
                nodeToRelationshipsWithoutNeighbour++;
            }
            numberOfAccesses++;
            this.lastNodeRelationshipsOriginNodeId = originNodeId;
        }

        @Override
        public void registerRelationshipPropertiesDirect(int numProperties) {
            relationshipPropertiesDirect.register(numProperties);
            numberOfAccesses++;
        }

        @Override
        public void registerRelationshipPropertiesByReference(int numProperties) {
            relationshipPropertiesByReference.register(numProperties);
            numberOfAccesses++;
        }

        @Override
        public void registerRelationshipByReference(long relationshipId, boolean withMetaData) {
            if (withMetaData) {
                relationshipByReferenceWithMetaData++;
            } else {
                relationshipByReferenceWithoutMetaData++;
            }
            numberOfAccesses++;
        }

        @Override
        public void registerRelationshipGroupRead(int numRelationships, boolean dense) {
            SimpleHistogram histo = dense ? relationshipGroupsDense : relationshipGroupsSparse;
            histo.register(numRelationships);
        }

        @Override
        public void registerDenseNodeSeek() {
            denseNodeSeeks++;
        }

        @Override
        public void registerRelationships(boolean xDread) {
            relationshipsX1Loads++;
            if (xDread) {
                relationshipsXDLoads++;
            }
        }

        @Override
        public void registerNumRelationshipsSkippedForSingleRelationshipIdLookup(int numRelationshipsSkipped) {
            numRelationshipsSkippedForSingleRelationshipIdLookup += numRelationshipsSkipped;
        }

        @Override
        public void registerSkipXDWhenNoLabels() {
            numSkippedXdWhenNoLabels++;
        }

        public long getNodeLoads() {
            return numberOfNodeLoads;
        }

        public long getDenseNodeSeeks() {
            return denseNodeSeeks;
        }

        public long getRelationshipsRecordX1Loads() {
            return relationshipsX1Loads;
        }

        public long getRelationshipsRecordXDLoads() {
            return relationshipsXDLoads;
        }

        public long getNumRelationshipsSkippedForSingleRelationshipIdLookup() {
            return numRelationshipsSkippedForSingleRelationshipIdLookup;
        }

        public long getLastNodeRelationshipsOriginNodeId() {
            return lastNodeRelationshipsOriginNodeId;
        }

        public long getNumSkippedXdWhenNoLabels() {
            return numSkippedXdWhenNoLabels;
        }

        void clear() {
            lastLoadedNodeId = NULL;
            numberOfAccessesForSameNode = 0;
            numberOfLoadsForSameNode = 0;
            numberOfNodeLoads = 0;
            numberOfAccesses++;
            numberOfConsecutivelyDifferentNodeLoads = 0;
            highestNumberOfConsecutiveNodeLoads = 0;
            highestNumberOfConsecutiveNodeAccesses = 0;
            nodeProperties.clear();
            nodeToRelationshipsWithNeighbour = 0;
            nodeToRelationshipsWithoutNeighbour = 0;
            relationshipPropertiesDirect.clear();
            relationshipPropertiesByReference.clear();
            relationshipByReferenceWithMetaData = 0;
            relationshipByReferenceWithoutMetaData = 0;
            relationshipGroupsSparse.clear();
            relationshipGroupsDense.clear();
            denseNodeSeeks = 0;
            relationshipsX1Loads = 0;
            relationshipsXDLoads = 0;
            numRelationshipsSkippedForSingleRelationshipIdLookup = 0;
            lastNodeRelationshipsOriginNodeId = NULL;
            numSkippedXdWhenNoLabels = 0;
        }
    }
}
