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
import static org.neo4j.common.EntityType.NODE;
import static org.neo4j.common.EntityType.RELATIONSHIP;
import static org.neo4j.io.ByteUnit.bytesToString;
import static org.neo4j.io.pagecache.context.CursorContext.NULL_CONTEXT;
import static org.neo4j.storageengine.api.PropertySelection.ALL_PROPERTIES;

import java.io.PrintStream;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.function.Function;
import org.neo4j.common.EntityType;
import org.neo4j.internal.blockformat.MutableProperties.PropertiesIterator;
import org.neo4j.internal.blockformat.PropertyValueFormat.BigPropertyReadPointerValue;
import org.neo4j.internal.blockformat.PropertyValueFormat.ReadPointerValue;
import org.neo4j.internal.blockformat.PropertyValueFormat.VectorPointerArrayReadValue;
import org.neo4j.internal.blockformat.PropertyValueFormat.VectorReadPointerValue;
import org.neo4j.internal.blockformat.dense.DenseStoreStats;
import org.neo4j.internal.helpers.progress.ProgressListener;
import org.neo4j.internal.helpers.progress.ProgressMonitorFactory;
import org.neo4j.memory.EmptyMemoryTracker;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.storageengine.api.RelationshipDirection;
import org.neo4j.storageengine.api.cursor.StoreCursors;
import org.neo4j.util.SimpleHistogram;

public class BlockStatistics {
    private final Stores stores;
    private final MemoryTracker memoryTracker;

    public BlockStatistics(Stores stores, MemoryTracker memoryTracker) {
        this.stores = stores;
        this.memoryTracker = memoryTracker;
    }

    public void print(PrintStream out) {
        ProgressMonitorFactory progressMonitor = ProgressMonitorFactory.textual(out, false, 20, 1, 1);
        Stats nodeStats = gatherNodeStats(progressMonitor);
        Stats relationshipStats = gatherRelationshipStats(progressMonitor);
        DenseStoreStats denseStats = stores.denseStore.gatherStats(
                progressMonitor, Runtime.getRuntime().availableProcessors(), relationshipStats.numHasDense);
        long numVectorStores = stores.vectorStores.numVectorStores();

        printHeadLine(out, "Token stats");
        out.printf("  Number of label tokens: %d%n", stores.labelTokenStore.getHighId());
        out.printf("  Number of property key tokens: %d%n", stores.propertyKeyTokenStore.getHighId());
        out.printf("  Number of relationship type tokens: %d%n", stores.relationshipTypeTokenStore.getHighId());

        printHeadLine(out, "Vector stats");
        out.printf("  Number of vector stores: %d%n", numVectorStores);

        printHeadLine(out, "Node stats");
        printStats(nodeStats, out);
        printHeadLine(out, "Relationship stats");
        printStats(relationshipStats, out);
        out.printf("  Number of mapped relationship ids: %d%n", stores.relationshipIdMapStore.getHighId());

        printHeadLine(out, "Dense relationship store stats");
        out.printf("  Total dense store file size: %s%n", bytesToString(denseStats.totalTreeByteSize()));
        out.printf("  Effective dense store data size: %s%n", bytesToString(denseStats.effectiveByteSize()));
        out.printf(
                "  Relative relationship/properties data size: %.2f%%/%.2f%%%n",
                percent(denseStats.effectiveKeyByteSize(), denseStats.effectiveByteSize()),
                percent(denseStats.effectiveValueByteSize(), denseStats.effectiveByteSize()));
        out.printf("  Number of dense nodes: %d%n", denseStats.numberOfNodes());
        out.printf(
                "  Avg effective size per dense node: %.2f%n",
                zeroSafeDiv(denseStats.effectiveByteSize(), denseStats.numberOfNodes()));
        out.printf(
                "  Avg effective size per relationship: %.2f%n",
                zeroSafeDiv(denseStats.effectiveByteSize(), denseStats.numberOfRelationships()));
        out.printf(
                "  Avg total size per dense node: %.2f%n",
                zeroSafeDiv(denseStats.totalTreeByteSize(), denseStats.numberOfNodes()));
        printHistogram(denseStats.relationshipsPerNode(), "Number of dense relationships per node", out);
        printHistogram(
                denseStats.relationshipsPerNodeAndType(), "Number of dense relationships per node and type", out);
        printHistogram(denseStats.relationshipTypesPerNode(), "Number of dense relationship types per node", out);
    }

    private void printHeadLine(PrintStream out, String description) {
        out.printf("%n===========================%n%s%n===========================%n%n", description);
    }

    public Stats gatherNodeStats(ProgressMonitorFactory progressMonitor) {
        return gatherNodeStats(0, stores.x1Store.getHighId(), progressMonitor);
    }

    public Stats gatherNodeStats(long fromNodeId, long toNodeId, ProgressMonitorFactory progressMonitor) {
        return collectStoreStatsInParallel(
                stores.dynamicNodeStore,
                this::collectNodeStoreStats,
                "Collecting node store stats",
                progressMonitor,
                fromNodeId,
                toNodeId);
    }

    public Stats gatherRelationshipStats(ProgressMonitorFactory progressMonitor) {
        return gatherRelationshipStats(0, stores.x1Store.getHighId(), progressMonitor);
    }

    public Stats gatherRelationshipStats(long fromNodeId, long toNodeId, ProgressMonitorFactory progressMonitor) {
        return collectStoreStatsInParallel(
                stores.dynamicRelationshipStore,
                this::collectRelationshipsStoreStats,
                "Collecting relationship store stats",
                progressMonitor,
                fromNodeId,
                toNodeId);
    }

    private Stats collectNodeStoreStats(long fromId, long toId, ProgressListener progress) {
        return collectStoreStats(
                stores.dynamicNodeStore, stores.x1Store.node, fromId, toId, NodeStatisticsVisitor::new, progress);
    }

    private Stats collectRelationshipsStoreStats(long fromId, long toId, ProgressListener progress) {
        return collectStoreStats(
                stores.dynamicRelationshipStore,
                stores.x1Store.relationships,
                fromId,
                toId,
                RelationshipsStatisticsVisitor::new,
                progress);
    }

    private Stats collectStoreStatsInParallel(
            DynamicStore dynamicStore,
            Collector collector,
            String progressDescription,
            ProgressMonitorFactory progressMonitor,
            long fromNodeId,
            long toNodeId) {
        var numberOfIds = toNodeId - fromNodeId;
        try (var progress = progressMonitor.singlePart(progressDescription, numberOfIds)) {
            Collection<Callable<Stats>> tasks = new ArrayList<>();
            int threads = Runtime.getRuntime().availableProcessors();
            int numTasks = threads * 10;
            long idsPerTask = Math.max(100, ceilDiv(numberOfIds, numTasks));
            long prevToId = fromNodeId;
            for (int i = 0; i < numTasks && prevToId < toNodeId; i++) {
                long fromId = prevToId;
                long toId = Math.min(fromId + idsPerTask, toNodeId);
                tasks.add(() -> collector.collect(fromId, toId, progress));
                prevToId = toId;
            }

            Iterator<Stats> stats = runTasksInParallel(tasks, threads).iterator();
            if (!stats.hasNext()) {
                return new Stats(dynamicStore.recordUnitSize, dynamicStore.maxUnitsPerRecord);
            }
            Stats all = stats.next();
            stats.forEachRemaining(all::addFrom);
            all.unusedX1Records = numberOfIds - all.usedX1Records;
            all.unusedXDRecords = dynamicStore.getHighId() - all.usedXDRecords;
            return all;
        }
    }

    private Stats collectStoreStats(
            DynamicStore dynamicStore,
            SharedStore.Accessor accessor,
            long fromId,
            long toId,
            Function<X1Record, StatisticsVisitor> dataCreator,
            ProgressListener globalProgress) {
        var stats = new Stats(dynamicStore.recordUnitSize, dynamicStore.maxIdSize());
        var x1Record = accessor.newRecord();

        try (var storeCursors = new BlockCachedStoreCursors(stores, NULL_CONTEXT);
                var progress = globalProgress.threadLocalReporter()) {
            for (var id = fromId; id < toId; id++) {
                if (accessor.read(storeCursors, x1Record, id) && x1Record.inUse()) {
                    stats.usedX1Records++;
                    StatisticsVisitor visitor = dataCreator.apply(x1Record);
                    visitor.collectStatistics(stats, stores, storeCursors);
                }
                progress.add(1);
            }
        }
        return stats;
    }

    private static void printStats(Stats stats, PrintStream out) {
        long numEntities = stats.usedX1Records;
        long numDynamicEntities = stats.numHasDynamic;
        long numX1OnlyEntities = numEntities - numDynamicEntities;

        out.printf("  Percentage of entities that are X1-only: %.2f%n", percent(numX1OnlyEntities, numEntities));
        out.printf("  Number of x1 records %d, number of xd records: %d", numEntities, numDynamicEntities);
        out.printf(
                "  Average num IDs per dynamic record: %.2f%n", zeroSafeDiv(stats.usedXDRecords, numDynamicEntities));

        var totalOccupied = stats.x1Occupied.totalCount() + stats.xDOccupied.totalCount();
        var totalVacantInUsedRecords = stats.x1Waste.totalCount() + stats.xDWaste.totalCount();
        printHistogram(stats.x1Occupied, "X1 occupied bytes", out);
        printHistogram(stats.x1Waste, "X1 wasted bytes", out);
        printHistogram(stats.xDOccupied, "XD occupied bytes", out);
        printHistogram(stats.xDWaste, "XD wasted bytes", out);
        out.printf(
                "  Average wasted X-record bytes per node %.2f%n",
                zeroSafeDiv(totalVacantInUsedRecords, stats.usedX1Records));
        out.printf(
                "  Occupied/wasted bytes in used records %s/%s (%.2f%%)%n",
                bytesToString(totalOccupied),
                bytesToString(totalVacantInUsedRecords),
                percent(totalOccupied, totalOccupied + totalVacantInUsedRecords));

        printHistogram(stats.labelsDataSizes, "Node labels data size", out);
        printHistogram(stats.labelsCounts, "Node labels count", out);
        printHistogram(stats.propertiesDataSizes, "Properties data size", out);
        printHistogram(stats.propertiesCounts, "Properties count", out);
        printHistogram(stats.relationshipsDataSizes, "Relationships data size", out);
        printHistogram(stats.relationshipsCounts, "Relationship count", out);
        printHistogram(stats.relationshipsTypes, "Relationship types", out);
        printHistogram(stats.xDRecordIdSizes, "Dynamic ID-sizes", out);
        printHistogram(stats.numBigValues, "Number of big values", out);
        printHistogram(stats.bigValueSizes, "Byte size of big values", out);
        printHistogram(stats.numLoopsPerType, "Number of loops per type", out);
        printHistogram(stats.numVectorProperties, "Number of vector properties", out);
        printHistogram(stats.vectorPropertySizes, "Byte size of vector properties", out);
        printHistogram(stats.vectorPropertyDimensions, "Dimensions of vector properties", out);
        printHistogram(stats.hugeLabelsCounts, "Huge node labels", out);
        printHistogram(stats.hugePropertiesCounts, "Huge entity properties", out);
        out.printf(
                "  Used/unused records in X1: %d/%d (%.2f%%)%n",
                stats.usedX1Records,
                stats.unusedX1Records,
                percent(stats.usedX1Records, stats.usedX1Records + stats.unusedX1Records));
        out.printf(
                "  Used/unused records in XD: %d/%d (%.2f%%)%n",
                stats.usedXDRecords,
                stats.unusedXDRecords,
                percent(stats.usedXDRecords, stats.usedXDRecords + stats.unusedXDRecords));
        if (stats.numHasDense > 0) {
            out.printf(
                    "  Number of nodes with dense relationships:%d (%.2f%%)%n",
                    stats.numHasDense, percent(stats.numHasDense, stats.usedX1Records));
        }
    }

    private static void printHistogram(SimpleHistogram histogram, String description, PrintStream out) {
        if (histogram.totalCount() > 0) {
            out.printf("  %s: %s%n", description, histogram);
        }
    }

    static double percent(long part, long whole) {
        return zeroSafeDiv(100D * part, whole);
    }

    static double zeroSafeDiv(double part, double whole) {
        return whole == 0 ? whole : part / whole;
    }

    static <T> List<T> runTasksInParallel(Collection<Callable<T>> storeDistributionTasks, int numberOfThreads) {
        if (storeDistributionTasks.isEmpty()) {
            return Collections.emptyList();
        }

        try (var executorService = Executors.newFixedThreadPool(numberOfThreads)) {
            var futures = executorService.invokeAll(storeDistributionTasks);
            List<T> result = new ArrayList<>();
            for (var future : futures) {
                result.add(future.get());
            }
            return result;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException(e);
        } catch (ExecutionException e) {
            throw new RuntimeException(e.getCause());
        }
    }

    private static int[] ints(int fromInclusive, int toInclusive) {
        int length = toInclusive - fromInclusive + 1;
        int[] result = new int[length];
        for (int i = 0; i < length; i++) {
            result[i] = fromInclusive + i;
        }
        return result;
    }

    public static class Stats {
        private final int xDRecordUnitSize;
        private long usedX1Records;
        private long usedXDRecords;
        private long unusedX1Records;
        private long unusedXDRecords;
        private long numHasDynamic;

        // For relationships
        private long numHasDense;

        private final SimpleHistogram labelsDataSizes;
        private final SimpleHistogram labelsCounts;
        private final SimpleHistogram propertiesDataSizes;
        private final SimpleHistogram propertiesCounts;
        private final SimpleHistogram relationshipsDataSizes;
        private final SimpleHistogram relationshipsCounts;
        private final SimpleHistogram relationshipsTypes;
        private final SimpleHistogram xDRecordIdSizes;
        private final SimpleHistogram x1Waste;
        private final SimpleHistogram xDWaste;
        private final SimpleHistogram x1Occupied;
        private final SimpleHistogram xDOccupied;
        private final SimpleHistogram numBigValues;
        private final SimpleHistogram bigValueSizes;
        private final SimpleHistogram numLoopsPerType;
        private final SimpleHistogram numVectorProperties;
        private final SimpleHistogram vectorPropertySizes;
        private final SimpleHistogram vectorPropertyDimensions;
        private final SimpleHistogram hugeLabelsCounts;
        private final SimpleHistogram hugePropertiesCounts;

        Stats(int xDRecordUnitSize, int xDMaxNumUnits) {
            this.xDRecordUnitSize = xDRecordUnitSize;
            this.labelsDataSizes = new SimpleHistogram(0, 5, 10, 20);
            this.labelsCounts = new SimpleHistogram(0, 1, 2, 3, 4, 5, 10, 20);
            this.propertiesDataSizes = new SimpleHistogram(0, 10, 25, 50, 75, 100, 150, 200, 400, 800, 1600);
            this.propertiesCounts = new SimpleHistogram(0, 1, 2, 5, 10, 20);
            this.relationshipsDataSizes = new SimpleHistogram(0, 20, 50, 100, 200, 400, 800, 1600, 3200, 6400);
            this.relationshipsCounts = new SimpleHistogram(0, 1, 2, 5, 10, 20, 50, 100, 200, 400);
            this.relationshipsTypes = new SimpleHistogram(0, 1, 2, 3, 4, 5, 10, 20, 50, 400);
            this.xDRecordIdSizes = new SimpleHistogram(ints(1, xDMaxNumUnits));
            this.x1Waste = new SimpleHistogram(0, 5, 10, 30, 50);
            this.xDWaste = new SimpleHistogram(0, 5, 10, 50, 75, 100, 150, 200, 400, 600, 800);
            this.x1Occupied = new SimpleHistogram(0, 5, 10, 30, 50);
            this.xDOccupied = new SimpleHistogram(0, 5, 10, 50, 75, 100, 150, 200, 400, 600, 800);
            this.numBigValues = new SimpleHistogram(0, 1, 2, 3, 4, 5, 10, 15, 20, 40, 75, 100);
            this.bigValueSizes =
                    new SimpleHistogram(5, 10, 20, 30, 40, 50, 60, 70, 80, 90, 100, 150, 200, 300, 500, 1_000, 2_000);
            this.numLoopsPerType = new SimpleHistogram(0, 1, 2, 5, 10, 20, 50, 100);
            this.numVectorProperties = new SimpleHistogram(0, 1, 2, 3, 4, 5, 10, 15, 20, 40, 75, 100);
            this.vectorPropertySizes =
                    new SimpleHistogram(768, 1024, 1536, 2048, 3072, 4096, 6144, 8192, 12288, 16384, 24576, 32768);
            this.vectorPropertyDimensions = new SimpleHistogram(768, 1024, 1536, 3072, 4096);
            this.hugeLabelsCounts = new SimpleHistogram(
                    1, 2, 5, 10, 20, 50, 100, 200, 500, 1_000, 2_000, 5_000, 10_000, 20_000, 50_000, 100_000);
            this.hugePropertiesCounts = new SimpleHistogram(
                    1, 2, 5, 10, 20, 50, 100, 200, 500, 1_000, 2_000, 5_000, 10_000, 20_000, 50_000, 100_000);
        }

        void addFrom(Stats other) {
            usedX1Records += other.usedX1Records;
            usedXDRecords += other.usedXDRecords;
            unusedX1Records += other.unusedX1Records;
            unusedXDRecords += other.unusedXDRecords;
            numHasDynamic += other.numHasDynamic;
            numHasDense += other.numHasDense;

            labelsDataSizes.addFrom(other.labelsDataSizes);
            labelsCounts.addFrom(other.labelsCounts);
            propertiesDataSizes.addFrom(other.propertiesDataSizes);
            propertiesCounts.addFrom(other.propertiesCounts);
            relationshipsDataSizes.addFrom(other.relationshipsDataSizes);
            relationshipsCounts.addFrom(other.relationshipsCounts);
            relationshipsTypes.addFrom(other.relationshipsTypes);
            xDRecordIdSizes.addFrom(other.xDRecordIdSizes);
            x1Waste.addFrom(other.x1Waste);
            xDWaste.addFrom(other.xDWaste);
            x1Occupied.addFrom(other.x1Occupied);
            xDOccupied.addFrom(other.xDOccupied);
            numBigValues.addFrom(other.numBigValues);
            bigValueSizes.addFrom(other.bigValueSizes);
            numLoopsPerType.addFrom(other.numLoopsPerType);
            numVectorProperties.addFrom(other.numVectorProperties);
            vectorPropertySizes.addFrom(other.vectorPropertySizes);
            vectorPropertyDimensions.addFrom(other.vectorPropertyDimensions);
            hugeLabelsCounts.addFrom(other.hugeLabelsCounts);
            hugePropertiesCounts.addFrom(other.hugePropertiesCounts);
        }

        public long usedX1Records() {
            return usedX1Records;
        }

        public long usedXDRecords() {
            return usedXDRecords;
        }

        public long unusedX1Records() {
            return unusedX1Records;
        }

        public long unusedXDRecords() {
            return unusedXDRecords;
        }

        public long numHasDynamic() {
            return numHasDynamic;
        }

        public long numHasDense() {
            return numHasDense;
        }

        public SimpleHistogram sparseRelationshipsCounts() {
            return relationshipsCounts;
        }

        public SimpleHistogram propertiesCounts() {
            return propertiesCounts;
        }

        public SimpleHistogram propertiesDataSizes() {
            return propertiesDataSizes;
        }

        public SimpleHistogram bigValuesSizes() {
            return bigValueSizes;
        }

        public SimpleHistogram nodeLabelCounts() {
            return labelsCounts;
        }
    }

    abstract static class StatisticsVisitor {
        private final TrackedReusableBlockByteBuffer reusedBigValueBuffer =
                new TrackedReusableBlockByteBuffer(EmptyMemoryTracker.INSTANCE);

        abstract void collectStatistics(Stats stats, Stores stores, StoreCursors cursors);

        protected void registerXdStats(Stats stats, DynamicRecord xd) {
            if (xd != null) {
                stats.usedXDRecords += xd.idSize;
                stats.xDRecordIdSizes.register(xd.idSize);
                stats.numHasDynamic++;
                stats.xDOccupied.register(xd.data.limit());
                stats.xDWaste.register((stats.xDRecordUnitSize * xd.idSize) - xd.data.position());
            }
        }

        protected void registerPropertyStats(
                long ownerId,
                EntityType ownerType,
                BlockByteBuffer propertiesBuffer,
                BigPropertyValueStore bigValueStore,
                VectorStoreHolder vectorStores,
                StoreCursors cursors,
                Stats stats) {
            if (propertiesBuffer == null) {
                stats.propertiesCounts.register(0);
                stats.propertiesDataSizes.register(0);
                return;
            }

            stats.propertiesDataSizes.register(propertiesBuffer.remaining());
            var propertiesIterator = MutableProperties.iterateProperties(propertiesBuffer);
            registerPropertyStats(
                    ownerId,
                    ownerType,
                    propertiesIterator,
                    bigValueStore,
                    vectorStores,
                    cursors,
                    stats,
                    stats.propertiesCounts);
        }

        protected void registerPropertyStats(
                long ownerId,
                EntityType ownerType,
                PropertiesIterator propertiesIterator,
                BigPropertyValueStore bigValueStore,
                VectorStoreHolder vectorStores,
                StoreCursors cursors,
                Stats stats,
                SimpleHistogram propertiesCounts) {
            int numberOfBigValues = 0;
            int numberOfVectorProperties = 0;
            int numberOfProperties = 0;
            while (propertiesIterator.next()) {
                numberOfProperties++;
                var buf = propertiesIterator.valueBuffer();
                if (PropertyValueFormat.isPointerValue(buf)) {
                    final var pointer = (ReadPointerValue) PropertyValueFormat.read(
                            ownerId, ownerType, buf, bigValueStore, vectorStores, cursors, reusedBigValueBuffer);
                    switch (pointer) {
                        case BigPropertyReadPointerValue bigPointer -> {
                            stats.bigValueSizes.register(bigPointer.valueSizeInBytes());
                            numberOfBigValues++;
                        }
                        case VectorReadPointerValue vectorPointer -> {
                            stats.vectorPropertySizes.register(vectorPointer.valueSizeInBytes());
                            stats.vectorPropertyDimensions.register(
                                    vectorPointer.idType().dimensions());
                            numberOfVectorProperties++;
                        }
                        case VectorPointerArrayReadValue ignored -> {
                            // This will actually never be the case
                            throw new IllegalStateException("Unexpected vector pointer array");
                        }
                    }
                }
            }
            propertiesCounts.register(numberOfProperties);
            stats.numBigValues.register(numberOfBigValues);
            stats.numVectorProperties.register(numberOfVectorProperties);
        }

        protected void registerHugePropertiesStats(
                Stats stats, Stores stores, StoreCursors cursors, long entityId, EntityType entityType) {
            try (var buffer = new TrackedReusableBlockByteBuffer(EmptyMemoryTracker.INSTANCE)) {
                var properties = stores.hugeEntityStore.readProperties(
                        entityId, entityType, ALL_PROPERTIES, cursors, NULL_CONTEXT, true, buffer);
                List<X1XdCommand.HugeEntityProperty> hugeProperties = new ArrayList<>();
                for (int i = 0; i < properties.keys().length; i++) {
                    BlockByteBuffer[] rawBuffer = properties.rawValues();
                    byte[] rawValue = Arrays.copyOfRange(
                            rawBuffer[i].array(),
                            rawBuffer[i].arrayOffset(),
                            rawBuffer[i].arrayOffset() + rawBuffer[i].limit());
                    hugeProperties.add(new X1XdCommand.HugeEntityProperty(
                            entityId, properties.keys()[i], null, rawValue));
                }
                registerPropertyStats(
                        entityId,
                        entityType,
                        new MutableProperties.HugeEntityPropertiesIterator(
                                hugeProperties, X1XdCommand.HugeEntityProperty::afterValue),
                        stores.bigPropertyValueStore,
                        stores.vectorStores,
                        cursors,
                        stats,
                        stats.hugePropertiesCounts);
            }
        }
    }

    private class NodeStatisticsVisitor extends StatisticsVisitor {
        private final NodeFormat.Reader reader;
        private final long nodeId;

        NodeStatisticsVisitor(X1Record x1) {
            this.nodeId = x1.id();
            reader = new NodeFormat.Reader(x1);
        }

        @Override
        public void collectStatistics(Stats stats, Stores stores, StoreCursors cursors) {
            reader.ensureXdLoaded(stores.dynamicNodeStore, cursors, memoryTracker);
            registerXdStats(stats, reader.xd);
            var labelsBuffer = reader.labelsBuffer();
            int numLabels = 0;
            if (labelsBuffer != null) {
                stats.labelsDataSizes.register(labelsBuffer.limit());
                var labelsReader = new LabelsFormat.Reader();
                numLabels = labelsReader.initialize(labelsBuffer, labelsBuffer.limit());
            }
            stats.labelsCounts.register(numLabels);
            registerPropertyStats(
                    nodeId,
                    NODE,
                    reader.propertiesBuffer(),
                    stores.bigPropertyValueStore,
                    stores.vectorStores,
                    cursors,
                    stats);

            if (reader.hasHugeLabels) {
                numLabels = stores.hugeEntityStore.readNodeLabels(nodeId, NULL_CONTEXT).length;
                stats.hugeLabelsCounts.register(numLabels);
            }
            if (reader.hasHugeProperties) {
                registerHugePropertiesStats(stats, stores, cursors, nodeId, NODE);
            }
        }
    }

    private class RelationshipsStatisticsVisitor extends StatisticsVisitor {
        private final X1Record x1;

        RelationshipsStatisticsVisitor(X1Record x1) {
            this.x1 = x1;
        }

        @Override
        public void collectStatistics(Stats stats, Stores stores, StoreCursors cursors) {
            var recordReader = NodeRelsFormat.reader(stores.recordSizes);
            recordReader.initialize(x1);
            recordReader.ensureXdLoaded(stores.dynamicRelationshipStore, cursors, memoryTracker);
            registerXdStats(stats, recordReader.xd);
            stats.numHasDense += recordReader.getDenseTypesFilter() != null ? 1 : 0;

            // Calculate stats for sparse relationships
            var sparseBuffer = recordReader.getSparseTypesBufferFromLoaded();
            sparseBuffer = sparseBuffer != null ? sparseBuffer : BlockByteBuffer.allocate(0); // Buffer might be null
            int sparseRelsSize = sparseBuffer.limit() - sparseBuffer.position();
            stats.relationshipsDataSizes.register(sparseRelsSize);
            var sparseReader = new SparseRelationshipsFormat.Reader();
            sparseReader.initialize(sparseBuffer, x1.id(), sparseRelsSize);
            int numSparseRels = 0;
            int numSparseTypes = 0;
            while (sparseReader.nextGroup()) {
                int numLoops = 0;
                numSparseTypes++;
                while (sparseReader.nextRelationship()) {
                    numSparseRels++;
                    long relationshipId = sparseReader.relationshipId;
                    registerPropertyStats(
                            relationshipId,
                            EntityType.RELATIONSHIP,
                            sparseReader.currentPropertiesBuffer(),
                            stores.bigPropertyValueStore,
                            stores.vectorStores,
                            cursors,
                            stats);
                    if (sparseReader.currentPropertiesOffloaded()) {
                        registerHugePropertiesStats(stats, stores, cursors, relationshipId, RELATIONSHIP);
                    }
                    if (sparseReader.currentDirection() == RelationshipDirection.LOOP) {
                        numLoops++;
                    }
                }
                stats.numLoopsPerType.register(numLoops);
            }
            stats.relationshipsCounts.register(numSparseRels);
            stats.relationshipsTypes.register(numSparseTypes);
        }
    }

    @FunctionalInterface
    private interface Collector {
        Stats collect(long fromId, long toId, ProgressListener progress);
    }
}
