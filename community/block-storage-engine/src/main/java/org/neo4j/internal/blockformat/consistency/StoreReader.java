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

import static java.lang.Math.toIntExact;
import static org.eclipse.collections.impl.tuple.primitive.PrimitiveTuples.pair;
import static org.neo4j.internal.blockformat.BlockConstants.NULL;
import static org.neo4j.internal.blockformat.consistency.BlockConsistencyChecker.checkConsistencyCheckable;
import static org.neo4j.internal.helpers.collection.LongRange.range;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.IntConsumer;
import java.util.function.Supplier;
import org.apache.commons.lang3.mutable.MutableInt;
import org.apache.commons.lang3.mutable.MutableLong;
import org.eclipse.collections.api.factory.primitive.IntLists;
import org.eclipse.collections.api.factory.primitive.LongSets;
import org.eclipse.collections.api.list.primitive.IntList;
import org.eclipse.collections.api.list.primitive.MutableIntList;
import org.eclipse.collections.api.map.primitive.IntObjectMap;
import org.eclipse.collections.api.map.primitive.MutableIntObjectMap;
import org.eclipse.collections.api.set.primitive.MutableLongSet;
import org.eclipse.collections.api.tuple.primitive.IntObjectPair;
import org.eclipse.collections.impl.factory.primitive.IntObjectMaps;
import org.eclipse.collections.impl.factory.primitive.IntSets;
import org.neo4j.consistency.checking.ConsistencyCheckIncompleteException;
import org.neo4j.consistency.checking.ConsistencyCheckMonitor;
import org.neo4j.graphdb.Direction;
import org.neo4j.index.internal.gbptree.DataTreeNotFoundException;
import org.neo4j.internal.blockformat.BlockByteBuffer;
import org.neo4j.internal.blockformat.BlockCachedStoreCursors;
import org.neo4j.internal.blockformat.DynamicRecord;
import org.neo4j.internal.blockformat.DynamicStore;
import org.neo4j.internal.blockformat.LabelsFormat;
import org.neo4j.internal.blockformat.MutableProperties;
import org.neo4j.internal.blockformat.NodeFormat;
import org.neo4j.internal.blockformat.NodeRelsFormat;
import org.neo4j.internal.blockformat.PropertyValueFormat;
import org.neo4j.internal.blockformat.RelationshipIdMapRecord;
import org.neo4j.internal.blockformat.RelationshipTypeBloomFilter;
import org.neo4j.internal.blockformat.SharedStore;
import org.neo4j.internal.blockformat.SparseRelationshipsFormat;
import org.neo4j.internal.blockformat.TrackedReusableBlockByteBuffer;
import org.neo4j.internal.blockformat.X1Record;
import org.neo4j.internal.blockformat.consistency.BlockConsistencyChecker.Context;
import org.neo4j.internal.blockformat.consistency.BlockConsistencyChecker.ContextTag;
import org.neo4j.internal.blockformat.consistency.BlockConsistencyChecker.EntityType;
import org.neo4j.internal.blockformat.consistency.BlockConsistencyChecker.InconsistencyType;
import org.neo4j.internal.blockformat.consistency.BlockConsistencyChecker.SimpleStatistics;
import org.neo4j.internal.blockformat.consistency.BlockConsistencyChecker.StoreType;
import org.neo4j.internal.blockformat.consistency.BlockConsistencyChecker.TokenType;
import org.neo4j.internal.blockformat.dense.DenseRelationshipStore;
import org.neo4j.internal.blockformat.huge.HugeEntityStore;
import org.neo4j.internal.helpers.progress.ProgressListener;
import org.neo4j.internal.helpers.progress.ProgressMonitorFactory;
import org.neo4j.io.IOUtils;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.storageengine.api.Degrees;
import org.neo4j.storageengine.api.PropertySelection;
import org.neo4j.storageengine.api.RelationshipDirection;
import org.neo4j.storageengine.api.cursor.StoreCursors;
import org.neo4j.values.storable.Value;

class StoreReader {
    private static final int DENSE_NODE_BATCH_SIZE = 100;

    private final Context context;
    private final List<Visitor> visitors = new ArrayList<>();
    // Updated in readX1XD and used for progress reporting in readDense
    private final AtomicLong numDenseNodes = new AtomicLong();
    private final AtomicLong numObservedHugeNodes = new AtomicLong();
    private final AtomicLong numObservedHugeRelationships = new AtomicLong();

    StoreReader(Context context) {
        this.context = context;
    }

    void readStores() throws ConsistencyCheckIncompleteException {
        reset();

        // Let's start with checking structure of huge entities, as it is read eagerly when finding huge nodes/rels data
        // report progress on this one? It could be fairly large
        checkConsistencyCheckable(
                InconsistencyType.HUGE_ENTITY_STORE,
                context.stores.hugeEntityStore,
                context,
                ProgressMonitorFactory.NONE);

        // X1/XD
        var globalEntityStatistics = new MutableEntityStatistics();
        var x1XdTag = ContextTag.STORE_READER_X1XD;
        try (var progress = context.createProgressMonitorFor(x1XdTag, context.x1HighId)) {
            var partitions = context.parallelExecution.partition(
                    range(0, context.x1HighId),
                    (from, to, last) -> () -> readX1XD(from, to, progress, globalEntityStatistics));
            context.parallelExecution.run(x1XdTag, partitions);
        }

        // Dense
        var denseTag = ContextTag.STORE_READER_DENSE;
        var overallDenseProgressResolution = 1_000;
        try (var progressMonitor = context.createProgressMonitorFor(denseTag, overallDenseProgressResolution);
                var readProgress = ProgressMonitorFactory.mapped(progressMonitor, overallDenseProgressResolution / 2)
                        .singlePart("Read dense", numDenseNodes.get());
                var executor = context.parallelExecution.executor(denseTag);
                var cursorContext = context.createCursorContextFor(denseTag)) {
            // Check structure
            checkConsistencyCheckable(
                    InconsistencyType.DENSE_RELATIONSHIP_STORE,
                    context.stores.denseStore,
                    context,
                    ProgressMonitorFactory.mapped(progressMonitor, overallDenseProgressResolution / 2));

            // Check contents
            var numDenseNodes = this.numDenseNodes.get();
            var numDenseNodesSubmitted = new MutableLong();
            var smallBatchesThreshold = numDenseNodes * 0.9;
            context.stores.denseStore.visitAllDenseNodesBatched(cursorContext, DENSE_NODE_BATCH_SIZE, nodeIds -> {
                executor.submit(() -> readDense(nodeIds, readProgress, globalEntityStatistics));
                if (context.cancelled()) {
                    return 0;
                }
                if (nodeIds.length > 1 && numDenseNodesSubmitted.addAndGet(nodeIds.length) > smallBatchesThreshold) {
                    return 1;
                }
                return DENSE_NODE_BATCH_SIZE;
            });
        }

        try (var cursorContext = context.createCursorContextFor(ContextTag.HUGE_ENTITY_STORE_CHECKER);
                var inconsistencies = new SimpleStatistics.Map(context.summary)) {
            var visitor = new HugeEntityCountsVisitor();
            context.stores.hugeEntityStore.visitEntities(cursorContext, visitor);
            if (visitor.numNodesWithProperties != numObservedHugeNodes.get()) {
                context.logError(
                        inconsistencies.get(InconsistencyType.HUGE_ENTITY_STORE),
                        "Number of nodes marked as being huge (%d) doesn't match the number of nodes in %s (%d)",
                        numObservedHugeNodes.get(),
                        StoreType.HUGE_ENTITY.store(),
                        visitor.numNodesWithProperties);
            }
            if (visitor.numRelationshipsWithProperties != numObservedHugeRelationships.get()) {
                context.logError(
                        inconsistencies.get(InconsistencyType.HUGE_ENTITY_STORE),
                        "Number of relationships marked as being huge (%d) doesn't match the number of relationships in %s (%d)",
                        numObservedHugeRelationships.get(),
                        StoreType.HUGE_ENTITY.store(),
                        visitor.numRelationshipsWithProperties);
            }
        } catch (IOException e) {
            throw new ConsistencyCheckIncompleteException(e);
        }

        // Mapped relationships
        long numMappedRels = context.stores.relationshipIdMapStore.getHighId();
        try (var progress = context.createProgressMonitorFor(ContextTag.STORE_READER_MAPPED, numMappedRels)) {
            var partitions = context.parallelExecution.partition(
                    range(0, numMappedRels),
                    (from, to, last) -> () -> readAndVisitMappedRelationships(from, to, progress));
            context.parallelExecution.run(ContextTag.STORE_READER_MAPPED, partitions);
        }

        context.monitor.entityStatistics(globalEntityStatistics.snapshot());
    }

    private void reset() {
        numDenseNodes.set(0);
    }

    private void readX1XD(
            long fromNodeId, long toNodeId, ProgressListener progress, MutableEntityStatistics globalEntityStatistics) {
        var x1Store = context.stores.x1Store;
        var x1Node = x1Store.node.newRecord();
        var x1Rel = x1Store.relationships.newRecord();
        var xdNode = context.stores.dynamicNodeStore.newRecord();
        var xdRel = context.stores.dynamicRelationshipStore.newRecord();
        var localNumDenseNodes = new MutableLong();
        var entityStatistics = new MutableEntityStatistics();
        try (var inconsistencies = new SimpleStatistics.Map(context.summary);
                var visitorContext = createVisitorContext(
                        inconsistencies, ContextTag.STORE_READER_X1XD, Visitor.Stage.SPARSE, fromNodeId, toNodeId);
                var progressMonitor = progress.threadLocalReporter()) {
            var propertyValues = IntObjectMaps.mutable.<Value>empty();
            var rawPropertyValues = new ArrayList<IntObjectPair<BlockByteBuffer>>();
            var relationshipTypes = IntLists.mutable.empty();
            var outgoingRelationshipTypes = IntLists.mutable.empty();
            var incomingRelationshipTypes = IntLists.mutable.empty();
            var relationshipIds = LongSets.mutable.empty();
            var cursors = visitorContext.cursors();
            for (var nodeId = fromNodeId; !context.cancelled() && nodeId < toNodeId; progressMonitor.add(1), nodeId++) {
                var x1NodeInUse = readX1(x1Store.node, x1Node, nodeId, StoreType.NODE, cursors, inconsistencies)
                        && x1Node.inUse();
                var x1RelInUse =
                        readX1(x1Store.relationships, x1Rel, nodeId, StoreType.RELATIONSHIP, cursors, inconsistencies)
                                && x1Rel.inUse();
                if (x1NodeInUse != x1RelInUse) {
                    context.logError(
                            inconsistencies.get(x1NodeInUse ? InconsistencyType.RELATIONSHIP : InconsistencyType.NODE),
                            "`%s` believes it is %s; whereas its corresponding `%s` believes it %s",
                            EntityType.NODE.x1WithId(nodeId),
                            x1NodeInUse ? "in use" : "not in use",
                            EntityType.RELATIONSHIP.x1WithId(nodeId),
                            x1RelInUse ? "is" : "is not");
                }
                int[] labels = {};
                if (x1NodeInUse) {
                    entityStatistics.numNodes++;
                    labels = readAndVisitNodeData(
                            x1Node,
                            xdNode,
                            inconsistencies,
                            cursors,
                            visitorContext,
                            rawPropertyValues,
                            propertyValues,
                            entityStatistics);
                } else {
                    for (Visitor visitor : visitors) {
                        visitor.visitUnusedX1(nodeId, visitorContext);
                    }
                }
                if (x1RelInUse) {
                    readAndVisitRelationshipData(
                            x1Rel,
                            xdRel,
                            inconsistencies,
                            cursors,
                            visitorContext,
                            rawPropertyValues,
                            propertyValues,
                            relationshipTypes,
                            outgoingRelationshipTypes,
                            incomingRelationshipTypes,
                            localNumDenseNodes,
                            labels,
                            relationshipIds,
                            entityStatistics);
                }
            }
        }
        numDenseNodes.addAndGet(localNumDenseNodes.longValue());
        globalEntityStatistics.addFrom(entityStatistics);
    }

    private VisitorContext createVisitorContext(
            SimpleStatistics.Map inconsistencies, ContextTag tag, Visitor.Stage stage, long fromNodeId, long toNodeId) {
        var cursorContext = context.createCursorContextFor(tag);
        var storeCursors = new BlockCachedStoreCursors(context.stores, cursorContext);
        return new VisitorContext(
                storeCursors,
                inconsistencies,
                cursorContext,
                createThreadLocalResources(cursorContext, storeCursors, stage, fromNodeId, toNodeId),
                stage,
                context.memoryTracker,
                new TrackedReusableBlockByteBuffer(context.memoryTracker));
    }

    private Map<Visitor, AutoCloseable> createThreadLocalResources(
            CursorContext cursorContext,
            StoreCursors storeCursors,
            Visitor.Stage stage,
            long fromNodeId,
            long toNodeId) {
        var threadLocalResources = new HashMap<Visitor, AutoCloseable>();
        for (var visitor : visitors) {
            var resource =
                    visitor.instantiateThreadLocalResource(cursorContext, storeCursors, stage, fromNodeId, toNodeId);
            if (resource != null) {
                threadLocalResources.put(visitor, resource);
            }
        }
        return threadLocalResources;
    }

    private int[] readAndVisitNodeData(
            X1Record x1,
            DynamicRecord xd,
            SimpleStatistics.Map inconsistencies,
            StoreCursors cursors,
            VisitorContext visitorContext,
            List<IntObjectPair<BlockByteBuffer>> rawPropertyValues,
            MutableIntObjectMap<Value> propertyValues,
            MutableEntityStatistics entityStatistics) {
        var x1Data = x1.data();
        var x1Header = NodeFormat.readNodeX1DataHeader(x1Data);
        var xdId = x1.xdId();
        var labels = IntLists.mutable.empty();

        var x1LabelsSize = NodeFormat.nodeX1HeaderLabelsSize(x1Header);
        if (x1LabelsSize > 0) {
            readAndCheckXLabelTokens(x1Data, x1LabelsSize, x1.id(), NULL, inconsistencies, labels);
        }
        var hugeLabels = NodeFormat.nodeX1HeaderHasHugeLabels(x1Header);
        if (hugeLabels) {
            if (x1LabelsSize > 0) {
                context.logError(
                        inconsistencies.get(InconsistencyType.NODE),
                        "`%s` is marked as having labels in huge store, but also itself has labels of size %d",
                        EntityType.NODE.x1WithId(x1.id()),
                        x1LabelsSize);
            }
            readAndCheckNodeHugeLabels(x1.id(), xdId, inconsistencies, visitorContext.cursorContext, labels);
        }

        var x1PropertiesSize = NodeFormat.nodeX1HeaderPropertiesSize(x1Header);
        var propertiesOffloaded = NodeFormat.nodeX1HeaderHasHugeProperties(x1Header);
        if (x1PropertiesSize > 0 || propertiesOffloaded) {
            readAndCheckProperties(
                    x1Data,
                    EntityType.NODE,
                    InconsistencyType.NODE,
                    x1.id(),
                    NULL,
                    x1.id(),
                    inconsistencies,
                    rawPropertyValues,
                    propertyValues,
                    cursors,
                    visitorContext.reusedBuffer,
                    x1PropertiesSize,
                    propertiesOffloaded,
                    visitorContext.cursorContext,
                    entityStatistics::addNumNodeProperties);
        }

        if (propertiesOffloaded) {
            numObservedHugeNodes.incrementAndGet();
        }

        if (x1.hasXd()) {
            if (readXD(context.stores.dynamicNodeStore, xd, xdId, StoreType.DYNAMIC_NODE, cursors, inconsistencies)
                    && xd.inUse()) {
                for (Visitor visitor : visitors) {
                    visitor.visitInUseNodeXD(xdId, xd.idSize(), visitorContext);
                }
                var xdHeader = NodeFormat.readNodeXDDataHeader(xd.data());
                var xdOwnerId = DynamicRecord.readOwnerId(xd.data());
                if (xdOwnerId != x1.id()) {
                    context.logError(
                            inconsistencies.get(InconsistencyType.NODE),
                            "`%s` points to `%s`; however, `%s` believes its owner is `%s`",
                            EntityType.NODE.x1WithId(x1.id()),
                            EntityType.NODE.xdWithId(xd.id()),
                            EntityType.NODE.xdWithId(xd.id()),
                            EntityType.NODE.x1WithId(xdOwnerId));
                }

                var xdLabelsSize = NodeFormat.nodeXDHeaderLabelsSize(xdHeader);
                if (xdLabelsSize > 0) {
                    if (hugeLabels) {
                        context.logError(
                                inconsistencies.get(InconsistencyType.NODE),
                                "`%s` (for `%s`) is marked as having labels in huge store, but also itself has labels of size %d",
                                EntityType.NODE.xdWithId(xdId),
                                EntityType.NODE.x1WithId(x1.id()),
                                x1LabelsSize);
                    }
                    if (x1LabelsSize > 0) {
                        context.logError(
                                inconsistencies.get(InconsistencyType.NODE),
                                "`%s` is claiming to have labels stored in both a small and a dynamic record, `%s`",
                                EntityType.NODE.x1WithId(x1.id()),
                                EntityType.NODE.xdWithId(xd.id()));
                    } else {
                        readAndCheckXLabelTokens(xd.data(), xdLabelsSize, x1.id(), xd.id(), inconsistencies, labels);
                    }
                }

                var xdPropertiesSize = NodeFormat.nodeXDHeaderPropertiesSize(xdHeader);
                if (xdPropertiesSize > 0) {
                    if (x1PropertiesSize > 0) {
                        context.logError(
                                inconsistencies.get(InconsistencyType.NODE),
                                "`%s` is claiming to have properties stored in both a small and a dynamic record, `%s`",
                                EntityType.NODE.x1WithId(x1.id()),
                                EntityType.NODE.xdWithId(xd.id()));
                    } else {
                        readAndCheckProperties(
                                xd.data(),
                                EntityType.NODE,
                                InconsistencyType.NODE,
                                x1.id(),
                                xd.id(),
                                x1.id(),
                                inconsistencies,
                                rawPropertyValues,
                                propertyValues,
                                cursors,
                                visitorContext.reusedBuffer,
                                xdPropertiesSize,
                                false,
                                visitorContext.cursorContext,
                                entityStatistics::addNumNodeProperties);
                    }
                }
            } else {
                context.logError(
                        inconsistencies.get(InconsistencyType.NODE),
                        "`%s` incorrectly points to `%s`, which %s",
                        EntityType.NODE.x1WithId(x1.id()),
                        EntityType.NODE.xdWithId(xdId),
                        "is not in use");
            }
        }

        int[] labelsArray = labels.toArray();
        for (var visitor : visitors) {
            visitor.visitNodeBefore(x1.id(), labelsArray, rawPropertyValues, propertyValues, visitorContext);
        }

        propertyValues.clear();
        rawPropertyValues.clear();
        return labelsArray;
    }

    private void readAndVisitRelationshipData(
            X1Record x1,
            DynamicRecord xd,
            SimpleStatistics.Map inconsistencies,
            StoreCursors cursors,
            VisitorContext visitorContext,
            List<IntObjectPair<BlockByteBuffer>> rawPropertyValues,
            MutableIntObjectMap<Value> propertyValues,
            MutableIntList relationshipTypes,
            MutableIntList outgoingRelationshipTypes,
            MutableIntList incomingRelationshipTypes,
            MutableLong localNumDenseNodes,
            int[] labels,
            MutableLongSet relationshipIds,
            MutableEntityStatistics entityStatistics) {
        var x1Id = x1.id();
        var x1Data = x1.data();
        var x1Header = NodeRelsFormat.readRelationshipX1DataHeader(x1Data);
        var x1RelsSize = NodeRelsFormat.relationshipX1HeaderRelationshipsSize(x1Header);
        var xdId = x1.xdId();
        var filter = createFilterFromX1(x1Header, x1Data);
        relationshipTypes.clear();
        outgoingRelationshipTypes.clear();
        incomingRelationshipTypes.clear();
        relationshipIds.clear();
        int denseTypeCount = 0;
        if (filter != null) {
            localNumDenseNodes.increment();
            try {
                loadTypesFromDegreeStore(x1Id, relationshipTypes, outgoingRelationshipTypes, incomingRelationshipTypes);
                denseTypeCount = relationshipTypes.size();
            } catch (IOException e) {
                context.logError(
                        inconsistencies.get(InconsistencyType.UNEXPECTED_EXCEPTION),
                        "There has been an exception whilst trying to read the %s: %s",
                        StoreType.DENSE_DEGREES.store(),
                        String.valueOf(e));
            }
        }

        if (x1RelsSize > 0) {
            if (x1.hasXd()) {
                context.logError(
                        inconsistencies.get(InconsistencyType.RELATIONSHIP),
                        "`%s` is claiming to have relationships stored in both a small and a dynamic record, `%s`",
                        EntityType.RELATIONSHIP.x1WithId(x1Id),
                        EntityType.RELATIONSHIP.xdWithId(x1.xdId()));
            } else {
                readCheckAndVisitSparseRelationships(
                        x1Data,
                        x1RelsSize,
                        x1Id,
                        NULL,
                        filter,
                        inconsistencies,
                        rawPropertyValues,
                        propertyValues,
                        relationshipTypes,
                        outgoingRelationshipTypes,
                        incomingRelationshipTypes,
                        cursors,
                        visitorContext,
                        relationshipIds,
                        labels,
                        entityStatistics);
            }
        }

        if (x1.hasXd()) {
            if (readXD(
                            context.stores.dynamicRelationshipStore,
                            xd,
                            xdId,
                            StoreType.DYNAMIC_RELATIONSHIP,
                            cursors,
                            inconsistencies)
                    && xd.inUse()) {
                for (Visitor visitor : visitors) {
                    visitor.visitInUseRelationshipsXD(xdId, xd.idSize(), visitorContext);
                }
                final var xdHeader = NodeRelsFormat.readRelationshipXDDataHeader(xd.data());
                final var xdOwnerId = DynamicRecord.readOwnerId(xd.data());
                if (xdOwnerId != x1Id) {
                    context.logError(
                            inconsistencies.get(InconsistencyType.RELATIONSHIP),
                            "`%s` points to `%s`; however, `%s` believes its owner is `%s`",
                            EntityType.RELATIONSHIP.x1WithId(x1Id),
                            EntityType.RELATIONSHIP.xdWithId(xd.id()),
                            EntityType.RELATIONSHIP.xdWithId(xd.id()),
                            EntityType.RELATIONSHIP.x1WithId(xdOwnerId));
                }

                final var xdRelsSize = NodeRelsFormat.relationshipXDHeaderRelationshipsSize(xdHeader);
                if (xdRelsSize > 0) {
                    readCheckAndVisitSparseRelationships(
                            xd.data(),
                            xdRelsSize,
                            x1Id,
                            xd.id(),
                            filter,
                            inconsistencies,
                            rawPropertyValues,
                            propertyValues,
                            relationshipTypes,
                            outgoingRelationshipTypes,
                            incomingRelationshipTypes,
                            cursors,
                            visitorContext,
                            relationshipIds,
                            labels,
                            entityStatistics);
                }
            } else {
                context.logError(
                        inconsistencies.get(InconsistencyType.RELATIONSHIP),
                        "`%s` incorrectly points to `%s`, which %s",
                        EntityType.RELATIONSHIP.x1WithId(x1Id),
                        EntityType.RELATIONSHIP.xdWithId(xdId),
                        "is not in use");
            }
        }

        if (denseTypeCount > 0 && denseTypeCount < relationshipTypes.size()) {
            checkForDuplicateRelationshipTypes(x1Id, relationshipTypes, inconsistencies);
        }

        for (var visitor : visitors) {
            visitor.visitNodeAfter(
                    x1Id,
                    relationshipTypes,
                    outgoingRelationshipTypes,
                    incomingRelationshipTypes,
                    labels,
                    visitorContext);
        }
    }

    /**
     * Reports a relationship type that a dense node holds both in the degree store and in a sparse group. Each source
     * is free of duplicates on its own, so this only surfaces once the two have been merged.
     */
    private void checkForDuplicateRelationshipTypes(
            long x1Id, IntList relationshipTypes, SimpleStatistics.Map inconsistencies) {
        int[] sortedTypes = relationshipTypes.toSortedArray();
        for (int i = 1; i < sortedTypes.length; i++) {
            if (sortedTypes[i] == sortedTypes[i - 1]) {
                context.logError(
                        inconsistencies.get(InconsistencyType.RELATIONSHIP_TYPE),
                        "The %s tokens for `%s` found in the %s contain duplicates: %s",
                        EntityType.RELATIONSHIP.toString(),
                        EntityType.NODE.x1WithId(x1Id),
                        StoreType.RELATIONSHIP.store(),
                        Arrays.toString(sortedTypes));
                return;
            }
        }
    }

    private RelationshipTypeBloomFilter createFilterFromX1(byte x1Header, BlockByteBuffer data) {
        if (!NodeRelsFormat.relationshipX1DataHeaderMayHaveDense(x1Header)) {
            return null;
        }

        final var start = data.position();
        final var filterStart = NodeRelsFormat.x1RelTypeFilterPosition(x1Header);
        final var filter = RelationshipTypeBloomFilter.empty(
                        context.stores.recordSizes.relationshipTypeBloomFilterNumLongs)
                .deserialize(data.position(filterStart));
        // reset buffer position for (potential) relationship/property reads
        data.position(start);
        return filter;
    }

    private void loadTypesFromDegreeStore(
            long x1Id,
            MutableIntList relationshipTypes,
            MutableIntList outgoingRelationshipTypes,
            MutableIntList incomingRelationshipTypes)
            throws IOException {
        try (var cursorContext = context.createCursorContextFor(ContextTag.STORE_READER_DENSE)) {
            var uniqueTypes = IntSets.mutable.empty();
            var uniqueOutgoingTypes = IntSets.mutable.empty();
            var uniqueIncomingTypes = IntSets.mutable.empty();
            context.stores.relationshipDegreesStore.degrees(
                    x1Id,
                    new Degrees.Mutator() {
                        @Override
                        public boolean add(int type, long outgoing, long incoming, long loop) {
                            if (outgoing > 0 || loop > 0) {
                                uniqueOutgoingTypes.add(type);
                            }

                            if (incoming > 0 || loop > 0) {
                                uniqueIncomingTypes.add(type);
                            }

                            if (outgoing > 0 || loop > 0 || incoming > 0) {
                                uniqueTypes.add(type);
                            }
                            return !context.cancelled();
                        }

                        @Override
                        public boolean isSplit() {
                            return true;
                        }
                    },
                    cursorContext);
            relationshipTypes.addAll(uniqueTypes.toSortedArray());
            outgoingRelationshipTypes.addAll(uniqueOutgoingTypes.toSortedArray());
            incomingRelationshipTypes.addAll(uniqueIncomingTypes.toSortedArray());
        }
    }

    private void readCheckAndVisitSparseRelationships(
            BlockByteBuffer relationshipData,
            int relsSize,
            long x1Id,
            long xdId,
            RelationshipTypeBloomFilter filter,
            SimpleStatistics.Map inconsistencies,
            List<IntObjectPair<BlockByteBuffer>> rawPropertyValues,
            MutableIntObjectMap<Value> propertyValues,
            MutableIntList relationshipTypes,
            MutableIntList outgoingRelationshipTypes,
            MutableIntList incomingRelationshipTypes,
            StoreCursors cursors,
            VisitorContext visitorContext,
            MutableLongSet relationshipIds,
            int[] labels,
            MutableEntityStatistics entityStatistics) {
        var rels = new SparseRelationshipsFormat.Reader();
        rels.initialize(relationshipData, x1Id, relsSize);

        var prevType = Integer.MIN_VALUE;
        while (rels.nextGroup()) {
            var relType = rels.currentType();

            if (rels.hasIncoming()) {
                incomingRelationshipTypes.add(relType);
            }
            if (rels.hasOutgoing()) {
                outgoingRelationshipTypes.add(relType);
            }
            relationshipTypes.add(relType);

            var relsInGroup = 0;
            while (rels.nextRelationship()) {
                entityStatistics.numRelationships++;
                var relationshipId = rels.currentRelationshipId();
                if (!relationshipIds.add(relationshipId)) {
                    context.logError(
                            inconsistencies.get(InconsistencyType.RELATIONSHIP),
                            "Duplicate relationship ID %s in %s",
                            EntityType.RELATIONSHIP.withId(relationshipId),
                            EntityType.RELATIONSHIP.x1WithId(x1Id));
                }
                var isOutgoing = rels.currentDirection().matches(Direction.OUTGOING);
                relsInGroup++;
                readAndCheckProperties(
                        rels.currentPropertiesBuffer(),
                        EntityType.RELATIONSHIP,
                        InconsistencyType.RELATIONSHIP,
                        x1Id,
                        xdId,
                        relationshipId,
                        inconsistencies,
                        rawPropertyValues,
                        propertyValues,
                        cursors,
                        visitorContext.reusedBuffer,
                        rels.currentPropertiesSize(),
                        rels.currentPropertiesOffloaded(),
                        visitorContext.cursorContext,
                        entityStatistics::addNumRelationshipProperties);
                if (rels.currentPropertiesOffloaded() && isOutgoing) {
                    numObservedHugeRelationships.incrementAndGet();
                }

                var sourceNode = isOutgoing ? x1Id : rels.currentOtherNodeId();
                var targetNode = rels.currentDirection().matches(Direction.INCOMING) ? x1Id : rels.currentOtherNodeId();
                for (var visitor : visitors) {
                    visitor.visitRelationship(
                            x1Id,
                            relationshipId,
                            rels.currentType(),
                            rels.currentOtherNodeId(),
                            rels.currentDirection(),
                            sourceNode,
                            targetNode,
                            rawPropertyValues,
                            propertyValues,
                            visitorContext);
                }
                propertyValues.clear();
                rawPropertyValues.clear();
            }

            checkToken(
                    context,
                    inconsistencies,
                    TokenType.RELATIONSHIP_TYPE,
                    prevType,
                    relType,
                    () -> EntityType.RELATIONSHIP.withIds(x1Id, xdId, x1Id),
                    relsInGroup);

            if (relType >= 0) {
                if (filter != null && filter.mayHaveType(relType)) {
                    logSparseRelationshipInBloomFilter(
                            inconsistencies.get(InconsistencyType.RELATIONSHIP), x1Id, xdId, relType);
                }
            }

            prevType = relType;
        }
    }

    private boolean readX1(
            SharedStore.Accessor accessor,
            X1Record into,
            long id,
            StoreType storeType,
            StoreCursors cursors,
            SimpleStatistics.Map inconsistencies) {
        final var entityType = (storeType == StoreType.NODE) ? EntityType.NODE : EntityType.RELATIONSHIP;
        try {
            return accessor.read(cursors, into, id);
        } catch (UncheckedIOException e) {
            final var inconsistencyType =
                    (storeType == StoreType.NODE) ? InconsistencyType.NODE : InconsistencyType.RELATIONSHIP;
            context.logError(
                    inconsistencies.get(inconsistencyType),
                    "Error reading the record `%s` in the %s: %s",
                    entityType.x1WithId(id),
                    storeType.store(),
                    String.valueOf(e.getCause()));
            return false;
        }
    }

    private boolean readXD(
            DynamicStore store,
            DynamicRecord into,
            long id,
            StoreType storeType,
            StoreCursors cursors,
            SimpleStatistics.Map inconsistencies) {
        final var entityType = (storeType == StoreType.DYNAMIC_NODE) ? EntityType.NODE : EntityType.RELATIONSHIP;
        try {
            return store.read(cursors, into, id);
        } catch (UncheckedIOException e) {
            final var inconsistencyType =
                    (storeType == StoreType.DYNAMIC_NODE) ? InconsistencyType.NODE : InconsistencyType.RELATIONSHIP;
            context.logError(
                    inconsistencies.get(inconsistencyType),
                    "Error reading the record `%s` in the %s: %s",
                    entityType.xdWithId(id),
                    storeType.store(),
                    String.valueOf(e.getCause()));
            return false;
        }
    }

    private void readDense(
            long[] nodeIds, ProgressListener progressMonitor, MutableEntityStatistics globalEntityStatistics) {
        // Now that we're about the read through the dense relationships store, accompany that with a
        // structure check so to benefit from its page cache hits
        try (var inconsistencies = new SimpleStatistics.Map(context.summary);
                var visitorContext = createVisitorContext(
                        inconsistencies, ContextTag.STORE_READER_DENSE, Visitor.Stage.DENSE, 0, context.x1HighId);
                var progress = progressMonitor.threadLocalReporter();
                var nodeCursor = context.cursorFactory.allocateNodeCursor(
                        visitorContext.cursorContext, visitorContext.cursors, visitorContext.memoryTracker)) {
            var propertyValues = IntObjectMaps.mutable.<Value>empty();
            var rawPropertyValues = new ArrayList<IntObjectPair<BlockByteBuffer>>();
            var cursors = visitorContext.cursors;
            var cursorContext = visitorContext.cursorContext;
            var reusedBigValueBuffer = new TrackedReusableBlockByteBuffer(context.memoryTracker);
            var entityStatistics = new MutableEntityStatistics();
            for (var node : nodeIds) {
                context.stores.denseStore.visitAllRelationships(
                        node, cursorContext, new DenseRelationshipStore.DenseRelationshipVisitor() {
                            int[] labels;

                            @Override
                            public boolean visitNodeBefore(long nodeId) {
                                nodeCursor.single(nodeId);
                                nodeCursor.next();
                                labels = nodeCursor.labels();
                                for (var visitor : visitors) {
                                    visitor.visitNodeBefore(nodeId, labels, null, null, visitorContext);
                                }
                                return false;
                            }

                            @Override
                            public boolean visit(
                                    long relationshipId,
                                    long nodeId,
                                    int type,
                                    long otherNodeId,
                                    RelationshipDirection direction,
                                    BlockByteBuffer properties,
                                    boolean propertiesOffloaded,
                                    int effectiveKeySize,
                                    int effectiveValueSize) {
                                entityStatistics.numRelationships++;
                                var isOutgoing = direction.matches(Direction.OUTGOING);
                                var sourceNode = isOutgoing ? nodeId : otherNodeId;
                                var targetNode = direction.matches(Direction.INCOMING) ? nodeId : otherNodeId;
                                readAndCheckProperties(
                                        properties,
                                        EntityType.RELATIONSHIP,
                                        InconsistencyType.DENSE_RELATIONSHIP_STORE,
                                        NULL,
                                        NULL,
                                        relationshipId,
                                        inconsistencies,
                                        rawPropertyValues,
                                        propertyValues,
                                        cursors,
                                        reusedBigValueBuffer,
                                        properties != null ? properties.limit() : 0,
                                        propertiesOffloaded,
                                        cursorContext,
                                        entityStatistics::addNumRelationshipProperties);
                                if (propertiesOffloaded && isOutgoing) {
                                    numObservedHugeRelationships.incrementAndGet();
                                }

                                for (var visitor : visitors) {
                                    visitor.visitRelationship(
                                            nodeId,
                                            relationshipId,
                                            type,
                                            otherNodeId,
                                            direction,
                                            sourceNode,
                                            targetNode,
                                            rawPropertyValues,
                                            propertyValues,
                                            visitorContext);
                                }
                                rawPropertyValues.clear();
                                propertyValues.clear();
                                return false;
                            }

                            @Override
                            public boolean visitNodeAfter(long nodeId) {
                                for (var visitor : visitors) {
                                    visitor.visitNodeAfter(nodeId, null, null, null, labels, visitorContext);
                                }
                                progress.add(1);
                                return false;
                            }
                        });
                if (context.cancelled()) {
                    return;
                }
            }
            globalEntityStatistics.addFrom(entityStatistics);
        }
    }

    private void readAndVisitMappedRelationships(long from, long to, ProgressListener progress) {
        RelationshipIdMapRecord record = new RelationshipIdMapRecord();
        try (var cursors = new BlockCachedStoreCursors(
                        context.stores, context.createCursorContextFor(ContextTag.STORE_READER_MAPPED));
                var inconsistencies = new SimpleStatistics.Map(context.summary);
                var visitorContext = createVisitorContext(
                        inconsistencies, ContextTag.STORE_READER_X1XD, Visitor.Stage.MAPPED, from, to);
                var progressMonitor = progress.threadLocalReporter()) {
            for (long id = from; !context.cancelled() && id < to; id++) {
                if (context.stores.relationshipIdMapStore.read(cursors, record, id) && record.inUse()) {
                    for (Visitor visitor : visitors) {
                        visitor.visitMappedRelationship(
                                id,
                                record.relationshipType(),
                                record.sourceNode(),
                                record.targetNode(),
                                visitorContext);
                    }
                } else {
                    for (Visitor visitor : visitors) {
                        visitor.visitUnusedMappedRelationship(id, visitorContext);
                    }
                }
                progressMonitor.add(1);
            }
        }
    }

    void add(Visitor visitor) {
        if (visitor != null) {
            visitors.add(visitor);
        }
    }

    /**
     * The pattern is:
     * <pre>
     * for every node
     *   - visitNode(...)
     *   for every of its sparse relationship
     *     - visitRelationship(...)
     *   - endNode(...)
     * for every dense node
     *   - visitNode(...)
     *   for every of its dense relationship
     *     - visitRelationship(...)
     *   - endNode(...)
     * </pre>
     *
     * Dense relationships are split into its own loop for more sequential read?
     * Also the {@link VisitorContext#stage()} tells which stage it is in (X1/XD or dense)
     * because some visitors check different things depending on which.
     */
    interface Visitor {
        /**
         * Creates an additional resource that is thread-local and will be accessible in the "visit" methods
         * from {@link VisitorContext}.
         */
        default AutoCloseable instantiateThreadLocalResource(
                CursorContext cursorContext, StoreCursors storeCursors, Stage stage, long fromNodeId, long toNodeId) {
            return null;
        }

        enum Stage {
            SPARSE,
            DENSE,
            MAPPED
        }

        /**
         * Visits node and its data. This method is called with all its property values read when visiting
         * sparse data, however when visiting dense data only the labels will be provided.
         */
        default void visitNodeBefore(
                long nodeId,
                int[] labels,
                List<IntObjectPair<BlockByteBuffer>> rawPropertyValues,
                IntObjectMap<Value> propertyValues,
                VisitorContext visitorContext) {}

        /**
         * Visits a relationship, where {@code nodeId} is the same node as to the most recent call to
         * {@link #visitNodeBefore(long, int[], List, IntObjectMap, VisitorContext)}.
         */
        default void visitRelationship(
                long nodeId,
                long relationshipId,
                int type,
                long otherNode,
                RelationshipDirection direction,
                // source/target are for convenience for some readers I think
                long sourceNode,
                long targetNode,
                List<IntObjectPair<BlockByteBuffer>> rawPropertyValues,
                IntObjectMap<Value> propertyValues,
                VisitorContext visitorContext) {}

        /**
         * Marks the end of a node, i.e. after all its relationships have been visited. Called in both the
         * sparse and dense stages, however the {@code outgoingRelationshipTypes} are only provided in the sparse stage.
         *
         * @param relationshipTypes         includes sparse and dense relationship types for the node of the most recent
         *                                  call to {@link #visitNodeBefore(long, int[], List, IntObjectMap, VisitorContext)}.
         * @param outgoingRelationshipTypes includes outgoing sparse and dense relationship types for the node of the most recent
         *                                  call to {@link #visitNodeBefore(long, int[], List, IntObjectMap, VisitorContext)}.
         * @param incomingRelationshipTypes
         * @param labels
         */
        default void visitNodeAfter(
                long nodeId,
                IntList relationshipTypes,
                IntList outgoingRelationshipTypes,
                IntList incomingRelationshipTypes,
                int[] labels,
                VisitorContext visitorContext) {}

        /**
         * Visits a mapped relationship.
         */
        default void visitMappedRelationship(
                long relationshipId, int type, long sourceNode, long targetNode, VisitorContext visitorContext) {}

        /*
         * Visit used (random access) or unused (store scan) records
         * @param id the id of  the record
         * @param numIds number of consecutive used ids (dynamic stores)
         * @param visitorContext the context
         */
        default void visitUnusedX1(long id, VisitorContext visitorContext) {}

        default void visitInUseNodeXD(long id, int numIds, VisitorContext visitorContext) {}

        default void visitInUseRelationshipsXD(long id, int numIds, VisitorContext visitorContext) {}

        default void visitUnusedMappedRelationship(long id, VisitorContext visitorContext) {}
    }

    public record VisitorContext(
            StoreCursors cursors,
            SimpleStatistics.Map inconsistencies,
            CursorContext cursorContext,
            Map<Visitor, AutoCloseable> threadLocalResources,
            Visitor.Stage stage,
            MemoryTracker memoryTracker,
            TrackedReusableBlockByteBuffer reusedBuffer)
            implements AutoCloseable {
        <T extends AutoCloseable> T threadLocalResource(Visitor visitor) {
            return (T) threadLocalResources.get(visitor);
        }

        @Override
        public void close() {
            var closeables = new ArrayList<>(threadLocalResources.values());
            closeables.add(reusedBuffer);
            closeables.add(cursors);
            closeables.add(cursorContext);
            IOUtils.closeAllUnchecked(closeables);
        }
    }

    private void readAndCheckNodeHugeLabels(
            long nodeId,
            long xdId,
            SimpleStatistics.Map inconsistencies,
            CursorContext cursorContext,
            MutableIntList readLabels) {
        var labels = context.stores.hugeEntityStore.readNodeLabels(nodeId, cursorContext);
        int prevLabel = Integer.MIN_VALUE;
        for (int label : labels) {
            var intLabel = toIntExact(label);
            checkToken(
                    context,
                    inconsistencies,
                    TokenType.LABEL,
                    prevLabel,
                    intLabel,
                    () -> EntityType.NODE.withIds(nodeId, xdId, nodeId),
                    1);
            readLabels.add(label);
            prevLabel = intLabel;
        }
    }

    private void readAndCheckXLabelTokens(
            BlockByteBuffer labelData,
            int labelsSize,
            long x1Id,
            long xdId,
            SimpleStatistics.Map inconsistencies,
            MutableIntList readLabels) {
        final var headerState = LabelsFormat.validate(labelData, labelsSize);
        if (headerState != LabelsFormat.HeaderState.EXPECTED) {
            invalidNodeLabelHeaderState(inconsistencies.get(InconsistencyType.LABEL), headerState, x1Id, xdId);
            return;
        }

        final var labels = new LabelsFormat.Reader();
        final var labelCount = labels.initialize(labelData, labelsSize);
        var processedLabels = 0;
        var prevLabel = Integer.MIN_VALUE;

        while (labels.unsanitizedNext()) {
            final var label = labels.label();
            checkToken(
                    context,
                    inconsistencies,
                    TokenType.LABEL,
                    prevLabel,
                    label,
                    () -> EntityType.NODE.withIds(x1Id, xdId, x1Id),
                    1);

            readLabels.add(label);
            prevLabel = label;
            processedLabels++;
        }

        if (processedLabels < labelCount) {
            // if the labels contains duplicates then the next call will return false (as delta is 0)
            // this will leave unprocessed labels as the while loop will exit too early
            context.logError(
                    inconsistencies.get(InconsistencyType.LABEL),
                    labelCount - processedLabels,
                    "`%s` expects to have %d %s; however, only %d %s have been processed",
                    EntityType.NODE.withIds(x1Id, xdId),
                    labelCount,
                    TokenType.LABEL,
                    processedLabels,
                    TokenType.LABEL);
        }
    }

    static void checkToken(
            Context context,
            SimpleStatistics.Map inconsistencies,
            TokenType tokenType,
            int prevToken,
            int token,
            Supplier<String> entityDescription,
            int numInconsistencies) {
        if (token < 0) {
            context.logError(
                    inconsistencies.get(tokenType.inconsistencyType()),
                    numInconsistencies,
                    "Invalid token `%s` was found whilst reading `%s`",
                    context.token(tokenType, token),
                    entityDescription.get());
        } else {
            if (!tokenType.tokenHolder(context.tokenHolders).hasToken(token)) {
                context.logError(
                        inconsistencies.get(tokenType.inconsistencyType()),
                        numInconsistencies,
                        "`%s`, found whilst reading `%s`, does not exist in the store",
                        context.token(tokenType, token),
                        entityDescription.get());
            }

            if (prevToken == token) {
                context.logError(
                        inconsistencies.get(tokenType.inconsistencyType()),
                        "Duplicated token `%s` was found whilst reading `%s`",
                        context.token(tokenType, token),
                        entityDescription.get());
            } else if (prevToken > token) {
                context.logError(
                        inconsistencies.get(tokenType.inconsistencyType()),
                        "Tokens `%s` and `%s` were found out of order whilst reading `%s`",
                        context.token(tokenType, prevToken),
                        context.token(tokenType, token),
                        entityDescription.get());
            }
        }
    }

    private void invalidNodeLabelHeaderState(
            SimpleStatistics inconsistencies, LabelsFormat.HeaderState headerState, long x1Id, long xdId) {
        context.logError(
                inconsistencies,
                "Invalid %s header state `%s` was found whilst reading `%s`: the label length or bits per label has probably been corrupted",
                TokenType.LABEL,
                headerState,
                EntityType.NODE.withIds(x1Id, xdId));
    }

    private void logSparseRelationshipInBloomFilter(
            SimpleStatistics inconsistencies, long x1Id, long xdId, int relType) {
        context.logError(
                inconsistencies,
                "`%s` in `%s` was found in its own Bloom filter",
                context.token(TokenType.RELATIONSHIP_TYPE, relType),
                EntityType.RELATIONSHIP.withIds(x1Id, xdId));
    }

    private void readAndCheckProperties(
            BlockByteBuffer propertyData,
            EntityType entityType,
            InconsistencyType inconsistencyType,
            long x1Id,
            long xdId,
            long entityId,
            SimpleStatistics.Map inconsistencies,
            List<IntObjectPair<BlockByteBuffer>> rawPropertyValues,
            MutableIntObjectMap<Value> propertyValues,
            StoreCursors cursors,
            TrackedReusableBlockByteBuffer reusedBigValueBuffer,
            int propertiesSize,
            boolean offloaded,
            CursorContext cursorContext,
            IntConsumer numPropertiesStatistics) {
        var wrappedPrevKey = new MutableInt(Integer.MIN_VALUE);
        int numProperties = 0;
        if (propertiesSize > 0) {
            var propertiesIterator = MutableProperties.iterateProperties(propertyData);
            while (propertiesIterator.next()) {
                var key = propertiesIterator.key();
                var rawValue = propertiesIterator.valueBuffer();
                checkProperty(
                        entityType,
                        inconsistencyType,
                        x1Id,
                        xdId,
                        entityId,
                        inconsistencies,
                        rawPropertyValues,
                        propertyValues,
                        cursors,
                        wrappedPrevKey,
                        key,
                        rawValue,
                        reusedBigValueBuffer);
                numProperties++;
            }
        }

        if (offloaded) {
            try {
                var hugeProperties = context.stores.hugeEntityStore.readProperties(
                        entityId,
                        entityType.toPublicApi(),
                        PropertySelection.ALL_PROPERTY_KEYS,
                        cursors,
                        cursorContext,
                        true,
                        reusedBigValueBuffer);
                for (var i = 0; i < hugeProperties.keys().length; i++) {
                    checkProperty(
                            entityType,
                            inconsistencyType,
                            NULL,
                            NULL,
                            entityId,
                            inconsistencies,
                            rawPropertyValues,
                            propertyValues,
                            cursors,
                            wrappedPrevKey,
                            hugeProperties.keys()[i],
                            hugeProperties.rawValues()[i],
                            reusedBigValueBuffer);
                    numProperties++;
                }
            } catch (DataTreeNotFoundException e) {
                context.logError(
                        inconsistencies.get(inconsistencyType),
                        "`%s` is marked as having properties in %s, but no such properties found in that store",
                        entityType.withId(entityId),
                        StoreType.HUGE_ENTITY.store());
            }
        }
        numPropertiesStatistics.accept(numProperties);
    }

    private void checkProperty(
            EntityType entityType,
            InconsistencyType inconsistencyType,
            long x1Id,
            long xdId,
            long entityId,
            SimpleStatistics.Map inconsistencies,
            List<IntObjectPair<BlockByteBuffer>> rawPropertyValues,
            MutableIntObjectMap<Value> propertyValues,
            StoreCursors cursors,
            MutableInt wrappedPrevKey,
            int key,
            BlockByteBuffer buffer,
            TrackedReusableBlockByteBuffer reusedBigValueBuffer) {
        checkToken(
                context,
                inconsistencies,
                TokenType.PROPERTY_KEY,
                wrappedPrevKey.intValue(),
                key,
                () -> entityType.withIds(x1Id, xdId, entityId),
                1);
        if (key >= 0) {
            if (context.tokenHolders.propertyKeyTokens().hasToken(key)) {
                rawPropertyValues.add(pair(key, buffer));
                var pos = buffer.position();
                boolean isPointerValue = false;
                try {
                    // Read w/o owner so that we can still get the value. The big value checker will report this
                    isPointerValue = PropertyValueFormat.isPointerValue(buffer);
                    var value = PropertyValueFormat.read(
                            NULL,
                            entityType.toPublicApi(),
                            buffer,
                            context.stores.bigPropertyValueStore,
                            context.stores.vectorStores,
                            cursors,
                            reusedBigValueBuffer);
                    propertyValues.put(key, value);
                } catch (RuntimeException e) {
                    // Problems reading this value. If this is a big pointer value issue then
                    // another checker will report it. Although if it's an inlined value we report it
                    if (!isPointerValue) {
                        context.logError(
                                inconsistencies.get(inconsistencyType),
                                "The value for %s on %s could not be read",
                                context.token(TokenType.PROPERTY_KEY, key),
                                entityType.withId(entityId));
                    }
                } finally {
                    buffer.position(pos);
                }
            }
        }
        wrappedPrevKey.setValue(key);
    }

    private static class HugeEntityCountsVisitor implements HugeEntityStore.HugeEntityVisitor {
        private int numNodesWithProperties;
        private int numRelationshipsWithProperties;
        private int numNodesWithLabels;

        @Override
        public void nodeProperties(long nodeId) {
            numNodesWithProperties++;
        }

        @Override
        public void relationshipProperties(long relationshipId) {
            numRelationshipsWithProperties++;
        }

        @Override
        public void nodeLabels(long nodeId) {
            numNodesWithLabels++;
        }
    }

    static class MutableEntityStatistics {
        long numNodes;
        long numRelationships;
        long numNodeProperties;
        long numRelationshipProperties;

        void addNumNodeProperties(int numProperties) {
            this.numNodeProperties += numProperties;
        }

        void addNumRelationshipProperties(int numProperties) {
            this.numRelationshipProperties += numProperties;
        }

        synchronized void addFrom(MutableEntityStatistics source) {
            numNodes += source.numNodes;
            numRelationships += source.numRelationships;
            numNodeProperties += source.numNodeProperties;
            numRelationshipProperties += source.numRelationshipProperties;
        }

        ConsistencyCheckMonitor.EntityStatistics snapshot() {
            // Divide all relationship statistics in half since both sides are visited during consistency checking
            return new ConsistencyCheckMonitor.EntityStatistics(
                    numNodes, numRelationships / 2, numNodeProperties, numRelationshipProperties / 2);
        }
    }
}
