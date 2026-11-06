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

import static java.lang.Math.max;
import static java.lang.Math.min;
import static org.neo4j.internal.blockformat.consistency.BlockConsistencyChecker.checkConsistencyCheckable;
import static org.neo4j.token.api.TokenConstants.ANY_LABEL;
import static org.neo4j.token.api.TokenConstants.ANY_RELATIONSHIP_TYPE;
import static org.neo4j.token.api.TokenConstants.NO_TOKEN;

import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.eclipse.collections.api.factory.primitive.LongSets;
import org.eclipse.collections.api.list.primitive.IntList;
import org.eclipse.collections.api.map.primitive.IntObjectMap;
import org.eclipse.collections.api.set.primitive.MutableLongSet;
import org.eclipse.collections.api.tuple.primitive.IntObjectPair;
import org.neo4j.counts.CountsVisitor;
import org.neo4j.graphdb.Direction;
import org.neo4j.internal.blockformat.BlockByteBuffer;
import org.neo4j.internal.blockformat.BlockCachedStoreCursors;
import org.neo4j.internal.blockformat.BlockNodeCursor;
import org.neo4j.internal.blockformat.consistency.BlockConsistencyChecker.Context;
import org.neo4j.internal.blockformat.consistency.BlockConsistencyChecker.ContextTag;
import org.neo4j.internal.blockformat.consistency.BlockConsistencyChecker.EntityType;
import org.neo4j.internal.blockformat.consistency.BlockConsistencyChecker.InconsistencyType;
import org.neo4j.internal.blockformat.consistency.BlockConsistencyChecker.SimpleStatistics;
import org.neo4j.internal.blockformat.consistency.BlockConsistencyChecker.SimpleStatistics.Map;
import org.neo4j.internal.blockformat.consistency.BlockConsistencyChecker.StoreType;
import org.neo4j.internal.blockformat.consistency.BlockConsistencyChecker.TokenType;
import org.neo4j.internal.blockformat.counts.BlockCountsBuilder;
import org.neo4j.internal.blockformat.counts.BlockCountsBuilder.CountsData;
import org.neo4j.internal.helpers.progress.ProgressMonitorFactory;
import org.neo4j.io.IOUtils;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.storageengine.api.RelationshipDirection;
import org.neo4j.storageengine.api.cursor.StoreCursors;
import org.neo4j.values.storable.Value;

class CountsStoreConsistencyChecker implements StoreReader.Visitor {
    private static final ContextTag TAG = ContextTag.COUNTS_STORE_STRUCTURE_CHECKER;

    private final Context context;
    private final BlockCountsBuilder.CountsData[] observedCountsPartitions;
    private final AtomicInteger nextObservedCountsPartitionIndex = new AtomicInteger();
    private final int highLabelId;
    private final int highRelTypeId;

    CountsStoreConsistencyChecker(Context context) {
        this.context = context;
        this.observedCountsPartitions = instantiateObservedCountsPartitions(context);
        this.highLabelId = this.context.stores.labelTokenStore.getHighId();
        this.highRelTypeId = this.context.stores.relationshipTypeTokenStore.getHighId();
    }

    @Override
    public AutoCloseable instantiateThreadLocalResource(
            CursorContext cursorContext, StoreCursors storeCursors, Stage stage, long fromNodeId, long toNodeId) {
        if (stage.equals(Stage.DENSE) || stage.equals(Stage.SPARSE)) {
            return new LabelsReaderResource(
                    context,
                    observedCountsPartitions[
                            nextObservedCountsPartitionIndex.getAndIncrement() % observedCountsPartitions.length]);
        }
        return null;
    }

    @Override
    public void visitNodeBefore(
            long nodeId,
            int[] labels,
            List<IntObjectPair<BlockByteBuffer>> rawPropertyValues,
            IntObjectMap<Value> propertyValues,
            StoreReader.VisitorContext visitorContext) {
        LabelsReaderResource resource = visitorContext.threadLocalResource(this);
        resource.visitNodeBefore(nodeId, labels, Stage.DENSE == visitorContext.stage());
    }

    @Override
    public void visitRelationship(
            long nodeId,
            long relationshipId,
            int type,
            long otherNode,
            RelationshipDirection direction,
            long sourceNode,
            long targetNode,
            List<IntObjectPair<BlockByteBuffer>> rawPropertyValues,
            IntObjectMap<Value> propertyValues,
            StoreReader.VisitorContext visitorContext) {
        LabelsReaderResource resource = visitorContext.threadLocalResource(this);
        resource.visitRelationship(type, direction);
    }

    @Override
    public void visitNodeAfter(
            long nodeId,
            IntList relationshipTypes,
            IntList outgoingRelationshipTypes,
            IntList incomingRelationshipTypes,
            int[] labels,
            StoreReader.VisitorContext visitorContext) {
        LabelsReaderResource resource = visitorContext.threadLocalResource(this);
        resource.visitNodeAfter();
    }

    void check() {
        checkConsistencyCheckable(
                InconsistencyType.COUNTS_STORE, context.stores.countsStore, context, ProgressMonitorFactory.NONE);

        try (var inconsistencies = new SimpleStatistics.Map(context.summary)) {
            try {
                checkCountsData(inconsistencies);
            } catch (RuntimeException rEx) {
                // could be either the node, rel or count stores when building the counts so label it as the operation
                // being attempted
                logStoreAccessError(inconsistencies, String.valueOf(rEx));
            }
        }
    }

    /**
     * Contention on updating relationship counts is very real and affects performance quite a lot.
     * Therefor create as many of these as possible (if memory allows) and spread the load.
     * They will be merged into the first partition in the end.
     */
    private BlockCountsBuilder.CountsData[] instantiateObservedCountsPartitions(Context context) {
        var highLabelId = context.stores.labelTokenStore.getHighId();
        var highRelationshipTypeId = context.stores.relationshipTypeTokenStore.getHighId();
        var firstPartition = new BlockCountsBuilder.CountsData(highLabelId, highRelationshipTypeId);
        var partitionMemoryConsumption = firstPartition.memoryConsumption();
        var heapMemoryLeftToPlayWith = Runtime.getRuntime().freeMemory() / 2;
        var howManyPartitionsCanHeapMemoryReasonablyHoldInTotal =
                min((int) max(1, heapMemoryLeftToPlayWith / partitionMemoryConsumption), context.numberOfThreads);
        var partitions = new BlockCountsBuilder.CountsData[howManyPartitionsCanHeapMemoryReasonablyHoldInTotal];
        partitions[0] = firstPartition;
        for (int i = 1; i < partitions.length; i++) {
            partitions[i] = new BlockCountsBuilder.CountsData(highLabelId, highRelationshipTypeId);
        }
        return partitions;
    }

    private void checkCountsData(SimpleStatistics.Map inconsistencies) {
        try (var cursorContext = context.createCursorContextFor(TAG)) {
            var countsData = mergedCountsData();
            context.stores.countsStore.accept(
                    new CountsVisitor() {
                        @Override
                        public void visitNodeCount(int labelId, long count) {
                            if (labelId >= highLabelId) {
                                context.logError(
                                        inconsistencies.get(InconsistencyType.COUNTS_STORE),
                                        "The token `%s` does not exist but claims to have a count of %s",
                                        context.token(TokenType.LABEL, labelId),
                                        count);
                                return;
                            }
                            final var actualCount = countsData.clearLabelCount(labelId);
                            if (actualCount != count) {
                                if (labelId == ANY_LABEL) {
                                    logInvalidMaxCount(inconsistencies, EntityType.NODE, actualCount, count);
                                } else {
                                    logInvalidCount(
                                            context, inconsistencies, TokenType.LABEL, labelId, actualCount, count);
                                }
                            }
                        }

                        @Override
                        public void visitRelationshipCount(int startLabelId, int typeId, int endLabelId, long count) {
                            if (typeId >= highRelTypeId || startLabelId >= highLabelId || endLabelId >= highLabelId) {
                                String startLabel;
                                startLabel =
                                        startLabelId != ANY_LABEL ? context.token(TokenType.LABEL, startLabelId) : "*";
                                String relType;
                                relType = typeId != ANY_RELATIONSHIP_TYPE
                                        ? context.token(TokenType.RELATIONSHIP_TYPE, typeId)
                                        : "*";
                                String endLabel;
                                endLabel = endLabelId != ANY_LABEL ? context.token(TokenType.LABEL, endLabelId) : "*";
                                context.logError(
                                        inconsistencies.get(InconsistencyType.COUNTS_STORE),
                                        "The token combination (%s %s %s) does not exist but claims to have a count of %s",
                                        startLabel,
                                        relType,
                                        endLabel,
                                        count);
                                return;
                            }

                            final long actualCount =
                                    countsData.clearRelationshipCount(startLabelId, typeId, endLabelId);
                            if (actualCount != count) {
                                if (startLabelId == ANY_LABEL && endLabelId == ANY_LABEL) {
                                    if (typeId == ANY_RELATIONSHIP_TYPE) {
                                        logInvalidMaxCount(
                                                inconsistencies, EntityType.RELATIONSHIP, actualCount, count);
                                    } else {
                                        logInvalidCount(
                                                context,
                                                inconsistencies,
                                                TokenType.RELATIONSHIP_TYPE,
                                                typeId,
                                                actualCount,
                                                count);
                                    }
                                } else if (typeId == ANY_RELATIONSHIP_TYPE) {
                                    final String pattern;
                                    if (startLabelId == ANY_LABEL) {
                                        pattern = "( * * `%s` )".formatted(context.token(TokenType.LABEL, endLabelId));
                                    } else {
                                        pattern =
                                                "( `%s` * * )".formatted(context.token(TokenType.LABEL, startLabelId));
                                    }
                                    logInvalidWildcardCount(inconsistencies, pattern, actualCount, count);
                                } else {
                                    final String pattern;
                                    if (startLabelId == ANY_LABEL) {
                                        pattern = "( * `%s` `%s` )"
                                                .formatted(
                                                        context.token(TokenType.RELATIONSHIP_TYPE, typeId),
                                                        context.token(TokenType.LABEL, endLabelId));
                                    } else {
                                        pattern = "( `%s` `%s` * )"
                                                .formatted(
                                                        context.token(TokenType.LABEL, startLabelId),
                                                        context.token(TokenType.RELATIONSHIP_TYPE, typeId));
                                    }
                                    logInvalidWildcardCount(inconsistencies, pattern, actualCount, count);
                                }
                            }
                        }
                    },
                    cursorContext);

            // Report counts that the counts store doesn't have
            countsData.visit(new CountsVisitor() {
                @Override
                public void visitNodeCount(int labelId, long count) {
                    logMissingFromStore(
                            context,
                            inconsistencies,
                            (labelId == ANY_LABEL)
                                    ? "total " + EntityType.NODE + " count"
                                    : context.token(TokenType.LABEL, labelId),
                            count);
                }

                @Override
                public void visitRelationshipCount(int startLabelId, int typeId, int endLabelId, long count) {
                    context.logError(
                            inconsistencies.get(InconsistencyType.COUNTS_STORE),
                            "The %s has no entry for the pattern ( %s %s %s ) but it has a count of %d according to the %s",
                            StoreType.COUNTS.store(),
                            patternText(TokenType.LABEL, startLabelId),
                            patternText(TokenType.RELATIONSHIP_TYPE, typeId),
                            patternText(TokenType.LABEL, endLabelId),
                            count,
                            StoreType.NODE.store());
                }
            });
        }
    }

    private BlockCountsBuilder.CountsData mergedCountsData() {
        var merged = observedCountsPartitions[0];
        for (int i = 1; i < observedCountsPartitions.length; i++) {
            merged.mergeFrom(observedCountsPartitions[i]);
        }
        return merged;
    }

    private String patternText(TokenType type, int id) {
        return (id == NO_TOKEN) ? "*" : "`" + context.token(type, id) + "`";
    }

    private static void logInvalidCount(
            Context context, Map inconsistencies, TokenType tokenType, int token, long actualCount, long storeCount) {
        context.logError(
                inconsistencies.get(InconsistencyType.COUNTS_STORE),
                "The token `%s` is used %d times; however, the %s believes the count to be %d",
                context.token(tokenType, token),
                actualCount,
                StoreType.COUNTS.store(),
                storeCount);
    }

    private void logInvalidWildcardCount(
            SimpleStatistics.Map inconsistencies, String pattern, long actualCount, long storeCount) {
        context.logError(
                inconsistencies.get(InconsistencyType.COUNTS_STORE),
                "The count pattern `%s` is found %d times; however, the %s believes the count to be %d",
                pattern,
                actualCount,
                StoreType.COUNTS.store(),
                storeCount);
    }

    private void logInvalidMaxCount(
            SimpleStatistics.Map inconsistencies, EntityType entityType, long actualMax, long storeMax) {
        context.logError(
                inconsistencies.get(InconsistencyType.COUNTS_STORE),
                "The number of %s is %d but the %s has the value %d",
                entityType.S(),
                actualMax,
                StoreType.COUNTS.store(),
                storeMax);
    }

    private void logStoreAccessError(Map inconsistencies, String message) {
        context.logError(
                inconsistencies.get(InconsistencyType.UNEXPECTED_EXCEPTION),
                "There has been an exception whilst trying to read the store(s): %s",
                message);
    }

    private static void logMissingFromStore(Context context, Map inconsistencies, String label, long count) {
        context.logError(
                inconsistencies.get(InconsistencyType.COUNTS_STORE),
                "The %s has no entry for the %s but it has a count of %d according to the %s",
                StoreType.COUNTS.store(),
                label,
                count,
                StoreType.NODE.store());
    }

    static class LabelsReaderResource implements AutoCloseable {
        private final CursorContext cursorContext;
        private final StoreCursors storeCursors;
        private final BlockNodeCursor nodeCursor;
        // Set to add localObservedDenseNodes to on close (partition done)
        private final BlockCountsBuilder.CountsData observedCounts;
        // Set to add dense nodes to in this partition
        private final MutableLongSet localObservedDenseNodes = LongSets.mutable.empty();
        private final int highLabelId;
        private final int highRelTypeId;
        private int[] nodeLabels;
        private int currentRelationshipCountType = ANY_RELATIONSHIP_TYPE;
        private long currentRelationshipCountOut;
        private long currentRelationshipCountIn;

        LabelsReaderResource(Context context, CountsData observedCounts) {
            this.cursorContext = context.createCursorContextFor(TAG);
            this.storeCursors = new BlockCachedStoreCursors(context.stores, cursorContext);
            this.nodeCursor =
                    context.cursorFactory.allocateNodeCursor(cursorContext, storeCursors, context.memoryTracker);
            this.observedCounts = observedCounts;
            this.highLabelId = context.stores.labelTokenStore.getHighId();
            this.highRelTypeId = context.stores.relationshipTypeTokenStore.getHighId();
        }

        void visitNodeBefore(long nodeId, int[] labels, boolean denseStage) {
            this.nodeLabels = filterInvalidLabels(labels);
            this.currentRelationshipCountType = ANY_RELATIONSHIP_TYPE;
            if (denseStage) {
                localObservedDenseNodes.add(nodeId);
            } else {
                observedCounts.addNodeCount(nodeLabels, 1);
            }
        }

        private int[] filterInvalidLabels(int[] labels) {
            for (int label : labels) {
                if (label >= highLabelId) {
                    // This should be very rare so no need to be super efficient
                    return Arrays.stream(labels).filter(l -> l < highLabelId).toArray();
                }
            }
            return labels;
        }

        void visitNodeAfter() {
            reportCurrentRelationshipCounts();
        }

        void visitRelationship(int type, RelationshipDirection direction) {
            if (type >= highRelTypeId) {
                return;
            }

            if (type != currentRelationshipCountType) {
                reportCurrentRelationshipCounts();
                currentRelationshipCountType = type;
            }

            if (direction.matches(Direction.OUTGOING)) {
                currentRelationshipCountOut++;
            }
            if (direction.matches(Direction.INCOMING)) {
                currentRelationshipCountIn++;
            }
        }

        private void reportCurrentRelationshipCounts() {
            if (currentRelationshipCountOut > 0) {
                observedCounts.addRelationshipCount(
                        nodeLabels, currentRelationshipCountType, null, currentRelationshipCountOut);
                currentRelationshipCountOut = 0;
            }
            if (currentRelationshipCountIn > 0) {
                observedCounts.addRelationshipCount(
                        null, currentRelationshipCountType, nodeLabels, currentRelationshipCountIn);
                currentRelationshipCountIn = 0;
            }
        }

        @Override
        public void close() {
            IOUtils.closeAllUnchecked(nodeCursor, storeCursors, cursorContext);
        }
    }
}
