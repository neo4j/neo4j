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

import static org.neo4j.internal.blockformat.consistency.BlockConsistencyChecker.checkConsistencyCheckable;

import java.util.List;
import org.eclipse.collections.api.factory.primitive.LongSets;
import org.eclipse.collections.api.factory.primitive.ObjectLongMaps;
import org.eclipse.collections.api.list.primitive.IntList;
import org.eclipse.collections.api.map.primitive.IntObjectMap;
import org.eclipse.collections.api.map.primitive.MutableObjectLongMap;
import org.eclipse.collections.api.set.primitive.MutableLongSet;
import org.eclipse.collections.api.tuple.primitive.IntObjectPair;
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
import org.neo4j.internal.helpers.progress.ProgressMonitorFactory;
import org.neo4j.io.IOUtils;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.storageengine.api.RelationshipDirection;
import org.neo4j.storageengine.api.cursor.StoreCursors;
import org.neo4j.storageengine.util.EagerDegrees;
import org.neo4j.values.storable.Value;

class DegreesStoreConsistencyChecker implements StoreReader.Visitor {
    private static final ContextTag TAG = ContextTag.COUNTS_STORE_STRUCTURE_CHECKER;

    private final Context context;
    private final MutableLongSet observedDenseNodes = LongSets.mutable.empty();

    DegreesStoreConsistencyChecker(Context context) {
        this.context = context;
    }

    @Override
    public AutoCloseable instantiateThreadLocalResource(
            CursorContext cursorContext, StoreCursors storeCursors, Stage stage, long fromNodeId, long toNodeId) {
        if (stage.equals(Stage.DENSE) || stage.equals(Stage.SPARSE)) {
            return new DegreesReaderResource(context, observedDenseNodes);
        }
        return null;
    }

    @Override
    public void visitNodeBefore(
            long nodeId,
            int[] labels,
            List<IntObjectPair<org.neo4j.internal.blockformat.BlockByteBuffer>> rawPropertyValues,
            IntObjectMap<Value> propertyValues,
            StoreReader.VisitorContext visitorContext) {
        DegreesReaderResource resource = visitorContext.threadLocalResource(this);
        resource.visitNodeBefore(nodeId, Stage.DENSE == visitorContext.stage());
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
            List<IntObjectPair<org.neo4j.internal.blockformat.BlockByteBuffer>> rawPropertyValues,
            IntObjectMap<Value> propertyValues,
            StoreReader.VisitorContext visitorContext) {
        DegreesReaderResource resource = visitorContext.threadLocalResource(this);
        resource.visitRelationship(type, direction, Stage.DENSE == visitorContext.stage());
    }

    @Override
    public void visitNodeAfter(
            long nodeId,
            IntList relationshipTypes,
            IntList outgoingRelationshipTypes,
            IntList incomingRelationshipTypes,
            int[] labels,
            StoreReader.VisitorContext visitorContext) {
        DegreesReaderResource resource = visitorContext.threadLocalResource(this);
        resource.visitNodeAfter(visitorContext);
    }

    void check() {
        // report progress on this one? It could be fairly large
        checkConsistencyCheckable(
                InconsistencyType.RELATIONSHIP_DEGREES_STORE,
                context.stores.relationshipDegreesStore,
                context,
                ProgressMonitorFactory.NONE);

        try (var inconsistencies = new SimpleStatistics.Map(context.summary)) {
            try {
                checkDegreesStoreCounts(inconsistencies);
            } catch (RuntimeException rEx) {
                logStoreAccessError(inconsistencies, String.valueOf(rEx));
            }
        }
    }

    private void checkDegreesStoreCounts(SimpleStatistics.Map inconsistencies) {
        try (var cursorContext = context.createCursorContextFor(TAG)) {
            context.stores.relationshipDegreesStore.accept(
                    (nodeId, relType, direction, degree) -> {
                        if (!observedDenseNodes.contains(nodeId)) {
                            logNotInDenseStore(context, inconsistencies, nodeId, relType, direction, degree);
                        }
                    },
                    cursorContext);
        }
    }

    private static void logInvalidCount(
            Context context, Map inconsistencies, int token, long actualCount, long storeCount) {
        context.logError(
                inconsistencies.get(InconsistencyType.RELATIONSHIP_DEGREES_STORE),
                "The token `%s` is used %d times; however, the %s believes the count to be %d",
                context.token(TokenType.RELATIONSHIP_TYPE, token),
                actualCount,
                StoreType.RELATIONSHIP_DEGREES.store(),
                storeCount);
    }

    private static void logMissingFromStore(Context context, Map inconsistencies, String label, long count) {
        context.logError(
                inconsistencies.get(InconsistencyType.RELATIONSHIP_DEGREES_STORE),
                "The %s has no entry for the %s but it has a count of %d according to the %s",
                StoreType.RELATIONSHIP_DEGREES.store(),
                label,
                count,
                StoreType.DENSE_RELATIONSHIP.store());
    }

    private static void logNotInDenseStore(
            Context context,
            Map inconsistencies,
            long nodeId,
            int relType,
            RelationshipDirection direction,
            long count) {
        context.logError(
                inconsistencies.get(InconsistencyType.RELATIONSHIP_DEGREES_STORE),
                "The %s has a count of %d for the %s relationships with token `%s` of `%s`; however, the %s has no relationships for that node",
                StoreType.RELATIONSHIP_DEGREES.store(),
                count,
                direction,
                context.token(TokenType.RELATIONSHIP_TYPE, relType),
                EntityType.NODE.withId(nodeId),
                StoreType.DENSE_RELATIONSHIP.store());
    }

    private void logStoreAccessError(Map inconsistencies, String message) {
        context.logError(
                inconsistencies.get(InconsistencyType.UNEXPECTED_EXCEPTION),
                "There has been an exception whilst trying to read the store(s): %s",
                message);
    }

    static class DegreesReaderResource implements AutoCloseable {
        private final CursorContext cursorContext;
        private final StoreCursors storeCursors;
        private final BlockNodeCursor nodeCursor;
        private final Context context;
        private final MutableLongSet globalObservedDenseNodes;
        private final MutableLongSet localObservedDenseNodes = LongSets.mutable.empty();
        private final MutableObjectLongMap<DenseKey> currentNodeObservedDenseDegrees = ObjectLongMaps.mutable.empty();
        private long nodeId;

        DegreesReaderResource(Context context, MutableLongSet globalObservedDenseNodes) {
            this.cursorContext = context.createCursorContextFor(TAG);
            this.storeCursors = new BlockCachedStoreCursors(context.stores, cursorContext);
            this.nodeCursor =
                    context.cursorFactory.allocateNodeCursor(cursorContext, storeCursors, context.memoryTracker);
            this.context = context;
            this.globalObservedDenseNodes = globalObservedDenseNodes;
        }

        void visitNodeBefore(long nodeId, boolean denseStage) {
            this.nodeId = nodeId;
            if (denseStage) {
                localObservedDenseNodes.add(nodeId);
            }
        }

        void visitRelationship(int type, RelationshipDirection direction, boolean denseStage) {
            if (!denseStage) {
                return;
            }
            currentNodeObservedDenseDegrees.addToValue(new DenseKey(type, direction), 1);
        }

        void visitNodeAfter(StoreReader.VisitorContext visitorContext) {
            if (Stage.DENSE == visitorContext.stage()) {
                var degreesStoreDegrees = new EagerDegrees();
                context.stores.relationshipDegreesStore.degrees(nodeId, degreesStoreDegrees, cursorContext);

                // Check degreesStore -> observed
                for (var type : degreesStoreDegrees.types()) {
                    var degreesStoreDegreesForType = degreesStoreDegrees.findDegree(type);
                    checkCurrentNodeDegree(
                            type,
                            degreesStoreDegreesForType.outgoing(),
                            RelationshipDirection.OUTGOING,
                            visitorContext);
                    checkCurrentNodeDegree(
                            type,
                            degreesStoreDegreesForType.incoming(),
                            RelationshipDirection.INCOMING,
                            visitorContext);
                    checkCurrentNodeDegree(
                            type, degreesStoreDegreesForType.loop(), RelationshipDirection.LOOP, visitorContext);
                }

                // Check observed -> degreesStore
                currentNodeObservedDenseDegrees.forEachKeyValue((key, count) ->
                        logMissingFromStore(context, visitorContext.inconsistencies(), key.toString(), count));

                currentNodeObservedDenseDegrees.clear();
            }
        }

        private void checkCurrentNodeDegree(
                int type,
                long degreesStoreDegree,
                RelationshipDirection direction,
                StoreReader.VisitorContext visitorContext) {
            var observedDegree = currentNodeObservedDenseDegrees.removeKeyIfAbsent(new DenseKey(type, direction), 0);
            if (degreesStoreDegree != observedDegree) {
                logInvalidCount(context, visitorContext.inconsistencies(), type, observedDegree, degreesStoreDegree);
            }
        }

        @Override
        public void close() {
            synchronized (globalObservedDenseNodes) {
                globalObservedDenseNodes.addAll(localObservedDenseNodes);
            }
            IOUtils.closeAllUnchecked(nodeCursor, storeCursors, cursorContext);
        }

        private record DenseKey(long relationshipType, RelationshipDirection direction) {}
    }
}
