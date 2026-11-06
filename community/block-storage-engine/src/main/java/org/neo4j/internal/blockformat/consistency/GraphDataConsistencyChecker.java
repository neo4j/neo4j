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

import static org.neo4j.internal.blockformat.BlockConstants.NULL;
import static org.neo4j.internal.blockformat.CursorAccessPatternTracer.NO_TRACING;
import static org.neo4j.storageengine.api.RelationshipDirection.INCOMING;
import static org.neo4j.storageengine.api.RelationshipDirection.OUTGOING;
import static org.neo4j.storageengine.api.RelationshipSelection.ALL_RELATIONSHIPS;
import static org.neo4j.storageengine.api.RelationshipSelection.selection;

import java.util.List;
import java.util.Objects;
import org.eclipse.collections.api.map.primitive.IntObjectMap;
import org.eclipse.collections.api.set.primitive.MutableLongSet;
import org.eclipse.collections.api.tuple.primitive.IntObjectPair;
import org.eclipse.collections.impl.factory.primitive.LongSets;
import org.neo4j.graphdb.Direction;
import org.neo4j.hashing.HashFunction;
import org.neo4j.internal.blockformat.BlockByteBuffer;
import org.neo4j.internal.blockformat.BlockCachedStoreCursors;
import org.neo4j.internal.blockformat.BlockRelationshipTraversalCursor;
import org.neo4j.internal.blockformat.RelationshipId;
import org.neo4j.internal.blockformat.RelationshipIdMapRecord;
import org.neo4j.internal.blockformat.consistency.BlockConsistencyChecker.Context;
import org.neo4j.internal.blockformat.consistency.BlockConsistencyChecker.ContextTag;
import org.neo4j.internal.blockformat.consistency.BlockConsistencyChecker.EntityType;
import org.neo4j.internal.blockformat.consistency.BlockConsistencyChecker.InconsistencyType;
import org.neo4j.internal.blockformat.consistency.BlockConsistencyChecker.SimpleStatistics;
import org.neo4j.internal.blockformat.consistency.BlockConsistencyChecker.TokenType;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.storageengine.api.RelationshipDirection;
import org.neo4j.storageengine.api.RelationshipSelection;
import org.neo4j.storageengine.api.cursor.StoreCursors;
import org.neo4j.values.storable.Value;

class GraphDataConsistencyChecker implements StoreReader.Visitor {
    private static final ContextTag TAG = ContextTag.GRAPH_CHECKER;

    // These fields will affect memory consumption
    private static final int MAX_NBR_NON_DUPLICATE_REPORTS_ENTRY_SIZE = 2 * Long.BYTES; // LongHashSet ~ 2 * long
    private static final int MAX_NBR_HASH_RANGES = 100000;
    private final PartitionedHashes<RelationshipIdHashes> relHashes;
    private final Context context;
    private final long maxNbrDuplicateReports;

    GraphDataConsistencyChecker(Context context, long maxMemoryPerChecker) {
        this.context = context;
        maxNbrDuplicateReports =
                (long) Math.min(10000, maxMemoryPerChecker * 0.2 / MAX_NBR_NON_DUPLICATE_REPORTS_ENTRY_SIZE);
        long maxMemoryForHashes =
                maxMemoryPerChecker - maxNbrDuplicateReports * MAX_NBR_NON_DUPLICATE_REPORTS_ENTRY_SIZE;
        int numRanges = Hashes.numRanges(
                MAX_NBR_HASH_RANGES, RelationshipIdHashes.NUM_TYPES, context.numberOfThreads, maxMemoryForHashes);
        this.relHashes = new PartitionedHashes<>(
                () -> new RelationshipIdHashes(context.x1HighId, numRanges), context.numberOfThreads);
    }

    @Override
    public RelationshipIdHashes.RelationshipIdHashesClient instantiateThreadLocalResource(
            CursorContext cursorContext, StoreCursors storeCursors, Stage stage, long fromNodeId, long toNodeId) {
        return relHashes.nextPartition().newClient();
    }

    @Override
    public void visitNodeBefore(
            long nodeId,
            int[] labels,
            List<IntObjectPair<BlockByteBuffer>> rawPropertyValues,
            IntObjectMap<Value> propertyValues,
            StoreReader.VisitorContext visitorContext) {
        // Nothing to do, right?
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
        var hashedProps = hashProperties(rawPropertyValues);

        RelationshipIdHashes.RelationshipIdHashesClient hashClient = visitorContext.threadLocalResource(this);
        buildRelationshipHashes(
                relationshipId,
                sourceNode,
                type,
                targetNode,
                direction,
                hashedProps,
                visitorContext.inconsistencies(),
                hashClient);

        if (!RelationshipId.isMapped(relationshipId)) {
            RelationshipId.LocalScheme decoded = RelationshipId.LocalScheme.decode(relationshipId);
            long owningNodeId = decoded.nodeId(relationshipId);
            boolean matchesOwningNodeId =
                    decoded.isOutgoing() ? sourceNode == owningNodeId : targetNode == owningNodeId;
            if (!matchesOwningNodeId || decoded.type(relationshipId) != type) {
                context.logError(
                        visitorContext.inconsistencies().get(InconsistencyType.RELATIONSHIP),
                        "The relationship ID %s has mismatching data w/ its actual data nodeId:%d, type:%d and otherNodeId:%d",
                        EntityType.RELATIONSHIP.withId(relationshipId),
                        nodeId,
                        type,
                        otherNode);
            }
        }
    }

    @Override
    public void visitMappedRelationship(
            long relationshipId,
            int type,
            long sourceNode,
            long targetNode,
            StoreReader.VisitorContext visitorContext) {
        RelationshipIdHashes.RelationshipIdHashesClient hashClient = visitorContext.threadLocalResource(this);
        hashClient.updateMappedHashes(relationshipId, type, sourceNode, targetNode);
    }

    private long hashProperties(List<IntObjectPair<BlockByteBuffer>> rawPropertyValues) {
        var currentHash = Long.MIN_VALUE;
        var hashFunction = HashFunction.incrementalXXH64();
        for (var property : rawPropertyValues) {
            currentHash = hashProperty(hashFunction, currentHash, property.getOne(), property.getTwo());
        }
        return hashFunction.finalise(currentHash);
    }

    private long hashProperty(HashFunction hashFunction, long currentHash, int key, BlockByteBuffer values) {
        currentHash = hashFunction.update(currentHash, key);
        var pos = values.position();
        for (final var limit = values.limit() - Long.BYTES; pos < limit; pos += Long.BYTES) {
            currentHash = hashFunction.update(currentHash, values.getLong(pos));
        }

        // there may still be some trailing bytes less than a long's worth
        if (pos < values.limit()) {
            var trailingBytes = 0L;
            while (pos < values.limit()) {
                trailingBytes <<= Long.BYTES;
                trailingBytes |= values.get(pos++);
            }
            currentHash = hashFunction.update(currentHash, trailingBytes);
        }
        return currentHash;
    }

    void check() {
        RelationshipIdHashes relHashes = this.relHashes.merged();
        try (var inconsistencies = new SimpleStatistics.Map(context.summary);
                var cursorContext = context.createCursorContextFor(TAG);
                var cursors = new BlockCachedStoreCursors(context.stores, cursorContext);
                BlockRelationshipTraversalCursor cursor = new BlockRelationshipTraversalCursor(
                        context.stores, NO_TRACING, cursorContext, cursors, context.memoryTracker);
                BlockRelationshipTraversalCursor otherCursor = new BlockRelationshipTraversalCursor(
                        context.stores, NO_TRACING, cursorContext, cursors, context.memoryTracker)) {

            MutableLongSet inconsistentRelationships = LongSets.mutable.empty();
            final var highId = context.x1HighId;
            RelationshipIdMapRecord mappedRecord = new RelationshipIdMapRecord();
            for (int i = 0; i < relHashes.numRanges; i++) {
                boolean relHashesMatch = relHashes.relationshipsHashesMatch(i);
                boolean mappedHashesMatch = relHashes.mappedHashesMatch(i);
                if (!relHashesMatch || !mappedHashesMatch) {
                    // Okay, so we know that there are inconsistencies in this range. Let's find them!
                    long inconsistenciesBefore = inconsistencies.reportedInconsistencies();
                    long startIdInclusive = relHashes.rangeStartId(i);
                    long endIdExclusive = relHashes.rangeEndId(i);

                    for (long id = startIdInclusive; !context.cancelled() && id < endIdExclusive && id < highId; id++) {
                        try {
                            cursor.init(id, NULL, ALL_RELATIONSHIPS);
                        } catch (Exception e) {
                            continue;
                        }
                        try {
                            while (cursor.next()) {
                                long otherSide = cursor.neighbourNodeReference();
                                long relId = cursor.currentRelationshipId();
                                boolean inconsistent = false;
                                if (inconsistentRelationships.contains(relId)) {
                                    continue; // We've already reported this one, lets not create duplicates
                                }
                                if (!relHashesMatch && cursor.currentDirection() != RelationshipDirection.LOOP) {
                                    // Loops only exist once so no need to check
                                    // We store hashes on both source and target side so both ranges will be mismatching
                                    if (!relHashes.relationshipsHashesMatch(relHashes.rangeIndex(otherSide))) {
                                        // Other side should also mismatch!

                                        // First check with narrow selection
                                        RelationshipSelection selection = selection(
                                                cursor.type(),
                                                cursor.currentDirection() == OUTGOING
                                                        ? Direction.INCOMING
                                                        : Direction.OUTGOING);
                                        if (!findRelationship(otherCursor, otherSide, relId, selection)) {
                                            // Hmm, we didn't find the relationship with selection on type/direction.
                                            // It's a
                                            // corruption but let's check them all to see if its only type/dir
                                            // mismatching.
                                            findRelationship(otherCursor, otherSide, relId, ALL_RELATIONSHIPS);
                                        }
                                        inconsistent = !checkRelationshipsMatch(cursor, otherCursor, inconsistencies);
                                    }
                                }

                                if (!mappedHashesMatch && RelationshipId.isMapped(relId)) {
                                    if (context.stores.relationshipIdMapStore.read(cursors, mappedRecord, relId)) {
                                        inconsistent |=
                                                !checkMappedRelationshipMatch(cursor, mappedRecord, inconsistencies);
                                    }
                                }
                                if (inconsistent && inconsistentRelationships.size() < maxNbrDuplicateReports) {
                                    inconsistentRelationships.add(relId);
                                }
                            }
                        } catch (RuntimeException e) {
                            context.logError(
                                    inconsistencies.get(InconsistencyType.RELATIONSHIP),
                                    "Unable to read relationships on node " + id,
                                    e);
                        }
                    }
                    if (inconsistenciesBefore == inconsistencies.reportedInconsistencies()) {
                        // This indicates we're lacking some check in the narrow phase. There is still a chance that
                        // there were multiple corruptions in a range and we found a few of them, just not all.
                        // At least we won't say that the store is consistent when it's not.
                        if (!mappedHashesMatch) {
                            context.logError(
                                    inconsistencies.get(InconsistencyType.RELATIONSHIP),
                                    "Detected a mapped relationship inconsistency (hash mismatch) in node range [%s,%s] but did not find the exact location in a closer scan.",
                                    startIdInclusive,
                                    endIdExclusive);
                        }
                        if (!relHashesMatch) {
                            context.logError(
                                    inconsistencies.get(InconsistencyType.RELATIONSHIP),
                                    "Detected a relationship inconsistency (hash mismatch) in node range [%s,%s] but did not find the exact location in a closer scan.",
                                    startIdInclusive,
                                    endIdExclusive);
                        }
                    }
                }
            }
        }
    }

    private static boolean findRelationship(
            BlockRelationshipTraversalCursor otherCursor, long node, long relId, RelationshipSelection selection) {
        try {
            otherCursor.init(node, relId, selection);
        } catch (Exception e) {
            return false;
        }
        while (otherCursor.next()) {
            if (otherCursor.entityReference() == relId) {
                return true;
            }
        }
        return false;
    }

    private boolean checkMappedRelationshipMatch(
            BlockRelationshipTraversalCursor cursor,
            RelationshipIdMapRecord mappedRecord,
            SimpleStatistics.Map inconsistencies) {
        if (!mappedRecord.inUse()) {
            context.logError(
                    inconsistencies.get(InconsistencyType.RELATIONSHIP),
                    "The mapped relationship (%s)-[%s:%s]->(%s) has no mapped data.",
                    cursor.sourceNodeReference(),
                    cursor.currentRelationshipId(),
                    cursor.type(),
                    cursor.targetNodeReference());
            return false;
        } else if (cursor.currentRelationshipId() >= context.stores.relationshipIdMapStore.getHighId()) {
            context.logError(
                    inconsistencies.get(InconsistencyType.RELATIONSHIP),
                    "The %s has mapped data outside the graph (above high id %s)",
                    EntityType.RELATIONSHIP.withId(cursor.currentRelationshipId()),
                    context.stores.relationshipIdMapStore.getHighId());
            return false;
        } else {
            boolean mismatch = cursor.type() != mappedRecord.relationshipType()
                    || cursor.sourceNodeReference() != mappedRecord.sourceNode()
                    || cursor.targetNodeReference() != mappedRecord.targetNode();
            if (mismatch) {
                context.logError(
                        inconsistencies.get(InconsistencyType.RELATIONSHIP),
                        "The %s %s from `%s` to `%s` of `%s` does not match the mapped data, `%s` to `%s` of `%s`",
                        cursor.currentDirection() == OUTGOING ? "incoming" : "outgoing",
                        EntityType.RELATIONSHIP.withId(cursor.currentRelationshipId()),
                        EntityType.NODE.x1WithId(cursor.sourceNodeReference()),
                        EntityType.NODE.x1WithId(cursor.targetNodeReference()),
                        context.token(TokenType.RELATIONSHIP_TYPE, cursor.currentType()),
                        EntityType.NODE.x1WithId(mappedRecord.sourceNode()),
                        EntityType.NODE.x1WithId(mappedRecord.targetNode()),
                        context.token(TokenType.RELATIONSHIP_TYPE, mappedRecord.relationshipType()));
                return false;
            }
            return true;
        }
    }

    private boolean checkRelationshipsMatch(
            BlockRelationshipTraversalCursor cursor,
            BlockRelationshipTraversalCursor otherCursor,
            SimpleStatistics.Map inconsistencies) {
        if (otherCursor.currentRelationshipId() == NULL) {
            context.logError(
                    inconsistencies.get(InconsistencyType.RELATIONSHIP),
                    "The matching %s %s from `%s` to `%s` of `%s` is missing",
                    cursor.currentDirection() == OUTGOING ? "incoming" : "outgoing",
                    EntityType.RELATIONSHIP.withId(cursor.currentRelationshipId()),
                    EntityType.NODE.x1WithId(cursor.sourceNodeReference()),
                    EntityType.NODE.x1WithId(cursor.targetNodeReference()),
                    context.token(TokenType.RELATIONSHIP_TYPE, cursor.type()));
            return false;
        } else {
            boolean mismatch = cursor.type() != otherCursor.type()
                    || cursor.sourceNodeReference() != otherCursor.sourceNodeReference()
                    || cursor.targetNodeReference() != otherCursor.targetNodeReference();

            if (mismatch) {
                context.logError(
                        inconsistencies.get(InconsistencyType.RELATIONSHIP),
                        "The properties for the outgoing / incoming %s between `%s` and `%s` of `%s` differ",
                        EntityType.RELATIONSHIP.withId(cursor.currentRelationshipId()),
                        EntityType.NODE.x1WithId(cursor.sourceNodeReference()),
                        EntityType.NODE.x1WithId(cursor.targetNodeReference()),
                        context.token(TokenType.RELATIONSHIP_TYPE, cursor.type()));
            }
            boolean propertyMismatch =
                    !Objects.equals(cursor.currentPropertiesBuffer(), otherCursor.currentPropertiesBuffer());

            if (propertyMismatch) {
                context.logError(
                        inconsistencies.get(InconsistencyType.RELATIONSHIP),
                        "The properties for the outgoing / incoming %s between `%s` and `%s` of `%s` differ",
                        EntityType.RELATIONSHIP.withId(cursor.currentRelationshipId()),
                        EntityType.NODE.x1WithId(cursor.sourceNodeReference()),
                        EntityType.NODE.x1WithId(cursor.targetNodeReference()),
                        context.token(TokenType.RELATIONSHIP_TYPE, cursor.type()));
            }
            return !mismatch && !propertyMismatch;
        }
    }

    private void buildRelationshipHashes(
            long relationshipId,
            long source,
            int type,
            long target,
            RelationshipDirection direction,
            long hashedProps,
            SimpleStatistics.Map inconsistencies,
            RelationshipIdHashes.RelationshipIdHashesClient hashClient) {
        hashClient.updateRelationshipHashes(relationshipId, type, direction, hashedProps, source, target);

        var highNodeId = context.x1HighId();
        if (source >= highNodeId || target >= highNodeId) {
            context.logError(
                    inconsistencies.get(InconsistencyType.RELATIONSHIP),
                    "The %s from `%s` to `%s` of `%s` has at least one node outside the graph (above high id %s)",
                    EntityType.RELATIONSHIP.withId(relationshipId),
                    EntityType.NODE.x1WithId(source),
                    EntityType.NODE.x1WithId(target),
                    context.token(TokenType.RELATIONSHIP_TYPE, type),
                    EntityType.NODE.x1WithId(highNodeId));
        }
    }

    static class RelationshipIdHashes extends Hashes {
        private static final int OUTGOING_RELS = 0;
        private static final int INCOMING_RELS = 1;
        private static final int MAPPED_RELS = 2;
        private static final int MAPPED_STORE = 3;
        private static final int NUM_TYPES = 4;

        RelationshipIdHashes(long highNodeId, int maxNumberOfRanges) {
            super(NUM_TYPES, highNodeId, maxNumberOfRanges);
        }

        @Override
        RelationshipIdHashesClient newClient() {
            return new RelationshipIdHashesClient();
        }

        private void update(int type, int sourceIndex, int targetIndex, long msb, long lsb) {
            update(type, sourceIndex, msb, lsb);
            if (sourceIndex != targetIndex) {
                update(type, targetIndex, msb, lsb);
            }
        }

        boolean relationshipsHashesMatch(int rangeIndex) {
            return hashesMatch(OUTGOING_RELS, INCOMING_RELS, rangeIndex);
        }

        boolean mappedHashesMatch(int rangeIndex) {
            return hashesMatch(MAPPED_RELS, MAPPED_STORE, rangeIndex);
        }

        class RelationshipIdHashesClient extends Client {
            void updateRelationshipHashes(
                    long relationshipId,
                    int type,
                    RelationshipDirection direction,
                    long hashedProps,
                    long sourceNode,
                    long targetNode) {
                int sourceIndex = rangeIndex(sourceNode);
                int targetIndex = rangeIndex(targetNode);
                long relHash1 = hashMSBDependentData(relationshipId, type, sourceNode, targetNode);
                long relHash2 = hashLSBDependentData(relationshipId, type, sourceNode, targetNode, relHash1);

                if (RelationshipId.isMapped(relationshipId) && direction != INCOMING) {
                    // We can only update this once per relationship!
                    RelationshipIdHashes.this.update(MAPPED_RELS, sourceIndex, targetIndex, relHash1, relHash2);
                }
                if (direction != RelationshipDirection.LOOP) {
                    int hasherType = direction == OUTGOING ? OUTGOING_RELS : INCOMING_RELS;
                    long data1 = hashMSBDependentData(relHash1, hashedProps);
                    long data2 = hashLSBDependentData(relHash2, hashedProps, data1);
                    RelationshipIdHashes.this.update(hasherType, sourceIndex, targetIndex, data1, data2);
                }
            }

            void updateMappedHashes(long mappedId, int type, long sourceNode, long targetNode) {
                long relHash1 = hashMSBDependentData(mappedId, type, sourceNode, targetNode);
                long relHash2 = hashLSBDependentData(mappedId, type, sourceNode, targetNode, relHash1);
                RelationshipIdHashes.this.update(
                        MAPPED_STORE, rangeIndex(sourceNode), rangeIndex(targetNode), relHash1, relHash2);
            }
        }
    }
}
