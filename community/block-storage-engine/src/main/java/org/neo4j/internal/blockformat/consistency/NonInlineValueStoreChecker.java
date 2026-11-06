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

import static org.neo4j.graphdb.Direction.OUTGOING;
import static org.neo4j.storageengine.api.PropertySelection.ALL_PROPERTIES;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.LongPredicate;
import java.util.function.Supplier;
import org.apache.commons.lang3.mutable.MutableLong;
import org.eclipse.collections.api.factory.primitive.IntSets;
import org.eclipse.collections.api.map.primitive.IntObjectMap;
import org.eclipse.collections.api.set.primitive.MutableIntSet;
import org.eclipse.collections.api.tuple.primitive.IntObjectPair;
import org.neo4j.consistency.checking.ConsistencyCheckIncompleteException;
import org.neo4j.internal.blockformat.BigPropertyValueRecord;
import org.neo4j.internal.blockformat.BigPropertyValueStore.RecordChainVisitor;
import org.neo4j.internal.blockformat.BlockByteBuffer;
import org.neo4j.internal.blockformat.BlockCachedStoreCursors;
import org.neo4j.internal.blockformat.BlockFormatVersion;
import org.neo4j.internal.blockformat.BlockPropertyCursor;
import org.neo4j.internal.blockformat.PropertyValueFormat;
import org.neo4j.internal.blockformat.PropertyValueFormat.PointerType;
import org.neo4j.internal.blockformat.PropertyValueFormat.ReadPointerValue;
import org.neo4j.internal.blockformat.Stores;
import org.neo4j.internal.blockformat.TrackedReusableBlockByteBuffer;
import org.neo4j.internal.blockformat.VectorPropertyValueRecord;
import org.neo4j.internal.blockformat.VectorStore;
import org.neo4j.internal.blockformat.VectorStoreIdType;
import org.neo4j.internal.blockformat.consistency.BlockConsistencyChecker.Context;
import org.neo4j.internal.blockformat.consistency.BlockConsistencyChecker.ContextTag;
import org.neo4j.internal.blockformat.consistency.BlockConsistencyChecker.EntityType;
import org.neo4j.internal.blockformat.consistency.BlockConsistencyChecker.InconsistencyType;
import org.neo4j.internal.blockformat.consistency.BlockConsistencyChecker.SimpleStatistics;
import org.neo4j.internal.blockformat.consistency.BlockConsistencyChecker.StoreType;
import org.neo4j.internal.helpers.collection.LongRange;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.storageengine.api.RelationshipDirection;
import org.neo4j.storageengine.api.RelationshipSelection;
import org.neo4j.storageengine.api.cursor.StoreCursors;
import org.neo4j.values.storable.Value;

/// Checks consistency of big property value store and vector stores.
/// The StoreReader.Visitor aspect mostly just hashes the pointer/owner to the non-inline values.
/// The {@link #check()} method, which is run after {@link StoreReader} has done it's scan, sequentially scans
/// through the non-inlined stores and hashes the values' POV of the same data as the visitor.
/// These "two sides" of the hashes are then compared, and if they don't match a narrower search is done
/// comparing these two sides and reporting inconsistencies.
public class NonInlineValueStoreChecker implements StoreReader.Visitor {
    private static final ContextTag TAG = ContextTag.NON_INLINE_STORE_CHECKER;

    private final Context context;
    private final Supplier<VectorStore.VectorStoreHeaderVisitor> externalHeaderVisitorSupplier;
    private final PartitionedHashes<OwnerHashes> nodeOwnerHashes;
    private final PartitionedHashes<OwnerHashes> relationshipOwnerHashes;

    /**
     * @param externalHeaderVisitorSupplier may be {@code null}.
     */
    NonInlineValueStoreChecker(
            Context context,
            Supplier<VectorStore.VectorStoreHeaderVisitor> externalHeaderVisitorSupplier,
            long maxMemoryPerChecker) {
        this.context = context;
        this.externalHeaderVisitorSupplier = externalHeaderVisitorSupplier;

        int numRanges = Hashes.numRanges(
                OwnerHashes.MAX_NBR_RANGES, OwnerHashes.NUM_TYPES, context.numberOfThreads, maxMemoryPerChecker / 2);
        long highIdOfHighestNonInlinedStore = figureOutHighestNonInlinedStoreId(context.stores);
        this.nodeOwnerHashes = new PartitionedHashes<>(
                () -> new OwnerHashes(highIdOfHighestNonInlinedStore, numRanges), context.numberOfThreads);
        this.relationshipOwnerHashes = new PartitionedHashes<>(
                () -> new OwnerHashes(highIdOfHighestNonInlinedStore, numRanges), context.numberOfThreads);
    }

    @Override
    public OwnerHashesClients instantiateThreadLocalResource(
            CursorContext cursorContext, StoreCursors storeCursors, Stage stage, long fromNodeId, long toNodeId) {
        return new OwnerHashesClients(
                nodeOwnerHashes.nextPartition().newClient(),
                relationshipOwnerHashes.nextPartition().newClient());
    }

    @Override
    public void visitNodeBefore(
            long nodeId,
            int[] labels,
            List<IntObjectPair<BlockByteBuffer>> rawPropertyValues,
            IntObjectMap<Value> propertyValues,
            StoreReader.VisitorContext visitorContext) {
        if (Stage.SPARSE == visitorContext.stage()) {
            checkProperties(
                    EntityType.NODE,
                    nodeId,
                    rawPropertyValues,
                    visitorContext.cursors(),
                    visitorContext.inconsistencies(),
                    visitorContext.reusedBuffer(),
                    visitorContext.threadLocalResource(this));
        }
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
        if (direction != RelationshipDirection.INCOMING) {
            checkProperties(
                    EntityType.RELATIONSHIP,
                    relationshipId,
                    rawPropertyValues,
                    visitorContext.cursors(),
                    visitorContext.inconsistencies(),
                    visitorContext.reusedBuffer(),
                    visitorContext.threadLocalResource(this));
        }
    }

    void check() throws ConsistencyCheckIncompleteException {
        var errorSignal = new AtomicBoolean();

        // Big Property store
        var bigValuePartitions = context.parallelExecution.partition(
                LongRange.range(0, context.stores.bigPropertyValueStore.getHighWrittenId()),
                (from, to, last) -> () -> {
                    try (var inconsistencies = new SimpleStatistics.Map(context.summary)) {
                        try (CursorContext cursorContext = context.createCursorContextFor(TAG);
                                var cursors = new BlockCachedStoreCursors(context.stores, cursorContext);
                                var ownerHashesClients = new OwnerHashesClients(
                                        nodeOwnerHashes.nextPartition().newClient(),
                                        relationshipOwnerHashes.nextPartition().newClient())) {
                            final var bigPropertyChainVisitor =
                                    new HashBigPropertyOwnersVisitor(ownerHashesClients, inconsistencies, errorSignal);
                            context.stores.bigPropertyValueStore.visitAllRecordChains(
                                    cursors, false, bigPropertyChainVisitor, from, to);
                        } catch (Exception e) {
                            logUnexpectedException(context, inconsistencies, StoreType.BIG_PROPERTY_VALUE, e);
                        }
                    }
                },
                alignedTo(
                        context.configuration.parallelWorkIdsPerChunk(),
                        context.stores.bigPropertyValueStore.recordUnitsPerPage()));
        context.parallelExecution.run(ContextTag.NON_INLINE_STORE_CHECKER, bigValuePartitions);

        // Vector stores
        context.stores.vectorStores.visitAllStores(store -> {
            var vectorPartitions = context.parallelExecution.partition(
                    LongRange.range(0, store.getHighId()), (from, to, last) -> () -> {
                        try (var inconsistencies = new SimpleStatistics.Map(context.summary)) {
                            try (CursorContext cursorContext = context.createCursorContextFor(TAG);
                                    VectorStore.VectorStoreHeaderVisitor visitor = externalHeaderVisitorSupplier != null
                                            ? externalHeaderVisitorSupplier.get()
                                            : null;
                                    var ownerHashesClients = new OwnerHashesClients(
                                            nodeOwnerHashes.nextPartition().newClient(),
                                            relationshipOwnerHashes
                                                    .nextPartition()
                                                    .newClient())) {
                                var vectorHeaderVisitor = new HashVectorOwnersVisitor(
                                        visitor, ownerHashesClients, context, inconsistencies, errorSignal);
                                store.scanHeaders(cursorContext, context.memoryTracker, vectorHeaderVisitor, from, to);
                            } catch (Exception e) {
                                logUnexpectedException(context, inconsistencies, StoreType.VECTOR, e);
                            }
                        }
                    });
            context.parallelExecution.run(ContextTag.NON_INLINE_STORE_CHECKER, vectorPartitions);
        });

        try {
            OwnerHashes mergedNodeHashes = nodeOwnerHashes.merged();
            List<LongRange> mismatchingNodeRanges = extractMismatchingRanges(mergedNodeHashes);
            OwnerHashes mergedRelationshipHashes = relationshipOwnerHashes.merged();
            List<LongRange> mismatchingRelationshipRanges = extractMismatchingRanges(mergedRelationshipHashes);
            if (!mismatchingNodeRanges.isEmpty() || !mismatchingRelationshipRanges.isEmpty() || errorSignal.get()) {
                narrowScan(
                        mismatchingNodeRanges,
                        mismatchingRelationshipRanges,
                        mergedNodeHashes,
                        mergedRelationshipHashes,
                        errorSignal.get());
            }
        } catch (IOException e) {
            throw new ConsistencyCheckIncompleteException(e);
        }
    }

    private static void logUnexpectedException(
            Context context, SimpleStatistics.Map inconsistencies, StoreType storeType, Exception error) {
        context.logError(
                inconsistencies.get(InconsistencyType.UNEXPECTED_EXCEPTION),
                "There has been an exception whilst trying to read the %s: %s",
                storeType.store(),
                error);
    }

    private void narrowScan(
            List<LongRange> mismatchingNodeRanges,
            List<LongRange> mismatchingRelationshipRanges,
            OwnerHashes mergedNodeHashes,
            OwnerHashes mergedRelationshipHashes,
            boolean hasErrors)
            throws ConsistencyCheckIncompleteException, IOException {
        ConcurrentMap<PropertyRef, AtomicInteger> propertyRefs = new ConcurrentHashMap<>();
        boolean hasNodeMismatches = !mismatchingNodeRanges.isEmpty() || hasErrors;
        boolean hasRelationshipMismatches = !mismatchingRelationshipRanges.isEmpty() || hasErrors;
        LongPredicate nodeValueIdFilter = valueIdFilter(mismatchingNodeRanges, mergedNodeHashes);
        LongPredicate relationshipValueIdFilter =
                valueIdFilter(mismatchingRelationshipRanges, mergedRelationshipHashes);
        LongAdder numErrorsFoundInNarrowScan = new LongAdder();

        // scan entities' POV i.e. X1
        var partitions =
                context.parallelExecution.partition(LongRange.range(0, context.x1HighId), (from, to, last) -> () -> {
                    try (var cursorContext = context.createCursorContextFor(ContextTag.NON_INLINE_STORE_CHECKER);
                            var cursors = new BlockCachedStoreCursors(context.stores, cursorContext);
                            var memoryTracker = context.memoryTracker.getScopedMemoryTracker();
                            var nodeCursor =
                                    context.cursorFactory.allocateNodeCursor(cursorContext, cursors, memoryTracker);
                            var relationshipCursor = context.cursorFactory.allocateRelationshipTraversalCursor(
                                    cursorContext, cursors, memoryTracker);
                            var propertyCursor = context.cursorFactory.allocatePropertyCursor(
                                    cursorContext, cursors, memoryTracker);
                            var inconsistencies = new SimpleStatistics.Map(context.summary)) {
                        for (long id = from; id < to; id++) {
                            nodeCursor.single(id);
                            if (!nodeCursor.next()) {
                                continue;
                            }
                            if (hasNodeMismatches) {
                                nodeCursor.properties(propertyCursor, ALL_PROPERTIES);
                                registerPropertyOwner(
                                        propertyCursor,
                                        propertyRefs,
                                        EntityType.NODE,
                                        nodeCursor.entityReference(),
                                        inconsistencies,
                                        nodeValueIdFilter);
                            }
                            if (hasRelationshipMismatches) {
                                nodeCursor.relationships(relationshipCursor, RelationshipSelection.selection(OUTGOING));
                                while (relationshipCursor.next()) {
                                    relationshipCursor.properties(propertyCursor, ALL_PROPERTIES);
                                    registerPropertyOwner(
                                            propertyCursor,
                                            propertyRefs,
                                            EntityType.RELATIONSHIP,
                                            relationshipCursor.entityReference(),
                                            inconsistencies,
                                            relationshipValueIdFilter);
                                }
                            }
                        }
                        numErrorsFoundInNarrowScan.add(inconsistencies.reportedInconsistencies());
                    }
                });
        context.parallelExecution.run(ContextTag.NON_INLINE_STORE_CHECKER, partitions);

        // scan values POV
        // Big Property store
        var bigValuePartitions = context.parallelExecution.partition(
                LongRange.range(0, context.stores.bigPropertyValueStore.getHighWrittenId()),
                (from, to, last) -> () -> {
                    if (!hasErrors
                            && !narrowScanPartitionRelevantTo(from, to, mismatchingNodeRanges, mergedNodeHashes)
                            && !narrowScanPartitionRelevantTo(
                                    from, to, mismatchingRelationshipRanges, mergedRelationshipHashes)) {
                        return;
                    }

                    try (var inconsistencies = new SimpleStatistics.Map(context.summary); ) {
                        try (CursorContext cursorContext = context.createCursorContextFor(TAG);
                                var cursors = new BlockCachedStoreCursors(context.stores, cursorContext)) {
                            final var bigPropertyChainVisitor = new CheckBigPropertyChainVisitor(
                                    propertyRefs, inconsistencies, nodeValueIdFilter, relationshipValueIdFilter);
                            context.stores.bigPropertyValueStore.visitAllRecordChains(
                                    cursors, false, bigPropertyChainVisitor, from, to);
                        } catch (Exception e) {
                            logUnexpectedException(context, inconsistencies, StoreType.BIG_PROPERTY_VALUE, e);
                        }
                        numErrorsFoundInNarrowScan.add(inconsistencies.reportedInconsistencies());
                    }
                },
                alignedTo(
                        context.configuration.parallelWorkIdsPerChunk(),
                        context.stores.bigPropertyValueStore.recordUnitsPerPage()));
        context.parallelExecution.run(ContextTag.NON_INLINE_STORE_CHECKER, bigValuePartitions);

        // Vector stores
        context.stores.vectorStores.visitAllStores(store -> {
            var vectorPartitions = context.parallelExecution.partition(
                    LongRange.range(0, store.getHighId()), (from, to, last) -> () -> {
                        if (!hasErrors
                                && !narrowScanPartitionRelevantTo(from, to, mismatchingNodeRanges, mergedNodeHashes)
                                && !narrowScanPartitionRelevantTo(
                                        from, to, mismatchingRelationshipRanges, mergedRelationshipHashes)) {
                            return;
                        }

                        try (var inconsistencies = new SimpleStatistics.Map(context.summary)) {
                            try (CursorContext cursorContext = context.createCursorContextFor(TAG)) {
                                var vectorHeaderVisitor = new CheckVectorHeaderVisitor(
                                        propertyRefs, inconsistencies, nodeValueIdFilter, relationshipValueIdFilter);
                                store.scanHeaders(cursorContext, context.memoryTracker, vectorHeaderVisitor, from, to);
                            } catch (Exception e) {
                                logUnexpectedException(context, inconsistencies, StoreType.VECTOR, e);
                            }
                            numErrorsFoundInNarrowScan.add(inconsistencies.reportedInconsistencies());
                        }
                    });
            context.parallelExecution.run(ContextTag.NON_INLINE_STORE_CHECKER, vectorPartitions);
        });

        boolean unexpectedlyEmptyHanded = numErrorsFoundInNarrowScan.sum() == 0 && !hasErrors;
        if (unexpectedlyEmptyHanded) {
            try (var inconsistencies = new SimpleStatistics.Map(context.summary)) {
                context.logWarning(
                        inconsistencies.get(InconsistencyType.UNKNOWN_NON_INLINE_STORE),
                        "Detected a non-inlined value store inconsistency (hash mismatch), but did not find the exact location in a closer scan");
            }
        }
        assert !unexpectedlyEmptyHanded
                : "Detected a non-inlined value store inconsistency (hash mismatch), but did not find the exact location in a closer scan";
    }

    private static boolean narrowScanPartitionRelevantTo(
            long from, long to, List<LongRange> ranges, OwnerHashes hashes) {
        long fromIndexRange = from / hashes.entitiesPerRange;
        long toIndexRange = to / hashes.entitiesPerRange;
        for (LongRange range : ranges) {
            long rangeIndex = range.from() / hashes.entitiesPerRange;
            if (rangeIndex >= fromIndexRange && rangeIndex <= toIndexRange) {
                return true;
            }
        }
        return false;
    }

    private static LongPredicate valueIdFilter(List<LongRange> ranges, OwnerHashes hashes) {
        MutableIntSet rangeIds = IntSets.mutable.empty();
        ranges.forEach(range -> {
            assert range.from() % hashes.entitiesPerRange == 0;
            rangeIds.addAll(Math.toIntExact(range.from() / hashes.entitiesPerRange));
        });
        return v -> rangeIds.contains(Math.toIntExact(v / hashes.entitiesPerRange));
    }

    private void registerPropertyOwner(
            BlockPropertyCursor propertyCursor,
            ConcurrentMap<PropertyRef, AtomicInteger> propertyRefs,
            EntityType node,
            long entityId,
            SimpleStatistics.Map inconsistencies,
            LongPredicate valueIdFilter) {
        while (propertyCursor.next()) {
            if (propertyCursor.rawPropertyValue() instanceof ReadPointerValue pointerValue) {
                registerPropertyOwnerAndCheckValidity(
                        propertyRefs,
                        node,
                        propertyCursor.propertyKey(),
                        pointerValue,
                        entityId,
                        inconsistencies,
                        valueIdFilter);
            }
        }
    }

    private List<LongRange> extractMismatchingRanges(OwnerHashes ownerHashes) {
        List<LongRange> mismatchingRanges = new ArrayList<>();
        for (int range = 0; range < ownerHashes.numRanges; range++) {
            if (!ownerHashes.hashesMatch(OwnerHashes.ENTITY_POV, OwnerHashes.VALUE_POV, range)) {
                long size = ownerHashes.entitiesPerRange;
                mismatchingRanges.add(LongRange.range(size * range, size * (range + 1)));
            }
        }
        return mismatchingRanges;
    }

    private static int alignedTo(int count, int alignment) {
        return Math.ceilDiv(count, alignment) * alignment;
    }

    private static long figureOutHighestNonInlinedStoreId(Stores stores) {
        MutableLong highId = new MutableLong(stores.bigPropertyValueStore.getHighWrittenId() + 1);
        stores.vectorStores.visitAllStores((store) -> highId.setValue(Math.max(highId.longValue(), store.getHighId())));
        return highId.longValue();
    }

    private void checkProperties(
            EntityType entityType,
            long owner,
            List<IntObjectPair<BlockByteBuffer>> rawPropertyValues,
            StoreCursors cursors,
            SimpleStatistics.Map inconsistencies,
            TrackedReusableBlockByteBuffer reusedBuffer,
            OwnerHashesClients ownerHashesClients) {
        rawPropertyValues.forEach(property -> {
            var rawValue = property.getTwo();
            try {
                if (!PropertyValueFormat.isReadPointerValue(rawValue)) {
                    return;
                }

                var pointer = (ReadPointerValue) PropertyValueFormat.getPointer(
                        owner,
                        entityType.toPublicApi(),
                        rawValue,
                        context.stores.bigPropertyValueStore,
                        context.stores.vectorStores,
                        cursors,
                        reusedBuffer);
                if (pointer != null) {
                    long ownerToken = pointer.ownerToken(owner, entityType.toPublicApi());
                    visitPointers(
                            pointer,
                            (id, valueType, pointerType) -> ownerHashesClients.update(
                                    id,
                                    ownerToken,
                                    OwnerHashes.ENTITY_POV,
                                    valueType,
                                    pointerType,
                                    entityType.toPublicApi()));
                    ReadPointerValue nextIndirection = pointer.nextIndirection();
                    if (nextIndirection != null) {
                        long nextIndirectionOwnerToken = nextIndirection.ownerToken(owner, entityType.toPublicApi());
                        visitPointers(
                                nextIndirection,
                                (id, valueType, pointerType) -> ownerHashesClients.update(
                                        id,
                                        nextIndirectionOwnerToken,
                                        OwnerHashes.ENTITY_POV,
                                        valueType,
                                        pointerType,
                                        entityType.toPublicApi()));
                    }
                }
            } catch (Exception e) {
                logUnexpectedException(context, inconsistencies, StoreType.VECTOR, e);
            }
        });
    }

    /**
     * This is all due to how vector arrays are stored in block format, it's basically an array of pointers
     * read from the specific {@link PropertyValueFormat.VectorPointerArrayReadValue}.
     */
    private static <T extends PointerVisitor> T visitPointers(ReadPointerValue pointerValue, T visitor) {
        if (pointerValue instanceof PropertyValueFormat.VectorPointerArrayReadValue vectorPointerArray) {
            for (VectorPropertyValueRecord.VectorRecordId vectorId : vectorPointerArray.vectorIds()) {
                visitor.accept(vectorId.id(), vectorId.idType().uniqueId(), PointerType.VECTOR);
            }
        } else if (pointerValue instanceof PropertyValueFormat.VectorReadPointerValue vectorPointer) {
            visitor.accept(vectorPointer.pointer(), vectorPointer.idType().uniqueId(), PointerType.VECTOR);
        } else {
            visitor.accept(
                    pointerValue.pointer(),
                    bigValueType(pointerValue.getExternalType(), pointerValue.isArray()),
                    pointerValue.getPointerType());
        }
        return visitor;
    }

    private static int bigValueType(byte externalType, boolean isArray) {
        return externalType | (isArray ? 0x100 : 0);
    }

    private void checkPointerValidity(
            EntityType entityType,
            long owner,
            SimpleStatistics.Map inconsistencies,
            int keyId,
            PropertyValueFormat.ValidityCheckPointer pointer)
            throws IOException {
        if (pointer == null || !pointer.isValid()) {
            var pointerType =
                    Optional.ofNullable(pointer).map(PropertyValueFormat.ValidityCheckPointer::getPointerType);
            var inconsistencyType =
                    pointerType.map(this::inconsistencyTypeOf).orElse(InconsistencyType.UNKNOWN_NON_INLINE_STORE);
            var storeType = pointerType.map(this::storeTypeOf).orElse(StoreType.UNKNOWN_NON_INLINE);
            context.logError(
                    inconsistencies.get(inconsistencyType),
                    "The value in the %s for the `%s` is not valid for `%s`",
                    storeType.store(),
                    context.token(BlockConsistencyChecker.TokenType.PROPERTY_KEY, keyId),
                    entityType.withId(owner));
        }
    }

    private InconsistencyType inconsistencyTypeOf(PointerType pointerType) {
        return switch (pointerType) {
            case BIG_PROPERTY -> InconsistencyType.BIG_PROPERTY_VALUE_STORE;
            case VECTOR -> InconsistencyType.VECTOR_STORE;
        };
    }

    private StoreType storeTypeOf(PointerType pointerType) {
        return switch (pointerType) {
            case BIG_PROPERTY -> StoreType.BIG_PROPERTY_VALUE;
            case VECTOR -> StoreType.VECTOR;
        };
    }

    private class HashBigPropertyOwnersVisitor implements RecordChainVisitor {
        private final OwnerHashesClients ownerHashes;
        private final SimpleStatistics.Map inconsistencies;
        private final AtomicBoolean errorSignal;

        private long ownerToken;
        private org.neo4j.common.EntityType ownerType;
        private boolean firstRecordForOwner;
        private boolean inUse;
        private byte externalType;
        private boolean isArray;

        HashBigPropertyOwnersVisitor(
                OwnerHashesClients ownerHashes, SimpleStatistics.Map inconsistencies, AtomicBoolean errorSignal) {
            this.ownerHashes = ownerHashes;
            this.inconsistencies = inconsistencies;
            this.errorSignal = errorSignal;
        }

        @Override
        public void ownerToken(
                long ownerToken,
                org.neo4j.common.EntityType ownerType,
                boolean inUse,
                byte externalType,
                boolean isArray) {
            this.ownerToken = ownerToken;
            this.ownerType = ownerType;
            this.firstRecordForOwner = true;
            this.inUse = inUse;
            this.externalType = externalType;
            this.isArray = isArray;
        }

        @Override
        public void accept(BigPropertyValueRecord record, long nextId) {
            if (firstRecordForOwner) {
                firstRecordForOwner = false;
                // Explicitly excluding unused big-value records increases the chance of finding actual
                // mismatches between entities' and values' POV
                if (inUse) {
                    ownerHashes.update(
                            record.id(),
                            ownerToken,
                            OwnerHashes.VALUE_POV,
                            bigValueType(externalType, isArray),
                            PointerType.BIG_PROPERTY,
                            ownerType);
                }
            }
        }

        @Override
        public void error(IOException e) {
            errorSignal.set(true);
        }
    }

    /**
     * @param externalHeaderVisitor may be {@code null}.
     */
    private record HashVectorOwnersVisitor(
            VectorStore.VectorStoreHeaderVisitor externalHeaderVisitor,
            OwnerHashesClients ownerHashesClients,
            Context context,
            SimpleStatistics.Map inconsistencies,
            AtomicBoolean errorSignal)
            implements VectorStore.VectorStoreHeaderVisitor {
        @Override
        public void visit(
                VectorStoreIdType idType,
                long id,
                long ownerId,
                BlockFormatVersion version,
                org.neo4j.common.EntityType ownerType,
                boolean inUse) {
            // First forward to external visitor, if any.
            if (externalHeaderVisitor != null) {
                externalHeaderVisitor.visit(idType, id, ownerId, version, ownerType, inUse);
            }

            if (inUse) {
                ownerHashesClients.update(
                        id, ownerId, OwnerHashes.VALUE_POV, idType.uniqueId(), PointerType.VECTOR, ownerType);
            }
        }

        @Override
        public void error(IOException e) {
            errorSignal.set(true);
            if (externalHeaderVisitor != null) {
                try {
                    externalHeaderVisitor.error(e);
                } catch (IOException ex) {
                    // don't rethrow
                }
            }
        }
    }

    private record OwnerHashesClients(OwnerHashes.OwnerClient node, OwnerHashes.OwnerClient relationship)
            implements AutoCloseable {
        void update(
                long valueId,
                long ownerToken,
                int type,
                int valueType,
                PointerType pointerType,
                org.neo4j.common.EntityType entityType) {
            if (entityType == org.neo4j.common.EntityType.NODE) {
                node.update(valueId, ownerToken, type, valueType, pointerType);
            } else {
                relationship.update(valueId, ownerToken, type, valueType, pointerType);
            }
        }

        @Override
        public void close() {
            try (node;
                    relationship) {}
        }
    }

    /**
     * For relationships, the big value owner token isn't the whole/actual relationship ID,
     * but rather just the "compact" version of it (schema + localId). This means that we can't quite use the
     * node ID as key here (to decide which range each hash goes into), but rather have to use value record ID as key.
     * Only one Hashes for all the non-inlined stores is used, otherwise there'll be an unbounded number of those
     * due to vector stores. The hash ranges are spaced for the non-inlined store with the highest highId.
     */
    private static class OwnerHashes extends Hashes {
        private static final int MAX_NBR_RANGES = 10_000;
        private static final int ENTITY_POV = 0;
        private static final int VALUE_POV = 1;
        private static final int NUM_TYPES = 2;

        OwnerHashes(long highIdOfHighestNonInlinedStore, int maxNumRanges) {
            super(NUM_TYPES, highIdOfHighestNonInlinedStore, maxNumRanges);
        }

        @Override
        OwnerClient newClient() {
            return new OwnerClient();
        }

        class OwnerClient extends Client {
            void update(long valueId, long ownerToken, int type, int valueType, PointerType storeType) {
                int rangeIndex = rangeIndex(valueId);
                long msb = hashMSBDependentData(ownerToken, valueId, valueType, storeType.ordinal());
                long lsb = hashLSBDependentData(ownerToken, valueId, valueType, storeType.ordinal(), msb);
                super.update(type, rangeIndex, msb, lsb);
            }
        }
    }

    /**
     * Registers the given owner (which is an entity ID) in {@code propertyRefs}.
     * This is done so that later we can check for dangling properties in the non-inline stores.
     * If, when scanning the non-inline stores, we find _more_ properties pointing to an owner
     * than the owner had properties, we have a dangling property in the non-inline store.
     */
    private void registerPropertyOwnerAndCheckValidity(
            ConcurrentMap<PropertyRef, AtomicInteger> propertyRefs,
            EntityType entityType,
            int keyId,
            ReadPointerValue pointer,
            long owner,
            SimpleStatistics.Map inconsistencies,
            LongPredicate valueIdFilter) {
        try {
            int delta = visitPointers(pointer, new PassCounter(valueIdFilter)).delta;
            if (delta > 0) {
                long ownerToken = pointer.getPointerType().toOwnerToken(owner, entityType.toPublicApi());
                propertyRefs
                        .computeIfAbsent(new PropertyRef(ownerToken, entityType), ref -> new AtomicInteger())
                        .addAndGet(delta);
            }
            checkPointerValidity(entityType, owner, inconsistencies, keyId, pointer);
            var next = pointer.nextIndirection();
            if (next != null) {
                // vector-array living inside a big-value
                registerPropertyOwnerAndCheckValidity(
                        propertyRefs, entityType, keyId, next, owner, inconsistencies, valueIdFilter);
            }
        } catch (Exception e) {
            var storeType =
                    switch (pointer.getPointerType()) {
                        case VECTOR -> StoreType.VECTOR;
                        case BIG_PROPERTY -> StoreType.BIG_PROPERTY_VALUE;
                    };
            logUnexpectedException(context, inconsistencies, storeType, e);
        }
    }

    /**
     * Checks property ownership from the non-inlined value store's POV, comparing against what was registered
     * from the entities' side
     */
    private void checkPropertyOwner(
            ConcurrentMap<PropertyRef, AtomicInteger> propertyRefs,
            long ownerToken,
            org.neo4j.common.EntityType ownerType,
            SimpleStatistics.Map inconsistencies,
            InconsistencyType inconsistencyType,
            StoreType valueStoreType) {
        final var ref = new PropertyRef(ownerToken, EntityType.fromPublicApi(ownerType));
        final var count = propertyRefs.get(ref);
        boolean reportDangling = count == null;
        if (count != null) {
            int decremented = count.decrementAndGet();
            reportDangling = decremented < 0;
            if (decremented == 0) {
                propertyRefs.remove(ref);
            }
        }

        if (reportDangling) {
            final var entityStoreType = (ref.type() == EntityType.NODE) ? StoreType.NODE : StoreType.RELATIONSHIP;
            context.logWarning(
                    inconsistencies.get(inconsistencyType),
                    "A property for `%s` is found in the %s that was not found in the corresponding %s",
                    ref.type().withId(ref.owner()),
                    valueStoreType.store(),
                    entityStoreType.store());
        }
    }

    private record PropertyRef(long owner, EntityType type) {}

    private class CheckBigPropertyChainVisitor implements RecordChainVisitor {
        private final ConcurrentMap<PropertyRef, AtomicInteger> propertyRefs;
        private final SimpleStatistics.Map inconsistencies;
        private final LongPredicate nodeValueIdFilter;
        private final LongPredicate relationshipValueIdFilter;

        private long ownerToken;
        private org.neo4j.common.EntityType ownerType;
        private boolean inUse;
        private boolean firstRecord;

        CheckBigPropertyChainVisitor(
                ConcurrentMap<PropertyRef, AtomicInteger> propertyRefs,
                SimpleStatistics.Map inconsistencies,
                LongPredicate nodeValueIdFilter,
                LongPredicate relationshipValueIdFilter) {
            this.propertyRefs = propertyRefs;
            this.inconsistencies = inconsistencies;
            this.nodeValueIdFilter = nodeValueIdFilter;
            this.relationshipValueIdFilter = relationshipValueIdFilter;
        }

        @Override
        public void ownerToken(
                long ownerToken,
                org.neo4j.common.EntityType ownerType,
                boolean inUse,
                byte externalType,
                boolean isArray) {
            this.ownerToken = ownerToken;
            this.ownerType = ownerType;
            this.inUse = inUse;
            this.firstRecord = true;
        }

        @Override
        public void accept(BigPropertyValueRecord record, long nextId) {
            if (firstRecord && inUse) {
                firstRecord = false;
                var valueIdFilter =
                        switch (ownerType) {
                            case NODE -> nodeValueIdFilter;
                            case RELATIONSHIP -> relationshipValueIdFilter;
                        };

                if (valueIdFilter.test(record.id())) {
                    checkPropertyOwner(
                            propertyRefs,
                            ownerToken,
                            ownerType,
                            inconsistencies,
                            InconsistencyType.BIG_PROPERTY_VALUE_STORE,
                            StoreType.BIG_PROPERTY_VALUE);
                }
            }
        }

        @Override
        public void error(IOException e) {
            logUnexpectedException(context, inconsistencies, StoreType.BIG_PROPERTY_VALUE, e);
        }
    }

    private class CheckVectorHeaderVisitor implements VectorStore.VectorStoreHeaderVisitor {
        private final ConcurrentMap<PropertyRef, AtomicInteger> propertyRefs;
        private final SimpleStatistics.Map inconsistencies;
        private final LongPredicate nodeValueIdFilter;
        private final LongPredicate relationshipValueIdFilter;

        CheckVectorHeaderVisitor(
                ConcurrentMap<PropertyRef, AtomicInteger> propertyRefs,
                SimpleStatistics.Map inconsistencies,
                LongPredicate nodeValueIdFilter,
                LongPredicate relationshipValueIdFilter) {
            this.propertyRefs = propertyRefs;
            this.inconsistencies = inconsistencies;
            this.nodeValueIdFilter = nodeValueIdFilter;
            this.relationshipValueIdFilter = relationshipValueIdFilter;
        }

        @Override
        public void visit(
                VectorStoreIdType idType,
                long id,
                long ownerId,
                BlockFormatVersion version,
                org.neo4j.common.EntityType ownerType,
                boolean inUse) {
            if (inUse) {
                var valueIdFilter =
                        switch (ownerType) {
                            case NODE -> nodeValueIdFilter;
                            case RELATIONSHIP -> relationshipValueIdFilter;
                        };
                if (valueIdFilter.test(id)) {
                    checkPropertyOwner(
                            propertyRefs,
                            ownerId,
                            ownerType,
                            inconsistencies,
                            InconsistencyType.VECTOR_STORE,
                            StoreType.VECTOR);
                }
            }
        }

        @Override
        public void error(IOException e) {
            logUnexpectedException(context, inconsistencies, StoreType.VECTOR, e);
        }
    }

    private static class PassCounter implements PointerVisitor {
        private final LongPredicate filter;
        private int delta;

        PassCounter(LongPredicate filter) {
            this.filter = filter;
        }

        @Override
        public void accept(long pointerId, int valueType, PointerType pointerType) {
            if (filter.test(pointerId)) {
                delta++;
            }
        }
    }

    private interface PointerVisitor {
        void accept(long pointerId, int valueType, PointerType pointerType);
    }
}
