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

import static org.apache.commons.lang3.ArrayUtils.EMPTY_INT_ARRAY;
import static org.neo4j.common.EntityType.NODE;
import static org.neo4j.internal.blockformat.BlockConstants.NULL;
import static org.neo4j.internal.blockformat.consistency.StoreReader.checkToken;
import static org.neo4j.memory.EmptyMemoryTracker.INSTANCE;
import static org.neo4j.values.storable.Values.NO_VALUE;

import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Predicate;
import java.util.stream.StreamSupport;
import org.apache.commons.lang3.ArrayUtils;
import org.apache.commons.lang3.mutable.MutableLong;
import org.eclipse.collections.api.factory.primitive.IntSets;
import org.eclipse.collections.api.list.primitive.IntList;
import org.eclipse.collections.api.list.primitive.LongList;
import org.eclipse.collections.api.map.primitive.IntObjectMap;
import org.eclipse.collections.api.map.primitive.MutableIntObjectMap;
import org.eclipse.collections.api.map.primitive.MutableObjectIntMap;
import org.eclipse.collections.api.set.primitive.IntSet;
import org.eclipse.collections.api.set.primitive.MutableIntSet;
import org.eclipse.collections.api.set.primitive.MutableLongSet;
import org.eclipse.collections.api.tuple.primitive.IntObjectPair;
import org.eclipse.collections.impl.factory.primitive.IntObjectMaps;
import org.eclipse.collections.impl.factory.primitive.LongLists;
import org.eclipse.collections.impl.factory.primitive.LongSets;
import org.eclipse.collections.impl.factory.primitive.ObjectIntMaps;
import org.neo4j.collection.PrimitiveArrays;
import org.neo4j.consistency.checking.ConsistencyCheckIncompleteException;
import org.neo4j.function.ThrowingAction;
import org.neo4j.graphdb.Direction;
import org.neo4j.hashing.HashFunction;
import org.neo4j.internal.blockformat.BlockByteBuffer;
import org.neo4j.internal.blockformat.BlockCachedStoreCursors;
import org.neo4j.internal.blockformat.BlockPropertyCursor;
import org.neo4j.internal.blockformat.PropertyValueFormat;
import org.neo4j.internal.blockformat.RelationshipId;
import org.neo4j.internal.blockformat.RelationshipIdMapRecord;
import org.neo4j.internal.blockformat.consistency.BlockConsistencyChecker.Context;
import org.neo4j.internal.blockformat.consistency.BlockConsistencyChecker.ContextTag;
import org.neo4j.internal.blockformat.consistency.BlockConsistencyChecker.EntityType;
import org.neo4j.internal.blockformat.consistency.BlockConsistencyChecker.InconsistencyType;
import org.neo4j.internal.blockformat.consistency.BlockConsistencyChecker.SimpleStatistics;
import org.neo4j.internal.blockformat.consistency.BlockConsistencyChecker.StoreType;
import org.neo4j.internal.blockformat.consistency.BlockConsistencyChecker.TokenType;
import org.neo4j.internal.helpers.collection.PrefetchingResourceIterator;
import org.neo4j.internal.schema.ConstraintDescriptor;
import org.neo4j.internal.schema.IndexDescriptor;
import org.neo4j.internal.schema.SchemaPatternMatchingType;
import org.neo4j.internal.schema.constraints.IndexBackedConstraintDescriptor;
import org.neo4j.io.IOUtils;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.kernel.api.index.IndexAccessor;
import org.neo4j.kernel.api.index.IndexEntriesReader;
import org.neo4j.kernel.api.index.ValueIndexReader;
import org.neo4j.kernel.impl.index.schema.EntityTokenRange;
import org.neo4j.kernel.impl.index.schema.IndexUsageTracking;
import org.neo4j.storageengine.api.PropertySelection;
import org.neo4j.storageengine.api.RelationshipDirection;
import org.neo4j.storageengine.api.RelationshipSelection;
import org.neo4j.storageengine.api.StorageEntityCursor;
import org.neo4j.storageengine.api.cursor.StoreCursors;
import org.neo4j.values.storable.Value;

public class IndexValuesConsistencyChecker implements StoreReader.Visitor {
    private static final ContextTag TAG = ContextTag.INDEX_CHECKER;
    private static final int MAX_NBR_MISMATCHING_RANGES_PER_INDEX = 1_000;

    /**
     * The point in time by which v5.16 had been rolled out in Aura.
     */
    static final long V516_ROLLOUT_COMPLETION = ZonedDateTime.of(2024, 1, 22, 10, 34, 0, 0, ZoneId.of("CET"))
            .toInstant()
            .toEpochMilli();

    private final Context context;
    private final IndexReaders indexReaders;

    IndexValuesConsistencyChecker(Context context, long maxMemoryPerChecker) {
        this.context = context;
        this.indexReaders = new IndexReaders(maxMemoryPerChecker);
    }

    @Override
    public VisitorResource instantiateThreadLocalResource(
            CursorContext cursorContext, StoreCursors storeCursors, Stage stage, long fromNodeId, long toNodeId) {
        if (stage.equals(Stage.SPARSE) || stage.equals(Stage.DENSE)) {
            return new VisitorResource(
                    context,
                    cursorContext,
                    stage.equals(Stage.DENSE),
                    fromNodeId,
                    toNodeId,
                    indexReaders.hashesForLargeIndexes.nextPartition(),
                    indexReaders.hashesForSmallIndexes.nextPartition());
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
        if (Stage.SPARSE == visitorContext.stage()) {
            VisitorResource resource = visitorContext.threadLocalResource(this);
            resource.nodeTokenIndexCheckForEntity(nodeId, labels, visitorContext.inconsistencies());
            checkProperties(EntityType.NODE, nodeId, labels, propertyValues, visitorContext.cursors(), resource);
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
            VisitorResource resource = visitorContext.threadLocalResource(this);
            checkProperties(
                    EntityType.RELATIONSHIP,
                    relationshipId,
                    new int[] {type},
                    propertyValues,
                    visitorContext.cursors(),
                    resource);
        }
    }

    @Override
    public void visitNodeAfter(
            long nodeId,
            IntList relationshipTypes,
            IntList outgoingRelationshipTypes,
            IntList incomingRelationshipTypes,
            int[] labels,
            StoreReader.VisitorContext visitorContext) {
        if (Stage.SPARSE == visitorContext.stage()) {
            VisitorResource resource = visitorContext.threadLocalResource(this);
            resource.relationshipTokenIndexCheckForEntity(
                    nodeId,
                    relationshipTypes.toSortedArray(),
                    outgoingRelationshipTypes.toSortedArray(),
                    visitorContext.inconsistencies());
        }
    }

    void check() throws ConsistencyCheckIncompleteException {
        // TODO move this out?
        if (context.consistencyFlags.checkStructure()) {
            new IndexStructureConsistencyChecker(context).check();
        }

        try (var inconsistencies = context.inconsistencies();
                var cursorContext = context.createCursorContextFor(TAG);
                var storeCursors = new BlockCachedStoreCursors(context.stores, cursorContext)) {
            indexReaders.readAndHashIndexes(inconsistencies, cursorContext);
            indexReaders.checkIndexHashes(inconsistencies, cursorContext, storeCursors);
        }
    }

    private void checkProperties(
            EntityType entityType,
            long entityId,
            int[] entityTokens,
            IntObjectMap<Value> properties,
            StoreCursors storeCursors,
            VisitorResource resource) {
        var relevantIndexes = context.schemaCache.getValueIndexesRelatedTo(
                entityTokens, EMPTY_INT_ARRAY, properties.keySet().toSortedArray(), true, entityType.toPublicApi());
        for (var index : relevantIndexes) {
            var relevantValues = entityIntersectionWithSchema(entityTokens, properties, index);
            if (relevantValues != null) {
                if (hasValues(index)) {
                    indexReaders.check(index, entityId, hash(relevantValues), storeCursors, resource);
                } else {
                    indexReaders.check(index, entityId, entityId, storeCursors, resource);
                }
            }
        }
    }

    private static boolean hasValues(IndexDescriptor index) {
        return index.getCapability().supportsReturningValues();
    }

    /**
     * Note that if there are values to hash, then the lsb of the hash will never be set. If the values provided are
     * null, then zero will be returned, i.e. NO_VALUES.
     * @param values the values to hash
     * @return the hash value
     */
    private static long hash(Value[] values) {
        var hash = 0L;
        final var hashFunction = HashFunction.incrementalXXH64();
        hash = hashFunction.initialise(values.length);
        // include ordinal in hash to be able to find entities with switched order of the values.
        for (int i = 0; i < values.length; i++) {
            // hashCode is representation-agnostic (e.g. 1 and 1.0 or 'a' and "a" hash alike) while
            // updateHash is not, which would hide uniqueness violations between index-equal values.
            hash = hashFunction.update(hash, (long) values[i].hashCode() * (i + 1));
        }
        hash = hashFunction.finalise(hash);
        // ensure that a zero value never comes out of this block so the shift has something to move below
        hash = hash == 0 ? 1 : hash;

        return hash << 1;
    }

    static class EntityTokens {

        private final MutableLongSet entities;

        private final EntityTokenRange range;

        EntityTokens(EntityTokenRange range) {
            this.range = range;
            this.entities = LongSets.mutable.of(range.entities());
        }

        boolean covers(long entity) {
            return range.covers(entity);
        }

        boolean isBelow(long entity) {
            return range.isBelow(entity);
        }

        int[] tokens(long entity) {
            entities.remove(entity);
            return sortAndDeduplicate(range.tokens(entity));
        }

        LongList additionalIndexTokens(long fromEntityId, long toEntityId) {
            final var entitiesWithTokens = LongLists.mutable.empty();
            entities.forEach(entity -> {
                if (entity >= fromEntityId && entity < toEntityId && range.tokens(entity).length > 0) {
                    entitiesWithTokens.add(entity);
                }
            });
            return entitiesWithTokens;
        }

        private static int[] sortAndDeduplicate(int[] labels) {
            if (ArrayUtils.isNotEmpty(labels)) {
                final var copy = Arrays.copyOf(labels, labels.length);
                Arrays.sort(copy);
                return PrimitiveArrays.deduplicate(copy);
            }
            return labels;
        }
    }

    private static class IndexHashes extends Hashes {
        private static final int OFFSET_INDEX = 0;
        private static final int OFFSET_STORE = 1;
        private static final int NUM_TYPES = 2;
        private static final int MAX_NUM_BUCKETS_LARGE = 100_000;
        private static final int MAX_NUM_BUCKETS_SMALL = 100;

        private final MutableObjectIntMap<IndexDescriptor> indexToId;
        final List<IndexDescriptor> indexes;

        IndexHashes(List<IndexDescriptor> indexes, long highNodeId, int maxNumberOfRanges) {
            super(indexes.size() * NUM_TYPES, highNodeId, maxNumberOfRanges);
            this.indexToId = ObjectIntMaps.mutable.withInitialCapacity(indexes.size());
            for (int i = 0; i < indexes.size(); i++) {
                indexToId.put(indexes.get(i), i * NUM_TYPES);
            }
            this.indexes = indexes;
        }

        void updateStoreHashes(IndexDescriptor index, long nodeId, long entityId, long dataHash) {
            updateHashes(index, OFFSET_STORE, nodeId, entityId, dataHash);
        }

        void updateIndexHashes(IndexDescriptor index, long nodeId, long entityId, long dataHash) {
            updateHashes(index, OFFSET_INDEX, nodeId, entityId, dataHash);
        }

        private void updateHashes(IndexDescriptor index, int offset, long nodeId, long entityId, long dataHash) {
            var type = type(index, offset);
            long msb = hashMSBDependentData(entityId, dataHash);
            long lsb = hashLSBDependentData(entityId, dataHash, msb);
            update(type, rangeIndex(nodeId), msb, lsb);
        }

        private int type(IndexDescriptor index, int offset) {
            return indexToId.get(index) + offset;
        }

        boolean checkHashesMatch(IndexDescriptor index, int rangeIndex) {
            return hashesMatch(type(index, OFFSET_INDEX), type(index, OFFSET_STORE), rangeIndex);
        }

        long getNumberOfStoreUpdates(IndexDescriptor index, int rangeIndex) {
            return getNumberOfUpdates(index, rangeIndex, OFFSET_STORE);
        }

        long getNumberOfIndexUpdates(IndexDescriptor index, int rangeIndex) {
            return getNumberOfUpdates(index, rangeIndex, OFFSET_INDEX);
        }

        private long getNumberOfUpdates(IndexDescriptor index, int rangeIndex, int offset) {
            return getNumberOfUpdates(type(index, offset), rangeIndex);
        }
    }

    private class IndexReaders {
        private final PartitionedHashes<IndexHashes> hashesForLargeIndexes;
        private final PartitionedHashes<IndexHashes> hashesForSmallIndexes;

        private IndexReaders(long maxMemoryPerChecker) {
            var descriptors = context.indexAccessors.onlineRules();
            var largeIndexes = descriptors.stream()
                    .filter(context.indexSizes::isIndexLarge)
                    .toList();
            var smallIndexes = descriptors.stream()
                    .filter(Predicate.not(context.indexSizes::isIndexLarge))
                    .toList();

            int numRangesForLargeIndexes = !largeIndexes.isEmpty()
                    ? Hashes.numRanges(
                            IndexHashes.MAX_NUM_BUCKETS_LARGE, 2 * largeIndexes.size(), context.numberOfThreads, (long)
                                    (maxMemoryPerChecker * 0.9))
                    : 1;

            int numRangesForSmallIndexes = !smallIndexes.isEmpty()
                    ? Hashes.numRanges(
                            IndexHashes.MAX_NUM_BUCKETS_SMALL, 2 * smallIndexes.size(), context.numberOfThreads, (long)
                                    (maxMemoryPerChecker * 0.1))
                    : 1;
            this.hashesForLargeIndexes = new PartitionedHashes<>(
                    () -> new IndexHashes(largeIndexes, context.x1HighId, numRangesForLargeIndexes),
                    context.numberOfThreads);
            this.hashesForSmallIndexes = new PartitionedHashes<>(
                    () -> new IndexHashes(smallIndexes, context.x1HighId, numRangesForSmallIndexes),
                    context.numberOfThreads);
        }

        void check(
                IndexDescriptor index,
                long entityId,
                long dataHash,
                StoreCursors storeCursors,
                VisitorResource visitorResource) {
            var hashes = context.indexSizes.isIndexLarge(index)
                    ? visitorResource.hashesForLargeIndexes
                    : visitorResource.hashesForSmallIndexes;
            var nodeId = nodeIdForRangeIndex(
                    entityId, index.schema().entityType(), storeCursors, visitorResource.relationshipIdMapRecord);
            hashes.updateStoreHashes(index, nodeId, entityId, dataHash);
        }

        private long nodeIdForRangeIndex(
                long entityId,
                org.neo4j.common.EntityType entityType,
                StoreCursors storeCursors,
                RelationshipIdMapRecord relationshipIdMapRecord) {
            if (entityType == NODE) {
                return entityId;
            }
            if (RelationshipId.isMapped(entityId)) {
                if (context.stores.relationshipIdMapStore.read(storeCursors, relationshipIdMapRecord, entityId)
                        && relationshipIdMapRecord.inUse()) {
                    return relationshipIdMapRecord.sourceNode();
                } else {
                    // this will end up in the "stray" range
                    return context.x1HighId;
                }
            } else {
                var scheme = RelationshipId.LocalScheme.decode(entityId);
                if (scheme == null) {
                    return NULL;
                }
                return scheme.nodeId(entityId);
            }
        }

        void readAndHashIndexes(SimpleStatistics.Map inconsistencies, CursorContext cursorContext)
                throws ConsistencyCheckIncompleteException {
            for (var index : context.indexAccessors.onlineRules()) {
                readAndHashIndex(inconsistencies, cursorContext, index);
            }
        }

        private void readAndHashIndex(
                SimpleStatistics.Map inconsistencies, CursorContext cursorContext, IndexDescriptor index)
                throws ConsistencyCheckIncompleteException {
            var hasValues = hasValues(index);
            var hashes = context.indexSizes.isIndexLarge(index) ? hashesForLargeIndexes : hashesForSmallIndexes;
            var accessor = context.indexAccessors.accessorFor(index);
            var isUnique = index.isUnique();
            var constraint = isUnique ? findConstraintForUniquenessIndex(index).orElse(null) : null;
            var partitions = accessor.newAllEntriesValueReader(context.numberOfThreads, cursorContext);

            // Keep state for uniqueness checking across the seams between the partitions later on
            var firstSeamData = new PartitionSeamData[partitions.length];
            var lastSeamData = new PartitionSeamData[partitions.length];
            var tasks = new ArrayList<ThrowingAction<Exception>>();
            for (var i = 0; i < partitions.length; i++) {
                var partitionIndex = i;
                var partition = partitions[partitionIndex];
                tasks.add(() -> {
                    try (var partitionCursorContext = context.createCursorContextFor(TAG);
                            var storeCursors = new BlockCachedStoreCursors(context.stores, partitionCursorContext)) {
                        readAndHashIndexPartition(
                                partition,
                                index,
                                hasValues,
                                hashes.nextPartition(),
                                storeCursors,
                                isUnique,
                                inconsistencies,
                                constraint,
                                firstSeamData,
                                lastSeamData,
                                partitionIndex);
                    }
                });
            }
            context.parallelExecution.run(ContextTag.INDEX_CHECKER, tasks);

            // Check the seams between the partitions
            if (isUnique) {
                for (var i = 0; i < partitions.length - 1; i++) {
                    var left = lastSeamData[i];
                    var right = firstSeamData[i + 1];
                    if (left != null
                            && right != null
                            && left.dataHash == right.dataHash
                            && Arrays.equals(left.values, right.values)) {
                        reportUniquenessConstraintViolation(
                                inconsistencies,
                                constraint,
                                EntityType.fromPublicApi(index.schema().entityType()),
                                left.entityId,
                                right.entityId);
                    }
                }
            }
        }

        private void readAndHashIndexPartition(
                IndexEntriesReader partition,
                IndexDescriptor index,
                boolean hasValues,
                IndexHashes hashes,
                BlockCachedStoreCursors storeCursors,
                boolean isUnique,
                SimpleStatistics.Map inconsistencies,
                ConstraintDescriptor constraint,
                PartitionSeamData[] firstSeamData,
                PartitionSeamData[] lastSeamData,
                int partitionIndex) {
            try (var reader = partition) {
                var entityType = index.schema().entityType();
                var blockEntityType = EntityType.fromPublicApi(entityType);
                long prevEntityId = -1;
                Value[] prevValues = null;
                long prevDataHash = -1;
                var relationshipIdMapRecord = new RelationshipIdMapRecord();
                while (reader.hasNext()) {
                    var entityId = reader.next();
                    var values = reader.values();
                    checkEntityIdWithinHighId(index, values, entityType, entityId, inconsistencies);
                    var dataHash = hasValues ? hash(values) : entityId;
                    hashes.updateIndexHashes(
                            index,
                            nodeIdForRangeIndex(entityId, entityType, storeCursors, relationshipIdMapRecord),
                            entityId,
                            dataHash);

                    // piggyback uniqueness checking while we're scanning the index
                    if (isUnique) {
                        if (prevValues != null) {
                            if (dataHash == prevDataHash && Arrays.equals(values, prevValues)) {
                                reportUniquenessConstraintViolation(
                                        inconsistencies, constraint, blockEntityType, prevEntityId, entityId);
                            }
                        } else {
                            firstSeamData[partitionIndex] = new PartitionSeamData(values, entityId, dataHash);
                        }
                    }

                    prevValues = values;
                    prevEntityId = entityId;
                    prevDataHash = dataHash;
                }
                lastSeamData[partitionIndex] = new PartitionSeamData(prevValues, prevEntityId, prevDataHash);
            }
        }

        private void checkEntityIdWithinHighId(
                IndexDescriptor index,
                Value[] values,
                org.neo4j.common.EntityType entityType,
                long entityId,
                SimpleStatistics.Map inconsistencies) {
            long nodeId = NULL;
            boolean checkNodeId = true;
            switch (entityType) {
                case NODE -> nodeId = entityId;
                case RELATIONSHIP -> {
                    if (RelationshipId.isMapped(entityId)) {
                        if (entityId >= context.relationshipIdMapHighId) {
                            context.logError(
                                    inconsistencies.get(InconsistencyType.INDEX),
                                    "Index `%s` has entry `%s` referring to %s, which is larger than high ID %d",
                                    index.getName(),
                                    Arrays.toString(values),
                                    EntityType.fromPublicApi(entityType).withId(entityId),
                                    context.relationshipIdMapHighId);
                        }
                        checkNodeId = false;
                    } else {
                        var scheme = RelationshipId.LocalScheme.decode(entityId);
                        if (scheme == null) {
                            context.logError(
                                    inconsistencies.get(InconsistencyType.INDEX),
                                    "Index `%s` has entry `%s` referring to %s, which is invalid",
                                    index.getName(),
                                    Arrays.toString(values),
                                    EntityType.fromPublicApi(entityType).withId(entityId));
                            return;
                        }

                        nodeId = scheme.nodeId(entityId);
                        int typeId = scheme.type(entityId);
                        checkToken(
                                context,
                                inconsistencies,
                                TokenType.RELATIONSHIP_TYPE,
                                -1,
                                typeId,
                                () -> String.format(
                                        "%s, indexed in `%s` with index entry %s",
                                        EntityType.RELATIONSHIP.withId(entityId),
                                        index.userDescription(context.tokenHolders),
                                        Arrays.toString(values)),
                                1);
                    }
                }
                default -> throw new IllegalArgumentException(entityType.name());
            }

            if (checkNodeId) {
                if (nodeId >= context.x1HighId) {
                    context.logError(
                            inconsistencies.get(InconsistencyType.INDEX),
                            "Index `%s` has entry `%s` referring to %s, which is larger than high ID %d",
                            index.getName(),
                            Arrays.toString(values),
                            EntityType.fromPublicApi(entityType).withId(entityId),
                            context.x1HighId);
                } else if (nodeId < 0) {
                    context.logError(
                            inconsistencies.get(InconsistencyType.INDEX),
                            "Index `%s` has entry `%s` referring to %s, which is negative",
                            index.getName(),
                            Arrays.toString(values),
                            EntityType.fromPublicApi(entityType).withId(entityId));
                }
            }
        }

        void checkIndexHashes(
                SimpleStatistics.Map inconsistencies,
                CursorContext cursorContext,
                BlockCachedStoreCursors storeCursors) {
            checkIndexHashes(hashesForSmallIndexes.merged(), inconsistencies, cursorContext, storeCursors);
            checkIndexHashes(hashesForLargeIndexes.merged(), inconsistencies, cursorContext, storeCursors);
        }

        private void checkIndexHashes(
                IndexHashes hashes,
                SimpleStatistics.Map inconsistencies,
                CursorContext cursorContext,
                BlockCachedStoreCursors storeCursors) {
            long inconsistenciesBefore = inconsistencies.reportedInconsistencies();
            boolean anyHashMismatch = false;
            Map<IndexDescriptor, MutableIntSet> secondLevelNarrowCheck = new HashMap<>();
            var mismatchingIndexesInThisRange = new ArrayList<IndexDescriptor>();
            for (var rangeIndex = 0; rangeIndex < hashes.numRanges; rangeIndex++) {
                mismatchingIndexesInThisRange.clear();
                for (var index : hashes.indexes) {
                    if (!hashes.checkHashesMatch(index, rangeIndex)) {
                        // TODO we could have an option where the details of the report are sacrificed for speed,
                        //  i.e. just log this fact and skip the narrow checks
                        //                        context.logError(inconsistencies.get(InconsistencyType.INDEX),
                        //                                "Index '%s' for `%s` mismatches data in store",
                        //                                index.getName(), index.schema().entityType().name());

                        mismatchingIndexesInThisRange.add(index);
                        anyHashMismatch = true;
                    }
                }

                if (!mismatchingIndexesInThisRange.isEmpty()) {
                    narrowCheckIndexHashesStoreToIndex(
                            mismatchingIndexesInThisRange,
                            hashes,
                            rangeIndex,
                            inconsistencies,
                            secondLevelNarrowCheck,
                            cursorContext,
                            storeCursors);
                }
            }

            for (var entry : secondLevelNarrowCheck.entrySet()) {
                narrowCheckIndexHashesIndexToStore(
                        entry.getKey(), hashes, entry.getValue(), inconsistencies, cursorContext, storeCursors);
            }
            if (anyHashMismatch && inconsistenciesBefore == inconsistencies.reportedInconsistencies()) {
                // This indicates we're lacking some check in the narrow phase. There is still a chance that
                // there were multiple corruptions in a range and we found a few of them, just not all.
                // At least we won't say that the store is consistent when it's not.
                context.logError(
                        inconsistencies.get(InconsistencyType.RELATIONSHIP),
                        "Detected at least one index value inconsistency (hash mismatch) but did not find the exact location in a closer scan.");
            }
        }

        private class NarrowSearch {
            private final IndexDescriptor index;
            private final int[] propertyKeyIds;
            private final boolean isNodeIndex;
            private final PropertySelection propertySelection;
            private final MutableLong actualStoreToIndexCorrectMatches = new MutableLong();
            private final MutableLong actualStoreToIndexMatches = new MutableLong();
            private final ValueIndexReader indexReader;
            private final MutableIntObjectMap<Value> properties = IntObjectMaps.mutable.empty();

            NarrowSearch(IndexDescriptor index) {
                this.index = index;
                this.propertyKeyIds = index.schema().getPropertyIds();
                this.isNodeIndex = index.schema().entityType() == NODE;
                this.propertySelection = PropertySelection.selection(propertyKeyIds);
                this.indexReader =
                        context.indexAccessors.accessorFor(index).newValueReader(IndexUsageTracking.NO_USAGE_TRACKING);
            }

            private void matchStoreEntityVsIndex(
                    SimpleStatistics.Map inconsistencies,
                    StorageEntityCursor entityCursor,
                    BlockPropertyCursor propertyCursor,
                    int[] entityTokens,
                    CursorContext cursorContext) {
                if (!index.schema().isAffected(entityTokens)) {
                    return;
                }

                readProperties(entityCursor, propertyCursor, properties, propertySelection);
                var relevantValues = entityIntersectionWithSchema(entityTokens, properties, index);
                if (relevantValues != null) {
                    actualStoreToIndexMatches.increment();
                    var entityId = entityCursor.entityReference();
                    var indexedCount =
                            indexReader.countIndexedEntities(entityId, cursorContext, propertyKeyIds, relevantValues);
                    if (indexedCount == 1) {
                        actualStoreToIndexCorrectMatches.increment();
                        return;
                    }
                    var entityType = EntityType.fromPublicApi(index.schema().entityType());
                    if (indexedCount == 0) {
                        // Exists in store, but missing from this index
                        context.logError(
                                inconsistencies.get(InconsistencyType.INDEX),
                                "No entry found in the index '%s' for `%s`",
                                index.getName(),
                                entityType.withId(entityId));
                    } else {
                        // Exists in store, and is indexed multiple times
                        context.logError(
                                inconsistencies.get(InconsistencyType.INDEX),
                                "Multiple entries found in the index '%s' for `%s`",
                                index.getName(),
                                entityType.withId(entityId));
                    }
                }
            }
        }

        private void narrowCheckIndexHashesStoreToIndex(
                List<IndexDescriptor> indexes,
                IndexHashes hashes,
                int rangeIndex,
                SimpleStatistics.Map inconsistencies,
                Map<IndexDescriptor, MutableIntSet> secondLevelNarrowCheck,
                CursorContext cursorContext,
                BlockCachedStoreCursors storeCursors) {
            var narrowSearchData = indexes.stream().map(NarrowSearch::new).toList();
            var narrowSearchDataNode =
                    narrowSearchData.stream().filter(n -> n.isNodeIndex).toList();
            var narrowSearchDataRelationship =
                    narrowSearchData.stream().filter(n -> !n.isNodeIndex).toList();
            var allRelationshipTypeTokens = IntSets.mutable.empty();
            narrowSearchDataRelationship.forEach(n -> {
                for (int entityTokenId : n.index.schema().getEntityTokenIds()) {
                    allRelationshipTypeTokens.add(entityTokenId);
                }
            });
            var relationshipSelection =
                    RelationshipSelection.selection(allRelationshipTypeTokens.toArray(), Direction.BOTH);
            try (var nodeCursor = context.cursorFactory.allocateNodeCursor(
                            cursorContext, storeCursors, context.memoryTracker);
                    var relationshipCursor = context.cursorFactory.allocateRelationshipTraversalCursor(
                            cursorContext, storeCursors, context.memoryTracker);
                    var propertyCursor =
                            context.cursorFactory.allocatePropertyCursor(cursorContext, storeCursors, INSTANCE)) {
                var fromNodeId = hashes.rangeStartId(rangeIndex);
                var toNodeId = hashes.rangeEndId(rangeIndex);
                var relationshipIdMapRecord = new RelationshipIdMapRecord();
                for (var nodeId = fromNodeId; nodeId < toNodeId; nodeId++) {
                    nodeCursor.single(nodeId);
                    if (!nodeCursor.next()) {
                        continue;
                    }

                    if (!narrowSearchDataNode.isEmpty()) {
                        var labels = nodeCursor.labels();
                        for (var narrowSearch : narrowSearchDataNode) {
                            narrowSearch.matchStoreEntityVsIndex(
                                    inconsistencies, nodeCursor, propertyCursor, labels, cursorContext);
                        }
                    }
                    if (!narrowSearchDataRelationship.isEmpty()) {
                        nodeCursor.relationships(relationshipCursor, relationshipSelection);
                        while (relationshipCursor.next()) {
                            var relid = relationshipCursor.currentRelationshipId();
                            long nodeToCheckThisRelationshipOn = NULL;
                            if (!RelationshipId.isMapped(relid)) {
                                nodeToCheckThisRelationshipOn =
                                        RelationshipId.LocalScheme.decode(relid).nodeId(relid);
                            } else if (context.stores.relationshipIdMapStore.read(
                                            storeCursors, relationshipIdMapRecord, relid)
                                    && relationshipIdMapRecord.inUse()) {
                                nodeToCheckThisRelationshipOn = relationshipIdMapRecord.sourceNode();
                            }

                            if (nodeToCheckThisRelationshipOn == nodeId) {
                                // Avoid duplicate checking of relationships
                                var type = new int[] {relationshipCursor.type()};
                                for (var narrowSearch : narrowSearchDataRelationship) {
                                    narrowSearch.matchStoreEntityVsIndex(
                                            inconsistencies, relationshipCursor, propertyCursor, type, cursorContext);
                                }
                            }
                        }
                    }
                }
            } finally {
                IOUtils.closeAllUnchecked(
                        narrowSearchData.stream().map(n -> n.indexReader).toArray(ValueIndexReader[]::new));
            }

            // Figure out whether we need to do the index->store check too
            for (var narrowSearch : narrowSearchData) {
                assert hashes.getNumberOfStoreUpdates(narrowSearch.index, rangeIndex)
                        == narrowSearch.actualStoreToIndexMatches.longValue();
                assert hashes.getNumberOfIndexUpdates(narrowSearch.index, rangeIndex)
                        >= narrowSearch.actualStoreToIndexCorrectMatches.longValue();
                var allFound = hashes.getNumberOfIndexUpdates(narrowSearch.index, rangeIndex)
                        == narrowSearch.actualStoreToIndexCorrectMatches.longValue();
                if (!allFound) {
                    var mismatchingRanges =
                            secondLevelNarrowCheck.computeIfAbsent(narrowSearch.index, i -> IntSets.mutable.empty());
                    if (mismatchingRanges.size() < MAX_NBR_MISMATCHING_RANGES_PER_INDEX) {
                        mismatchingRanges.add(rangeIndex);
                    }
                }
            }
        }

        private void narrowCheckIndexHashesIndexToStore(
                IndexDescriptor index,
                IndexHashes hashes,
                IntSet rangeIndexes,
                SimpleStatistics.Map inconsistencies,
                CursorContext cursorContext,
                BlockCachedStoreCursors storeCursors) {
            final var entityType = index.schema().entityType();
            boolean isNodeIndex = entityType == NODE;
            try (var reader = context.indexAccessors.accessorFor(index).newAllEntriesValueReader(1, cursorContext)[0];
                    var nodeCursor = context.cursorFactory.allocateNodeCursor(
                            cursorContext, storeCursors, context.memoryTracker);
                    var relationshipCursor = context.cursorFactory.allocateRelationshipScanCursor(
                            cursorContext, storeCursors, context.memoryTracker);
                    var propertyCursor =
                            context.cursorFactory.allocatePropertyCursor(cursorContext, storeCursors, INSTANCE)) {
                var relationshipIdMapRecord = new RelationshipIdMapRecord();
                var properties = IntObjectMaps.mutable.<Value>empty();
                var selection = PropertySelection.selection(index.schema().getPropertyIds());
                var entityCursor = isNodeIndex ? nodeCursor : relationshipCursor;
                while (reader.hasNext()) {
                    var entityId = reader.next();
                    if (rangeIndexes.contains(hashes.rangeIndex(
                            nodeIdForRangeIndex(entityId, entityType, storeCursors, relationshipIdMapRecord)))) {
                        entityCursor.single(entityId);
                        var existsInStore = false;
                        if (entityCursor.next()) {
                            readProperties(entityCursor, propertyCursor, properties, selection);
                            var relevantValues = entityIntersectionWithSchema(
                                    isNodeIndex ? nodeCursor.labels() : new int[] {relationshipCursor.type()},
                                    properties,
                                    index);
                            if (relevantValues != null) {
                                var indexValues = reader.values();
                                if (indexValues != null) {
                                    if (Arrays.equals(indexValues, relevantValues)) {
                                        existsInStore = true;
                                    }
                                } else {
                                    existsInStore = true;
                                }
                            }
                        }

                        if (!existsInStore) {
                            // This index entry should not exist
                            context.logError(
                                    inconsistencies.get(InconsistencyType.INDEX),
                                    "Found index entry for `%s` in index '%s', but with mismatching store values",
                                    EntityType.fromPublicApi(entityType).x1WithId(entityId),
                                    index.getName());
                        }
                    }
                }
            }
        }

        private static void readProperties(
                StorageEntityCursor entityCursor,
                BlockPropertyCursor propertyCursor,
                MutableIntObjectMap<Value> properties,
                PropertySelection propertySelection) {
            properties.clear();
            entityCursor.properties(propertyCursor, propertySelection);
            while (propertyCursor.next()) {
                properties.put(propertyCursor.propertyKey(), propertyCursor.propertyValue());
            }
        }
    }

    private void reportUniquenessConstraintViolation(
            SimpleStatistics.Map inconsistencies,
            ConstraintDescriptor constraint,
            EntityType blockEntityType,
            long prevEntityId,
            long entityId) {
        context.logError(
                inconsistencies.get(InconsistencyType.CONSTRAINT_VIOLATION),
                "Entities `%s` and `%s` violate property uniqueness constraint set by constraint '%s'",
                blockEntityType.withId(prevEntityId),
                blockEntityType.withId(entityId),
                constraint != null
                        ? constraint.userDescription(context.tokenHolders)
                        : "<Owning constraint not found>");
    }

    private Optional<ConstraintDescriptor> findConstraintForUniquenessIndex(IndexDescriptor index) {
        var candidates = StreamSupport.stream(context.schemaCache.constraints().spliterator(), false)
                .filter(ConstraintDescriptor::enforcesUniqueness)
                .filter(ConstraintDescriptor::isIndexBackedConstraint)
                .map(ConstraintDescriptor::asIndexBackedConstraint)
                .filter(IndexBackedConstraintDescriptor::hasOwnedIndexId)
                .filter(c -> c.ownedIndexId() == index.getId())
                .toList();
        if (candidates.size() == 1) {
            return Optional.of(candidates.get(0));
        }
        return Optional.empty();
    }

    private static Value[] entityIntersectionWithSchema(
            int[] entityTokens, IntObjectMap<Value> values, IndexDescriptor index) {
        final var schema = index.schema();
        if (!schema.isAffected(entityTokens)) {
            return null;
        }

        final var capability = index.getCapability();
        final var noValueIsValid = schema.schemaPatternMatchingType() == SchemaPatternMatchingType.PARTIAL_ANY_TOKEN;
        final var propertyKeyIds = schema.getPropertyIds();
        final var matched = new Value[propertyKeyIds.length];
        for (int i = 0; i < propertyKeyIds.length; i++) {
            var value = PropertyValueFormat.ensureEagerlyRead(values.get(propertyKeyIds[i]), INSTANCE);
            if (value == null || !capability.areValuesAccepted(value)) {
                if (!noValueIsValid) {
                    // shortcut!! ...also needed as RangeIndexCapability doesn't handle NO_VALUE as an optimisation
                    return null;
                }
                value = NO_VALUE;
            }
            matched[i] = value;
        }

        return capability.areValuesAccepted(matched) ? matched : null;
    }

    static class VisitorResource implements AutoCloseable {
        final PrefetchingResourceIterator<EntityTokens> nodeLabelIndexIterator;
        final PrefetchingResourceIterator<EntityTokens> relTypeIndexIterator;
        final RelationshipIdMapRecord relationshipIdMapRecord = new RelationshipIdMapRecord();
        final IndexHashes hashesForLargeIndexes;
        final IndexHashes hashesForSmallIndexes;
        private final Context context;
        private final long fromNodeId;
        private final long toNodeId;

        VisitorResource(
                Context context,
                CursorContext cursorContext,
                boolean denseStage,
                long fromNodeId,
                long toNodeId,
                IndexHashes hashesForLargeIndexes,
                IndexHashes hashesForSmallIndexes) {
            this.context = context;
            this.fromNodeId = fromNodeId;
            this.toNodeId = toNodeId;
            if (denseStage) {
                this.nodeLabelIndexIterator = null;
                this.relTypeIndexIterator = null;
            } else {
                this.nodeLabelIndexIterator =
                        tokensIterator(context.indexAccessors.nodeLabelIndex(), fromNodeId, toNodeId, cursorContext);
                this.relTypeIndexIterator = tokensIterator(
                        context.indexAccessors.relationshipTypeIndex(), fromNodeId, toNodeId, cursorContext);
            }
            this.hashesForLargeIndexes = hashesForLargeIndexes;
            this.hashesForSmallIndexes = hashesForSmallIndexes;
        }

        @Override
        public void close() throws Exception {
            try (var inconsistencies = context.inconsistencies()) {
                reportRemainingTokenLookupIndexInconsistencies(EntityType.NODE, inconsistencies);
                reportRemainingTokenLookupIndexInconsistencies(EntityType.RELATIONSHIP, inconsistencies);
            }

            IOUtils.closeAll(nodeLabelIndexIterator, relTypeIndexIterator);
        }

        private static PrefetchingResourceIterator<EntityTokens> tokensIterator(
                IndexAccessor accessor, long fromNodeId, long toNodeId, CursorContext cursorContext) {
            if (accessor == null) {
                return null;
            }

            final var tokens = accessor.newAllEntriesTokenReader(fromNodeId, toNodeId, cursorContext);
            final var iterator = tokens.iterator();
            return new PrefetchingResourceIterator<>() {
                @Override
                protected EntityTokens fetchNextOrNull() {
                    return iterator.hasNext() ? new EntityTokens(iterator.next()) : null;
                }

                @Override
                public void close() {
                    IOUtils.closeAllUnchecked(tokens);
                }
            };
        }

        void nodeTokenIndexCheckForEntity(long entity, int[] tokens, SimpleStatistics.Map inconsistencies) {
            if (nodeLabelIndexIterator == null) {
                return;
            }

            while (nodeLabelIndexIterator.hasNext()) {
                final var tokenRange = nodeLabelIndexIterator.peek();
                if (tokenRange.covers(entity)) {
                    final var indexTokens = tokenRange.tokens(entity);
                    if (!Arrays.equals(tokens, indexTokens)) {
                        context.logError(
                                inconsistencies.get(InconsistencyType.LABEL_TOKEN_STORE),
                                "The %s indexed tokens for `%s` did not match those found in the %s: %s vs. %s",
                                EntityType.NODE.toString(),
                                EntityType.NODE.x1WithId(entity),
                                StoreType.NODE.store(),
                                Arrays.toString(indexTokens),
                                Arrays.toString(tokens));
                    }
                    return;
                }

                if (tokenRange.isBelow(entity)) {
                    reportAdditionalIndexEntities(tokenRange, EntityType.NODE, inconsistencies);
                    nodeLabelIndexIterator.next();
                } else {
                    // token range skipped over provided entity so wait for store entities to catch up and log error
                    break;
                }
            }

            if (tokens.length > 0) {
                context.logError(
                        inconsistencies.get(InconsistencyType.LABEL_TOKEN_STORE),
                        tokens.length,
                        "The %s tokens %s for `%s` were not found in the %s",
                        EntityType.NODE.toString(),
                        Arrays.toString(tokens),
                        EntityType.NODE.x1WithId(entity),
                        StoreType.LABEL_INDEX.store());
            }
        }

        void relationshipTokenIndexCheckForEntity(
                long entity, int[] tokens, int[] outgoingTokens, SimpleStatistics.Map inconsistencies) {
            if (relTypeIndexIterator == null) {
                return;
            }

            while (relTypeIndexIterator.hasNext()) {
                final var tokenRange = relTypeIndexIterator.peek();
                if (tokenRange.covers(entity)) {
                    final var indexTokens = tokenRange.tokens(entity);

                    if (!IntSets.immutable.of(indexTokens).containsAll(outgoingTokens)) {
                        // Up until v5.16 the relationship type lookup index would
                        // cover relationship types with any relationship with it. Since then, it only contains
                        // types that have at least one outgoing relationship. The change was kind of a format change,
                        // although not really, except the consistency checker could no longer compare the two sets
                        // from store/index equally, rather subset.
                        context.logError(
                                inconsistencies.get(InconsistencyType.RELATIONSHIP_TYPE_TOKEN_STORE),
                                "The %s indexed tokens for `%s` are not a superset of the outgoing relationship types found in the %s: %s vs. %s",
                                EntityType.RELATIONSHIP.toString(),
                                EntityType.NODE.x1WithId(entity),
                                StoreType.RELATIONSHIP.store(),
                                Arrays.toString(indexTokens),
                                Arrays.toString(outgoingTokens));
                    } else if (!IntSets.immutable.of(tokens).containsAll(indexTokens)) {
                        // This can happen for relationships created prior to v5.16, but deleted after upgrading
                        // to v5.16 or later. The delete path no longer updates the target node.
                        logPreV516LookupIndexLeftover(
                                inconsistencies.get(InconsistencyType.RELATIONSHIP_TYPE_TOKEN_STORE),
                                "The %s indexed tokens for `%s` are not a subset of the relationship types found in the %s: %s vs. %s",
                                EntityType.RELATIONSHIP.toString(),
                                EntityType.NODE.x1WithId(entity),
                                StoreType.RELATIONSHIP.store(),
                                Arrays.toString(indexTokens),
                                Arrays.toString(tokens));
                    }

                    return;
                }

                if (tokenRange.isBelow(entity)) {
                    reportAdditionalIndexEntities(tokenRange, EntityType.RELATIONSHIP, inconsistencies);
                    relTypeIndexIterator.next();
                } else {
                    // token range skipped over provided entity so wait for store entities to catch up and log error
                    break;
                }
            }

            if (outgoingTokens.length > 0) {
                context.logError(
                        inconsistencies.get(InconsistencyType.RELATIONSHIP_TYPE_TOKEN_STORE),
                        outgoingTokens.length,
                        "The %s tokens %s for `%s` were not found in the %s",
                        EntityType.RELATIONSHIP.toString(),
                        Arrays.toString(outgoingTokens),
                        EntityType.NODE.x1WithId(entity),
                        StoreType.RELATIONSHIP_TYPE_INDEX.store());
            }
        }

        private void reportAdditionalIndexEntities(
                EntityTokens tokenRange, EntityType type, SimpleStatistics.Map inconsistencies) {
            var isNode = type == EntityType.NODE;
            final var entityStoreType = isNode ? StoreType.NODE : StoreType.RELATIONSHIP;
            final var tokenStoreType = isNode ? StoreType.LABEL_INDEX : StoreType.RELATIONSHIP_TYPE_INDEX;
            final var inconsistencyType =
                    isNode ? InconsistencyType.LABEL_TOKEN_STORE : InconsistencyType.RELATIONSHIP_TYPE_TOKEN_STORE;
            final var iterator =
                    tokenRange.additionalIndexTokens(fromNodeId, toNodeId).longIterator();
            while (iterator.hasNext()) {
                var nodeId = iterator.next();
                var statistics = inconsistencies.get(inconsistencyType);
                String message = "%s tokens for the entity `%s` were found in the %s but were not present in the %s";
                Object[] arguments = new Object[] {
                    type.toString(), EntityType.NODE.x1WithId(nodeId), tokenStoreType.store(), entityStoreType.store()
                };
                if (isNode) {
                    context.logError(statistics, message, arguments);
                } else {
                    // This can happen for relationships created prior to v5.16, but deleted after upgrading
                    // to v5.16 or later, where the target node has since been deleted as well. The delete path
                    // never updated the target node, so its entry outlives both the relationship and the node.
                    logPreV516LookupIndexLeftover(statistics, message, arguments);
                }
            }
        }

        /**
         * Logs an inconsistency of the relationship type lookup index that a store written before v5.16 can
         * legitimately contain, since the extra entries are filtered out when reading it. A store created after v5.16
         * had been rolled out everywhere cannot have them, so there it is a real inconsistency.
         */
        private void logPreV516LookupIndexLeftover(SimpleStatistics statistics, String format, Object... arguments) {
            if (context.storeCreationTime() < V516_ROLLOUT_COMPLETION) {
                context.logWarning(statistics, format, arguments);
            } else {
                context.logError(statistics, format, arguments);
            }
        }

        private void reportRemainingTokenLookupIndexInconsistencies(
                EntityType entityType, SimpleStatistics.Map inconsistencies) {
            var lookup = (entityType == EntityType.NODE) ? nodeLabelIndexIterator : relTypeIndexIterator;
            if (lookup == null) {
                return;
            }

            while (lookup.hasNext()) {
                reportAdditionalIndexEntities(lookup.peek(), entityType, inconsistencies);
                lookup.next();
            }
        }
    }

    private record PartitionSeamData(Value[] values, long entityId, long dataHash) {}
}
