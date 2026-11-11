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

import static java.lang.String.format;
import static org.apache.commons.lang3.ArrayUtils.EMPTY_BYTE_ARRAY;
import static org.apache.commons.lang3.ArrayUtils.EMPTY_INT_ARRAY;
import static org.neo4j.internal.blockformat.BlockCommand.Mode;
import static org.neo4j.internal.blockformat.BlockConstants.NULL;
import static org.neo4j.internal.blockformat.BlockLimitations.MAX_COLOCATED_RELATIONSHIP_PROPERTIES_DATA_BYTE_SIZE;
import static org.neo4j.internal.blockformat.NodeRelsFormat.buildRelationshipXDDataHeader;
import static org.neo4j.internal.blockformat.NodeRelsFormat.writeRelationshipX1DataHeader;
import static org.neo4j.internal.blockformat.NodeRelsFormat.writeRelationshipXDDataHeader;
import static org.neo4j.internal.blockformat.RelationshipsCommand.DenseRelationship;
import static org.neo4j.internal.blockformat.RelationshipsCommand.IndexData;
import static org.neo4j.memory.HeapEstimator.shallowSizeOfInstance;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.Comparator;
import java.util.Iterator;
import java.util.Objects;
import org.eclipse.collections.api.IntIterable;
import org.eclipse.collections.api.factory.primitive.IntLists;
import org.eclipse.collections.api.factory.primitive.LongLists;
import org.eclipse.collections.api.list.primitive.LongList;
import org.eclipse.collections.api.list.primitive.MutableIntList;
import org.eclipse.collections.api.list.primitive.MutableLongList;
import org.eclipse.collections.api.map.primitive.MutableIntIntMap;
import org.eclipse.collections.api.set.primitive.IntSet;
import org.eclipse.collections.api.tuple.primitive.IntIntPair;
import org.eclipse.collections.impl.list.mutable.FastList;
import org.eclipse.collections.impl.list.mutable.primitive.LongArrayList;
import org.eclipse.collections.impl.map.mutable.primitive.IntIntHashMap;
import org.neo4j.collection.trackable.HeapTrackingArrayList;
import org.neo4j.collection.trackable.HeapTrackingCollections;
import org.neo4j.collection.trackable.HeapTrackingIntArrayList;
import org.neo4j.collection.trackable.HeapTrackingIntHashSet;
import org.neo4j.collection.trackable.HeapTrackingLongArrayList;
import org.neo4j.common.EntityType;
import org.neo4j.graphdb.Direction;
import org.neo4j.graphdb.NotFoundException;
import org.neo4j.internal.blockformat.GraphUpdates.VersionCustomizations;
import org.neo4j.internal.blockformat.MutableProperties.Property;
import org.neo4j.internal.blockformat.VectorPropertyValueRecord.VectorRecordId;
import org.neo4j.internal.blockformat.dense.DenseRelationshipCursor;
import org.neo4j.internal.blockformat.huge.HugeEntityStore;
import org.neo4j.internal.id.IdSequenceProvider;
import org.neo4j.internal.kernel.api.exceptions.ConstraintViolationTransactionFailureException;
import org.neo4j.internal.kernel.api.exceptions.DeletedNodeStillHasRelationshipsException;
import org.neo4j.internal.schema.IndexDescriptor;
import org.neo4j.internal.schema.SchemaCache;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.storageengine.api.PropertySelection;
import org.neo4j.storageengine.api.RelationshipDirection;
import org.neo4j.storageengine.api.StorageProperty;
import org.neo4j.storageengine.api.cursor.StoreCursors;
import org.neo4j.storageengine.util.EagerDegrees;

public class MutableRelationships {
    public static final int MAX_SPARSE_RELS_PER_TYPE = 0xff;
    private static final BlockByteBuffer EMPTY_BUFFER = BlockByteBuffer.allocate(0);

    private enum MutationState {
        DELETED,
        UPDATED,
        CREATED
    }

    private MutationState state;
    private final boolean lenient;
    private final boolean singleSided;
    private FastList<Relationship> modifiedRelationships;
    private MutableLongList deletedRelationshipTombstones;

    /**
     * Creates an instance which can hold logical relationships (with their data) of a node, and able to convert that
     * into a physical command. idempotent logical changes will be ignored, e.g. removing a property that
     * a relationship doesn't have.
     * @param state one out of {@link MutationState#DELETED}, {@link MutationState#UPDATED} and {@link MutationState#CREATED}.
     * @param lenient if {@code true} then an additional assertion is made, triggering assertion errors in tests
     * trying to perform these types of (unexpected) idempotent changes.
     * @param singleSided should be provided as {@code false} if updates to relationships in the changeset as
     * a whole update both sides of the involved relationships (this is the typical case).
     * However, for e.g. import there are optimizations where one side of relationships are updated at a time,
     * and so providing {@code true} will handle updates/deletions of data that is shared between both sides,
     * e.g. big values and huge entity properties. Effectively only update the shared data on the node "side"
     * which is the smaller of the two.
     */
    MutableRelationships(MutationState state, boolean lenient, boolean singleSided) {
        this.state = state;
        this.lenient = lenient;
        this.singleSided = singleSided;
    }

    public static MutableRelationships create() {
        return new MutableRelationships(MutationState.CREATED, false, false);
    }

    public static MutableRelationships update() {
        return new MutableRelationships(MutationState.UPDATED, false, false);
    }

    public static MutableRelationships update(boolean lenient, boolean singleSided) {
        return new MutableRelationships(MutationState.UPDATED, lenient, singleSided);
    }

    public static MutableRelationships delete() {
        return new MutableRelationships(MutationState.DELETED, false, false);
    }

    public static MutableRelationships delete(boolean singleSided) {
        return new MutableRelationships(MutationState.DELETED, false, singleSided);
    }

    /**
     * Resets this object, i.e. modifiedRelationships will be cleared. All other state will remain the same.
     */
    public void resetInSameState() {
        this.modifiedRelationships = null;
        this.deletedRelationshipTombstones = null;
    }

    public int modifiedRelationshipsCount() {
        return modifiedRelationships == null ? 0 : modifiedRelationships.size();
    }

    public void deleted() {
        state = MutationState.DELETED;
    }

    public void track(Relationship relationship) {
        if (modifiedRelationships == null) {
            modifiedRelationships = new FastList<>();
        }
        modifiedRelationships.add(relationship);
    }

    /**
     * Tracks a relationship owned by this node that was created and deleted within this batch, so that its local id
     * gets a tombstone, see {@link GraphUpdates#relationshipDeletedInThisBatch(long)}.
     */
    void trackDeletedInThisBatch(long relationshipId) {
        if (deletedRelationshipTombstones == null) {
            deletedRelationshipTombstones = new LongArrayList();
        }
        var scheme = RelationshipId.LocalScheme.decode(relationshipId);
        deletedRelationshipTombstones.add(
                Tombstones.tombstone(scheme.type(relationshipId), scheme.localId(relationshipId)));
    }

    static IntSet getPropertyFilterForIndexes(SchemaCache schemaCache, int type, MemoryTracker memoryTracker) {
        // Check what properties are needed for indexing
        Iterator<IndexDescriptor> descriptors = schemaCache.indexesForRelationshipType(type);
        boolean hasNext = descriptors.hasNext();
        if (!hasNext) {
            return null;
        }
        HeapTrackingIntHashSet propertyFilter = HeapTrackingCollections.newIntSet(memoryTracker);
        while (hasNext) {
            IndexDescriptor descriptor = descriptors.next();
            int[] keys = descriptor.schema().getPropertyIds();
            for (int key : keys) {
                propertyFilter.add(key);
            }
            hasNext = descriptors.hasNext();
        }
        return propertyFilter;
    }

    public boolean isEmpty() {
        return modifiedRelationships == null;
    }

    private static RelationshipsCommand allocateRelationshipCommand(
            BlockCommandSerialization serialization, long nodeId, Mode mode, MemoryTracker memoryTracker) {
        memoryTracker.allocateHeap(RelationshipsCommand.SHALLOW_SIZE);
        return new RelationshipsCommand(serialization, nodeId, mode, memoryTracker);
    }

    public RelationshipsCommand delete(long nodeId, GraphUpdates.SerializationContext ctx)
            throws DeletedNodeStillHasRelationshipsException {
        MemoryTracker memoryTracker = ctx.memoryTracker();
        BlockCommandSerialization serialization = ctx.serialization();
        CommitSerializationBuffers commitSerializationBuffers = ctx.commitSerializationBuffers();
        Stores stores = ctx.stores();
        StoreCursors storeCursors = ctx.storeCursors();
        NodeRelsFormat.Reader beforeReader = ctx.nodeRelsReader();
        Updater updater = ctx.updater();
        boolean multiversion = ctx.multiversion();
        CursorContext cursorContext = ctx.cursorContext();

        sortRelationships(nodeId);
        RelationshipsCommand command = allocateRelationshipCommand(serialization, nodeId, Mode.DELETE, memoryTracker);
        // Read the existing x1 record into shared buffer
        X1Record x1 = commitSerializationBuffers.relationshipsX1();
        stores.x1Store.relationships.read(storeCursors, x1, nodeId);
        x1.throwIfNotInUse();
        beforeReader.initialize(x1);
        beforeReader.ensureXdLoadedInto(
                stores.dynamicRelationshipStore, storeCursors, commitSerializationBuffers.relationshipDynamicRecord());
        BlockByteBuffer sparseBuffer = beforeReader.getSparseTypesBufferFromLoaded();
        RelationshipTypeBloomFilter typesFilter = beforeReader.getDenseTypesFilter();
        BlockByteBuffer scratchProps = commitSerializationBuffers.propertiesBuffer();
        BlockByteBuffer scratchRelationships = commitSerializationBuffers.relationshipsBuffer();
        SparseRelationshipsFormat.Reader sparseReader = null;
        if (sparseBuffer != null) {
            sparseReader = new SparseRelationshipsFormat.Reader();
            sparseReader.initialize(sparseBuffer, nodeId, sparseBuffer.limit() - sparseBuffer.position());
        }
        if (beforeReader.xd != null) {
            command.setXD(DynamicRecord.copy(beforeReader.xd, multiversion, memoryTracker), null);
        }
        command.setX1(X1Record.maybeCopyX1Data(beforeReader.x1.data(), multiversion, memoryTracker), null);
        updater.begin(typesFilter, scratchProps, scratchRelationships, typesFilter, command, lenient, singleSided, ctx);
        merge(modifiedRelationships, sparseReader, updater);
        if (!updater.end(0) || scratchRelationships.position() > 0) {
            throw DeletedNodeStillHasRelationshipsException.nodeStillHasRelationships(nodeId);
        }
        if (typesFilter != null) {
            // Check that all dense relationships have been removed by looking up the node in degree store.
            EagerDegrees denseDegreesDeletes = updater.getDegreeDeltas();
            denseDegreesDeletes = denseDegreesDeletes == null ? new EagerDegrees() : denseDegreesDeletes;
            EagerDegrees existingDenseDegrees = new EagerDegrees();
            stores.relationshipDegreesStore.degrees(nodeId, existingDenseDegrees, cursorContext);
            if (((existingDenseDegrees.incomingDegree() + denseDegreesDeletes.incomingDegree()) != 0)
                    || ((existingDenseDegrees.outgoingDegree() + denseDegreesDeletes.outgoingDegree()) != 0)) {
                throw DeletedNodeStillHasRelationshipsException.nodeStillHasRelationships(nodeId);
            }
            command.denseEdge = true;
        }
        return command;
    }

    public RelationshipsCommand create(long nodeId, GraphUpdates.SerializationContext ctx) {
        CommitSerializationBuffers commitSerializationBuffers = ctx.commitSerializationBuffers();
        Stores stores = ctx.stores();
        Updater updater = ctx.updater();
        MemoryTracker memoryTracker = ctx.memoryTracker();
        BlockCommandSerialization serialization = ctx.serialization();
        CursorContext cursorContext = ctx.cursorContext();
        sortRelationships(nodeId);
        RelationshipsCommand command =
                allocateRelationshipCommand(serialization, nodeId, BlockCommand.Mode.CREATE, memoryTracker);
        BlockByteBuffer scratchRelationships = commitSerializationBuffers.relationshipsBuffer();
        BlockByteBuffer scratchProps = commitSerializationBuffers.propertiesBuffer();
        RelationshipTypeBloomFilter typesFilter = null;
        LongList addedTombstones = sparseDeletedRelationshipTombstones(null);
        BlockByteBuffer scratchTombstones = commitSerializationBuffers.nodeMaxBuffer();

        // Creation is a bit simpler than updating, no previous state to care about when creating
        // Try creating until everything fits in x1/xd, when it doesn't fit, move a type to dense.
        while (true) {
            scratchRelationships.clear();
            updater.begin(null, scratchProps, scratchRelationships, typesFilter, command, lenient, singleSided, ctx);
            merge(modifiedRelationships, null, updater);
            if (writeTombstones(ctx.tombstones(), null, 0, addedTombstones, typesFilter, scratchTombstones)
                    && updater.end(scratchTombstones.limit())) {
                // Success
                break;
            }
            // Initialize bloom filter containing dense types if not already done
            if (typesFilter == null) {
                typesFilter = RelationshipTypeBloomFilter.empty(stores.recordSizes.relationshipTypeBloomFilterNumLongs);
            }
            // Determine the layout by merging to layouter
            Layouter layouter = new Layouter(typesFilter);
            merge(modifiedRelationships, null, layouter);
            if (!layouter.moveToDense(typesFilter)) {
                moveTypeWithMostTombstonesToDense(ctx.tombstones(), null, 0, addedTombstones, typesFilter);
            }
        }
        command.denseEdge = typesFilter != null;
        scratchRelationships.flip();
        putIntoRecords(
                nodeId,
                null,
                true,
                command,
                typesFilter,
                scratchRelationships,
                scratchTombstones,
                commitSerializationBuffers.relationshipSmallBuffer(),
                commitSerializationBuffers.relationshipMaxBuffer(),
                stores,
                cursorContext,
                memoryTracker,
                ctx.idSequenceProvider(),
                ctx.multiversion(),
                true);
        return command;
    }

    public RelationshipsCommand update(long nodeId, GraphUpdates.SerializationContext ctx) {
        CommitSerializationBuffers commitSerializationBuffers = ctx.commitSerializationBuffers();
        Stores stores = ctx.stores();
        StoreCursors storeCursors = ctx.storeCursors();
        NodeRelsFormat.Reader beforeReader = ctx.nodeRelsReader();
        Updater updater = ctx.updater();

        // Should not be called without any modifications at all
        assert modifiedRelationships != null || deletedRelationshipTombstones != null;
        sortRelationships(nodeId);
        RelationshipsCommand command =
                allocateRelationshipCommand(ctx.serialization(), nodeId, Mode.UPDATE, ctx.memoryTracker());
        // We always need to read x1 even if the node is dense since the bloom filter is there.
        // Read the existing x1 record into shared buffer
        X1Record x1 = commitSerializationBuffers.relationshipsX1();
        stores.x1Store.relationships.read(storeCursors, x1, nodeId);
        x1.throwIfNotInUse();
        beforeReader.initialize(x1);
        RelationshipTypeBloomFilter originalTypesFilter = beforeReader.getDenseTypesFilter();
        BlockByteBuffer scratchProps = commitSerializationBuffers.propertiesBuffer();
        BlockByteBuffer scratchRelationships = commitSerializationBuffers.relationshipsBuffer();
        LongList tombstonesDeletedInThisBatch = sparseDeletedRelationshipTombstones(originalTypesFilter);

        // Process everything dense first and remove from list of modifications
        if (originalTypesFilter != null && modifiedRelationships != null) {
            updater.begin(
                    originalTypesFilter,
                    scratchProps,
                    scratchRelationships,
                    originalTypesFilter,
                    command,
                    lenient,
                    singleSided,
                    ctx);
            modifiedRelationships.removeIf(change -> {
                if (originalTypesFilter.mayHaveType(change.type)) {
                    updater.onChanged(change, null);
                    return true;
                }
                return false;
            });
            updater.end(0);
        }
        if ((modifiedRelationships == null || modifiedRelationships.isEmpty())
                && tombstonesDeletedInThisBatch.isEmpty()) {
            // Either it was nothing to do (can that happen?) or everything was dense
            return command;
        }

        // This is the hard part, there can be a mix of deleted, created or updated relationships where
        // the types might be sparse or dense and following rules for moving sparse types to dense.
        // Force load XD if there is one (unnecessary if only operating on dense types)
        beforeReader.ensureXdLoadedInto(
                stores.dynamicRelationshipStore, storeCursors, commitSerializationBuffers.relationshipDynamicRecord());
        // Buffer that contains sparse relationships from either x1 or xd.
        // Null if there are no relationships.
        BlockByteBuffer sparseBuffer = beforeReader.getSparseTypesBufferFromLoaded();
        sparseBuffer = sparseBuffer != null ? sparseBuffer : EMPTY_BUFFER;
        int sparseBufferPos = sparseBuffer.position();
        int sparseRelsSize = sparseBuffer.limit() - sparseBufferPos;
        SparseRelationshipsFormat.Reader sparseReader = new SparseRelationshipsFormat.Reader();
        boolean multiversion = ctx.multiversion();
        BlockByteBuffer scratchTombstones = commitSerializationBuffers.nodeMaxBuffer();
        BlockByteBuffer existingTombstonesBuffer = beforeReader.getTombstonesBuffer();
        int tombstonesPos = existingTombstonesBuffer != null ? existingTombstonesBuffer.position() : 0;
        RelationshipTypeBloomFilter typesFilter = originalTypesFilter;
        while (true) {
            sparseBuffer.position(sparseBufferPos);
            sparseReader.initialize(sparseBuffer, nodeId, sparseRelsSize);
            scratchRelationships.clear();
            updater.begin(
                    originalTypesFilter,
                    scratchProps,
                    scratchRelationships,
                    typesFilter,
                    command,
                    lenient,
                    singleSided,
                    ctx);
            merge(modifiedRelationships, sparseReader, updater);
            LongList addedTombstones = newTombstones(modifiedRelationships, tombstonesDeletedInThisBatch);
            if (writeTombstones(
                            ctx.tombstones(),
                            existingTombstonesBuffer,
                            tombstonesPos,
                            addedTombstones,
                            typesFilter,
                            scratchTombstones)
                    && updater.end(scratchTombstones.limit())) {
                // Success
                break;
            }
            // Not able to merge all sparse changes, something needs to be moved.
            // Create or clone the bloom filter. Updater is stuck with the original one on purpose.
            typesFilter = typesFilter == null
                    ? RelationshipTypeBloomFilter.empty(stores.recordSizes.relationshipTypeBloomFilterNumLongs)
                    : typesFilter.copy();
            // Determine the layout by merging to layouter
            sparseBuffer.position(sparseBufferPos);
            sparseReader.initialize(sparseBuffer, nodeId, sparseRelsSize);
            Layouter layouter = new Layouter(typesFilter);
            merge(modifiedRelationships, sparseReader, layouter);
            if (!layouter.moveToDense(typesFilter)) {
                moveTypeWithMostTombstonesToDense(
                        ctx.tombstones(), existingTombstonesBuffer, tombstonesPos, addedTombstones, typesFilter);
            }
        }
        command.denseEdge = typesFilter != null && originalTypesFilter == null;
        scratchRelationships.flip();
        putIntoRecords(
                nodeId,
                beforeReader,
                ctx.version() != beforeReader.x1.version(),
                command,
                typesFilter,
                scratchRelationships,
                scratchTombstones,
                commitSerializationBuffers.relationshipSmallBuffer(),
                commitSerializationBuffers.relationshipMaxBuffer(),
                stores,
                ctx.cursorContext(),
                ctx.memoryTracker(),
                ctx.idSequenceProvider(),
                multiversion,
                updater.anyActualChange || !tombstonesDeletedInThisBatch.isEmpty());
        return command;
    }

    // Tombstones of types that are dense are not needed, the relationship id cache considers those full
    private LongList sparseDeletedRelationshipTombstones(RelationshipTypeBloomFilter denseTypes) {
        if (deletedRelationshipTombstones == null) {
            return LongLists.immutable.empty();
        }
        return denseTypes == null
                ? deletedRelationshipTombstones
                : deletedRelationshipTombstones.select(
                        tombstone -> !denseTypes.mayHaveType(Tombstones.type(tombstone)));
    }

    // Returns false if the tombstones don't fit in the target
    private static boolean writeTombstones(
            Tombstones tombstones,
            BlockByteBuffer existing,
            int existingPos,
            LongList added,
            RelationshipTypeBloomFilter denseTypes,
            BlockByteBuffer target) {
        target.clear();
        if (existing == null && added.isEmpty()) {
            target.flip();
            return true;
        }
        if (existing != null) {
            existing.position(existingPos);
        }
        return tombstones.write(existing, added, denseTypes, target);
    }

    // Moving a type to dense drops its tombstones
    private static void moveTypeWithMostTombstonesToDense(
            Tombstones tombstones,
            BlockByteBuffer existing,
            int existingPos,
            LongList added,
            RelationshipTypeBloomFilter denseTypes) {
        if (existing != null) {
            existing.position(existingPos);
        }
        LongList reserving = tombstones.reserving(existing, added, denseTypes);
        if (reserving.isEmpty()) {
            throw new IllegalStateException("No relationships or tombstones to move to dense");
        }
        MutableIntIntMap counts = new IntIntHashMap();
        reserving.forEach(tombstone -> counts.addToValue(Tombstones.type(tombstone), 1));
        denseTypes.add(counts.keyValuesView().maxBy(IntIntPair::getTwo).getOne());
    }

    // Changes get their tombstones while merged
    private static MutableLongList newTombstones(FastList<Relationship> changes, LongList deletedInThisBatch) {
        MutableLongList tombstones = LongArrayList.newList(deletedInThisBatch);
        if (changes != null) {
            for (Relationship change : changes) {
                if (change.writeTombstone) {
                    int localId = RelationshipId.LocalScheme.decode(change.relationshipId)
                            .localId(change.relationshipId);
                    tombstones.add(Tombstones.tombstone(change.type, localId));
                }
            }
        }
        return tombstones;
    }

    private abstract static sealed class DeltaVisitor {
        abstract void onCreated(Relationship created);

        abstract void onUpdated(Relationship updated, SparseRelationshipsFormat.Reader sparseReader);

        abstract void onDeleted(Relationship deleted, SparseRelationshipsFormat.Reader sparseReader);

        abstract void onExisting(SparseRelationshipsFormat.Reader sparseReader);

        /**
         * This group has no changes to it.
         */
        void onExistingUnchangedGroup(SparseRelationshipsFormat.Reader sparseReader) {
            do {
                onExisting(sparseReader);
            } while (sparseReader.nextRelationship());
        }

        void onCreatedFirstOutgoingOfType(int type) {}

        void onDeletedLastOutgoingOfType(int type) {}

        void onChanged(Relationship changed, SparseRelationshipsFormat.Reader sparseReader) {
            switch (changed.state) {
                case CREATED -> onCreated(changed);
                case UPDATED -> onUpdated(changed, sparseReader);
                case DELETED -> onDeleted(changed, sparseReader);
                default -> throw new IllegalArgumentException("Unknown state " + changed.state);
            }
        }
    }

    private static final class Layouter extends DeltaVisitor {
        private static class TypeStatistics implements Comparable<TypeStatistics> {
            int type;
            int count;
            int size;

            void count(int propertiesSize) {
                count += 1;
                size += propertiesSize;
            }

            @Override
            public String toString() {
                return format("Type %s, count: %d, size: %d", type, count, size);
            }

            @Override
            public int compareTo(TypeStatistics other) {
                int i = Integer.compare(other.size, size);
                if (i != 0) {
                    return i;
                }
                return Integer.compare(other.count, count);
            }
        }

        // All relationships of types in the filter is ignored
        private final RelationshipTypeBloomFilter typesFilter;
        private TypeStatistics current;
        private FastList<TypeStatistics> collected;

        Layouter(RelationshipTypeBloomFilter typesFilter) {
            this.typesFilter = typesFilter;
            this.current = null;
        }

        private boolean isDense(int type) {
            return typesFilter != null && typesFilter.mayHaveType(type);
        }

        private TypeStatistics statisticsFor(int type) {
            if (current == null || current.type != type) {
                current = new TypeStatistics();
                current.type = type;
                if (collected == null) {
                    collected = new FastList<>();
                }
                collected.add(current);
            }
            return current;
        }

        private void calculateStatistics(Relationship relationship) {
            if (isDense(relationship.type)) {
                return;
            }
            byte[] properties = relationship.getMergedProperties();
            statisticsFor(relationship.type).count(properties.length);
        }

        private void calculateStatistics(SparseRelationshipsFormat.Reader reader) {
            if (isDense(reader.currentType())) {
                return;
            }
            statisticsFor(reader.currentType()).count(reader.currentPropertiesSize());
        }

        @Override
        void onCreated(Relationship created) {
            calculateStatistics(created);
        }

        @Override
        void onUpdated(Relationship updated, SparseRelationshipsFormat.Reader sparseReader) {
            calculateStatistics(updated);
        }

        @Override
        void onDeleted(Relationship deleted, SparseRelationshipsFormat.Reader sparseReader) {}

        @Override
        void onExisting(SparseRelationshipsFormat.Reader sparseReader) {
            calculateStatistics(sparseReader);
        }

        // Returns false if there are no sparse relationships to move
        boolean moveToDense(RelationshipTypeBloomFilter filter) {
            if (collected == null) {
                return false;
            }
            // Remove all types that has too many relationships
            boolean removed = false;
            for (TypeStatistics stats : collected) {
                if (stats.count > MAX_SPARSE_RELS_PER_TYPE) {
                    filter.add(stats.type);
                    removed = true;
                }
            }
            if (removed) {
                return true;
            }

            // Sort by size, biggest first
            collected.sortThis();
            // Just remove one, try again if still not fitting
            TypeStatistics stats = collected.remove(0);
            filter.add(stats.type);
            return true;
        }
    }

    public static final class Updater extends DeltaVisitor implements AutoCloseable {
        private final Stores stores;
        private boolean lenient;
        private boolean singleSided;
        private final SparseRelationshipsFormat.Writer writer;
        private final MemoryTracker memoryTracker;
        private GraphUpdates.SerializationContext serializationContext;
        private BlockByteBuffer propertiesScratch;
        private RelationshipTypeBloomFilter originalTypesFilter;
        private boolean overflowed;
        private final FastList<RelationshipsCommand.DenseRelationship> denseRelationships;
        private long denseRelationshipsHeapMemorySize;
        private EagerDegrees denseDegreeDeltas;
        private RelationshipTypeBloomFilter typesFilter;
        private DenseRelationshipCursor denseCursor;
        private RelationshipsCommand command;
        private IndexData sparseIndexData;
        private int writtenSparseIndex;
        private IntSet indexPropertyFilter;
        private int currentIndexType;
        private BlockByteBuffer targetBuffer;
        // This may end up as false if all modifications are updates to existing relationships and
        // all those updates set the same properties.
        private boolean anyActualChange;

        public Updater(Stores stores, MemoryTracker memoryTracker) {
            this.stores = stores;
            this.writer = new SparseRelationshipsFormat.Writer();
            this.memoryTracker = memoryTracker;
            this.denseRelationships = new FastList<>();
        }

        private boolean isSparse(int type) {
            return typesFilter == null || !typesFilter.mayHaveType(type);
        }

        private boolean wasDense(int type) {
            return originalTypesFilter != null && originalTypesFilter.mayHaveType(type);
        }

        private boolean movedToDense(int type) {
            return !wasDense(type);
        }

        private void tryWriteSparse(Relationship relationship) {
            overflowed = overflowed
                    || !writer.write(
                            relationship.type,
                            relationship.direction(),
                            relationship.otherNodeId,
                            relationship.relationshipId,
                            relationship.getMergedProperties(),
                            relationship.propertiesOffloaded);
            overflowed = overflowed || writer.numRelsForCurrType > MAX_SPARSE_RELS_PER_TYPE;
        }

        private void tryWriteSparse(SparseRelationshipsFormat.Reader fromReader) {
            overflowed = overflowed || !writer.copy(fromReader);
            overflowed = overflowed || writer.numRelsForCurrType > MAX_SPARSE_RELS_PER_TYPE;
        }

        private int tryCopySparseGroup(SparseRelationshipsFormat.Reader fromReader) {
            overflowed = overflowed || !writer.copyGroup(fromReader);
            overflowed = overflowed || writer.numRelsForCurrType > MAX_SPARSE_RELS_PER_TYPE;
            return writer.numRelsForCurrType;
        }

        private BlockByteBuffer getDenseProperties(Relationship relationship) {
            if (denseCursor == null) {
                denseCursor = stores.denseStore.allocateCursor(serializationContext.cursorContext(), memoryTracker);
            }
            Direction direction = relationship.outgoing ? Direction.OUTGOING : Direction.INCOMING;
            denseCursor.initializeSingle(
                    relationship.nodeId,
                    relationship.type,
                    direction,
                    relationship.otherNodeId,
                    relationship.relationshipId,
                    true);
            if (!denseCursor.next()) {
                throw new IllegalStateException("Relationship not found id:" + relationship.relationshipId);
            }
            return denseCursor.getPropertiesBuffer();
        }

        private void trackDenseRelationship(
                int type,
                long otherNodeId,
                long compactRelationshipId,
                boolean outgoing,
                Mode mode,
                boolean movedFromSparse,
                byte[] data,
                boolean propertiesOffloaded,
                byte[] beforeData,
                boolean beforePropertiesOffloaded,
                DenseRelationship.IndexData indexData) {
            DenseRelationship denseRelationship = new DenseRelationship(
                    type,
                    otherNodeId,
                    compactRelationshipId,
                    outgoing,
                    mode,
                    movedFromSparse,
                    data,
                    propertiesOffloaded,
                    beforeData,
                    beforePropertiesOffloaded,
                    indexData);
            long heapMemorySize = denseRelationship.heapMemorySize(false);
            memoryTracker.allocateHeap(heapMemorySize);
            denseRelationshipsHeapMemorySize += heapMemorySize;
            denseRelationships.add(denseRelationship);
        }

        void createDense(
                int type,
                long otherNodeId,
                long relationshipId,
                boolean outgoing,
                boolean movedFromSparse,
                byte[] data,
                boolean propertiesOffloaded,
                DenseRelationship.IndexData indexData) {
            long compactRelationshipId = RelationshipId.toCompact(relationshipId);
            trackDenseRelationship(
                    type,
                    otherNodeId,
                    compactRelationshipId,
                    outgoing,
                    Mode.CREATE,
                    movedFromSparse,
                    data,
                    propertiesOffloaded,
                    null,
                    false,
                    indexData);
        }

        private void updateDense(Relationship updated, byte[] beforeData, boolean beforePropertiesOffloaded) {
            trackDenseRelationship(
                    updated.type,
                    updated.otherNodeId,
                    RelationshipId.toCompact(updated.relationshipId),
                    updated.outgoing,
                    Mode.UPDATE,
                    false,
                    updated.getMergedProperties(),
                    updated.propertiesOffloaded,
                    beforeData,
                    beforePropertiesOffloaded,
                    denseIndexDataIfNeeded(updated));
        }

        private void deleteDense(Relationship deleted, byte[] beforeData, boolean beforePropertiesOffloaded) {
            trackDenseRelationship(
                    deleted.type,
                    deleted.otherNodeId,
                    RelationshipId.toCompact(deleted.relationshipId),
                    deleted.outgoing,
                    Mode.DELETE,
                    false,
                    beforeData,
                    beforePropertiesOffloaded,
                    null,
                    false,
                    denseIndexDataIfNeeded(deleted));
        }

        private void changeExistingDense(Relationship relationship) {
            boolean deleted = relationship.state == MutationState.DELETED;
            boolean multiversion = serializationContext.multiversion();
            byte[] beforeData = null;
            boolean beforeOffloaded = false;
            if (multiversion || !relationship.isMerged()) {
                var properties = getDenseProperties(relationship);
                boolean offloaded = denseCursor.propertiesOffloaded();
                if (multiversion) {
                    beforeData = copyToArray(properties, memoryTracker);
                    beforeOffloaded = offloaded;
                }
                if (!relationship.isMerged()) {
                    if (deleted) {
                        removeProperties(relationship, properties, offloaded);
                    } else {
                        mergeProperties(relationship, properties, offloaded);
                    }
                }
            }
            if (deleted) {
                deleteDense(relationship, beforeData, beforeOffloaded);
            } else if (relationship.propertiesChanged) {
                updateDense(relationship, beforeData, beforeOffloaded);
            }
        }

        EagerDegrees getDegreeDeltas() {
            return denseDegreeDeltas;
        }

        EagerDegrees ensureDegreeDeltas() {
            if (denseDegreeDeltas == null) {
                denseDegreeDeltas = new EagerDegrees();
            }
            return denseDegreeDeltas;
        }

        private DenseRelationship.IndexData denseIndexDataIfNeeded(Relationship relationship) {
            return relationship.includeInIndex && relationship.outgoing
                    ? new DenseRelationship.IndexData(
                            relationship.propertiesForIndexing, relationship.unchangedPropertyKeys)
                    : null;
        }

        private IntSet getIndexPropertyFilter(int type) {
            if (serializationContext.useIndexCommands()) {
                return null;
            }
            if (type != currentIndexType) {
                indexPropertyFilter = null;
            }
            if (indexPropertyFilter == null) {
                indexPropertyFilter = getPropertyFilterForIndexes(stores.schemaCache, type, memoryTracker);
                currentIndexType = type;
            }
            return indexPropertyFilter;
        }

        private void deleteBigProperty(long firstId, MemoryTracker memoryTracker) {
            stores.bigPropertyValueStore.visitRecordChain(
                    serializationContext.storeCursors(),
                    firstId,
                    true,
                    (record, nextId) -> command.deletedBigValueRecord(record),
                    memoryTracker);
        }

        private void deleteVectorProperty(VectorRecordId vectorRecordId, MemoryTracker memoryTracker) {
            command.deletedVectorValueRecord(stores.vectorStores
                    .readerFor(vectorRecordId.idType())
                    .readWithoutOwnerCheck(vectorRecordId.id(), memoryTracker, serializationContext.storeCursors()));
        }

        private void mergeProperties(
                Relationship relationship, BlockByteBuffer oldProperties, boolean propertiesWereOffloaded) {
            final NonInlineStorageContext context = NonInlineStorageContext.mutations(
                    stores.bigPropertyValueStore,
                    command::createdBigValueRecord,
                    this::deleteBigProperty,
                    stores.vectorStores,
                    command::createdVectorValueRecord,
                    this::deleteVectorProperty);
            relationship.mergeProperties(
                    oldProperties,
                    propertiesWereOffloaded,
                    propertiesScratch,
                    getIndexPropertyFilter(relationship.type),
                    lenient,
                    singleSided,
                    command,
                    serializationContext,
                    context);
        }

        private void removeProperties(
                Relationship relationship, BlockByteBuffer currentProperties, boolean propertiesWereOffloaded) {
            final NonInlineStorageContext context = NonInlineStorageContext.deletions(
                    stores.bigPropertyValueStore,
                    this::deleteBigProperty,
                    stores.vectorStores,
                    this::deleteVectorProperty);
            relationship.removeAllProperties(
                    currentProperties,
                    propertiesWereOffloaded,
                    propertiesScratch,
                    getIndexPropertyFilter(relationship.type),
                    context,
                    stores.hugeEntityStore,
                    serializationContext.storeCursors(),
                    memoryTracker,
                    serializationContext.cursorContext(),
                    command,
                    singleSided,
                    serializationContext.reusedBuffer());
        }

        private RelationshipsCommand.IndexData ensureSparseIndexData() {
            if (sparseIndexData == null) {
                sparseIndexData = new RelationshipsCommand.IndexData();
            }
            return sparseIndexData;
        }

        void begin(
                RelationshipTypeBloomFilter originalTypesFilter,
                BlockByteBuffer propertiesScratch,
                BlockByteBuffer sparseRelationshipsOut,
                RelationshipTypeBloomFilter typesFilter,
                RelationshipsCommand command,
                boolean lenient,
                boolean singleSided,
                GraphUpdates.SerializationContext serializationContext) {
            this.serializationContext = serializationContext;
            this.originalTypesFilter = originalTypesFilter;
            this.propertiesScratch = propertiesScratch;
            this.typesFilter = typesFilter;
            this.command = command;
            this.lenient = lenient;
            this.singleSided = singleSided;
            denseDegreeDeltas = null;
            denseRelationships.clear();
            if (denseRelationshipsHeapMemorySize > 0) {
                memoryTracker.releaseHeap(denseRelationshipsHeapMemorySize);
            }
            denseRelationshipsHeapMemorySize = 0;
            targetBuffer = sparseRelationshipsOut;
            writer.initialize(sparseRelationshipsOut);
            overflowed = false;
            command.createdSparseOutgoingTypes = HeapTrackingIntArrayList.newIntArrayList(command.memoryTracker);
            command.deletedSparseOutgoingTypes = HeapTrackingIntArrayList.newIntArrayList(command.memoryTracker);
            if (command.deletedSparseIdMaps != null) {
                command.deletedSparseIdMaps.clear();
            }
            if (command.createdSparseIdMaps != null) {
                command.createdSparseIdMaps.clear();
            }
            sparseIndexData = null;
            writtenSparseIndex = -1;
            currentIndexType = -1;
            indexPropertyFilter = null;
            anyActualChange = false;
        }

        @Override
        void onCreated(Relationship created) {
            mergeProperties(created, null, created.propertiesOffloaded);
            if (isSparse(created.type)) {
                writtenSparseIndex++;
                tryWriteSparse(created);
                if (created.outgoing && RelationshipId.isMapped(created.relationshipId)) {
                    if (command.createdSparseIdMaps == null) {
                        command.createdSparseIdMaps = HeapTrackingArrayList.newArrayList(command.memoryTracker);
                    }
                    command.createdSparseIdMaps.add(
                            new RelationshipsCommand.IdMap(created.relationshipId, created.otherNodeId, created.type));
                }
                if (created.includeInIndex && created.outgoing) {
                    ensureSparseIndexData()
                            .updated(writtenSparseIndex, created.propertiesForIndexing, created.unchangedPropertyKeys);
                }
            } else {
                createDense(
                        created.type,
                        created.otherNodeId,
                        created.relationshipId,
                        created.outgoing,
                        false,
                        created.getMergedProperties(),
                        created.propertiesOffloaded,
                        denseIndexDataIfNeeded(created));
                ensureDegreeDeltas().add(created.type, created.direction(), 1);
            }
            anyActualChange = true;
        }

        @Override
        void onUpdated(Relationship updated, SparseRelationshipsFormat.Reader sparseReader) {
            if (isSparse(updated.type)) {
                mergeProperties(
                        updated, sparseReader.currentPropertiesBuffer(), sparseReader.currentPropertiesOffloaded());
                writtenSparseIndex++;
                tryWriteSparse(updated);
                if (updated.includeInIndex && updated.outgoing) {
                    ensureSparseIndexData()
                            .updated(writtenSparseIndex, updated.propertiesForIndexing, updated.unchangedPropertyKeys);
                }
            } else if (movedToDense(updated.type)) {
                if (!updated.isMerged()) {
                    mergeProperties(
                            updated, sparseReader.currentPropertiesBuffer(), sparseReader.currentPropertiesOffloaded());
                }
                ensureDegreeDeltas().add(updated.type, updated.direction(), 1);
                createDense(
                        updated.type,
                        updated.otherNodeId,
                        updated.relationshipId,
                        updated.outgoing,
                        true,
                        updated.getMergedProperties(),
                        updated.propertiesOffloaded,
                        denseIndexDataIfNeeded(updated));
            } else {
                changeExistingDense(updated);
            }
            anyActualChange |= updated.propertiesChanged;
        }

        @Override
        void onDeleted(Relationship deleted, SparseRelationshipsFormat.Reader sparseReader) {
            boolean typeIsSparse = isSparse(deleted.type);
            // Indicates if this type has been moved to dense in this transaction. Even though
            // this relationship has been deleted, the type can be moved due to created relationships
            // of the same type in this transaction.
            boolean typeMovedToDense = !typeIsSparse && movedToDense(deleted.type);
            if (typeIsSparse || typeMovedToDense) {
                // This relationship existed as sparse, delete it from there
                removeProperties(
                        deleted, sparseReader.currentPropertiesBuffer(), sparseReader.currentPropertiesOffloaded());
                if (!RelationshipId.isMapped(deleted.relationshipId)) {
                    RelationshipId.LocalScheme scheme = RelationshipId.LocalScheme.decode(deleted.relationshipId);
                    // Determine if we need a tombstone. Write the tombstone on the side
                    // of the relationship that owns it.
                    deleted.writeTombstone = scheme.isOutgoing() == deleted.outgoing;
                } else {
                    if (deleted.outgoing) {
                        if (command.deletedSparseIdMaps == null) {
                            command.deletedSparseIdMaps = HeapTrackingArrayList.newArrayList(command.memoryTracker);
                        }
                        command.deletedSparseIdMaps.add(new RelationshipsCommand.IdMap(
                                deleted.relationshipId, deleted.otherNodeId, deleted.type));
                    }
                }
                // Maintain indexes
                if (deleted.includeInIndex && deleted.outgoing) {
                    ensureSparseIndexData()
                            .deleted(
                                    deleted.type,
                                    deleted.otherNodeId,
                                    RelationshipId.toCompact(deleted.relationshipId),
                                    deleted.propertiesForIndexing);
                }
            } else {
                // This relationship existed as dense, delete it from there
                deleted.writeTombstone = false;
                changeExistingDense(deleted);
                ensureDegreeDeltas().add(deleted.type, deleted.direction(), -1);
            }
            anyActualChange = true;
        }

        @Override
        void onExisting(SparseRelationshipsFormat.Reader sparseReader) {
            int type = sparseReader.currentType();
            if (isSparse(type)) {
                tryWriteSparse(sparseReader);
                writtenSparseIndex++;
            } else {
                // Moved to dense in this update
                onExistingDense(sparseReader);
            }
        }

        @Override
        void onExistingUnchangedGroup(SparseRelationshipsFormat.Reader sparseReader) {
            int type = sparseReader.currentType();
            if (isSparse(type)) {
                int numCopied = tryCopySparseGroup(sparseReader);
                writtenSparseIndex += numCopied;
            } else {
                // Moved to dense in this update
                assert movedToDense(type);
                do {
                    onExistingDense(sparseReader);
                } while (sparseReader.nextRelationship());
            }
        }

        private void onExistingDense(SparseRelationshipsFormat.Reader sparseReader) {
            int type = sparseReader.currentType();
            assert movedToDense(type);
            BlockByteBuffer propertiesBuffer = sparseReader.currentPropertiesBuffer();
            // Note that this memory tracking is not 100% accurate, could be tracked more than once if stuff
            // needs to be moved to dense. Good enough at this point...
            byte[] properties =
                    propertiesBuffer != null ? copyToArray(propertiesBuffer, memoryTracker) : EMPTY_BYTE_ARRAY;
            createDense(
                    type,
                    sparseReader.currentOtherNodeId(),
                    sparseReader.currentRelationshipId(),
                    sparseReader.currentDirection() != RelationshipDirection.INCOMING,
                    true,
                    properties,
                    sparseReader.currentPropertiesOffloaded(),
                    null /*No need for indexing when moving same thing to dense*/);
            ensureDegreeDeltas().add(type, sparseReader.currentDirection(), 1);
        }

        // Returns true on success, false if types needs to be moved to dense
        boolean end(int additionalSize) {
            if (overflowed) {
                return false;
            }
            writer.done();

            // Make sure there is room for additional size
            if ((targetBuffer.position() + additionalSize) > targetBuffer.limit()) {
                return false;
            }

            // Apply gathered info on the command
            // Some has been written directly to the command if is revertable
            if (!denseRelationships.isEmpty()) {
                if (command.denseRelationships == null) {
                    command.denseRelationships = HeapTrackingArrayList.newArrayList(command.memoryTracker);
                }
                command.denseRelationships.addAll(denseRelationships);
                command.denseRelationships.sort(Comparator.naturalOrder());
            }
            if (sparseIndexData != null) {
                command.setIndexData(sparseIndexData);
            }

            return true;
        }

        @Override
        public void close() throws IOException {
            if (denseCursor != null) {
                denseCursor.close();
                denseCursor = null;
            }
        }

        @Override
        public void onCreatedFirstOutgoingOfType(int type) {
            command.createdSparseOutgoingTypes.add(type);
        }

        @Override
        public void onDeletedLastOutgoingOfType(int type) {
            command.deletedSparseOutgoingTypes.add(type);
        }
    }

    private static void merge(
            FastList<Relationship> changes, SparseRelationshipsFormat.Reader sparseReader, DeltaVisitor visitor) {
        boolean nextExisting = sparseReader != null && sparseReader.nextGroup();
        boolean nextChange = changes != null;
        boolean hasExisting = false;
        int changeIndex = -1;
        Relationship change = null;
        int prevExistingType = -1;
        boolean relationshipsWrittenForThisType = false;
        boolean outgoingRelationshipsWrittenForThisType = false;
        boolean relationshipsChangedForThisType = false;
        boolean hadExistingOutgoingRelationshipsForThisType = false;
        boolean relationshipsCreatedForThisType = false;
        int currentlyWrittenType = -1;
        while (nextChange || nextExisting) {
            // Either apply a change or use the existing
            boolean applyChange = false;

            // Proceed to next existing relationships?
            if (nextExisting) {
                hasExisting = sparseReader.nextRelationship();
                if (!hasExisting) {
                    prevExistingType = sparseReader.currentType();
                    hasExisting = sparseReader.nextGroup() && sparseReader.nextRelationship();
                }
                nextExisting = false;
            }

            // Proceed to next change?
            if (nextChange) {
                changeIndex++;
                change = changeIndex < changes.size() ? changes.get(changeIndex) : null;
                nextChange = false;
            }

            if (hasExisting && change != null) {
                int comparison = change.compareTo(
                        sparseReader.currentType(), sparseReader.currentDirection(),
                        sparseReader.currentOtherNodeId(), sparseReader.currentRelationshipId());
                applyChange = comparison <= 0;
                nextExisting = comparison >= 0;
                if (change.state == MutationState.DELETED
                        && change.type == sparseReader.currentType()
                        && comparison < 0) {
                    // We're deleting a relationship of a type that is not dense, but we can not find the relationship?
                    throw new NotFoundException(
                            "Tried to delete " + change.relationshipId + " but it did not exist on the node.");
                }
            } else if (change != null) {
                // Either a dense change or a newly created sparse relationship
                applyChange = true;
                if (change.state == MutationState.DELETED && prevExistingType == change.type) {
                    // We're deleting a relationship of a type that is not dense, but we can not find the relationship?
                    throw new NotFoundException(
                            "Tried to delete " + change.relationshipId + " but it did not exist on the node.");
                }
            } else if (!hasExisting) {
                // No change and no existing
                continue;
            }

            int typeToWrite = applyChange ? change.type : sparseReader.currentType();
            if (currentlyWrittenType != typeToWrite) {
                // We're transitioning into writing a different type than the previous relationship, check if the
                // previously written group was empty
                if (currentlyWrittenType != -1
                        && !outgoingRelationshipsWrittenForThisType
                        && relationshipsChangedForThisType
                        && hadExistingOutgoingRelationshipsForThisType) {
                    visitor.onDeletedLastOutgoingOfType(currentlyWrittenType);
                }
                currentlyWrittenType = typeToWrite;
                outgoingRelationshipsWrittenForThisType = false;
                relationshipsWrittenForThisType = false;
                relationshipsChangedForThisType = false;
                relationshipsCreatedForThisType = false;
                hadExistingOutgoingRelationshipsForThisType = hasExisting
                        && sparseReader.currentType() == typeToWrite
                        && sparseReader.currentDirection().matches(Direction.OUTGOING);
            }

            if (applyChange) {
                visitor.onChanged(change, sparseReader);
                if (change.state == MutationState.CREATED) {
                    // Let's see if any other sparse relationship of this type already existed
                    // This is a new group if the "existing" sparse reader is or previously was on this group
                    boolean groupAlreadyExists = (hasExisting && sparseReader.currentType() == change.type)
                            || prevExistingType == change.type;
                    if (!groupAlreadyExists) {
                        prevExistingType = change.type;
                    }
                    // Since relationships are ordered OUTGOING,LOOP,INCOMING we can check if the first relationship
                    // of this new group is OUTGOING or LOOP, and if so notify the visitor
                    if (!hadExistingOutgoingRelationshipsForThisType
                            && !relationshipsCreatedForThisType
                            && change.direction().matches(Direction.OUTGOING)) {
                        visitor.onCreatedFirstOutgoingOfType(change.type);
                    }
                    relationshipsCreatedForThisType = true;
                }
                if (!relationshipsWrittenForThisType && change.state != MutationState.DELETED) {
                    relationshipsWrittenForThisType = true;
                    // Check this on the first change since outgoing relationships (then loops) are written first,
                    // therefor if the first written relationship of this type is OUTGOING then we have written outgoing
                    // rels for this type.
                    outgoingRelationshipsWrittenForThisType = change.direction().matches(Direction.OUTGOING);
                }
                relationshipsChangedForThisType = true;
                change = null;
                nextChange = true;
            } else {
                // For the sake of updates to the relationship type lookup index we don't need to care about existing
                // relationships, therefor don't track any of that here.
                if (!relationshipsChangedForThisType && (change == null || change.type != sparseReader.currentType())) {
                    // if this is the first existing relationship to write for this type and the next "change" is for a
                    // different type then we can do a more efficient copy of the whole group into the buffer using
                    // arraycopy.
                    visitor.onExistingUnchangedGroup(sparseReader);
                } else {
                    visitor.onExisting(sparseReader);
                    if (!relationshipsWrittenForThisType) {
                        outgoingRelationshipsWrittenForThisType |=
                                sparseReader.currentDirection().matches(Direction.OUTGOING);
                    }
                }
                relationshipsWrittenForThisType = true;
                nextExisting = true;
            }
        }

        if (currentlyWrittenType != -1
                && !outgoingRelationshipsWrittenForThisType
                && relationshipsChangedForThisType
                && hadExistingOutgoingRelationshipsForThisType) {
            // This type existed, but no relationships of this type were written (i.e. group deleted)
            visitor.onDeletedLastOutgoingOfType(currentlyWrittenType);
        }
    }

    private void sortRelationships(long nodeId) {
        // Changed relationships needs to be "turned" in the right direction
        // before serialization and sorting, this is needed due to being shared
        // on both node ends.
        if (modifiedRelationships != null) {
            for (Relationship r : modifiedRelationships) {
                r.beginSerializationFor(nodeId);
            }
            Collections.sort(modifiedRelationships);
        }
    }

    public RelationshipsCommand serialize(long nodeId, GraphUpdates.SerializationContext ctx)
            throws ConstraintViolationTransactionFailureException {
        return switch (state) {
            case DELETED -> delete(nodeId, ctx);
            case UPDATED -> update(nodeId, ctx);
            case CREATED -> create(nodeId, ctx);
        };
    }

    private static byte[] copyToArray(BlockByteBuffer in, MemoryTracker memoryTracker) {
        int pos = in.position();
        int size = in.limit() - pos;
        memoryTracker.allocateHeap(size);
        byte[] out = new byte[size];
        in.get(out);
        in.position(pos);
        return out;
    }

    private static void putIntoRecords( // TODO context here?
            long nodeId,
            NodeRelsFormat.Reader beforeReader,
            boolean versionChanged,
            RelationshipsCommand command,
            RelationshipTypeBloomFilter filter,
            BlockByteBuffer relationshipsBuffer,
            BlockByteBuffer tombstonesBuffer,
            BlockByteBuffer scratchX1,
            BlockByteBuffer scratchXd,
            Stores stores,
            CursorContext cursorContext,
            MemoryTracker memoryTracker,
            IdSequenceProvider idSequenceProvider,
            boolean mulitversion,
            boolean anyActualChange) {
        boolean touchedX1 = versionChanged;
        final int maxX1SizeNoXd = stores.recordSizes.x1RelationshipDataSizeWithoutXd;
        int filterSize = 0;
        if (filter != null) {
            filterSize = stores.recordSizes.relationshipTypeBloomFilterSize;
            touchedX1 = touchedX1 || filter.isModified();
        }

        if (!touchedX1 && !anyActualChange) {
            return;
        }

        final int relsSize = relationshipsBuffer.limit();
        final int tombstonesSize = tombstonesBuffer != null ? tombstonesBuffer.limit() : 0;
        final boolean relsInX1 = (relsSize + tombstonesSize) <= (maxX1SizeNoXd - filterSize);
        touchedX1 = touchedX1 || relsInX1;
        // Put together xd if needed
        DynamicRecord previousXdRecord = beforeReader != null ? beforeReader.xd : null;
        DynamicRecord newXdRecord = null;
        // TODO: The case when relationships are in xd and only filter changes, xd is written
        //       when it is not necessary. Note that it must be written if the version changed though
        if (!relsInX1) {
            writeRelationshipXDDataHeader(scratchXd, buildRelationshipXDDataHeader(relsSize, tombstonesSize > 0));
            DynamicRecord.writeOwnerId(scratchXd, nodeId);
            scratchXd.put(relationshipsBuffer);
            if (tombstonesSize > 0) {
                scratchXd.put(tombstonesBuffer);
            }
            scratchXd.flip();
            int xdLength = scratchXd.limit();
            // Allocate new buffer for xd and copy scratch buffer to it
            memoryTracker.allocateHeap(xdLength);
            BlockByteBuffer newXdBuffer = BlockByteBuffer.allocate(xdLength);
            newXdBuffer.put(scratchXd);
            newXdBuffer.flip();
            // Allocate or reuse id for the updated xd record
            newXdRecord = stores.dynamicRelationshipStore.allocate(
                    newXdBuffer,
                    previousXdRecord,
                    cursorContext,
                    idSequenceProvider.getIdSequence(BlockStoreIdType.XD_RELATIONSHIP));
            touchedX1 = touchedX1 || previousXdRecord == null || previousXdRecord.id != newXdRecord.id;
        }
        // Write x1 if relationships are located there, filter changed or xd pointer changed
        if (touchedX1) {
            writeRelationshipX1DataHeader(
                    scratchX1, relsInX1 ? relsSize : 0, filter != null, relsInX1 && tombstonesSize > 0);
            if (relsInX1) {
                scratchX1.put(relationshipsBuffer);
            }
            if (filter != null) {
                filter.serialize(scratchX1);
            }
            // Tombstones needs to be last since they don't have any header with a size
            // that makes them easy to skip past.
            if (relsInX1 && tombstonesSize > 0) {
                scratchX1.put(tombstonesBuffer);
            }
            scratchX1.flip();
            memoryTracker.allocateHeap(scratchX1.limit());
            byte[] newX1 = new byte[scratchX1.limit()];
            scratchX1.get(newX1);
            command.setX1(
                    beforeReader != null
                            ? X1Record.maybeCopyX1Data(beforeReader.x1.data(), mulitversion, memoryTracker)
                            : null,
                    newX1);
        }
        command.setXD(DynamicRecord.copy(previousXdRecord, mulitversion, memoryTracker), newXdRecord);
    }

    // Same instance will be serialized at both node ends of the relationship.
    public static class Relationship implements Comparable<Relationship> {

        public static final long SHALLOW_SIZE = shallowSizeOfInstance(Relationship.class);

        private static final int DIRECTION_INDEX_OUTGOING = 0;
        private static final int DIRECTION_INDEX_LOOP = 1;
        private static final int DIRECTION_INDEX_INCOMING = 2;

        private final MutationState state;
        final long relationshipId;
        private long nodeId;
        long otherNodeId;
        final int type;
        private boolean outgoing;
        private MutableProperties properties;
        private boolean writeTombstone;

        // State used during serialization. Since this instance is shared we need to track
        // if it is the first or second serialization. Big properties should for instance
        // be removed on the second serialization and created on the first.
        private byte[] mergedProperties;
        private boolean propertiesChanged;
        private boolean needsIndexingCheck;
        private boolean propertiesOffloaded;
        long firstNodeId; // Id of node that initiates serialization
        // Index related state generated during serialization
        boolean includeInIndex;
        byte[] propertiesForIndexing;
        int[] unchangedPropertyKeys;

        private Relationship(
                long relationshipId, long nodeId, long otherNodeId, int type, boolean outgoing, MutationState state) {
            this.relationshipId = relationshipId;
            this.nodeId = nodeId;
            this.otherNodeId = otherNodeId;
            this.type = type;
            this.outgoing = outgoing;
            this.state = state;
            this.firstNodeId = NULL;
        }

        public static Relationship create(
                long relationshipId,
                long nodeId,
                long otherNodeId,
                int type,
                boolean outgoing,
                Iterable<StorageProperty> properties) {
            Relationship rel =
                    new Relationship(relationshipId, nodeId, otherNodeId, type, outgoing, MutationState.CREATED);
            rel.updateProperties(properties, IntLists.immutable.empty());
            return rel;
        }

        public static Relationship create(
                long relationshipId,
                long nodeId,
                long otherNodeId,
                int type,
                boolean outgoing,
                byte[] mergedProperties,
                boolean propertiesOffloaded) {
            Relationship rel =
                    new Relationship(relationshipId, nodeId, otherNodeId, type, outgoing, MutationState.CREATED);
            if (mergedProperties != null) {
                rel.mergedProperties = mergedProperties;
                rel.propertiesOffloaded = propertiesOffloaded;
                // During serialization the presence of mergedProperties means two things:
                //  - properties have been encoded into byte[] basically
                //  - indexing for this relationship have been decided
                // In this case tho, where we create this relationship with already encoded properties
                // the decision about indexing hasn't been made and see have to be done at some point later
                rel.needsIndexingCheck = true;
            }
            return rel;
        }

        public static Relationship update(
                long relationshipId, long nodeId, long otherNodeId, int type, boolean outgoing) {
            return new Relationship(relationshipId, nodeId, otherNodeId, type, outgoing, MutationState.UPDATED);
        }

        public static Relationship delete(
                long relationshipId, long nodeId, long otherNodeId, int type, boolean outgoing) {
            return new Relationship(relationshipId, nodeId, otherNodeId, type, outgoing, MutationState.DELETED);
        }

        public void updateProperties(Iterable<StorageProperty> added, IntIterable removed) {
            assert properties == null : "Should only be called once";
            properties = MutableProperties.empty(relationshipId, EntityType.RELATIONSHIP);
            MutableProperties.updateEntityProperties(added, removed, properties);
        }

        public void updateProperties(Iterable<Property> modifications) {
            assert properties == null : "Should only be called once";
            properties = MutableProperties.empty(relationshipId, EntityType.RELATIONSHIP);
            MutableProperties.updateEntityProperties(modifications, properties);
        }

        public long id() {
            return relationshipId;
        }

        public long nodeId() {
            return nodeId;
        }

        public long otherNodeId() {
            return otherNodeId;
        }

        public int type() {
            return type;
        }

        public ByteBuffer mergedProperties() {
            return mergedProperties == null ? null : ByteBuffer.wrap(mergedProperties);
        }

        public RelationshipDirection direction() {
            return directionOf(outgoing, nodeId, otherNodeId);
        }

        public boolean propertiesOffloaded() {
            return propertiesOffloaded;
        }

        public Relationship toDeleted() {
            return Relationship.delete(relationshipId, nodeId, otherNodeId, type, outgoing);
        }

        void beginSerializationFor(long id) {
            assert id == nodeId || id == otherNodeId;
            if (firstNodeId == NULL) {
                firstNodeId = id;
            }
            if (id == nodeId) {
                return;
            }
            otherNodeId = nodeId;
            nodeId = id;
            outgoing = !outgoing;
            writeTombstone = false;
        }

        /**
         * Will order relationships by type, direction: OUTGOING,LOOP,INCOMING, other node id, relationship id
         */
        @Override
        public int compareTo(Relationship o) {
            return compareTo(o.type, o.direction(), o.otherNodeId, o.relationshipId);
        }

        private int compareTo(int type, RelationshipDirection direction, long otherNodeId, long relationshipId) {
            int typeComparison = Integer.compare(this.type, type);
            if (typeComparison != 0) {
                return typeComparison;
            }
            int directionComparison = Integer.compare(directionIndex(this.direction()), directionIndex(direction));
            if (directionComparison != 0) {
                return directionComparison;
            }
            int otherNodeComparison = Long.compare(this.otherNodeId, otherNodeId);
            if (otherNodeComparison != 0) {
                return otherNodeComparison;
            }
            return Long.compare(this.relationshipId, relationshipId);
        }

        private static int directionIndex(RelationshipDirection direction) {
            return switch (direction) {
                case OUTGOING -> DIRECTION_INDEX_OUTGOING;
                case INCOMING -> DIRECTION_INDEX_INCOMING;
                case LOOP -> DIRECTION_INDEX_LOOP;
            };
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (o == null || getClass() != o.getClass()) {
                return false;
            }
            Relationship that = (Relationship) o;
            return relationshipId == that.relationshipId
                    && nodeId == that.nodeId
                    && otherNodeId == that.otherNodeId
                    && type == that.type
                    && outgoing == that.outgoing;
        }

        @Override
        public int hashCode() {
            return Objects.hash(relationshipId, nodeId, otherNodeId, type, outgoing);
        }

        @Override
        public String toString() {
            return relationshipDataToString(nodeId, type, outgoing, otherNodeId)
                    + " (" + RelationshipId.toString(relationshipId) + ") "
                    + (properties == null || properties.isEmpty() ? "" : " properties:" + properties);
        }

        void mergeProperties(
                BlockByteBuffer previousPropertiesBuffer,
                boolean propertiesWereOffloaded,
                BlockByteBuffer propertiesScratch,
                IntSet indexPropertyFilter,
                boolean lenient,
                boolean singleSided,
                RelationshipsCommand command,
                GraphUpdates.SerializationContext serializationContext,
                NonInlineStorageContext nonInlineStorageContext) {
            MemoryTracker memoryTracker = serializationContext.memoryTracker();
            VersionCustomizations versionCustomizations =
                    serializationContext.serialization().versionCustomizations();
            HugeEntityStore hugeStore = serializationContext.stores().hugeEntityStore;
            CursorContext cursorContext = serializationContext.cursorContext();
            StoreCursors cursors = serializationContext.storeCursors();
            IdSequenceProvider idSequenceProvider = serializationContext.idSequenceProvider();

            if (mergedProperties != null) {
                // Already merged
                if (needsIndexingCheck) {
                    // However the properties were given as a merged blob. Although we haven't checked
                    // whether this relationship should be included in indexing, so do that now.
                    if (indexPropertyFilter != null) {
                        MutableProperties.PropertiesIterator properties =
                                MutableProperties.iterateProperties(BlockByteBuffer.wrap(mergedProperties));
                        while (!includeInIndex && properties.next()) {
                            includeInIndex |= indexPropertyFilter.contains(properties.key());
                        }
                    }
                    needsIndexingCheck = false;
                }

                return;
            }
            propertiesOffloaded = propertiesWereOffloaded;
            if (properties == null || properties.isEmpty()) {
                // No modifications to properties, use loaded properties as the merged
                // Since type can not be changed on relationships there is no way for this to require
                // indexing.
                mergedProperties = previousPropertiesBuffer != null
                        ? copyToArray(previousPropertiesBuffer, memoryTracker)
                        : EMPTY_BYTE_ARRAY;
                return;
            }
            MutableIntList unchanged = IntLists.mutable.empty();
            MutableIntList changed = IntLists.mutable.empty();
            MutableIntList changedIdentical = IntLists.mutable.empty();
            HeapTrackingArrayList<BigPropertyValueRecord> localBigValueCreations =
                    HeapTrackingCollections.newArrayList(memoryTracker);
            HeapTrackingLongArrayList localBigValueDeletions =
                    HeapTrackingLongArrayList.newLongArrayList(memoryTracker);
            HeapTrackingArrayList<VectorPropertyValueRecord> localVectorValueCreations =
                    HeapTrackingCollections.newArrayList(memoryTracker);
            HeapTrackingArrayList<VectorRecordId> localVectorValueDeletions =
                    HeapTrackingArrayList.newArrayList(memoryTracker);
            propertiesScratch.clear();
            boolean propertiesWillBeOffloaded = false;
            boolean affectsDataSharedWithOtherSide = affectsSharedDataWithOtherSide(singleSided);
            NonInlineStorageContext localContext = affectsDataSharedWithOtherSide
                    ? NonInlineStorageContext.mutations(
                            nonInlineStorageContext.bigPropertyValueStore(),
                            localBigValueCreations::add,
                            (id, tracker) -> localBigValueDeletions.add(id),
                            nonInlineStorageContext.vectorStores(),
                            localVectorValueCreations::add,
                            (vectorRecordId, tracker) -> localVectorValueDeletions.add(vectorRecordId))
                    : NonInlineStorageContext.noMutations(
                            nonInlineStorageContext.bigPropertyValueStore(), nonInlineStorageContext.vectorStores());
            if (!propertiesOffloaded) {
                MemoryTracker scopedMemoryTracker = memoryTracker.getScopedMemoryTracker();
                try {
                    properties.merge(
                            previousPropertiesBuffer,
                            propertiesScratch,
                            unchanged,
                            changed,
                            changedIdentical,
                            lenient,
                            serializationContext,
                            localContext);
                    if (propertiesScratch.position() > MAX_COLOCATED_RELATIONSHIP_PROPERTIES_DATA_BYTE_SIZE
                            && versionCustomizations.supportsRelationshipPropertiesDataOffload()) {
                        // The properties fit in the scratch buffer (which is quite large), however the
                        // size of the properties data is too large for the format and so we need to write them
                        // into the "huge" store.
                        propertiesOffloaded = true;
                        propertiesWillBeOffloaded = true;
                    }
                } catch (BufferFullException e) {
                    // There are so many properties that the scratch buffer ran out of space. The properties data
                    // is definitely too big, so write them into "huge" store.
                    if (versionCustomizations.supportsRelationshipPropertiesDataOffload()) {
                        propertiesOffloaded = true;
                        propertiesWillBeOffloaded = true;
                        scopedMemoryTracker.close();
                    } else {
                        throw e;
                    }
                }
            }
            if (propertiesOffloaded) {
                if (propertiesWillBeOffloaded) {
                    propertiesScratch.clear().flip();
                    localBigValueCreations.clear();
                    localBigValueDeletions.clear();
                    localVectorValueCreations.clear();
                    localVectorValueDeletions.clear();
                    changed.clear();
                    unchanged.clear();
                    changedIdentical.clear();
                }
                if (affectsDataSharedWithOtherSide) {
                    if (!propertiesWereOffloaded) {
                        properties.moveToHuge(
                                previousPropertiesBuffer,
                                localContext,
                                (key, before, after) ->
                                        command.addHugeRelationshipProperty(relationshipId, key, before, after),
                                unchanged::add,
                                changed::add,
                                memoryTracker,
                                lenient,
                                cursorContext,
                                idSequenceProvider,
                                serializationContext.serialization().versionCustomizations(),
                                serializationContext.storeCursors(),
                                serializationContext.reusedBuffer());
                        command.addCreatedHugeRelationship(relationshipId);
                    } else {
                        properties.mergeHuge(
                                relationshipId,
                                EntityType.RELATIONSHIP,
                                (key, before, after) ->
                                        command.addHugeRelationshipProperty(relationshipId, key, before, after),
                                unchanged,
                                changed,
                                changedIdentical,
                                lenient,
                                serializationContext,
                                localContext);
                    }
                }
            }

            // Allocate a properly sized array to contain the merged properties
            propertiesScratch.flip();
            mergedProperties = copyToArray(propertiesScratch, memoryTracker);
            if (indexPropertyFilter != null) {
                propertiesScratch.clear();
                checkIndexing(
                        indexPropertyFilter,
                        previousPropertiesBuffer,
                        unchanged,
                        changed,
                        propertiesScratch,
                        memoryTracker,
                        hugeStore,
                        propertiesWereOffloaded,
                        cursors,
                        cursorContext);
            }

            if (!localBigValueCreations.isEmpty()) {
                for (BigPropertyValueRecord bigValueCreation : localBigValueCreations) {
                    nonInlineStorageContext.create(bigValueCreation);
                }
            }
            if (!localBigValueDeletions.isEmpty()) {
                for (int i = 0; i < localBigValueDeletions.size(); i++) {
                    nonInlineStorageContext.deleteBigValue(localBigValueDeletions.get(i), memoryTracker);
                }
            }
            if (!localVectorValueCreations.isEmpty()) {
                for (VectorPropertyValueRecord vectorValueCreation : localVectorValueCreations) {
                    nonInlineStorageContext.create(vectorValueCreation);
                }
            }
            if (!localVectorValueDeletions.isEmpty()) {
                for (VectorRecordId vectorValueDeletion : localVectorValueDeletions) {
                    nonInlineStorageContext.delete(vectorValueDeletion, memoryTracker);
                }
            }
            propertiesChanged = changed.notEmpty();
        }

        private boolean affectsSharedDataWithOtherSide(boolean singleSided) {
            return !singleSided || outgoing;
        }

        void removeAllProperties(
                BlockByteBuffer loadedPropsBuffer,
                boolean propertiesWereOffloaded,
                BlockByteBuffer indexPropertiesScratch,
                IntSet indexPropertyFilter,
                NonInlineStorageContext context,
                HugeEntityStore hugeStore,
                StoreCursors storeCursors,
                MemoryTracker memoryTracker,
                CursorContext cursorContext,
                RelationshipsCommand command,
                boolean singleSided,
                TrackedReusableBlockByteBuffer reusedBuffer) {
            if (mergedProperties != null) {
                // Already removed, not a good idea to issue big value deletions more than once!
                return;
            }
            propertiesOffloaded = propertiesWereOffloaded;
            MutableIntList changed = IntLists.mutable.empty();
            boolean deleteDataSharedWithOtherSide = affectsSharedDataWithOtherSide(singleSided);
            MutableProperties.removeAll(
                    relationshipId,
                    EntityType.RELATIONSHIP,
                    loadedPropsBuffer,
                    changed,
                    context,
                    storeCursors,
                    memoryTracker,
                    deleteDataSharedWithOtherSide,
                    reusedBuffer);
            if (propertiesWereOffloaded && deleteDataSharedWithOtherSide) {
                HugeEntityStore.HugeProperties hugeProperties = hugeStore.readProperties(
                        relationshipId,
                        EntityType.RELATIONSHIP,
                        PropertySelection.ALL_PROPERTIES,
                        storeCursors,
                        cursorContext,
                        true,
                        reusedBuffer);
                for (int i = 0; i < hugeProperties.keys().length; i++) {
                    command.addHugeRelationshipProperty(
                            relationshipId, hugeProperties.keys()[i], hugeProperties.rawValues()[i].array(), null);
                    if (hugeProperties.values()[i] instanceof PropertyValueFormat.ReadPointerValue readPointerValue) {
                        context.delete(readPointerValue, memoryTracker);
                    }
                }
                command.addDeletedHugeRelationship(relationshipId);
            }

            // Guard against removing more than once
            mergedProperties = EMPTY_BYTE_ARRAY;

            if (indexPropertyFilter != null) {
                // Remove all changes everything
                indexPropertiesScratch.clear();
                // Filter containing all property keys that is part of any index for this type.
                checkIndexing(
                        indexPropertyFilter,
                        loadedPropsBuffer,
                        IntLists.mutable.empty(),
                        changed,
                        indexPropertiesScratch,
                        memoryTracker,
                        hugeStore,
                        propertiesWereOffloaded,
                        storeCursors,
                        cursorContext);
            }
        }

        private void checkIndexing(
                IntSet typePropertyFilter,
                BlockByteBuffer previousPropertiesBuffer,
                MutableIntList unchanged,
                MutableIntList changed,
                BlockByteBuffer indexPropertiesScratch,
                MemoryTracker memoryTracker,
                HugeEntityStore hugeStore,
                boolean propertiesWereOffloaded,
                StoreCursors storeCursors,
                CursorContext cursorContext) {
            if (typePropertyFilter == null) {
                return;
            }

            if (previousPropertiesBuffer != null || propertiesWereOffloaded) {
                // Reduce size of unchanged properties to write less
                unchanged.removeIf(i -> !typePropertyFilter.contains(i));
                memoryTracker.allocateHeap(unchanged.size() * Integer.BYTES);
                unchangedPropertyKeys = unchanged.toArray();
                // Create a more narrow filter for this relationship w/o the unchanged properties
                // so that the before values are not encoded.
                IntSet propertyFilter =
                        unchanged.isEmpty() ? typePropertyFilter : typePropertyFilter.reject(unchanged::contains);

                boolean existingPropsChanged = false;
                if (!propertyFilter.isEmpty()) {
                    if (propertiesWereOffloaded) {
                        // The unchanged (and not already included) values are in the huge entity store
                        HugeEntityStore.HugeProperties hugeProperties = hugeStore.readProperties(
                                relationshipId,
                                EntityType.RELATIONSHIP,
                                PropertySelection.onlyKeysSelection(propertyFilter.toArray()),
                                storeCursors,
                                cursorContext,
                                true,
                                null);
                        existingPropsChanged = MutableProperties.write(hugeProperties, indexPropertiesScratch);
                    } else {
                        // Encode all previous values matching the property filter
                        existingPropsChanged = MutableProperties.filter(
                                previousPropertiesBuffer, propertyFilter, indexPropertiesScratch);
                    }
                }

                includeInIndex = existingPropsChanged || changed.anySatisfy(propertyFilter::contains);
                indexPropertiesScratch.flip();
                if (indexPropertiesScratch.hasRemaining()) {
                    int size = indexPropertiesScratch.remaining();
                    memoryTracker.allocateHeap(size);
                    propertiesForIndexing = new byte[size];
                    indexPropertiesScratch.get(propertiesForIndexing);
                }
            } else {
                // There are no previous values so there is obviously no need to extract
                // any values BUT check if any of the added properties are part of any
                // index.
                assert unchanged == null || unchanged.isEmpty();
                includeInIndex = changed.anySatisfy(typePropertyFilter::contains);
                unchangedPropertyKeys = EMPTY_INT_ARRAY;
            }
        }

        boolean isMerged() {
            return mergedProperties != null;
        }

        byte[] getMergedProperties() {
            // Should only call this when properties has been merged or removed
            assert mergedProperties != null;
            return mergedProperties;
        }
    }

    public static String relationshipDataToString(long nodeId, int type, Direction direction, long otherNodeId) {
        return relationshipDataToString(nodeId, type, direction != Direction.INCOMING, otherNodeId);
    }

    public static String relationshipDataToString(
            long nodeId, int type, RelationshipDirection direction, long otherNodeId) {
        return relationshipDataToString(nodeId, type, direction.matches(Direction.OUTGOING), otherNodeId);
    }

    public static String relationshipDataToString(long nodeId, int type, boolean outgoing, long otherNodeId) {
        return format("(%d)%s", nodeId, relationshipDataToString(type, outgoing, otherNodeId));
    }

    static String relationshipDataToString(int type, boolean outgoing, long otherNodeId) {
        // No start node specified
        return format("%s[%d]%s(%d)", outgoing ? "-" : "<-", type, outgoing ? "->" : "-", otherNodeId);
    }

    static String relationshipDataToString(int type, boolean outgoing, long otherNodeId, long relationshipId) {
        // No start node specified
        return format(
                "%s[%d,%d]%s(%d)", outgoing ? "-" : "<-", type, relationshipId, outgoing ? "->" : "-", otherNodeId);
    }

    public static RelationshipDirection directionOf(boolean outgoing, long nodeId, long otherNodeId) {
        return nodeId == otherNodeId
                ? RelationshipDirection.LOOP
                : outgoing ? RelationshipDirection.OUTGOING : RelationshipDirection.INCOMING;
    }
}
