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
import static org.neo4j.internal.blockformat.MutableRelationships.directionOf;
import static org.neo4j.internal.blockformat.MutableRelationships.relationshipDataToString;
import static org.neo4j.memory.HeapEstimator.shallowSizeOfInstance;
import static org.neo4j.memory.HeapEstimator.sizeOf;

import java.io.IOException;
import java.util.Arrays;
import java.util.Objects;
import org.apache.commons.lang3.ArrayUtils;
import org.eclipse.collections.impl.list.mutable.FastList;
import org.neo4j.collection.trackable.HeapTrackingArrayList;
import org.neo4j.collection.trackable.HeapTrackingIntArrayList;
import org.neo4j.collection.trackable.HeapTrackingLongArrayList;
import org.neo4j.common.EntityType;
import org.neo4j.graphdb.Direction;
import org.neo4j.io.fs.WritableChannel;
import org.neo4j.lock.LockService;
import org.neo4j.lock.LockType;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.storageengine.api.RelationshipDirection;
import org.neo4j.storageengine.api.TransactionApplicationMode;
import org.neo4j.string.Mask;

public class RelationshipsCommand extends X1XdCommand {
    public static final long SHALLOW_SIZE = shallowSizeOfInstance(RelationshipsCommand.class);

    // Only when sparse changes
    public IndexData sparseIndexData;
    HeapTrackingIntArrayList createdSparseOutgoingTypes;
    HeapTrackingIntArrayList deletedSparseOutgoingTypes;
    HeapTrackingArrayList<IdMap> deletedSparseIdMaps;
    HeapTrackingArrayList<IdMap> createdSparseIdMaps;
    HeapTrackingLongArrayList createdHugeRelationships;
    HeapTrackingLongArrayList deletedHugeRelationships;

    public record IdMap(long relationshipId, long otherNodeId, int type) {}

    // Only when dense changes
    public HeapTrackingArrayList<DenseRelationship> denseRelationships;
    boolean denseEdge; // True if transitioning from SPARSE -> DENSE or DENSE -> DELETED

    public RelationshipsCommand(
            BlockCommandSerialization serialization, long nodeId, Mode mode, MemoryTracker memoryTracker) {
        super(serialization, nodeId, mode, memoryTracker);
    }

    public boolean isDenseEdge() {
        return denseEdge;
    }

    void addHugeRelationshipProperty(long relationshipId, int key, byte[] beforeValue, byte[] afterValue) {
        addHugeEntityProperty(relationshipId, key, beforeValue, afterValue);
    }

    void addCreatedHugeRelationship(long relationshipId) {
        if (createdHugeRelationships == null) {
            createdHugeRelationships = HeapTrackingLongArrayList.newLongArrayList(memoryTracker);
        }
        createdHugeRelationships.add(relationshipId);
    }

    void addDeletedHugeRelationship(long relationshipId) {
        if (deletedHugeRelationships == null) {
            deletedHugeRelationships = HeapTrackingLongArrayList.newLongArrayList(memoryTracker);
        }
        deletedHugeRelationships.add(relationshipId);
    }

    @Override
    public String toString(Mask mask) {
        var builder = new StringBuilder(format("%s relationships for node[%d]%s", mode, nodeId, denseEdge ? " D" : ""));
        appendX1XdToStringIfPresent(builder, mask);
        appendLogicalXContents(builder, mask);
        appendNonInlineValuesToString(builder, mask);
        if (denseRelationships != null && !denseRelationships.isEmpty()) {
            builder.append("\n  Dense relationships: {");
            for (var rel : denseRelationships) {
                var properties = !rel.propertiesOffloaded && rel.data != null
                        ? logicalProperties(BlockByteBuffer.wrap(rel.data), mask)
                        : "";
                var relToString = format(
                        "[%s %s%s]",
                        rel.mode,
                        relationshipDataToString(rel.type, rel.outgoing, rel.otherNodeId, rel.relationshipId(nodeId)),
                        !properties.isEmpty() ? " " + properties : "");
                builder.append(format("%n    %s", relToString));
            }
            builder.append("\n  }");
        }
        appendHugeEntityPropertiesToString(builder, mask);
        if (sparseIndexData != null) {
            builder.append("\n  Sparse index data:");
            builder.append(format("%n    %s", sparseIndexData.toString(mask)));
            builder.append("\n");
        }
        if (createdSparseIdMaps != null && !createdSparseIdMaps.isEmpty()) {
            builder.append("\n  Created mapped relationship ids: [");
            for (var r : createdSparseIdMaps) {
                builder.append(format("%n    %s", r.toString()));
            }
            builder.append("\n  ]");
        }
        if (deletedSparseIdMaps != null && !deletedSparseIdMaps.isEmpty()) {
            builder.append("\n  Deleted mapped relationship ids: [");
            for (var r : deletedSparseIdMaps) {
                builder.append(format("%n    %s", r.toString()));
            }
            builder.append("\n  ]");
        }
        return builder.toString();
    }

    private void appendLogicalXContents(StringBuilder builder, Mask mask) {
        var nodeRelsReader = NodeRelsFormat.restrictedSparseRelationshipsReader();
        var x1Record = x1 != null ? X1Record.fromData(nodeId, BlockFormatVersion.V1, x1, xd) : null;
        nodeRelsReader.initialize(x1Record, xd);
        var buffer = nodeRelsReader.getSparseTypesBufferFromLoaded();
        if (buffer != null) {
            builder.append(format("%n  X-Relationships:"));
            var reader = new SparseRelationshipsFormat.Reader();
            reader.initialize(buffer, nodeId, buffer.remaining());
            while (reader.nextGroup()) {
                int type = reader.currentType();
                while (reader.nextRelationship()) {
                    boolean outgoing = reader.currentDirection().matches(Direction.OUTGOING);
                    long otherNodeId = reader.currentOtherNodeId();
                    long relationshipId = reader.currentRelationshipId();
                    builder.append(
                            format("{%s", relationshipDataToString(type, outgoing, otherNodeId, relationshipId)));
                    var properties = logicalProperties(reader.currentPropertiesBuffer(), mask);
                    if (!properties.isEmpty()) {
                        builder.append(format(" %s", properties));
                    }
                    builder.append("}");
                }
            }
        }
    }

    @Override
    public boolean accept(Dispatcher applier) throws IOException {
        applier.handle(this);
        return false;
    }

    public boolean hasSparseChanges() {
        return mode == Mode.CREATE
                || mode == Mode.DELETE
                || x1 != null
                || xd != null
                || x1Before != null
                || xdBefore != null;
    }

    public boolean hasForwardSparseChanges() {
        return mode == Mode.CREATE || mode == Mode.DELETE || x1 != null || xd != null;
    }

    public boolean hasReverseSparseChanges() {
        return mode == Mode.CREATE || mode == Mode.DELETE || x1Before != null || xdBefore != null;
    }

    public boolean hasDenseChanges() {
        return (denseRelationships != null && !denseRelationships.isEmpty()) || denseEdge;
    }

    @Override
    public void serialize(WritableChannel channel) throws IOException {
        serialization.writeRelationshipsCommand(channel, this);
    }

    void setIndexData(IndexData sparseIndexData) {
        this.sparseIndexData = sparseIndexData;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        var that = (RelationshipsCommand) o;

        return super.equals(o) && relationshipDataEquals(that);
    }

    private static boolean nullSafeCollectionEquals(java.util.Collection<?> a, java.util.Collection<?> b) {
        boolean aEmpty = a == null || a.isEmpty();
        boolean bEmpty = b == null || b.isEmpty();
        if (aEmpty && bEmpty) return true;
        if (aEmpty != bEmpty) return false;
        return a.equals(b);
    }

    private boolean relationshipDataEquals(RelationshipsCommand that) {
        return Objects.equals(sparseIndexData, that.sparseIndexData)
                && (((createdSparseOutgoingTypes == null || createdSparseOutgoingTypes.isEmpty())
                                && (that.createdSparseOutgoingTypes == null
                                        || that.createdSparseOutgoingTypes.isEmpty()))
                        || (createdSparseOutgoingTypes != null
                                && createdSparseOutgoingTypes.equals(that.createdSparseOutgoingTypes)))
                && ((deletedSparseOutgoingTypes == null
                                || deletedSparseOutgoingTypes.isEmpty() && that.deletedSparseOutgoingTypes == null
                                || that.deletedSparseOutgoingTypes.isEmpty())
                        || (deletedSparseOutgoingTypes != null
                                && deletedSparseOutgoingTypes.equals(that.deletedSparseOutgoingTypes)))
                && nullSafeCollectionEquals(createdSparseIdMaps, that.createdSparseIdMaps)
                && nullSafeCollectionEquals(deletedSparseIdMaps, that.deletedSparseIdMaps)
                && denseEdge == that.denseEdge
                && nullSafeCollectionEquals(denseRelationships, that.denseRelationships)
                && Objects.equals(createdHugeRelationships, that.createdHugeRelationships)
                && Objects.equals(deletedHugeRelationships, that.deletedHugeRelationships);
    }

    @Override
    public boolean equalsDisregatingFutureParts(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        var that = (RelationshipsCommand) o;

        return super.equalsDisregatingFutureParts(o) && relationshipDataEquals(that);
    }

    @Override
    public int hashCode() {
        return Objects.hash(
                super.hashCode(),
                sparseIndexData,
                createdSparseOutgoingTypes,
                deletedSparseOutgoingTypes,
                createdSparseIdMaps,
                deletedSparseIdMaps,
                denseEdge,
                denseRelationships,
                createdHugeRelationships,
                deletedHugeRelationships);
    }

    @Override
    void lockForParallelRecovery(LockService.Client lockService, TransactionApplicationMode mode) {
        takeSchemaBoundaryLockForRecovery(lockService, EntityType.RELATIONSHIP, LockType.SHARED);
        lockX1XDAndNonInlineValues(lockService, RECOVERY_LOCK_TYPE_RELATIONSHIPS_XD);
    }

    /**
     * Data needed to maintain relationship indexes on sparse changes.
     * Each created/updated/deleted relationship of an indexed type that has changes
     * on properties part of that index are tracked here.
     */
    static class IndexData {
        // Ordered by type + index
        FastList<Change> changes = new FastList<>();

        // Ordered by type + otherNodeId, relationshipId
        FastList<Delete> deletes = new FastList<>();

        @Override
        public String toString() {
            return toString(Mask.NO);
        }

        public String toString(Mask mask) {
            var builder = new StringBuilder();
            mask.append(builder, changes);
            mask.append(builder, deletes);
            return builder.toString();
        }

        /**
         * Represents a created or updated relationship.
         * A created relationship does not have before values and unchanged properties.
         * An updated relationship have all data.
         * If a key is among the unchanged keys, its value should be picked from the "after" values
         */
        record Change(int index, byte[] values, int[] unchangedKeys) implements Mask.Maskable {
            @Override
            public boolean equals(Object o) {
                if (o == null || o.getClass() != getClass()) {
                    return false;
                }
                var that = (Change) o;
                return index == that.index
                        && Arrays.equals(values, that.values)
                        && ((ArrayUtils.isEmpty(unchangedKeys) && ArrayUtils.isEmpty(that.unchangedKeys))
                                || Arrays.equals(unchangedKeys, that.unchangedKeys));
            }

            @Override
            public int hashCode() {
                return Objects.hash(index, Arrays.hashCode(values), Arrays.hashCode(unchangedKeys));
            }

            boolean isAdding() {
                return (values == null || values.length == 0) && (unchangedKeys == null || unchangedKeys.length == 0);
            }

            @Override
            public String toString() {
                return toString(Mask.NO);
            }

            @Override
            public String toString(Mask mask) {
                return String.format(
                        "Change[index=%d, values=%s, unchangedKeys=%s]",
                        index, mask.filter(Arrays.toString(values)), Arrays.toString(unchangedKeys));
            }
        }

        /**
         * Represents a deleted relationship.
         * Direction is assumed to be outgoing or loop.
         */
        record Delete(int type, long otherNodeId, long compactRelationshipId, byte[] values)
                implements Comparable<Delete>, Mask.Maskable {
            @Override
            public boolean equals(Object o) {
                if (o == null || o.getClass() != getClass()) {
                    return false;
                }
                var that = (Delete) o;
                return type == that.type
                        && otherNodeId == that.otherNodeId
                        && compactRelationshipId == that.compactRelationshipId
                        && Arrays.equals(values, that.values);
            }

            @Override
            public int hashCode() {
                return Objects.hash(type, otherNodeId, compactRelationshipId, Arrays.hashCode(values));
            }

            @Override
            public String toString() {
                return toString(Mask.NO);
            }

            @Override
            public String toString(Mask mask) {
                return String.format(
                        "Delete[type=%d, otherNodeId=%d, compactRelationshipId=%d, values=%s]",
                        type, otherNodeId, compactRelationshipId, mask.filter(Arrays.toString(values)));
            }

            @Override
            public int compareTo(Delete that) {
                var comparison = Integer.compare(type, that.type);
                if (comparison != 0) {
                    return comparison;
                }
                comparison = Long.compare(otherNodeId, that.otherNodeId);
                if (comparison != 0) {
                    return comparison;
                }
                return Long.compare(compactRelationshipId, that.compactRelationshipId);
            }
        }

        /**
         * A created relationship does not have before values or unchanged properties, all data needed
         * for indexing will be in the actual relationship within the x1 or xd buffer.
         *
         * An updated relationship might have a bunch of changed properties, the previous value
         * of these are encoded in property format. Note that an updated relationship might not have
         * any values for properties or unchanged keys if the relationship prior to the update didn't
         * have any values for indexed properties.
         *
         * The keys of unchanged properties are needed
         * to avoid duplication and still being able to differentiate between properties being
         * unmodified or addded.
         *
         * Note that only properties relevent for indexing will be included. If there are no
         * such modifications the updated relationship should NOT be added to the index data.
         */
        Change updated(int index, byte[] properties, int[] unchangedKeys) {
            var change = new Change(index, properties, unchangedKeys);
            changes.add(change);
            return change;
        }

        /**
         * A deleted relationship containing all previous property values relevant for
         * indexing.
         */
        void deleted(int type, long otherNodeId, long compactRelationshipId, byte[] properties) {
            var delete = new Delete(type, otherNodeId, compactRelationshipId, properties);
            deletes.add(delete);
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (o == null || getClass() != o.getClass()) {
                return false;
            }
            var that = (IndexData) o;
            return Objects.equals(changes, that.changes) && Objects.equals(deletes, that.deletes);
        }

        @Override
        public int hashCode() {
            return Objects.hash(changes, deletes);
        }
    }

    public static class DenseRelationship implements Comparable<DenseRelationship> {
        private static final long SHALLOW_SIZE = shallowSizeOfInstance(DenseRelationship.class);
        private static final long INDEX_DATA_SHALLOW_SIZE = shallowSizeOfInstance(IndexData.class);

        public final int type;
        public final long otherNodeId;
        public final long compactRelationshipId;
        public final boolean outgoing;
        public final Mode mode;
        public final boolean movedFromSparse;
        public final byte[] data;
        public final boolean propertiesOffloaded;
        public final byte[] beforeData;
        public final boolean beforePropertiesOffloaded;
        private final IndexData indexData;

        record IndexData(byte[] beforeValues, int[] unchangedKeys) {
            @Override
            public boolean equals(Object o) {
                if (o == null || o.getClass() != getClass()) {
                    return false;
                }
                var that = (IndexData) o;
                return Arrays.equals(beforeValues, that.beforeValues)
                        && ((ArrayUtils.isEmpty(unchangedKeys) && ArrayUtils.isEmpty(that.unchangedKeys))
                                || Arrays.equals(unchangedKeys, that.unchangedKeys));
            }

            @Override
            public int hashCode() {
                return Objects.hash(Arrays.hashCode(beforeValues), Arrays.hashCode(unchangedKeys));
            }

            public boolean isAdding() {
                return (beforeValues == null || beforeValues.length == 0)
                        && (unchangedKeys == null || unchangedKeys.length == 0);
            }

            @Override
            public String toString() {
                return toString(Mask.NO);
            }

            public String toString(Mask mask) {
                final var MAX = 100;
                var beforeValuesString = beforeValues != null
                        ? Arrays.toString(Arrays.copyOf(beforeValues, Integer.min(MAX, beforeValues.length)))
                        : "null";
                if (beforeValues != null && beforeValues.length > MAX) {
                    beforeValuesString += "...";
                }
                var unchangedKeysString = unchangedKeys != null ? Arrays.toString(unchangedKeys) : "null";
                return String.format(
                        "beforeValues: %s, unchangedKeys: %s", mask.filter(beforeValuesString), unchangedKeysString);
            }
        }

        DenseRelationship(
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
                IndexData indexData) {
            assert !movedFromSparse || mode == Mode.CREATE;
            this.type = type;
            this.otherNodeId = otherNodeId;
            this.compactRelationshipId = compactRelationshipId;
            this.outgoing = outgoing;
            this.mode = mode;
            this.movedFromSparse = movedFromSparse;
            this.data = data;
            this.propertiesOffloaded = propertiesOffloaded;
            this.beforeData = beforeData;
            this.beforePropertiesOffloaded = beforePropertiesOffloaded;
            this.indexData = indexData;
        }

        public RelationshipDirection direction(long nodeId) {
            return directionOf(outgoing, nodeId, otherNodeId);
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (o == null || getClass() != o.getClass()) {
                return false;
            }
            var that = (DenseRelationship) o;
            return type == that.type
                    && otherNodeId == that.otherNodeId
                    && compactRelationshipId == that.compactRelationshipId
                    && outgoing == that.outgoing
                    && mode == that.mode
                    && movedFromSparse == that.movedFromSparse
                    && ((ArrayUtils.isEmpty(data) && ArrayUtils.isEmpty(that.data)) || Arrays.equals(data, that.data))
                    && propertiesOffloaded == that.propertiesOffloaded
                    && Arrays.equals(beforeData, that.beforeData)
                    && beforePropertiesOffloaded == that.beforePropertiesOffloaded
                    && Objects.equals(indexData, that.indexData);
        }

        @Override
        public int hashCode() {
            return Objects.hash(
                    type,
                    otherNodeId,
                    compactRelationshipId,
                    outgoing,
                    mode,
                    movedFromSparse,
                    Arrays.hashCode(data),
                    Arrays.hashCode(beforeData),
                    indexData);
        }

        @Override
        public int compareTo(DenseRelationship that) {
            return Integer.compare(type, that.type);
        }

        @Override
        public String toString() {
            return this.toString(Mask.NO);
        }

        public String toString(Mask mask) {
            return format(
                    "%s%s %s %d%s%s%s",
                    mode,
                    movedFromSparse ? " moved" : "",
                    relationshipDataToString(type, outgoing, otherNodeId),
                    compactRelationshipId,
                    propertiesOffloaded ? " offloaded " : " ",
                    beforeData != null
                            ? "before:" + beforeData.length + (beforePropertiesOffloaded ? " offloaded " : " ")
                            : "",
                    indexData != null ? indexData.toString() : "");
        }

        /**
         * Returns null if there is no indexes to consider or non-null when there indexes
         */
        public IndexData getIndexData() {
            return indexData;
        }

        long relationshipId(long nodeId) {
            return RelationshipId.fromCompact(compactRelationshipId, nodeId, otherNodeId, type, outgoing);
        }

        /**
         * @param includeDeepState whether to include internal fields of the object(s). This is a parameter because
         * from e.g. MutableRelationships then some of this internal state has already been memory tracked when
         * calling this method.
         * @return the heap memory usage of this object, potentially including not only the shallow object overheads.
         */
        long heapMemorySize(boolean includeDeepState) {
            long size = SHALLOW_SIZE;
            if (includeDeepState) {
                if (data != null && data.length > 0) {
                    size += sizeOf(data);
                }
                if (beforeData != null && beforeData.length > 0) {
                    size += sizeOf(beforeData);
                }
            }
            if (indexData != null) {
                size += INDEX_DATA_SHALLOW_SIZE;
                if (includeDeepState) {
                    if (indexData.beforeValues != null && indexData.beforeValues.length > 0) {
                        size += sizeOf(indexData.beforeValues);
                    }
                    if (indexData.unchangedKeys != null && indexData.unchangedKeys.length > 0) {
                        size += sizeOf(indexData.unchangedKeys);
                    }
                }
            }
            return size;
        }
    }
}
