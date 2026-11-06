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
import static org.apache.commons.lang3.ArrayUtils.EMPTY_INT_ARRAY;
import static org.neo4j.memory.HeapEstimator.shallowSizeOfInstance;

import java.io.IOException;
import java.util.Arrays;
import java.util.Objects;
import org.apache.commons.lang3.ArrayUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.neo4j.collection.PrimitiveArrays;
import org.neo4j.collection.trackable.HeapTrackingArrayList;
import org.neo4j.common.EntityType;
import org.neo4j.io.fs.WritableChannel;
import org.neo4j.lock.LockService;
import org.neo4j.lock.LockType;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.storageengine.api.TransactionApplicationMode;
import org.neo4j.string.Mask;

public class NodeCommand extends X1XdCommand {
    public static final long SHALLOW_SIZE = shallowSizeOfInstance(NodeCommand.class);

    boolean propertiesChanged;
    boolean labelsChanged;
    public IndexData indexData;
    boolean hadHugeProperties;
    boolean hasHugeProperties;
    boolean hadHugeLabels;
    boolean hasHugeLabels;
    int[] addedHugeLabels;
    int[] removedHugeLabels;

    public static class IndexData {
        static final long SHALLOW_SIZE = shallowSizeOfInstance(IndexData.class);

        // This field will encode changed values (sorted by key) that are relevant for indexing
        byte[] valuesBefore;
        // If any labels changed then the previous labels will be stored (encoded) in this field
        // However this is unnecessary if the labels are in the huge entity store
        byte[] labelsBefore;
        // This field contains property keys (sorted) for properties that are unchanged by this transaction,
        // but are relevant for indexing and whose values are already present in the X1/XD data
        int[] unchangedProperties;

        boolean isEmpty() {
            return valuesBefore == null && labelsBefore == null && unchangedProperties == null;
        }

        @Override
        public String toString() {
            return toString(Mask.NO);
        }

        public String toString(Mask mask) {
            return format(
                    "IndexData[properties %s, labels %s, unchanged properties %s]",
                    mask.filter(Arrays.toString(valuesBefore)),
                    Arrays.toString(labelsBefore),
                    Arrays.toString(unchangedProperties));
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
            return Arrays.equals(valuesBefore, that.valuesBefore)
                    && Arrays.equals(labelsBefore, that.labelsBefore)
                    && ((ArrayUtils.isEmpty(unchangedProperties) && ArrayUtils.isEmpty(that.unchangedProperties))
                            || Arrays.equals(unchangedProperties, that.unchangedProperties));
        }

        @Override
        public int hashCode() {
            return Objects.hash(
                    Arrays.hashCode(valuesBefore), Arrays.hashCode(labelsBefore), Arrays.hashCode(unchangedProperties));
        }
    }

    public NodeCommand(BlockCommandSerialization serialization, long nodeId, Mode mode, MemoryTracker memoryTracker) {
        super(serialization, nodeId, mode, memoryTracker);
    }

    void addHugeNodeProperty(int key, byte[] beforeValue, byte[] afterValue) {
        addHugeEntityProperty(nodeId, key, beforeValue, afterValue);
    }

    void clearBigValueAndVectorRecords() {
        try (HeapTrackingArrayList<BigPropertyValueRecord> createdBigValue = createdBigValueRecords;
                HeapTrackingArrayList<BigPropertyValueRecord> deletedBigValue = deletedBigValueRecords;
                HeapTrackingArrayList<VectorPropertyValueRecord> createdVectorValue = createdVectorValueRecords;
                HeapTrackingArrayList<VectorPropertyValueRecord> deletedVectorValue = deletedVectorValueRecords) {
            // The try-with-resources statement closes the record lists. A failure in one close does not skip the
            // others.
        } finally {
            createdBigValueRecords = null;
            deletedBigValueRecords = null;
            createdVectorValueRecords = null;
            deletedVectorValueRecords = null;
        }
    }

    // Should only be called during update
    void setPropertiesChanged() {
        assert mode == Mode.UPDATE;
        propertiesChanged = true;
    }

    // Should only be called during update
    void setLabelsChanged() {
        assert mode == Mode.UPDATE;
        labelsChanged = true;
    }

    boolean labelsChanged() {
        // When mode is DELETE or CREATE the labels have implicitly changed.
        return mode != Mode.UPDATE || labelsChanged;
    }

    boolean propertiesChanged() {
        // When mode is DELETE or CREATE the properties have implicitly changed.
        return mode != Mode.UPDATE || propertiesChanged;
    }

    void addHugeLabels(int[] labels) {
        this.addedHugeLabels = labels;
    }

    int[] addedHugeLabels() {
        return addedHugeLabels;
    }

    void removeHugeLabels(int[] labels) {
        this.removedHugeLabels = labels;
    }

    /**
     * Convenience method for gathering removed/added labels that this command will perform.
     * It takes into consideration huge labels and index data.
     */
    public Pair<int[], int[]> removedAndAddedLabels() {
        if (!labelsChanged()) {
            return Pair.of(EMPTY_INT_ARRAY, EMPTY_INT_ARRAY);
        }

        int[] removed;
        int[] added;
        if (hadHugeLabels) {
            removed = removedHugeLabels;
            added = addedHugeLabels;
        } else {
            int[] beforeLabels = indexData != null && indexData.labelsBefore != null
                    ? new LabelsFormat.Reader().labels(indexData.labelsBefore)
                    : null;
            int[] afterLabels = null;
            if (hasHugeLabels) {
                afterLabels = addedHugeLabels;
            } else {
                var nodeReader = new NodeFormat.Reader();
                nodeReader.initialize(x1Record(), xd);
                var labelsBuffer = nodeReader.labelsBuffer();
                if (labelsBuffer != null) {
                    afterLabels = new LabelsFormat.Reader().labels(labelsBuffer);
                }
            }

            added = PrimitiveArrays.subtract(afterLabels, beforeLabels);
            removed = PrimitiveArrays.subtract(beforeLabels, afterLabels);
        }
        return Pair.of(removed != null ? removed : EMPTY_INT_ARRAY, added != null ? added : EMPTY_INT_ARRAY);
    }

    private X1Record x1Record() {
        return x1 != null ? X1Record.fromData(nodeId, BlockFormatVersion.V1, x1, xd) : null;
    }

    @Override
    public boolean accept(Dispatcher applier) throws IOException {
        applier.handle(this);
        return false;
    }

    @Override
    public String toString(Mask mask) {
        String changeMarksString = (labelsChanged() ? "L" : "") + (propertiesChanged() ? "P" : "");
        StringBuilder result =
                new StringBuilder(format("%s node[%d]: changeMarks:%s", mode, nodeId, changeMarksString));
        appendX1XdToStringIfPresent(result, mask);
        appendLogicalXContents(result, mask);
        appendNonInlineValuesToString(result, mask);
        if (!hadHugeProperties && hasHugeProperties) {
            result.append(format("%n  properties became huge"));
        }
        if (!hadHugeLabels && hasHugeLabels) {
            result.append(format("%n  labels became huge"));
        }
        appendHugeEntityPropertiesToString(result, mask);
        if (indexData != null && !indexData.isEmpty()) {
            result.append(format("%n  indexData: %s", indexData.toString(mask)));
        }
        return result.toString();
    }

    private void appendLogicalXContents(StringBuilder result, Mask mask) {
        var reader = new NodeFormat.Reader();
        var x1Record = x1 != null ? X1Record.fromData(nodeId, BlockFormatVersion.V1, x1, xd) : null;
        reader.initialize(x1Record, xd);

        // logical X labels
        var labelsBuffer = reader.labelsBuffer();
        if (labelsBuffer != null) {
            result.append(format("%n  X-Labels:%s", Arrays.toString(new LabelsFormat.Reader().labels(labelsBuffer))));
            //  - if there's index data we can tell added/removed as a bonus
            if (indexData != null && indexData.labelsBefore != null) {
                var labelChanges = removedAndAddedLabels();
                result.append(format(
                        " +%s -%s", Arrays.toString(labelChanges.getRight()), Arrays.toString(labelChanges.getLeft())));
            }
        }

        // logical X properties
        var propertiesBuffer = reader.propertiesBuffer();
        if (propertiesBuffer != null) {
            result.append(format("%n  X-Properties:%s", logicalProperties(propertiesBuffer, mask)));
        }
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        var that = (NodeCommand) o;

        return super.equals(o) && nodeDataEquals(that);
    }

    private boolean nodeDataEquals(NodeCommand that) {
        return propertiesChanged == that.propertiesChanged
                && labelsChanged == that.labelsChanged
                && Objects.equals(indexData, that.indexData);
    }

    @Override
    public boolean equalsDisregatingFutureParts(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        var that = (NodeCommand) o;

        return super.equalsDisregatingFutureParts(o) && nodeDataEquals(that);
    }

    @Override
    public int hashCode() {
        return Objects.hash(super.hashCode(), propertiesChanged, labelsChanged, indexData);
    }

    @Override
    public void serialize(WritableChannel channel) throws IOException {
        serialization.writeNodeCommand(channel, this);
    }

    public void setIndexData(IndexData indexData) {
        this.indexData = indexData;
    }

    @Override
    void lockForParallelRecovery(LockService.Client lockService, TransactionApplicationMode mode) {
        takeSchemaBoundaryLockForRecovery(lockService, EntityType.NODE, LockType.SHARED);
        lockX1XDAndNonInlineValues(lockService, RECOVERY_LOCK_TYPE_NODE_XD);
    }
}
