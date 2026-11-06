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

import static org.apache.commons.lang3.ArrayUtils.EMPTY_INT_ARRAY;
import static org.neo4j.internal.blockformat.BlockCommand.Mode;
import static org.neo4j.internal.blockformat.NodeCommand.IndexData;

import java.util.Iterator;
import org.eclipse.collections.api.IntIterable;
import org.eclipse.collections.api.factory.primitive.IntSets;
import org.eclipse.collections.api.iterator.IntIterator;
import org.eclipse.collections.api.list.primitive.MutableIntList;
import org.eclipse.collections.api.set.primitive.IntSet;
import org.eclipse.collections.api.set.primitive.MutableIntSet;
import org.eclipse.collections.impl.factory.primitive.IntLists;
import org.neo4j.collection.PrimitiveArrays;
import org.neo4j.collection.trackable.HeapTrackingCollections;
import org.neo4j.collection.trackable.HeapTrackingIntHashSet;
import org.neo4j.common.EntityType;
import org.neo4j.internal.blockformat.BigPropertyValueRecord.BigPropertyValueDeletions;
import org.neo4j.internal.blockformat.PropertyValueFormat.ReadPointerValue;
import org.neo4j.internal.blockformat.VectorPropertyValueRecord.VectorValueDeletions;
import org.neo4j.internal.blockformat.huge.HugeEntityStore;
import org.neo4j.internal.id.IdSequenceProvider;
import org.neo4j.internal.schema.IndexDescriptor;
import org.neo4j.internal.schema.SchemaCache;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.storageengine.api.PropertySelection;
import org.neo4j.storageengine.api.StorageProperty;
import org.neo4j.storageengine.api.cursor.StoreCursors;

public class MutableNode {
    private MutableProperties properties;
    private IntSet addedLabels;
    private IntSet removedLabels;
    private final MutationState state;
    private final boolean lenient;

    private enum MutationState {
        DELETED,
        UPDATED,
        CREATED
    }

    /**
     * Creates an instances which can hold logical data of a node, and able to convert that into a physical command.
     * Idempotent logical changes (adding a label the node already has, removing a label the node doesn't have)
     * are always silently dropped — the engine never writes duplicate or non-existing labels even if an upstream
     * layer misbehaves.
     *
     * @param state one out of {@link MutationState#DELETED}, {@link MutationState#UPDATED} and {@link MutationState#CREATED}.
     * @param lenient When {@code false} (the default), an assertion fires first, so any caller feeding unsanitized
     * input is caught in tests; in production assertions are off, and the input is sanitized/deduped automatically.
     * Pass {@code true} for paths like the importer where idempotent input is part of the contract.
     */
    MutableNode(MutationState state, boolean lenient) {
        this.state = state;
        this.lenient = lenient;
    }

    public static MutableNode create() {
        return new MutableNode(MutationState.CREATED, false);
    }

    public static MutableNode update() {
        return new MutableNode(MutationState.UPDATED, false);
    }

    public static MutableNode update(boolean lenient) {
        return new MutableNode(MutationState.UPDATED, lenient);
    }

    public static MutableNode delete() {
        return new MutableNode(MutationState.DELETED, false);
    }

    /**
     * Resets this object back to its original state, i.e. its {@link MutableNode#state} and {@link MutableNode#lenient}
     * will be the same as when constructed, but its label and properties will be cleared.
     */
    public void resetInSameState() {
        this.properties = null;
        this.addedLabels = null;
        this.removedLabels = null;
    }

    public void updateLabels(IntSet added, IntSet removed) {
        assert addedLabels == null && removedLabels == null : "Should only be called once";
        addedLabels = added;
        removedLabels = removed;
    }

    public void updateProperties(long nodeId, Iterable<StorageProperty> added, IntIterable removed) {
        assert properties == null : "Should only be called once";
        properties = MutableProperties.empty(nodeId, EntityType.NODE);
        MutableProperties.updateEntityProperties(added, removed, properties);
    }

    private int[] deserializeLabels(BlockByteBuffer buffer) {
        if (buffer == null) {
            return EMPTY_INT_ARRAY;
        }
        LabelsFormat.Reader reader = new LabelsFormat.Reader();
        return reader.labels(buffer, buffer.remaining());
    }

    private static NodeCommand allocateNodeCommand(
            BlockCommandSerialization serialization, long nodeId, Mode mode, MemoryTracker memoryTracker) {
        memoryTracker.allocateHeap(NodeCommand.SHALLOW_SIZE);
        return new NodeCommand(serialization, nodeId, mode, memoryTracker);
    }

    private NodeCommand delete(long nodeId, GraphUpdates.SerializationContext ctx) {
        MemoryTracker memoryTracker = ctx.memoryTracker();
        BlockCommandSerialization serialization = ctx.serialization();
        CommitSerializationBuffers commitSerializationBuffers = ctx.commitSerializationBuffers();
        Stores stores = ctx.stores();
        StoreCursors storeCursors = ctx.storeCursors();
        boolean multiversion = ctx.multiversion();
        CursorContext cursorContext = ctx.cursorContext();

        // Read the existing x1 record
        X1Record x1Record = commitSerializationBuffers.nodeX1();
        stores.x1Store.node.read(storeCursors, x1Record, nodeId);
        x1Record.throwIfNotInUse();
        NodeFormat.Reader before = new NodeFormat.Reader(x1Record);
        NodeCommand command = allocateNodeCommand(serialization, nodeId, Mode.DELETE, memoryTracker);
        command.hadHugeProperties = before.hasHugeProperties;
        command.hasHugeProperties = before.hasHugeProperties;
        command.hadHugeLabels = before.hasHugeLabels;
        command.hasHugeLabels = before.hasHugeLabels;
        // We will need labels and properties
        before.ensureXdLoadedInto(
                stores.dynamicNodeStore, storeCursors, commitSerializationBuffers.nodeDynamicRecord());

        // Hook for collecting big value records from deleted properties
        // Note that the before values for all big properties are added to the command here, they are not strictly
        // needed unless there is an index that needs them.
        BigPropertyValueDeletions bigValueDeletions =
                (firstRecordId, tracker) -> stores.bigPropertyValueStore.visitRecordChain(
                        storeCursors,
                        firstRecordId,
                        true,
                        (record, nextId) -> command.deletedBigValueRecord(record),
                        tracker);

        VectorValueDeletions vectorValueDeletions =
                (vectorId, tracker) -> command.deletedVectorValueRecord(stores.vectorStores
                        .readerFor(vectorId.idType())
                        .readWithoutOwnerCheck(vectorId.id(), tracker, storeCursors));

        NonInlineStorageContext context = NonInlineStorageContext.deletions(
                stores.bigPropertyValueStore, bigValueDeletions, stores.vectorStores, vectorValueDeletions);

        assert properties == null : "Properties should not have been modified on deleted node";
        assert addedLabels == null : "Labels should not have been added on deleted node";
        assert removedLabels == null : "Labels should not have been removed from deleted node";

        int[] labels = command.hasHugeLabels
                ? stores.hugeEntityStore.readNodeLabels(nodeId, cursorContext)
                : deserializeLabels(before.labelsBuffer());
        if (command.hasHugeLabels) {
            command.removeHugeLabels(labels);
        }
        MutableIntList changedProperties = IntLists.mutable.empty();
        if (!before.hasHugeProperties) {
            MutableProperties.removeAll(
                    nodeId,
                    EntityType.NODE,
                    before.propertiesBuffer(),
                    changedProperties,
                    context,
                    storeCursors,
                    memoryTracker,
                    true,
                    ctx.reusedBuffer());
        } else {
            HugeEntityStore.HugeProperties hugeProperties = stores.hugeEntityStore.readProperties(
                    nodeId,
                    EntityType.NODE,
                    PropertySelection.ALL_PROPERTIES,
                    storeCursors,
                    cursorContext,
                    true,
                    ctx.reusedBuffer());
            for (int i = 0; i < hugeProperties.keys().length; i++) {
                command.addHugeNodeProperty(hugeProperties.keys()[i], hugeProperties.rawValues()[i].array(), null);
                if (hugeProperties.values()[i] instanceof final ReadPointerValue pointer) {
                    context.delete(pointer, memoryTracker);
                }
            }
        }
        if (!ctx.useIndexCommands()) {
            // Hijack the XD scratch buffer for temp index data
            command.setIndexData(buildIndexData(
                    stores.schemaCache,
                    commitSerializationBuffers.nodeMaxBuffer(),
                    before.propertiesBuffer(),
                    before.labelsBuffer(),
                    EMPTY_INT_ARRAY,
                    labels,
                    IntLists.mutable.empty(),
                    false,
                    command.hasHugeLabels, // Not written previous properties or labels
                    command.hadHugeProperties,
                    command.hasHugeProperties,
                    memoryTracker));
        }
        command.setX1(X1Record.maybeCopyX1Data(before.x1.data(), multiversion, memoryTracker), null);
        command.setXD(DynamicRecord.copy(before.xd, multiversion, memoryTracker), null);
        return command;
    }

    private NodeCommand create(long nodeId, GraphUpdates.SerializationContext ctx) {
        MemoryTracker memoryTracker = ctx.memoryTracker();
        BlockCommandSerialization serialization = ctx.serialization();
        CommitSerializationBuffers commitSerializationBuffers = ctx.commitSerializationBuffers();
        Stores stores = ctx.stores();
        CursorContext cursorContext = ctx.cursorContext();
        IdSequenceProvider idSequenceProvider = ctx.idSequenceProvider();

        NodeCommand command = allocateNodeCommand(serialization, nodeId, Mode.CREATE, memoryTracker);
        int[] labels = EMPTY_INT_ARRAY;
        if (addedLabels != null) {
            labels = addedLabels.toSortedArray();
        }
        BlockByteBuffer labelsBuffer = commitSerializationBuffers.nodeLabelsBuffer();
        if (labels.length > 0) {
            writeLabelsIntoBuffer(command, labels, labelsBuffer);
            if (command.hasHugeLabels) {
                labelsBuffer.clear();
                command.addHugeLabels(labels);
            }
        }

        labelsBuffer.flip();
        int labelsSize = labelsBuffer.limit();
        BlockByteBuffer propertiesBuffer = commitSerializationBuffers.propertiesBuffer();
        int propertiesSize = 0;
        if (properties != null) {
            try (MemoryTracker scopedMemoryTracker = memoryTracker.getScopedMemoryTracker()) {
                scopedMemoryTracker.allocateHeap(NonInlineStorageContext.SHALLOW_SIZE);
                NonInlineStorageContext context = NonInlineStorageContext.creations(
                        stores.bigPropertyValueStore,
                        command::createdBigValueRecord,
                        stores.vectorStores,
                        command::createdVectorValueRecord);
                try {
                    properties.create(
                            propertiesBuffer,
                            context,
                            scopedMemoryTracker,
                            cursorContext,
                            idSequenceProvider,
                            serialization.versionCustomizations());
                    propertiesBuffer.flip();
                    int candidatePropertiesSize = propertiesBuffer.limit();
                    if (labelsSize + candidatePropertiesSize > commitSerializationBuffers.xdNodeMaxEffectiveSize()) {
                        throw new BufferFullException("Total size of labels and properties is too large");
                    }
                    propertiesSize = candidatePropertiesSize;
                } catch (BufferFullException e) {
                    command.hasHugeProperties = true;
                    command.clearBigValueAndVectorRecords();
                    properties.moveToHuge(
                            null,
                            context,
                            command::addHugeNodeProperty,
                            key -> {},
                            key -> {},
                            memoryTracker,
                            false,
                            cursorContext,
                            idSequenceProvider,
                            serialization.versionCustomizations(),
                            ctx.storeCursors(),
                            ctx.reusedBuffer());
                }
            }
        }

        // If any label has been added, token indexes needs to be updates.
        // More checks than that isn't needed since all data needed for any
        // kind of index work will be in the create command.
        if (labels.length > 0 && !ctx.useIndexCommands()) {
            command.setIndexData(new IndexData());
        }

        // Determine where to put labels/properties in regards to x1/xd
        int totalSize = labelsSize + propertiesSize;
        assert totalSize <= commitSerializationBuffers.xdNodeMaxEffectiveSize();
        // Simplest case, all data fits in x1
        if (totalSize <= stores.recordSizes.x1NodeDataSizeWithoutXd) {
            byte[] x1 = buildX1(
                    labelsBuffer,
                    labelsSize,
                    propertiesBuffer,
                    propertiesSize,
                    command.hasHugeProperties,
                    command.hasHugeLabels,
                    memoryTracker);
            command.setX1(null, x1);
            return command;
        }
        // Determine whether labels will still fit in X1.
        // X1 will need the pointer to the dynamic ID so account for that.
        int x1NodeDataSizeWithXd = stores.recordSizes.x1NodeDataSizeWithXd;
        boolean labelsFitsInX1 = labelsSize <= x1NodeDataSizeWithXd;
        boolean propertiesFitsInX1 = !labelsFitsInX1 && propertiesSize <= x1NodeDataSizeWithXd;
        int labelsSizeInXd = labelsFitsInX1 ? 0 : labelsSize;
        int labelsSizeInX1 = labelsFitsInX1 ? labelsSize : 0;
        int propertiesSizeInX1 = propertiesFitsInX1 ? propertiesSize : 0;
        int propertiesSizeInXd = propertiesFitsInX1 ? 0 : propertiesSize;
        // Write xd first since xd id is needed to write x1
        DynamicRecord xdRecord = buildXd(
                nodeId,
                labelsBuffer,
                labelsSizeInXd,
                propertiesBuffer,
                propertiesSizeInXd,
                null,
                stores,
                cursorContext,
                memoryTracker,
                idSequenceProvider);
        command.setXD(null, xdRecord);
        // Write x1
        byte[] x1 = buildX1(
                labelsBuffer,
                labelsSizeInX1,
                propertiesBuffer,
                propertiesSizeInX1,
                command.hasHugeProperties,
                command.hasHugeLabels,
                memoryTracker);
        command.setX1(null, x1);
        return command;
    }

    private static void writeLabelsIntoBuffer(NodeCommand command, int[] labels, BlockByteBuffer labelsBuffer) {
        try {
            LabelsFormat.write(labels, labelsBuffer);
            if (labelsBuffer.position() > NodeFormat.MAX_INLINED_LABEL_SIZE) {
                command.hasHugeLabels = true;
            }
        } catch (BufferFullException e) {
            command.hasHugeLabels = true;
        }
    }

    private NodeCommand update(long nodeId, GraphUpdates.SerializationContext ctx) {
        MemoryTracker memoryTracker = ctx.memoryTracker();
        BlockCommandSerialization serialization = ctx.serialization();
        CommitSerializationBuffers commitSerializationBuffers = ctx.commitSerializationBuffers();
        Stores stores = ctx.stores();
        StoreCursors storeCursors = ctx.storeCursors();
        boolean multiversion = ctx.multiversion();
        CursorContext cursorContext = ctx.cursorContext();
        IdSequenceProvider idSequenceProvider = ctx.idSequenceProvider();

        // Read the existing record
        X1Record x1Record = commitSerializationBuffers.nodeX1();
        stores.x1Store.node.read(storeCursors, x1Record, nodeId);
        x1Record.throwIfNotInUse();
        NodeFormat.Reader before = new NodeFormat.Reader(x1Record);
        before.ensureXdLoadedInto(
                stores.dynamicNodeStore, storeCursors, commitSerializationBuffers.nodeDynamicRecord());

        NodeCommand command = allocateNodeCommand(serialization, nodeId, Mode.UPDATE, memoryTracker);
        command.hadHugeProperties = before.hasHugeProperties;
        command.hasHugeProperties = before.hasHugeProperties;
        command.hadHugeLabels = before.hasHugeLabels;
        command.hasHugeLabels = before.hasHugeLabels;

        // Hook for collecting big value records from deleted properties and mark them as not in use.
        BigPropertyValueDeletions bigValueDeletions =
                (firstRecordId, tracker) -> stores.bigPropertyValueStore.visitRecordChain(
                        storeCursors,
                        firstRecordId,
                        true,
                        (record, nextId) -> command.deletedBigValueRecord(record),
                        tracker);

        VectorValueDeletions vectorValueDeletions =
                (vectorId, tracker) -> command.deletedVectorValueRecord(stores.vectorStores
                        .readerFor(vectorId.idType())
                        .readWithoutOwnerCheck(vectorId.id(), memoryTracker, storeCursors));

        // Apply changes to labels if any and collect data needed for index checks
        int[] labelsBefore = command.hasHugeLabels
                ? stores.hugeEntityStore.readNodeLabels(nodeId, cursorContext)
                : deserializeLabels(before.labelsBuffer());
        BlockByteBuffer labelsBuffer = before.labelsBuffer();
        int[] unchangedLabels;
        int[] changedLabels = EMPTY_INT_ARRAY;
        // Sanitize addedLabels and removedLabels against labelsBefore so we never write a duplicate
        // or remove a non-existing label even if an upstream layer slips up. The expectation is that
        // upstream already dedupes against the persisted state — assertions enforce
        // that in tests, but in production this is silently fixed - in the vein of being more resilient.
        assert lenient || distinctLabelChanges(nodeId, labelsBefore);

        boolean labelsDirty =
                (addedLabels != null && !addedLabels.isEmpty()) || (removedLabels != null && !removedLabels.isEmpty());
        if (labelsDirty) {
            // Build new sets of labels and track what is changed and unchanged while doing it.
            IntSet removals = removedLabels != null ? removedLabels : IntSets.immutable.empty();
            int numAdded = addedLabels != null ? addedLabels.size() : 0;
            int numRemoved = removals.size();
            MutableIntList unchangedLabelsList =
                    IntLists.mutable.withInitialCapacity(Math.max(1, labelsBefore.length - numRemoved));
            MutableIntList changedLabelsList = IntLists.mutable.withInitialCapacity(numAdded + numRemoved);
            MutableIntSet afterSet =
                    IntSets.mutable.withInitialCapacity(Math.max(1, labelsBefore.length - numRemoved + numAdded));
            for (int x : labelsBefore) {
                if (removals.contains(x)) {
                    changedLabelsList.add(x);
                } else {
                    afterSet.add(x);
                    unchangedLabelsList.add(x);
                }
            }
            if (addedLabels != null) {
                IntIterator iter = addedLabels.intIterator();
                while (iter.hasNext()) {
                    int x = iter.next();
                    if (!removals.contains(x)) {
                        if (afterSet.add(x)) {
                            changedLabelsList.add(x);
                        }
                    }
                }
            }

            changedLabels = PrimitiveArrays.deduplicate(changedLabelsList.toSortedArray());
            if (changedLabels.length == 0) {
                labelsDirty = false;
                unchangedLabels = labelsBefore;
            } else {
                unchangedLabels = PrimitiveArrays.deduplicate(unchangedLabelsList.toSortedArray());
                command.setLabelsChanged();
                int[] after = afterSet.toSortedArray();

                // Serialize the new labels
                BlockByteBuffer scratchLabels = commitSerializationBuffers.nodeLabelsBuffer();
                if (!command.hadHugeLabels) {
                    if (after.length > 0) {
                        writeLabelsIntoBuffer(command, after, scratchLabels);
                        if (command.hasHugeLabels) {
                            scratchLabels.clear();
                            MutableIntSet allAddedLabels = IntSets.mutable.of(labelsBefore);
                            allAddedLabels.addAll(addedLabels);
                            command.addHugeLabels(
                                    allAddedLabels.reject(removals::contains).toSortedArray());
                            if (removedLabels != null) {
                                command.removeHugeLabels(allAddedLabels
                                        .select(removedLabels::contains)
                                        .toSortedArray());
                            }
                        }
                    }
                } else {
                    MutableIntSet existingLabels = IntSets.mutable.of(labelsBefore);
                    if (addedLabels != null) {
                        command.addHugeLabels(addedLabels
                                .reject(existingLabels::contains)
                                .reject(removals::contains)
                                .toSortedArray());
                    }
                    if (removedLabels != null) {
                        command.removeHugeLabels(
                                removedLabels.select(existingLabels::contains).toSortedArray());
                    }
                }
                scratchLabels.flip();
                labelsBuffer = scratchLabels;
            }
        } else {
            // No label changes
            unchangedLabels = labelsBefore;
        }
        int labelsSize = labelsBuffer != null ? labelsBuffer.remaining() : 0;

        // Apply property changes and collect data needed for index checks
        BlockByteBuffer propertiesBuffer = before.propertiesBuffer();
        BlockByteBuffer scratchProps;
        MutableIntList unchangedProperties = IntLists.mutable.empty();
        MutableIntList changedProperties = IntLists.mutable.empty();
        MutableIntList changedIdenticalProperties = IntLists.mutable.empty();
        boolean propertiesDirty = properties != null && !properties.isEmpty();
        if (propertiesDirty) {
            NonInlineStorageContext context = NonInlineStorageContext.mutations(
                    stores.bigPropertyValueStore,
                    command::createdBigValueRecord,
                    bigValueDeletions,
                    stores.vectorStores,
                    command::createdVectorValueRecord,
                    vectorValueDeletions);
            if (!command.hasHugeProperties) {
                scratchProps = commitSerializationBuffers.propertiesBuffer();
                // Merge existing properties with the modifications
                MemoryTracker scopedMemoryTracker = memoryTracker.getScopedMemoryTracker();
                try {
                    serialization.versionCustomizations();
                    properties.merge(
                            propertiesBuffer,
                            scratchProps,
                            unchangedProperties,
                            changedProperties,
                            changedIdenticalProperties,
                            lenient,
                            ctx,
                            context);
                    scratchProps.flip();
                    int candidatePropertiesSize = scratchProps.remaining();
                    if (labelsSize + candidatePropertiesSize > commitSerializationBuffers.xdNodeMaxEffectiveSize()) {
                        throw new BufferFullException("Total size of labels and properties is too large");
                    }
                    propertiesBuffer = scratchProps;
                } catch (BufferFullException e) {
                    command.hasHugeProperties = true;
                    scopedMemoryTracker.close();
                    command.clearBigValueAndVectorRecords();
                    // We don't need to track unchanged properties here because they will be included
                    // as part of the move. However, if we let moveToHuge fill in moved AND changed
                    // properties into unchangedProperties then buildIndexData will do the right thing
                    // and include those in the beforeValues?
                    unchangedProperties.clear();
                    changedProperties.clear();
                    properties.moveToHuge(
                            propertiesBuffer,
                            context,
                            command::addHugeNodeProperty,
                            unchangedProperties::add,
                            changedProperties::add,
                            memoryTracker,
                            lenient,
                            cursorContext,
                            idSequenceProvider,
                            serialization.versionCustomizations(),
                            ctx.storeCursors(),
                            ctx.reusedBuffer());
                    propertiesBuffer = null;
                }
            } else {
                properties.mergeHuge(
                        command.nodeId,
                        EntityType.NODE,
                        command::addHugeNodeProperty,
                        unchangedProperties,
                        changedProperties,
                        changedIdenticalProperties,
                        lenient,
                        ctx,
                        context);
            }
            if (changedProperties.isEmpty()) {
                propertiesDirty = false;
            } else {
                command.setPropertiesChanged();
            }
        } else {
            // Need to collect all unchanged properties
            MutableProperties.PropertiesIterator propertiesIterator =
                    MutableProperties.iterateProperties(before.propertiesBuffer());
            while (propertiesIterator.next()) {
                unchangedProperties.add(propertiesIterator.key());
            }
            if (before.hasHugeProperties) {
                HugeEntityStore.HugeProperties hugeProperties = stores.hugeEntityStore.readProperties(
                        nodeId,
                        EntityType.NODE,
                        PropertySelection.ALL_PROPERTY_KEYS,
                        storeCursors,
                        cursorContext,
                        false,
                        null);
                unchangedProperties.addAll(hugeProperties.keys());
            }
        }

        // Retrieve size of each component. Note that scratch buffer might be null when
        // node is new and the component hasn't been modified.
        int propertiesSize = propertiesBuffer != null ? propertiesBuffer.limit() - propertiesBuffer.position() : 0;
        int totalSize = labelsSize + propertiesSize;
        assert totalSize <= commitSerializationBuffers.xdNodeMaxEffectiveSize();
        boolean labelsFitsInX1;
        boolean propertiesFitsInX1;
        boolean hasXLabelChanges = labelsDirty && !command.hadHugeLabels;
        boolean hasXPropertyChanges = propertiesDirty && !command.hadHugeProperties;
        boolean updatedVersion = before.x1.version() != ctx.version();

        if (totalSize <= stores.recordSizes.x1NodeDataSizeWithoutXd) {
            if (hasXLabelChanges || hasXPropertyChanges || updatedVersion) {
                // Simplest case, all data fits in x1, and there are X record changes
                byte[] x1 = buildX1(
                        labelsBuffer,
                        labelsSize,
                        propertiesBuffer,
                        propertiesSize,
                        command.hasHugeProperties,
                        command.hasHugeLabels,
                        memoryTracker);
                command.setX1(X1Record.maybeCopyX1Data(before.x1.data(), multiversion, memoryTracker), x1);
                command.setXD(DynamicRecord.copy(before.xd, multiversion, memoryTracker), null);
            }
            labelsFitsInX1 = true;
            propertiesFitsInX1 = true;
        } else {
            int x1NodeDataSizeWithXd = stores.recordSizes.x1NodeDataSizeWithXd;
            labelsFitsInX1 = labelsSize <= x1NodeDataSizeWithXd;
            propertiesFitsInX1 = !labelsFitsInX1 && propertiesSize <= x1NodeDataSizeWithXd;
            int labelsSizeInX1 = labelsFitsInX1 ? labelsSize : 0;
            int labelsSizeInXd = labelsFitsInX1 ? 0 : labelsSize;
            int propertiesSizeInX1 = propertiesFitsInX1 ? propertiesSize : 0;
            int propertiesSizeInXd = propertiesFitsInX1 ? 0 : propertiesSize;
            boolean anyPartMoved = (!command.hadHugeLabels && labelsFitsInX1 != before.labelsFitInX1())
                    || (!command.hadHugeProperties && propertiesFitsInX1 != before.propertiesFitInX1());
            boolean buildXd = anyPartMoved
                    || (hasXPropertyChanges && !propertiesFitsInX1)
                    || (hasXLabelChanges && !labelsFitsInX1)
                    || updatedVersion;
            boolean buildX1 = anyPartMoved
                    || (hasXPropertyChanges && propertiesFitsInX1)
                    || (hasXLabelChanges && labelsFitsInX1)
                    || updatedVersion;

            DynamicRecord xdRecord;
            if (buildXd) {
                xdRecord = buildXd(
                        nodeId,
                        labelsBuffer,
                        labelsSizeInXd,
                        propertiesBuffer,
                        propertiesSizeInXd,
                        before.xd,
                        stores,
                        cursorContext,
                        memoryTracker,
                        idSequenceProvider);
                buildX1 = buildX1 || before.xd == null || before.xd.id != xdRecord.id;
                command.setXD(DynamicRecord.copy(before.xd, multiversion, memoryTracker), xdRecord);
            } else {
                command.setXDUnchanged(before.xd.id);
            }
            if (buildX1) {
                byte[] x1 = buildX1(
                        labelsBuffer,
                        labelsSizeInX1,
                        propertiesBuffer,
                        propertiesSizeInX1,
                        command.hasHugeProperties,
                        command.hasHugeLabels,
                        memoryTracker);
                command.setX1(X1Record.maybeCopyX1Data(before.x1.data(), multiversion, memoryTracker), x1);
            }
        }

        if (!ctx.useIndexCommands()) {
            boolean alreadyIncludedUnchangedProperties =
                    ((propertiesFitsInX1 && command.x1 != null) || (!propertiesFitsInX1 && command.xd != null))
                            && !command.hasHugeProperties;
            // Consider labels to be "already included" if this had has huge labels, because applier can read them
            // from that store.
            boolean alreadyIncludedLabels =
                    ((labelsFitsInX1 && command.x1 != null) || (!labelsFitsInX1 && command.xd != null))
                            || command.hasHugeLabels;
            command.setIndexData(buildIndexData(
                    stores.schemaCache,
                    commitSerializationBuffers.nodeMaxBuffer(),
                    before.propertiesBuffer(),
                    before.labelsBuffer(),
                    unchangedLabels,
                    changedLabels,
                    unchangedProperties,
                    alreadyIncludedUnchangedProperties,
                    alreadyIncludedLabels,
                    command.hadHugeProperties,
                    command.hasHugeProperties,
                    memoryTracker));
        }

        return command;
    }

    private boolean distinctLabelChanges(long nodeId, int[] labelsBefore) {
        boolean hasAddedLabels = addedLabels != null && !addedLabels.isEmpty();
        boolean hasRemovedLabels = removedLabels != null && !removedLabels.isEmpty();
        if (hasAddedLabels || hasRemovedLabels) {
            MutableIntSet labelsBeforeSet = IntSets.mutable.of(labelsBefore);
            assert !hasAddedLabels || addedLabels.allSatisfy(l -> !labelsBeforeSet.contains(l))
                    : "addedLabels " + addedLabels + " contained label(s) already on node " + nodeId + " (labelsBefore="
                            + labelsBeforeSet + ")";
            assert !hasRemovedLabels || removedLabels.allSatisfy(labelsBeforeSet::contains)
                    : "removedLabels " + removedLabels + " contained label(s) not on node " + nodeId + " (labelsBefore="
                            + labelsBeforeSet + ")";
        }
        return true;
    }

    private byte[] buildX1(
            BlockByteBuffer labels,
            int labelsSize,
            BlockByteBuffer properties,
            int propertiesSize,
            boolean hasHugeProperties,
            boolean hasHugeLabels,
            MemoryTracker memoryTracker) {
        int x1Size = labelsSize + propertiesSize + NodeFormat.X1_NODE_DATA_HEADER_SIZE;
        memoryTracker.allocateHeap(x1Size);
        byte[] x1 = new byte[x1Size];
        BlockByteBuffer x1Buffer = BlockByteBuffer.wrap(x1);
        short x1Header = NodeFormat.buildNodeX1DataHeader(
                labelsSize, propertiesSize, hasHugeLabels, hasHugeProperties, labels != null && labels.limit() > 0);
        NodeFormat.writeNodeX1DataHeader(x1Buffer, x1Header);
        if (labelsSize > 0) {
            x1Buffer.put(labels);
        }
        if (propertiesSize > 0) {
            x1Buffer.put(properties);
        }
        return x1;
    }

    private DynamicRecord buildXd(
            long nodeId,
            BlockByteBuffer labels,
            int labelsSize,
            BlockByteBuffer properties,
            int propertiesSize,
            DynamicRecord previousXdRecord,
            Stores stores,
            CursorContext cursorContext,
            MemoryTracker memoryTracker,
            IdSequenceProvider idSequenceProvider) {
        int xdSize = NodeFormat.XD_NODE_DATA_HEADER_SIZE + DynamicRecord.OWNER_ID_SIZE + labelsSize + propertiesSize;
        memoryTracker.allocateHeap(xdSize);
        byte[] xd = new byte[xdSize];
        BlockByteBuffer xdBuffer = BlockByteBuffer.wrap(xd);
        int xdHeader = NodeFormat.buildNodeXDDataHeader(labelsSize, propertiesSize);
        NodeFormat.writeNodeXDDataHeader(xdBuffer, xdHeader);
        DynamicRecord.writeOwnerId(xdBuffer, nodeId);
        if (labelsSize > 0) {
            xdBuffer.put(labels);
        }
        if (propertiesSize > 0) {
            xdBuffer.put(properties);
        }
        xdBuffer.flip();
        // Allocate or reallocate the dynamic record
        return stores.dynamicNodeStore.allocate(
                xdBuffer, previousXdRecord, cursorContext, idSequenceProvider.getIdSequence(BlockStoreIdType.XD_NODE));
    }

    public NodeCommand serialize(long nodeId, GraphUpdates.SerializationContext ctx) {
        return switch (state) {
            case DELETED -> delete(nodeId, ctx);
            case UPDATED -> update(nodeId, ctx);
            case CREATED -> create(nodeId, ctx);
        };
    }

    private static MutableIntSet getPropertyFilterForIndexes(
            SchemaCache schemaCache, int[] unchangedLabels, int[] changedLabels, MemoryTracker memoryTracker) {
        Iterator<IndexDescriptor> descriptors = schemaCache
                .getValueIndexesRelatedTo(
                        PrimitiveArrays.union(unchangedLabels, changedLabels),
                        EMPTY_INT_ARRAY,
                        EMPTY_INT_ARRAY,
                        false,
                        EntityType.NODE)
                .iterator();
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

    private static IndexData buildIndexData(
            SchemaCache schemaCache,
            BlockByteBuffer propertiesScratch,
            BlockByteBuffer propertiesBefore,
            BlockByteBuffer labelsBefore,
            int[] unchangedLabels,
            int[] changedLabels,
            MutableIntList unchangedPropertiesList,
            boolean alreadyIncludedUnchangedProperties,
            boolean alreadyIncludedUnchangedLabels,
            boolean hadHugeProperties,
            boolean hasHugeProperties,
            MemoryTracker memoryTracker) {
        IndexData indexData = null;

        // For label/token indexes we need to generate index data whenever labels
        // have been changed in any way.
        if (changedLabels.length > 0) {
            memoryTracker.allocateHeap(IndexData.SHALLOW_SIZE);
            indexData = new IndexData();
            if (labelsBefore != null) {
                int size = labelsBefore.remaining();
                memoryTracker.allocateHeap(size);
                indexData.labelsBefore = new byte[size];
                labelsBefore.get(indexData.labelsBefore);
            }
        }

        // Retrieve set of relevant property keys matching the change of labels.
        MutableIntSet beforePropertiesToInclude =
                getPropertyFilterForIndexes(schemaCache, unchangedLabels, changedLabels, memoryTracker);
        if (beforePropertiesToInclude == null) {
            // No relevant change!
            return indexData;
        }

        // We need to provide the previous value on properties that has been modified and is
        // part of any index matching changes on the labels.
        //
        // If a property that is part of any matching index has not been changed it can be
        // retrieved from the x1/xd buffer in the command by the applier, no need to duplicate
        // it here. This case needs to be signalled by adding the property key to the unchanged
        // array.
        //
        // Note that when properties have not been modified in this transaction and not written
        // in the command we need to collect the values of the unchanged properties as well.
        // This can happen when labels are in x1 and properties in xd and only labels are
        // changed then only x1 will be written in the command.
        int[] unchangedProperties = EMPTY_INT_ARRAY;
        if (alreadyIncludedUnchangedProperties || hasHugeProperties) {
            // The idea here is that if we know that the command already contains the unchanged values, due to:
            // - writing (X1/XD) properties (they are written as part of X data), or
            // - just now becoming huge (they are written as part of huge data)
            // then it's unnecessary to add the unchanged values to indexData.
            for (int i = 0; i < unchangedPropertiesList.size(); ) {
                int propertyKey = unchangedPropertiesList.get(i);
                if (beforePropertiesToInclude.remove(propertyKey)) {
                    i++;
                } else {
                    unchangedPropertiesList.removeAtIndex(i);
                }
            }
            unchangedProperties = unchangedPropertiesList.toArray();
        }

        if (indexData == null) {
            memoryTracker.allocateHeap(IndexData.SHALLOW_SIZE);
            indexData = new IndexData();
        }
        // Encode all previous property values needed in any value index. We want to include:
        // - "before" values relevant to schema that are changed or deleted
        // - existing values relevant to schema that are unchanged yet not written otherwise in the command
        if (!hadHugeProperties) {
            // The unchanged (and not already included) values are in the read X buffer data
            MutableProperties.filter(propertiesBefore, beforePropertiesToInclude, propertiesScratch);
        }

        propertiesScratch.flip();
        if (propertiesScratch.remaining() > 0) {
            int size = propertiesScratch.remaining();
            memoryTracker.allocateHeap(size);
            indexData.valuesBefore = new byte[size];
            propertiesScratch.get(indexData.valuesBefore);
        }
        indexData.unchangedProperties = unchangedProperties;
        if (indexData.labelsBefore == null && !alreadyIncludedUnchangedLabels) {
            int size = labelsBefore.remaining();
            memoryTracker.allocateHeap(size);
            indexData.labelsBefore = new byte[size];
            labelsBefore.get(indexData.labelsBefore);
        }
        return indexData;
    }
}
