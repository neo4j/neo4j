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

import static org.neo4j.internal.blockformat.BlockNodeCursor.BlockCursorType.PROPERTY;
import static org.neo4j.internal.blockformat.PropertyValueFormat.ensureEagerlyRead;
import static org.neo4j.internal.blockformat.PropertyValueFormat.read;
import static org.neo4j.storageengine.api.PropertySelection.UNKNOWN_NUMBER_OF_KEYS;
import static org.neo4j.values.storable.Values.NO_VALUE;

import org.neo4j.common.EntityType;
import org.neo4j.index.internal.gbptree.DataTreeNotFoundException;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.storageengine.api.LongReference;
import org.neo4j.storageengine.api.PropertySelection;
import org.neo4j.storageengine.api.Reference;
import org.neo4j.storageengine.api.StorageNodeCursor;
import org.neo4j.storageengine.api.StoragePropertyCursor;
import org.neo4j.storageengine.api.StorageRelationshipCursor;
import org.neo4j.storageengine.api.cursor.StoreCursors;
import org.neo4j.token.api.TokenConstants;
import org.neo4j.values.storable.Value;
import org.neo4j.values.storable.ValueGroup;
import org.neo4j.values.storable.Values;

/**
 * This cursor is stupid simple, it either:
 * - (1) gets a Value[] and hands those out, or
 * - (2) in the case of loaded with Reference: lets node/rel cursor load Value[] and do (a)
 *
 * The thinking behind this is that the returned values will be collected one way or another so to be frugal and materialize
 * one by one has no benefit. And now with the added {@link PropertySelection} it makes even less sense to read lazily, because
 * the user of the cursor knows exactly which values she's after.
 *
 * From the nodes the properties are read directly from the page cache, for sparse relationships from the loaded buffer and from
 * dense relationships the loaded dense relationship "value", which is essentially the same thing as for the sparse relationships,
 * but the buffers lives in another place. This cursor doesn't need to know the difference tho.
 */
public class BlockPropertyCursor implements StoragePropertyCursor {
    private final Stores stores;
    private final CursorAccessPatternTracer cursorAccessPatternTracer;
    private final CursorContext cursorContext;
    private final StoreCursors storeCursors;
    private final MemoryTracker memoryTracker;
    private final CursorAccessPatternTracer.ThreadAccess access;
    private final TrackedReusableBlockByteBuffer reusedBigValueBuffer;
    private final LayoutBasedCursorSelector cursorSelector;

    private BlockNodeCursor nodeCursor;
    private BlockRelationshipScanCursor relationshipCursor;

    private int[] keys;
    private Value[] values;
    private int numKeys;
    private int currentSelectionIndex;
    private PropertySelection selection;

    public BlockPropertyCursor(
            Stores stores,
            CursorAccessPatternTracer cursorAccessPatternTracer,
            CursorContext cursorContext,
            StoreCursors storeCursors,
            MemoryTracker memoryTracker,
            LayoutBasedCursorSelector cursorSelector) {
        this.stores = stores;
        this.cursorAccessPatternTracer = cursorAccessPatternTracer;
        this.access = cursorAccessPatternTracer.access();
        this.cursorContext = cursorContext;
        this.storeCursors = storeCursors;
        this.memoryTracker = memoryTracker;
        this.reusedBigValueBuffer = new TrackedReusableBlockByteBuffer(memoryTracker);
        this.cursorSelector = cursorSelector;
    }

    @Override
    public boolean next() {
        while (values != null && currentSelectionIndex + 1 < numKeys) {
            currentSelectionIndex++;
            if (values[currentSelectionIndex] != null) {
                return true;
            }
        }
        return false;
    }

    @Override
    public void reset() {
        numKeys = 0;
    }

    @Override
    public void close() {
        final var localNodeCursor = nodeCursor;
        final var localRelationshipCursor = relationshipCursor;
        try (reusedBigValueBuffer;
                localRelationshipCursor;
                localNodeCursor) {
            nodeCursor = null;
            relationshipCursor = null;
        }
    }

    @Override
    public void initNodeProperties(StorageNodeCursor nodeCursor, PropertySelection selection) {
        nodeCursor.properties(this, selection);
        access.registerNodeProperties(numKeys);
    }

    @Override
    public void initNodeProperties(Reference reference, PropertySelection selection, long ownerReference) {
        if (reference != LongReference.NULL_REFERENCE) {
            if (nodeCursor == null) {
                // No error tracer is okay because the errors will be reported by the outer cursor
                nodeCursor = cursorSelector.nodeCursor(
                        InternalErrorTracer.NO_TRACER,
                        stores,
                        cursorAccessPatternTracer,
                        cursorContext,
                        storeCursors,
                        memoryTracker,
                        PROPERTY);
            }
            BlockReference.Node ref = (BlockReference.Node) reference;
            nodeCursor.single(ref.id());
            if (nodeCursor.next()) {
                nodeCursor.properties(this, selection);
                access.registerNodeProperties(numKeys);
                return;
            }
        }
        reset();
    }

    @Override
    public void initRelationshipProperties(StorageRelationshipCursor relationshipCursor, PropertySelection selection) {
        relationshipCursor.properties(this, selection);
        access.registerRelationshipPropertiesDirect(numKeys);
    }

    @Override
    public void initRelationshipProperties(Reference reference, PropertySelection selection, long ownerReference) {
        if (reference != LongReference.NULL_REFERENCE) {
            if (relationshipCursor == null) {
                // No error tracer is okay because the errors will be reported by the outer cursor
                relationshipCursor = cursorSelector.relationshipScanCursor(
                        InternalErrorTracer.NO_TRACER,
                        stores,
                        cursorAccessPatternTracer,
                        cursorContext,
                        storeCursors,
                        memoryTracker);
            }
            BlockReference.Relationship ref = (BlockReference.Relationship) reference;
            relationshipCursor.single(ref.id(), ref.sourceNodeId(), ref.type(), ref.endNodeId());
            if (relationshipCursor.next()) {
                relationshipCursor.properties(this, selection);
                access.registerRelationshipPropertiesByReference(numKeys);
                // There are multiple "no properties" cases, but only this "has properties" case
                return;
            }
        }
        reset();
    }

    @Override
    public int propertyKey() {
        return numKeys > 0 ? keys[currentSelectionIndex] : TokenConstants.NO_TOKEN;
    }

    @Override
    public ValueGroup propertyType() {
        // TODO figure this out w/o deserializing the value
        return propertyValue().valueGroup();
    }

    public Value rawPropertyValue() {
        if (numKeys > 0) {
            return values[currentSelectionIndex];
        }
        return NO_VALUE;
    }

    @Override
    public Value propertyValue() {
        if (numKeys > 0) {
            Value value = values[currentSelectionIndex];
            assert value != NO_VALUE || selection.includeValue(keys[currentSelectionIndex])
                    : "Value for key:" + keys[currentSelectionIndex]
                            + " not available due to selection excluded its value.";
            return ensureEagerlyRead(value, memoryTracker);
        }
        return NO_VALUE;
    }

    public int readPropertyValuesFrom(
            long ownerId, EntityType ownerType, PropertySelection selection, ReadBuffer buffer) {
        final var keysHeader = Properties.readKeysHeader(buffer);
        final var onlySmallKeys = Properties.smallKeysFromKeysHeader(keysHeader);
        final var numExisting = Properties.numKeysFromKeysHeader(keysHeader);
        int key = Properties.baseKeyFromKeysHeader(keysHeader);
        int foundIndex = 0;
        int valueOffset = buffer.position() + numExisting * Properties.keySize(onlySmallKeys);
        int selectionSize = selection.numberOfKeys();
        int numSelected = selectionSize != UNKNOWN_NUMBER_OF_KEYS ? selectionSize : numExisting;
        ensureKeyValueArraySize(numSelected);
        for (int i = 0; foundIndex < numSelected && i < numExisting; i++) {
            // Read next key and the size of its value
            var keyAndValueSize = Properties.readKeyAndValueSize(buffer, onlySmallKeys);
            key += Properties.keyOfKeyAndValueSize(keyAndValueSize);
            // Collect key and value
            if (selection.test(key)) {
                keys[foundIndex] = key;
                if (!selection.includeValue(key)) {
                    values[foundIndex] = Values.NO_VALUE;
                } else {
                    var stashedPosition = buffer.position();
                    values[foundIndex] = read(
                            ownerId,
                            ownerType,
                            buffer.position(valueOffset),
                            stores.bigPropertyValueStore,
                            stores.vectorStores,
                            storeCursors,
                            reusedBigValueBuffer);
                    buffer.position(stashedPosition);
                }
                foundIndex++;
            }
            valueOffset += Properties.valueSizeOfKeyAndValueSize(keyAndValueSize);
        }
        this.numKeys = foundIndex;
        this.currentSelectionIndex = -1;
        this.selection = selection;
        return this.numKeys;
    }

    public int readHugePropertyValues(long entityId, EntityType entityType, PropertySelection selection) {
        try {
            var result = stores.hugeEntityStore.readProperties(
                    entityId, entityType, selection, storeCursors, cursorContext, false, reusedBigValueBuffer);
            keys = result.keys();
            values = result.values();
            numKeys = keys.length;
            this.selection = selection;
            return keys.length;
        } catch (DataTreeNotFoundException e) {
            keys = null;
            numKeys = 0;
            return 0;
        } finally {
            this.currentSelectionIndex = -1;
        }
    }

    private void ensureKeyValueArraySize(int numSelected) {
        if (keys == null || keys.length < numSelected) {
            keys = new int[numSelected];
            values = new Value[numSelected];
        }
    }
}
