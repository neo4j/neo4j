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

import static org.neo4j.internal.blockformat.BlockConstants.NULL;
import static org.neo4j.internal.blockformat.BlockConstants.NULL_OFFSET;
import static org.neo4j.internal.blockformat.NodeRelsFormat.readRelationshipX1DataHeader;
import static org.neo4j.internal.blockformat.NodeRelsFormat.readRelationshipXDDataHeader;
import static org.neo4j.internal.blockformat.NodeRelsFormat.relationshipX1DataHeaderHasTombstones;
import static org.neo4j.internal.blockformat.NodeRelsFormat.relationshipX1DataHeaderMayHaveDense;
import static org.neo4j.internal.blockformat.NodeRelsFormat.relationshipX1HeaderRelationshipsSize;
import static org.neo4j.internal.blockformat.NodeRelsFormat.relationshipXDDataHeaderHasTombstones;
import static org.neo4j.internal.blockformat.NodeRelsFormat.relationshipXDHeaderRelationshipsSize;
import static org.neo4j.internal.blockformat.NodeRelsFormat.x1RelTypeFilterPosition;
import static org.neo4j.internal.blockformat.PageCursorUtil.checkPageCursorAfterInteraction;
import static org.neo4j.internal.blockformat.SparseRelationshipsFormat.GROUP_HEADER_TYPE_SIZE_CODE_SHIFT;
import static org.neo4j.internal.blockformat.SparseRelationshipsFormat.decodeTypeDelta;
import static org.neo4j.internal.blockformat.SparseRelationshipsFormat.totalSizeFromHeader;
import static org.neo4j.internal.blockformat.X1Record.readRecordHeader;
import static org.neo4j.storageengine.api.RelationshipDirection.INCOMING;
import static org.neo4j.storageengine.api.RelationshipDirection.LOOP;
import static org.neo4j.storageengine.api.RelationshipDirection.OUTGOING;
import static org.neo4j.token.api.TokenConstants.ANY_RELATIONSHIP_TYPE;

import java.io.IOException;
import java.io.UncheckedIOException;
import org.eclipse.collections.api.list.primitive.MutableIntList;
import org.eclipse.collections.impl.factory.primitive.IntLists;
import org.neo4j.common.EntityType;
import org.neo4j.graphdb.Direction;
import org.neo4j.internal.blockformat.dense.DenseRelationshipCursor;
import org.neo4j.io.pagecache.PageCursor;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.storageengine.api.Degrees;
import org.neo4j.storageengine.api.LongReference;
import org.neo4j.storageengine.api.PropertySelection;
import org.neo4j.storageengine.api.ReadTracer;
import org.neo4j.storageengine.api.Reference;
import org.neo4j.storageengine.api.RelationshipDirection;
import org.neo4j.storageengine.api.RelationshipSelection;
import org.neo4j.storageengine.api.StoragePropertyCursor;
import org.neo4j.storageengine.api.StorageRelationshipTraversalCursor;
import org.neo4j.storageengine.api.cursor.StoreCursors;
import org.neo4j.storageengine.util.EagerDegrees;
import org.neo4j.token.api.TokenConstants;

public class BlockRelationshipTraversalCursor extends SparseRelationshipsFormat.Reader
        implements StorageRelationshipTraversalCursor, BlockRelationshipCursor {
    private static final int LOAD_NOT_IN_USE = 0;
    private static final int LOAD_SUCCESS = 1;
    private static final int LOAD_ABORTED_SELECTION_MAY_HAVE_DENSE = 2;

    private final Stores stores;
    private final CursorAccessPatternTracer.ThreadAccess cursorAccessTracer;
    private final CursorAccessPatternTracer cursorAccessPatternTracer;
    private final CursorContext cursorContext;
    private final StoreCursors storeCursors;
    private final MemoryTracker memoryTracker;
    private final SharedStore x1Store;
    private final DynamicStore dynamicStore;
    private PageCursor x1Cursor;
    private PageCursor xdCursor;
    private boolean hasTombstones;

    private long nodeId = NULL;
    private RelationshipSelection selection;
    private boolean selectionIsComplex;
    private EagerDegrees complexSelectionDegrees;
    private int[] complexSelectionDegreesTypes;

    private int currentTypeRelationshipIndex = -1;
    private int loadedRelationshipDataSize;
    private boolean currentRelationshipTypeIsDense;
    private BlockByteBuffer selectionLoadingBuffer;
    private int currentDenseCriterionType;
    private boolean includeCurrentDenseType;
    private long relationshipIdSelection;
    private boolean closed;

    // dense node state
    private boolean mayHaveDense;
    private int selectionCriterionIndex = -1;
    private long neighbourNodeReferenceSelection;
    private DenseRelationshipCursor denseCursor;
    private RelationshipTypeBloomFilter relTypeFilter;
    private ReadTracer tracer;
    private boolean includeChangesFromThisTransaction = true;

    public BlockRelationshipTraversalCursor(
            Stores stores,
            CursorAccessPatternTracer cursorAccessPatternTracer,
            CursorContext cursorContext,
            StoreCursors storeCursors,
            MemoryTracker memoryTracker) {
        this.stores = stores;
        this.cursorAccessTracer = cursorAccessPatternTracer.access();
        this.cursorAccessPatternTracer = cursorAccessPatternTracer;
        this.storeCursors = storeCursors;
        this.cursorContext = cursorContext;
        this.memoryTracker = memoryTracker;
        this.x1Store = stores.x1Store;
        this.dynamicStore = stores.dynamicRelationshipStore;
    }

    private void ensureBufferAllocated() {
        if (selectionLoadingBuffer == null) {
            // Start with the configured max size for XD relationships. It can grow later if a larger record is
            // observed.
            selectionLoadingBuffer = stores.dynamicRelationshipStore.allocateConfiguredMaxSizeReadBuffer(memoryTracker);
        }
    }

    @Override
    public boolean hasProperties() {
        return currentRelationshipTypeIsDense
                ? denseCursor.hasProperties()
                : (currentPropertiesOffset() != NULL_OFFSET || currentPropertiesOffloaded());
    }

    @Override
    public Reference propertiesReference() {
        return hasProperties() ? relationshipReference() : LongReference.NULL_REFERENCE;
    }

    @Override
    public void properties(StoragePropertyCursor propertyCursor, PropertySelection selection) {
        if (selection.isEmpty()) {
            propertyCursor.reset();
            return;
        }

        if (!currentRelationshipTypeIsDense) {
            if (!currentPropertiesOffloaded()) {
                int absolutePropertiesOffset = currentPropertiesOffset();
                if (absolutePropertiesOffset == NULL_OFFSET) {
                    propertyCursor.reset();
                    return;
                }
                int numProperties = ((BlockPropertyCursor) propertyCursor)
                        .readPropertyValuesFrom(
                                relationshipId,
                                EntityType.RELATIONSHIP,
                                selection,
                                selectionLoadingBuffer.position(absolutePropertiesOffset));
                cursorAccessTracer.registerRelationshipPropertiesDirect(numProperties);
            } else {
                int numProperties = ((BlockPropertyCursor) propertyCursor)
                        .readHugePropertyValues(relationshipId, EntityType.RELATIONSHIP, selection);
                cursorAccessTracer.registerRelationshipPropertiesDirect(numProperties);
            }
        } else {
            denseCursor.properties(propertyCursor, selection);
        }
    }

    @Override
    public long entityReference() {
        return !hasReadRelationship() ? NULL : currentRelationshipId();
    }

    @Override
    public Reference relationshipReference() {
        return !hasReadRelationship()
                ? LongReference.NULL_REFERENCE
                : BlockReference.relationshipReference(
                        sourceNodeReference(),
                        currentRelationshipId(),
                        type(),
                        currentDirection() == LOOP ? LOOP : OUTGOING,
                        targetNodeReference());
    }

    private boolean hasReadRelationship() {
        return nodeId != NULL && currentTypeRelationshipIndex != -1;
    }

    @Override
    public boolean next() {
        if (selection == null || nodeId == NULL) {
            return false;
        }

        if ((!currentRelationshipTypeIsDense && nextSparse()) || (mayHaveDense && nextDense())) {
            if (tracer != null) {
                tracer.onRelationship(entityReference());
            }
            return true;
        }
        selection = null;
        return false;
    }

    private boolean nextSparse() {
        while (true) {
            if (currentTypeRelationshipIndex == -1) {
                if (!nextGroup()) {
                    return false;
                }

                if (!selection.test(currentType())) {
                    // Skip this type completely, it wasn't part of the requested selection
                    continue;
                }
                currentTypeRelationshipIndex = 0;
                if (selection.direction(currentType()) == Direction.INCOMING) {
                    // Skip directly to the start of the LOOP/INCOMING relationships
                    skipToIncoming();
                }
            }

            if (sparseNextFromCurrentType()) {
                return true;
            }
            cursorAccessPatternTracer.access().registerRelationshipGroupRead(currentTypeRelationshipIndex, false);
            currentTypeRelationshipIndex = -1;
        }
    }

    private boolean nextDense() {
        if (!selectionIsComplex) {
            while (selectionCriterionIndex < selection.numberOfCriteria()) {
                if (currentTypeRelationshipIndex == -1) {
                    int criterionType = selection.criterionType(selectionCriterionIndex);
                    if (criterionType != ANY_RELATIONSHIP_TYPE && !relTypeFilter.mayHaveType(criterionType)) {
                        selectionCriterionIndex++;
                        continue;
                    }
                    seekDenseRelationships(criterionType, selection.criterionDirection(selectionCriterionIndex));
                }
                if (nextDenseRelationship()) {
                    return true;
                }
            }
        } else {
            // More complex selection where the degrees will have to be involved to know which relationship
            // types/directions exist for this node and let that be the driver, instead of the selection
            if (!currentRelationshipTypeIsDense) {
                // Then initialize the "type" reader
                complexSelectionDegrees = new EagerDegrees();
                stores.relationshipDegreesStore.degrees(nodeId, complexSelectionDegrees, cursorContext);
                complexSelectionDegreesTypes = complexSelectionDegrees.types();
                currentRelationshipTypeIsDense = true;
            }

            while (selectionCriterionIndex < complexSelectionDegreesTypes.length) {
                if (currentTypeRelationshipIndex == -1) {
                    var type = complexSelectionDegreesTypes[selectionCriterionIndex];
                    var direction = selection.direction(type);
                    if (!selection.test(type)
                            || complexSelectionDegrees.degree(type, direction) == 0
                            || !relTypeFilter.mayHaveType(type)) {
                        selectionCriterionIndex++;
                        continue;
                    }
                    seekDenseRelationships(type, direction);
                }
                if (nextDenseRelationship()) {
                    return true;
                }
            }
        }
        return false;
    }

    private void seekDenseRelationships(int criterionType, Direction direction) {
        if (relationshipIdSelection == NULL
                || neighbourNodeReferenceSelection == NULL
                || criterionType == ANY_RELATIONSHIP_TYPE
                || direction == Direction.BOTH) {
            stores.denseStore.getRelationships(
                    denseCursor(),
                    nodeId,
                    criterionType,
                    direction,
                    neighbourNodeReferenceSelection,
                    false,
                    selection.readProperties());
        } else {
            stores.denseStore.getRelationship(
                    denseCursor(),
                    nodeId,
                    criterionType,
                    direction,
                    neighbourNodeReferenceSelection,
                    relationshipIdSelection,
                    selection.readProperties());
        }

        currentRelationshipTypeIsDense = true;
        currentTypeRelationshipIndex = 0;
        currentDenseCriterionType = criterionType;
        includeCurrentDenseType = criterionType != ANY_RELATIONSHIP_TYPE;
    }

    private boolean nextDenseRelationship() {
        // This null check is here to debug an exceptionally rare issue that has been seen in the wild
        // but never in any testing.
        if (denseCursor == null) {
            throw informationalExceptionOnNullDenseCursor();
        }

        while (denseCursor.next()) {
            var denseType = denseCursor.type();
            // Check that the relationship belongs to a type considered dense at time of loading the filter.
            // This is needed to avoid reading the same relationship twice, first from sparse and then dense when
            // types are moved from sparse to dense while reading.
            // This additional relTypeFiler check is optimized to only be made once per relationship _type_ for
            // ALL_RELATIONSHIPS, and never for type-limited selection.
            if (currentDenseCriterionType != denseType) {
                currentDenseCriterionType = denseType;
                includeCurrentDenseType = relTypeFilter.mayHaveType(denseType);
            }

            if (includeCurrentDenseType) {
                // Update the fields that gets exposed from the cursor, the same fields that the sparse
                // relationships reading updated. This makes accessing that data branch-less and simpler.
                direction = denseCursor.direction();
                relationshipId = denseCursor.relationshipId();
                otherNodeId = denseCursor.neighbourNodeId();
                type = denseType;
                currentTypeRelationshipIndex++;
                return true;
            }
        }
        // Mark the end of this criterion
        selectionCriterionIndex++;
        cursorAccessPatternTracer.access().registerRelationshipGroupRead(currentTypeRelationshipIndex, true);
        currentTypeRelationshipIndex = -1;
        return false;
    }

    private IllegalStateException informationalExceptionOnNullDenseCursor() {
        var message = new StringBuilder("Dense relationships cursor uninitialized.");
        message.append(" nodeId:").append(nodeId);
        message.append(" selection:").append(selection);
        message.append(" currentTypeRelationshipIndex:").append(currentTypeRelationshipIndex);
        message.append(" loadedRelationshipDataSize:").append(loadedRelationshipDataSize);
        message.append(" currentDenseCriterionType:").append(currentDenseCriterionType);
        message.append(" includeCurrentDenseType:").append(includeCurrentDenseType);
        message.append(" relationshipIdSelection:").append(relationshipIdSelection);
        message.append(" mayHaveDense:").append(mayHaveDense);
        message.append(" selectionCriterionIndex:").append(selectionCriterionIndex);
        message.append(" neighbourNodeReferenceSelection:").append(neighbourNodeReferenceSelection);
        message.append(" closed:").append(closed);
        throw new IllegalStateException(message.toString());
    }

    private int load(
            long nodeId,
            RelationshipSelection selection,
            boolean needTombstones,
            boolean abortIfSelectionMayHaveDense) {
        try {
            var blockLayoutVersion = stores.layoutVersion();
            long dynamicId = NULL;
            int selectedSparseSize;
            boolean forceRetry;
            int forcedRetries = 0;
            do {
                forceRetry = false;
                assert nodeId != NULL;
                if (!x1Store.relationships.positionCursor(x1Cursor(), nodeId)) {
                    return LOAD_NOT_IN_USE;
                }
                x1Cursor.mark();

                boolean inUse;
                boolean selectionDenseHit;
                int relationshipDataSize = 0;
                do {
                    x1Cursor.setOffsetToMark();
                    selectedSparseSize = 0;
                    selectionDenseHit = false;
                    byte layoutHeader = x1Cursor.getByte();
                    inUse = X1Record.inUse(layoutHeader);
                    if (!inUse) {
                        continue;
                    }
                    var version = blockLayoutVersion.versionOrUnknown(layoutHeader);
                    if (!blockLayoutVersion.validVersion(version)) {
                        x1Cursor.setCursorException(version + " is not a valid version. Id: " + nodeId + ", offset: "
                                + x1Cursor.getOffset());
                        continue;
                    }
                    dynamicId = X1Record.hasXd(layoutHeader) ? X1Record.readDynamicId(x1Cursor) : NULL;
                    var dataOffset = x1Cursor.getOffset();
                    var x1DataHeader = readRelationshipX1DataHeader(x1Cursor);
                    relationshipDataSize = relationshipX1HeaderRelationshipsSize(x1DataHeader);
                    hasTombstones = relationshipX1DataHeaderHasTombstones(x1DataHeader);
                    mayHaveDense = relationshipX1DataHeaderMayHaveDense(x1DataHeader);
                    var readTombstones = needTombstones && hasTombstones;
                    if (mayHaveDense) {
                        selectionIsComplex = !selection.isTypeLimited() && selection.isLimited();
                        if (relTypeFilter == null) {
                            relTypeFilter = RelationshipTypeBloomFilter.empty(
                                    stores.recordSizes.relationshipTypeBloomFilterNumLongs);
                        }
                        var relationshipsOffset = x1Cursor.getOffset();
                        x1Cursor.setOffset(dataOffset + x1RelTypeFilterPosition(x1DataHeader));
                        relTypeFilter.deserialize(x1Cursor);
                        if (abortIfSelectionMayHaveDense && selectionMayHaveDenseInFilter(selection)) {
                            selectionDenseHit = true;
                            continue;
                        }
                        if (allTypesInDense(selection)) {
                            // No need to even try to load sparse relationships or tomb stones
                            dynamicId = NULL;
                            hasTombstones = false;
                            continue;
                        }

                        // Reading tombstones in X1 that has dense type filter is a little cumbersome since
                        // the layout is: [relationship data][rel type filter][tombstones]
                        // and we want to read the type filter before reading relationship data and tombstones
                        // to know if it's even worth doing
                        var tombstonesOffset = x1Cursor.getOffset();
                        x1Cursor.setOffset(relationshipsOffset);
                        selectedSparseSize = readSparseGroupsIntoBuffer(selection, x1Cursor, relationshipDataSize);
                        if (readTombstones) {
                            x1Cursor.setOffset(tombstonesOffset);
                            readTombstones(
                                    x1Cursor, selectedSparseSize, stores.recordSizes.x1RelationshipsRecordUnitSize);
                        }
                    } else {
                        selectedSparseSize = readSparseGroupsIntoBuffer(selection, x1Cursor, relationshipDataSize);
                        if (readTombstones) {
                            readTombstones(
                                    x1Cursor, selectedSparseSize, stores.recordSizes.x1RelationshipsRecordUnitSize);
                        }
                    }
                } while (x1Cursor.shouldRetry());
                checkPageCursorAfterInteraction(x1Cursor, nodeId);
                if (!inUse) {
                    return LOAD_NOT_IN_USE;
                }
                if (selectionDenseHit) {
                    return LOAD_ABORTED_SELECTION_MAY_HAVE_DENSE;
                }
                if (relationshipDataSize > 0 || dynamicId == NULL) {
                    loadedRelationshipDataSize = selectedSparseSize;
                    cursorAccessTracer.registerRelationships(false);
                    return LOAD_SUCCESS;
                }

                if (!dynamicStore.positionCursor(xdCursor(), dynamicId)) {
                    forceRetry = true;
                    // A forced X1->XD retry is very rare, happens when reading while applying X1->XD store changes,
                    // and the order in which records are applied requires only a single retry to get a consistent read.
                    // This upper limit here of consecutive retries is large enough that it's unreasonable that
                    // trying to read this link consistently this many times (implying a constant linkage change
                    // for this link in the store) is due to store changes, but rather indicates a corruption.
                    if (forcedRetries++ > 1_000) {
                        throw new UncheckedIOException(
                                new IOException("Unable to read consistent X1->XD link " + nodeId + "->" + dynamicId));
                    }
                    continue;
                }
                xdCursor.mark();
                xdCursor.clearCursorException();
                do {
                    selectedSparseSize = 0;
                    xdCursor.setOffsetToMark();
                    byte recordHeader = xdCursor.getByte();
                    if ((recordHeader & DynamicStore.FLAG_IN_USE) == 0) {
                        xdCursor.setCursorException("XD not in use " + dynamicId);
                        continue;
                    }
                    var idSize = stores.dynamicRelationshipStore.idSizeFromHeader(recordHeader);
                    short xdDataHeader = readRelationshipXDDataHeader(xdCursor);
                    long ownerId = DynamicRecord.readOwnerId(xdCursor);
                    if (ownerId != nodeId) {
                        xdCursor.setCursorException("X1 Relationship(" + nodeId + ") is pointing to XD(" + dynamicId
                                + ") which has another owner " + ownerId);
                        continue;
                    }
                    relationshipDataSize = relationshipXDHeaderRelationshipsSize(xdDataHeader);
                    if (relationshipDataSize > selectionLoadingBuffer.capacity()) {
                        int prevCapacity = selectionLoadingBuffer.capacity();
                        selectionLoadingBuffer = null;
                        memoryTracker.releaseHeap(BlockByteBuffer.estimateMemory(prevCapacity));
                        memoryTracker.allocateHeap(BlockByteBuffer.estimateMemory(
                                stores.dynamicRelationshipStore.getMaxDynamicRecordCapacity()));
                        selectionLoadingBuffer = stores.dynamicRelationshipStore.allocateMaxReadBuffer();
                    }
                    hasTombstones = relationshipXDDataHeaderHasTombstones(xdDataHeader);
                    selectedSparseSize = readSparseGroupsIntoBuffer(selection, xdCursor, relationshipDataSize);
                    if (needTombstones && hasTombstones) {
                        readTombstones(
                                xdCursor, selectedSparseSize, idSize * stores.dynamicRelationshipStore.recordUnitSize);
                    }
                } while (xdCursor.shouldRetry());
            } while (forcedRetryAfterXDRead(forceRetry));
            checkPageCursorAfterInteraction(xdCursor, dynamicId);
            cursorAccessTracer.registerRelationships(true);
            loadedRelationshipDataSize = selectedSparseSize;
            return LOAD_SUCCESS;
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private boolean selectionMayHaveDenseInFilter(RelationshipSelection selection) {
        if (!selection.isTypeLimited()) {
            return true;
        }
        int numberOfCriteria = selection.numberOfCriteria();
        for (int i = 0; i < numberOfCriteria; i++) {
            if (relTypeFilter.mayHaveType(selection.criterionType(i))) {
                return true;
            }
        }
        return false;
    }

    private PageCursor x1Cursor() {
        if (x1Cursor == null || x1Cursor.includesChangesFromThisTransaction() != includeChangesFromThisTransaction) {
            x1Cursor = x1Store.readCursor(storeCursors, includeChangesFromThisTransaction);
        }
        return x1Cursor;
    }

    private PageCursor xdCursor() {
        if (xdCursor == null || xdCursor.includesChangesFromThisTransaction() != includeChangesFromThisTransaction) {
            xdCursor = dynamicStore.readCursor(storeCursors, includeChangesFromThisTransaction);
        }
        return xdCursor;
    }

    private boolean forcedRetryAfterXDRead(boolean forceRetry) throws IOException {
        if (forceRetry || x1Cursor.shouldRetry()) {
            xdCursor.clearCursorException();
            return true;
        }
        return false;
    }

    private int readSparseGroupsIntoBuffer(
            RelationshipSelection selection, PageCursor cursor, int relationshipDataSize) {
        if (!selection.isTypeLimited()) {
            if (relationshipDataSize > selectionLoadingBuffer.capacity()) {
                cursor.setCursorException("Groups too large to load");
                return 0;
            }

            cursor.getBytes(selectionLoadingBuffer.array(), 0, relationshipDataSize);
            return relationshipDataSize;
        }

        return readSelectedSparseGroupsIntoBuffer(selection, cursor, relationshipDataSize);
    }

    private int readSelectedSparseGroupsIntoBuffer(
            RelationshipSelection selection, PageCursor cursor, int relationshipDataSize) {
        int groupStartOffset = cursor.getOffset();
        int globalEndOffset = groupStartOffset + relationshipDataSize;
        int prevLoadedType = 0;
        int type = 0;
        int totalBytesLoaded = 0;
        boolean skippedType = false;
        while (groupStartOffset < globalEndOffset) {
            int groupHeader = cursor.getInt();
            type += decodeTypeDelta(groupHeader, cursor);
            int outAndInSize = totalSizeFromHeader(groupHeader);
            if (outAndInSize < 0) {
                cursor.setCursorException("Out and in size is negative " + outAndInSize);
                return 0;
            }
            int nextGroupStartOffset = cursor.getOffset() + outAndInSize;
            if (type > selection.highestType()) {
                cursor.setOffset(globalEndOffset);
                break;
            }
            if (selection.test(type)) {
                selectionLoadingBuffer.position(totalBytesLoaded);
                if (skippedType) {
                    // Instead of just copying the group we need to rewrite the header (int) + type delta
                    // because we skipped the previous type, which means that the type delta will be off
                    int groupTypeDeltaToWrite = type - prevLoadedType;
                    byte groupTypeDeltaSizeCode = VByte.intValueSizeCode(groupTypeDeltaToWrite);
                    int newGroupHeader = (groupHeader & ~(VByte.MASK << GROUP_HEADER_TYPE_SIZE_CODE_SHIFT))
                            | (groupTypeDeltaSizeCode << GROUP_HEADER_TYPE_SIZE_CODE_SHIFT);
                    selectionLoadingBuffer.putInt(newGroupHeader);
                    VByte.encodeIntValue(groupTypeDeltaToWrite, groupTypeDeltaSizeCode, selectionLoadingBuffer);

                    if (nextGroupStartOffset > globalEndOffset
                            || selectionLoadingBuffer.position() + outAndInSize > selectionLoadingBuffer.capacity()) {
                        cursor.setCursorException("Group too large to load");
                        return 0;
                    }

                    cursor.getBytes(selectionLoadingBuffer.array(), selectionLoadingBuffer.position(), outAndInSize);
                    totalBytesLoaded = selectionLoadingBuffer.position() + outAndInSize;
                    skippedType = false;
                } else {
                    // Just copy the group as a whole
                    int groupSize = nextGroupStartOffset - groupStartOffset;
                    if (nextGroupStartOffset > globalEndOffset
                            || selectionLoadingBuffer.position() + groupSize > selectionLoadingBuffer.capacity()) {
                        cursor.setCursorException("Group too large to load");
                        return 0;
                    }

                    cursor.setOffset(groupStartOffset);
                    cursor.getBytes(selectionLoadingBuffer.array(), selectionLoadingBuffer.position(), groupSize);
                    totalBytesLoaded = selectionLoadingBuffer.position() + groupSize;
                }
                prevLoadedType = type;
            } else {
                skippedType = true;
            }
            groupStartOffset = nextGroupStartOffset;
            cursor.setOffset(groupStartOffset);
        }
        return totalBytesLoaded;
    }

    /**
     * Requires that {@link #readSparseGroupsIntoBuffer(RelationshipSelection, PageCursor, int)} has been called
     * and will place tombstone data after the relationship data in the same internal buffer.
     */
    private void readTombstones(PageCursor cursor, int selectedSparseDataSize, int totalRecordSize) {
        var offset = cursor.getOffset();
        cursor.setOffsetToMark();
        var recordEnd = cursor.getOffset() + totalRecordSize;
        cursor.setOffset(offset);
        var numTombstoneBytesToRead = recordEnd - offset;
        if (numTombstoneBytesToRead < 0
                || selectedSparseDataSize + numTombstoneBytesToRead > selectionLoadingBuffer.capacity()) {
            cursor.setCursorException("Tombstones too large to load");
            return;
        }
        cursor.getBytes(selectionLoadingBuffer.array(), selectedSparseDataSize, numTombstoneBytesToRead);
    }

    private boolean allTypesInDense(RelationshipSelection selection) {
        if (mayHaveDense && selection.isTypeLimited()) {
            for (int i = 0; i < selection.numberOfCriteria(); i++) {
                int type = selection.criterionType(i);
                if (type == ANY_RELATIONSHIP_TYPE || !relTypeFilter.mayHaveType(type)) {
                    return false;
                }
            }
            return true;
        }
        return false;
    }

    public boolean typeInDense(int type) {
        return mayHaveDense && relTypeFilter.mayHaveType(type);
    }

    private DenseRelationshipCursor denseCursor() {
        if (denseCursor != null
                && denseCursor.includesChangesFromThisTransaction() != includeChangesFromThisTransaction) {
            closeDenseCursor();
        }
        if (denseCursor == null) {
            denseCursor =
                    stores.denseStore.allocateCursor(cursorContext, memoryTracker, includeChangesFromThisTransaction);
        }
        return denseCursor;
    }

    private boolean sparseNextFromCurrentType() {
        while (nextRelationship()) {
            currentTypeRelationshipIndex++;
            if (!selection.test(type, currentDirection())) {
                // Since the relationships are ordered OUTGOING,LOOP,INCOMING and we start from the appropriate offset
                // depending on selection
                // we can abort immediately upon seeing a relationship not matching the selected direction.
                return false;
            }
            if (neighbourNodeReferenceSelection == NULL || neighbourNodeReferenceSelection == currentOtherNodeId()) {
                return true;
            }
        }
        return false;
    }

    void degrees(long nodeId, RelationshipSelection selection, Degrees.Mutator degrees) {
        // TODO improve this by not loading every time!
        init(nodeId, NULL, selection);
        if (readSparseDegrees(selection, degrees) && mayHaveDense) {
            readDenseDegrees(selection, degrees);
        }
    }

    public int[] relationshipTypes(long nodeId) {
        // TODO improve this by not loading every time!
        // TODO improve this by instead reading from page cache w/o copying stuff to the buffer
        init(nodeId, NULL, RelationshipSelection.ALL_RELATIONSHIPS);

        MutableIntList types = IntLists.mutable.empty();
        if (loadedRelationshipDataSize > 0) {
            // Doing a duplicate here and a new reader we can do this read on an already loaded relationships data, if
            // the init above goes away
            SparseRelationshipsFormat.Reader reader = new SparseRelationshipsFormat.Reader();
            reader.initialize(selectionLoadingBuffer.duplicate().position(0), nodeId, loadedRelationshipDataSize);
            while (reader.nextGroup()) {
                types.add(reader.currentType());
            }
        }
        if (!mayHaveDense) {
            return types.toArray();
        }
        int sparseTypes = types.size();
        stores.relationshipDegreesStore.degrees(
                nodeId,
                new Degrees.Mutator() {
                    @Override
                    public boolean add(int type, long o, long i, long l) {
                        types.add(type);
                        return true;
                    }

                    @Override
                    public boolean isSplit() {
                        return true;
                    }
                },
                cursorContext);
        // We merge two sorted lists. Concurrent writes may cause duplicates
        return types.size() > sparseTypes ? types.sortThis().distinct().toArray() : types.toArray();
    }

    private void readDenseDegrees(RelationshipSelection selection, Degrees.Mutator degrees) {
        if (selection.isTypeLimited()) {
            boolean shouldSearch = false;
            for (int i = 0; i < selection.numberOfCriteria(); i++) {
                int type = selection.criterionType(i);
                if (type == ANY_RELATIONSHIP_TYPE || relTypeFilter.mayHaveType(type)) {
                    shouldSearch = true;
                    break;
                }
            }
            if (!shouldSearch) {
                return;
            }
        }
        stores.relationshipDegreesStore.degrees(nodeId, degrees, selection, cursorContext);
    }

    private boolean readSparseDegrees(RelationshipSelection selection, Degrees.Mutator degrees) {
        int currentType = -1;
        int outgoing = 0;
        int incoming = 0;
        int loop = 0;
        boolean includeType = false;
        while (nextSparse()) {
            int type = type();
            if (currentType != type) {
                if (currentType != -1 && includeType) {
                    if (!degrees.add(currentType, outgoing, incoming, loop)) {
                        return false;
                    }
                }
                currentType = type;
                outgoing = 0;
                incoming = 0;
                loop = 0;
                includeType = selection.test(type);
            }
            if (includeType) {
                RelationshipDirection direction = currentDirection();
                if (direction == OUTGOING) {
                    outgoing++;
                } else if (direction == RelationshipDirection.INCOMING) {
                    incoming++;
                } else {
                    loop++;
                }
            }
        }
        if (includeType) {
            return degrees.add(currentType, outgoing, incoming, loop);
        }
        return true;
    }

    /**
     * Initializes the reader to read the tombstones of the most recent call to
     * {@link #initInternal(long, RelationshipSelection, long, long, boolean, boolean)}. If all types in the selection
     * are dense and the tombstones are in XD then none can be read, which is fine for {@link RelationshipIdCache}
     * since it doesn't read tombstones of dense types.
     *
     * Tombstones shouldn't be read interleaved with relationships since they share the same internal buffer and rely
     * on its position between calls.
     *
     * @return whether there can be tombstones to read.
     */
    boolean initializeTombstoneReading(Tombstones.Reader reader) {
        return hasTombstones && reader.initialize(selectionLoadingBuffer.position(loadedRelationshipDataSize));
    }

    @Override
    public void reset() {
        nodeId = NULL;
        selection = null;
        includeChangesFromThisTransaction = true;
    }

    private void resetInternal() {
        clearData();
        currentTypeRelationshipIndex = -1;
        loadedRelationshipDataSize = 0;
        neighbourNodeReferenceSelection = NULL;
        nodeId = NULL;
        selection = null;
        selectionCriterionIndex = -1;
        currentRelationshipTypeIsDense = false;
        hasTombstones = false;
        relationshipIdSelection = NULL;
    }

    @Override
    public int type() {
        return currentTypeRelationshipIndex == -1 ? TokenConstants.NO_TOKEN : currentType();
    }

    @Override
    public long sourceNodeReference() {
        return currentDirection() == OUTGOING ? nodeId : neighbourNodeReference();
    }

    @Override
    public long targetNodeReference() {
        return currentDirection() == INCOMING ? nodeId : neighbourNodeReference();
    }

    @Override
    public long neighbourNodeReference() {
        return currentOtherNodeId();
    }

    @Override
    public long originNodeReference() {
        return nodeId;
    }

    @Override
    public void init(
            long nodeId, long reference, RelationshipSelection selection, boolean includeChangesFromThisTransaction) {
        cursorAccessTracer.registerNodeRelationships(nodeId, false);
        // We don't use reference, is that a problem?
        initInternal(nodeId, selection, NULL, NULL, false, includeChangesFromThisTransaction);
    }

    public boolean init(
            long nodeId,
            RelationshipSelection selection,
            long neighbourNodeReferenceSelection,
            long relationshipId,
            boolean needTombstones) {
        cursorAccessTracer.registerNodeRelationships(nodeId, true);
        return initInternal(nodeId, selection, neighbourNodeReferenceSelection, relationshipId, needTombstones, true);
    }

    public boolean initTo(long nodeId, RelationshipSelection selection, long neighbourNodeReference) {
        cursorAccessTracer.registerNodeRelationships(nodeId, true);
        return doInitInternal(nodeId, selection, neighbourNodeReference, NULL, false, true, true)
                != LOAD_ABORTED_SELECTION_MAY_HAVE_DENSE;
    }

    boolean initInternal(
            long nodeId,
            RelationshipSelection selection,
            long neighbourNodeReferenceSelection,
            long relationshipId,
            boolean needTombstones,
            boolean includeChangesFromThisTransaction) {
        return doInitInternal(
                        nodeId,
                        selection,
                        neighbourNodeReferenceSelection,
                        relationshipId,
                        needTombstones,
                        includeChangesFromThisTransaction,
                        false)
                == LOAD_SUCCESS;
    }

    private int doInitInternal(
            long nodeId,
            RelationshipSelection selection,
            long neighbourNodeReferenceSelection,
            long relationshipId,
            boolean needTombstones,
            boolean includeChangesFromThisTransaction,
            boolean abortIfSelectionMayHaveDense) {
        assert !closed;
        resetInternal();
        ensureBufferAllocated();
        this.nodeId = nodeId;
        this.neighbourNodeReferenceSelection = neighbourNodeReferenceSelection;
        this.relationshipIdSelection = relationshipId;
        this.selection = selection;
        this.includeChangesFromThisTransaction = includeChangesFromThisTransaction;
        int result = load(nodeId, selection, needTombstones, abortIfSelectionMayHaveDense);
        if (result == LOAD_SUCCESS) {
            selectionCriterionIndex = 0;
            if (loadedRelationshipDataSize > 0) {
                initialize(selectionLoadingBuffer.position(0), nodeId, loadedRelationshipDataSize);
            }
            currentRelationshipTypeIsDense = false;
        } else {
            this.selection = null;
        }
        return result;
    }

    @Override
    public void setTracer(ReadTracer tracer) {
        this.tracer = tracer;
    }

    @Override
    public void removeTracer() {
        this.tracer = null;
    }

    @Override
    public void close() {
        closed = true;
        closeDenseCursor();
    }

    private void closeDenseCursor() {
        if (denseCursor != null) {
            try {
                denseCursor.close();
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            } finally {
                denseCursor = null;
            }
        }
    }

    boolean relationshipSideMayHaveDense(long nodeId, RelationshipSelection selection) {
        PageCursor x1Cursor1 = x1Cursor();
        // A short-cut/hacky way knowing that the relationship X1 data lies right next to this record in this page
        try {
            if (!stores.x1Store.relationships.positionCursor(x1Cursor1, nodeId)) {
                // Can this happen? The node id is outside existing pages. Must be a garbage read somewhere
                throw new IOException("X1 page does not exist for node " + nodeId);
            }

            boolean mayHaveDense1 = false;
            x1Cursor1.mark();
            RelationshipTypeBloomFilter relTypeFilter1 = null;
            BlockLayoutVersion layoutVersion = stores.layoutVersion();
            do {
                x1Cursor1.setOffsetToMark();
                var header = readRecordHeader(x1Cursor1);
                var version = layoutVersion.versionOrUnknown(header);
                if (!layoutVersion.validVersion(version)) {
                    x1Cursor1.setCursorException(
                            version + " is not a valid version. Id: " + nodeId + ", offset: " + x1Cursor1.getOffset());
                    continue;
                }
                var inUse = X1Record.inUse(header);
                if (inUse) {
                    var hasXd = X1Record.hasXd(header);
                    if (hasXd) {
                        x1Cursor1.setOffset(x1Cursor1.getOffset() + X1Record.XD_ID_SIZE);
                    }
                    var relationshipX1DataHeader = readRelationshipX1DataHeader(x1Cursor1);
                    mayHaveDense1 = relationshipX1DataHeaderMayHaveDense(relationshipX1DataHeader);
                    if (mayHaveDense1 && selection.isTypeLimited()) {
                        // It's worth checking the filter to see if the type(s) we're looking for are dense
                        if (relTypeFilter1 == null) {
                            relTypeFilter1 = RelationshipTypeBloomFilter.empty(
                                    stores.recordSizes.relationshipTypeBloomFilterNumLongs);
                        }
                        relTypeFilter1.deserialize(x1Cursor1);
                    }
                } else {
                    mayHaveDense1 = false;
                }
            } while (x1Cursor1.shouldRetry());
            checkPageCursorAfterInteraction(x1Cursor1, nodeId);
            if (!mayHaveDense1) {
                return false;
            }
            if (selection.isTypeLimited()) {
                var numberOfCriteria = selection.numberOfCriteria();
                for (var i = 0; i < numberOfCriteria; i++) {
                    var type1 = selection.criterionType(i);
                    if (relTypeFilter1.mayHaveType(type1)) {
                        return true;
                    }
                }
                return false;
            }
            return true;
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
