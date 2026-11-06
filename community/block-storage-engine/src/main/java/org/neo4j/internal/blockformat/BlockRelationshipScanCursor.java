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

import static java.lang.Math.max;
import static java.lang.Math.min;
import static org.neo4j.internal.blockformat.BlockConstants.NULL;
import static org.neo4j.storageengine.api.RelationshipDirection.LOOP;
import static org.neo4j.storageengine.api.RelationshipDirection.OUTGOING;
import static org.neo4j.storageengine.api.RelationshipSelection.selection;

import java.util.concurrent.atomic.AtomicLong;
import org.neo4j.graphdb.Direction;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.storageengine.api.AllRelationshipsScan;
import org.neo4j.storageengine.api.LongReference;
import org.neo4j.storageengine.api.PropertySelection;
import org.neo4j.storageengine.api.Reference;
import org.neo4j.storageengine.api.RelationshipSelection;
import org.neo4j.storageengine.api.StoragePropertyCursor;
import org.neo4j.storageengine.api.StorageRelationshipScanCursor;
import org.neo4j.storageengine.api.cursor.StoreCursors;
import org.neo4j.token.api.TokenConstants;

public class BlockRelationshipScanCursor implements StorageRelationshipScanCursor, BlockRelationshipCursor {
    private static final int MODE_NONE = 0;
    private static final int MODE_SINGLE = 1;
    private static final int MODE_SINGLE_MAPPED = 2;
    private static final int MODE_SCAN = 3;

    private final CursorAccessPatternTracer.ThreadAccess access;
    private int mode = MODE_NONE;
    private long singleRelationshipId = NULL; // Only valid for MODE_SINGLE
    private long singleNodeId = NULL; // Only valid for MODE_SINGLE
    private long singleNeighbourNodeId = NULL; // Only valid for MODE_SINGLE
    private int singleTypeId = TokenConstants.NO_TOKEN; // Only valid for MODE_SINGLE
    private long highMark = NULL;
    private long scanX1Id;
    private boolean scanningRange;
    private RelationshipSelection selection;

    private final BlockRelationshipTraversalCursor traversalCursor;
    private final RelationshipIdMapStore relationshipIdMapStore;
    private final Stores stores;
    private final StoreCursors storeCursors;
    private RelationshipIdMapRecord relationshipIdMapRecord;
    private boolean includeChangesFromThisTransaction = true;

    public BlockRelationshipScanCursor(
            Stores stores,
            CursorAccessPatternTracer cursorAccessPatternTracer,
            CursorContext cursorContext,
            StoreCursors storeCursors,
            MemoryTracker memoryTracker,
            LayoutBasedCursorSelector cursorSelector) {
        // No error tracer is okay because the errors will be reported by the outer cursor
        this.traversalCursor = cursorSelector.relationshipTraversalCursor(
                InternalErrorTracer.NO_TRACER,
                stores,
                cursorAccessPatternTracer,
                cursorContext,
                storeCursors,
                memoryTracker);
        this.relationshipIdMapStore = stores.relationshipIdMapStore;
        this.stores = stores;
        this.storeCursors = storeCursors;
        this.access = cursorAccessPatternTracer.access();
    }

    @Override
    public boolean next() {
        if (mode == MODE_SCAN) {
            do {
                if (traversalCursor.next()) {
                    return true;
                }
            } while (skipNode());

            scanX1Id = NULL;
            highMark = NULL;
            mode = MODE_NONE;
            return false;
        }

        if (mode == MODE_SINGLE) {
            mode = MODE_NONE;
            // Initialize selection and cursor if not already done that
            if (!lookupDataForSingleRelationship()) {
                singleTypeId = TokenConstants.NO_TOKEN;
                return false;
            }

            if (RelationshipId.isMapped(singleRelationshipId)) {
                assert relationshipIdMapRecord.inUse();
                mode = MODE_SINGLE_MAPPED;
                return true;
            }
            traversalCursor.init(singleNodeId, selection, singleNeighbourNodeId, singleRelationshipId, false);
            return loadSingle();
        }

        return false;
    }

    /**
     * Move the scan cursor to the next node, skipping all the remaining relationships from the current node.
     * Should only be called when doing a `scan()` or `scanBatch()`.
     */
    public final boolean skipNode() {
        if (mode != MODE_SCAN) {
            throw new IllegalStateException("skipNode() should only be called when in scan mode.");
        }
        while (hasMoreToScan()) {
            if (traversalCursor.initInternal(
                    scanX1Id++, selection, NULL, NULL, false, includeChangesFromThisTransaction)) {
                return true;
            }
        }
        return false;
    }

    private boolean hasMoreToScan() {
        if (!scanningRange && scanX1Id >= highMark) {
            // When scanning everything check for new high id when we are at the end
            highMark = stores.x1Store.getHighId();
        }
        return scanX1Id < highMark;
    }

    private boolean loadSingle() {
        int numRelationshipsSkipped = 0;
        while (traversalCursor.next()) {
            if (traversalCursor.entityReference() == singleRelationshipId) {
                access.registerNumRelationshipsSkippedForSingleRelationshipIdLookup(numRelationshipsSkipped);
                return true;
            }
            numRelationshipsSkipped++;
        }
        access.registerNumRelationshipsSkippedForSingleRelationshipIdLookup(numRelationshipsSkipped);
        return false;
    }

    private boolean ensureLoaded() {
        if (mode == MODE_SINGLE_MAPPED) {
            mode = MODE_NONE;
            traversalCursor.init(singleNodeId, selection, singleNeighbourNodeId, singleRelationshipId, false);
            return loadSingle();
        }
        return true; // Already loaded
    }

    private boolean lookupDataForSingleRelationship() {
        if (RelationshipId.isMapped(singleRelationshipId)) {
            // Even if we have hints we need to check if the relationship exists
            if (relationshipIdMapRecord == null) {
                relationshipIdMapRecord = new RelationshipIdMapRecord();
            }
            if (!relationshipIdMapStore.read(storeCursors, relationshipIdMapRecord, singleRelationshipId)
                    || !relationshipIdMapRecord.inUse()) {
                return false;
            }
            singleNodeId = relationshipIdMapRecord.sourceNode();
            singleNeighbourNodeId = relationshipIdMapRecord.targetNode();
            singleTypeId = relationshipIdMapRecord.relationshipType();
            selectCheapestSideForSingleRelationshipLoad();
        } else if (singleNodeId != NULL && singleNeighbourNodeId != NULL && singleTypeId != TokenConstants.NO_TOKEN) {
            selectCheapestSideForSingleRelationshipLoad();
        } else {
            var scheme = RelationshipId.LocalScheme.decode(singleRelationshipId);
            if (scheme == null) {
                return false;
            }
            singleNodeId = scheme.nodeId(singleRelationshipId);
            Direction direction = scheme.isOutgoing() ? Direction.OUTGOING : Direction.INCOMING;
            selection = selection(scheme.type(singleRelationshipId), direction);
            singleTypeId = scheme.type(singleRelationshipId);
        }
        return true;
    }

    /**
     * Given that all relevant fields, i.e. #singleNodeId, #singleNeighbourNodeId and #singleTypeId are set,
     * this method will pick the side that is cheaper to load. If the target side is selected, then the:
     * source, target and selection direction will be reversed.
     */
    private void selectCheapestSideForSingleRelationshipLoad() {
        assert singleNodeId != NULL && singleNeighbourNodeId != NULL && singleTypeId != TokenConstants.NO_TOKEN;
        selection = selection(singleTypeId, Direction.OUTGOING);
        if (singleNodeId != singleNeighbourNodeId
                && traversalCursor.relationshipSideMayHaveDense(
                        singleNodeId, selection(singleTypeId, Direction.OUTGOING))) {
            // pick the target side instead
            long targetNodeId = singleNeighbourNodeId;
            singleNeighbourNodeId = singleNodeId;
            singleNodeId = targetNodeId;
            selection = selection(singleTypeId, Direction.INCOMING);
        }
    }

    @Override
    public void reset() {
        traversalCursor.reset();
        mode = MODE_NONE;
        selection = null;
        highMark = NULL;
        singleTypeId = TokenConstants.NO_TOKEN;
        includeChangesFromThisTransaction = true;
    }

    void scan(int type, boolean includeChangesFromThisTransaction) {
        // We scan all nodes, traversing only outgoing relationships to not get duplicates
        reset();
        mode = MODE_SCAN;
        traversalCursor.reset();
        scanX1Id = 0;
        highMark = stores.x1Store.getHighId();
        selection = type == -1 ? selection(Direction.OUTGOING) : selection(type, Direction.OUTGOING);
        singleTypeId = type;
        this.includeChangesFromThisTransaction = includeChangesFromThisTransaction;
    }

    @Override
    public void scan(boolean includeChangesFromThisTransaction) {
        scan(TokenConstants.NO_TOKEN, includeChangesFromThisTransaction);
    }

    @Override
    public boolean scanBatch(AllRelationshipsScan scan, long sizeHint) {
        reset();
        return ((BlockRelationshipScanCursor.BatchScanState) scan).scanBatch(sizeHint, this);
    }

    public boolean scanRange(long start, long stopExclusive) {
        if (highMark == NULL) {
            highMark = stores.x1Store.getHighId();
        }
        if (start < 0 || start >= highMark) {
            reset();
            return false;
        }
        if (start >= stopExclusive) {
            reset();
            return true;
        }
        mode = MODE_SCAN;
        selection = selection(Direction.OUTGOING);
        scanningRange = true;
        scanX1Id = start;
        highMark = min(stopExclusive, highMark);
        traversalCursor.reset();
        return true;
    }

    @Override
    public void single(long reference) {
        single(reference, NULL, TokenConstants.NO_TOKEN, NULL);
    }

    @Override
    public void single(long reference, long sourceNodeReference, int type, long targetNodeReference) {
        mode = MODE_SINGLE;
        singleRelationshipId = reference;
        singleNodeId = sourceNodeReference;
        singleNeighbourNodeId = targetNodeReference;
        singleTypeId = type;
        traversalCursor.reset();
        access.registerRelationshipByReference(reference, singleTypeId != TokenConstants.NO_TOKEN);
    }

    @Override
    public int type() {
        if (singleTypeId == TokenConstants.NO_TOKEN) {
            return mode == MODE_SINGLE_MAPPED ? relationshipIdMapRecord.relationshipType() : traversalCursor.type();
        } else {
            return singleTypeId;
        }
    }

    @Override
    public long sourceNodeReference() {
        return mode == MODE_SINGLE_MAPPED
                ? relationshipIdMapRecord.sourceNode()
                : traversalCursor.sourceNodeReference();
    }

    @Override
    public long targetNodeReference() {
        return mode == MODE_SINGLE_MAPPED
                ? relationshipIdMapRecord.targetNode()
                : traversalCursor.targetNodeReference();
    }

    @Override
    public boolean hasProperties() {
        return ensureLoaded() && traversalCursor.hasProperties();
    }

    @Override
    public Reference propertiesReference() {
        return ensureLoaded() ? traversalCursor.propertiesReference() : LongReference.NULL_REFERENCE;
    }

    @Override
    public void properties(StoragePropertyCursor propertyCursor, PropertySelection selection) {
        if (ensureLoaded()) {
            traversalCursor.properties(propertyCursor, selection);
        } else {
            traversalCursor.reset();
        }
    }

    boolean currentPropertiesOffloaded() {
        return ensureLoaded() && traversalCursor.currentPropertiesOffloaded();
    }

    @Override
    public long entityReference() {
        return mode == MODE_SINGLE_MAPPED ? singleRelationshipId : traversalCursor.entityReference();
    }

    @Override
    public Reference relationshipReference() {
        if (mode == MODE_SINGLE_MAPPED) {
            BlockReference.relationshipReference(
                    relationshipIdMapRecord.sourceNode(),
                    singleRelationshipId,
                    relationshipIdMapRecord.relationshipType(),
                    relationshipIdMapRecord.sourceNode() == relationshipIdMapRecord.targetNode() ? LOOP : OUTGOING,
                    relationshipIdMapRecord.targetNode());
        }
        return traversalCursor.relationshipReference();
    }

    @Override
    public void close() {
        traversalCursor.close();
    }

    static class BatchScanState implements AllRelationshipsScan {
        private final AtomicLong nextStart = new AtomicLong(0);
        private final int averageNumRelationshipsPerNode;

        BatchScanState(int averageNumRelationshipsPerNode) {
            this.averageNumRelationshipsPerNode = averageNumRelationshipsPerNode;
        }

        boolean scanBatch(long sizeHint, BlockRelationshipScanCursor cursor) {
            long numNodesInBatch = max(1, sizeHint / averageNumRelationshipsPerNode);
            long start = nextStart.getAndUpdate(operand -> overflowSafeAdd(operand, numNodesInBatch));
            long stop = overflowSafeAdd(start, numNodesInBatch);
            return cursor.scanRange(start, stop);
        }

        private long overflowSafeAdd(long a, long b) {
            long result = a + b;
            return result >= 0 ? result : Long.MAX_VALUE;
        }
    }
}
