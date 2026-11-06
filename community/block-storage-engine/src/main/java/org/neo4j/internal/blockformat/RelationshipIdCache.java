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

import java.util.Arrays;
import org.neo4j.collection.trackable.HeapTrackingLongLongHashMap;
import org.neo4j.graphdb.Direction;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.storageengine.api.RelationshipSelection;
import org.neo4j.storageengine.api.cursor.StoreCursors;

// One instance per transaction.
class RelationshipIdCache implements AutoCloseable {
    // Key consists of nodeid and type
    // Value consists of 60 id flags where a zero means free and four bits of offset to be able
    // to track 15*60 ids. This should align with definitions of schemes, need
    // to be able to make full use of the local id space in the scheme with most
    // bits for local id.
    static final int NUM_IDS_PER_OFFSET = 60;
    static final int MAX_OFFSET = 0b1111;
    private static final int NUM_BITS_FOR_OFFSET = 4;
    private static final long FULL_IDS = (1L << NUM_IDS_PER_OFFSET) - 1;
    private static final long FULL_MARKER = offsetAndIds(MAX_OFFSET, FULL_IDS);
    static final int NO_ID = -1;

    static final int READ_COST_FREE = 0;
    static final int READ_COST_X1 = 1;
    static final int READ_COST_XD = 2;
    static final int READ_COST_DENSE = 3;
    static final int READ_COST_UNKNOWN = 4;

    private HeapTrackingLongLongHashMap idsMap;
    private final long[] idsBuffer = new long[MAX_OFFSET + 1];
    private final Stores stores;
    private final CursorAccessPatternTracer accessPatternTracer;
    private final MemoryTracker memoryTracker;
    private final X1Record x1RelsRecord;
    private RelationshipTypeBloomFilter filter;
    private final Tombstones.Reader tombstoneReader;
    private StoreCursors storeCursors;
    private BlockRelationshipTraversalCursor relationshipCursor;
    private CursorContext cursorContext;

    RelationshipIdCache(
            Stores stores,
            CursorAccessPatternTracer accessPatternTracer,
            Tombstones tombstones,
            MemoryTracker memoryTracker) {
        this.stores = stores;
        this.accessPatternTracer = accessPatternTracer;
        this.memoryTracker = memoryTracker;
        this.x1RelsRecord = stores.x1Store.relationships.newRecord();
        this.tombstoneReader = tombstones.newReader();
    }

    void initialize(CursorContext cursorContext, StoreCursors storeCursors) {
        this.cursorContext = cursorContext;
        this.idsMap = HeapTrackingLongLongHashMap.createLongLongHashMap(memoryTracker);
        this.storeCursors = storeCursors;
    }

    void reset() {
        idsMap.close();
        idsMap = null; // prevent double close in case of exception
        idsMap = HeapTrackingLongLongHashMap.createLongLongHashMap(memoryTracker);
    }

    // Unique per node and type, any node and type that can have local ids has an outgoing scheme. Both directions
    // share the key, the ids used in either direction are read as taken.
    private static long makeKey(long nodeId, int type) {
        return RelationshipId.LocalScheme.get(nodeId, type, true).encode(nodeId, type, 0);
    }

    private static int offset(long offsetAndIds) {
        return (int) (offsetAndIds & MAX_OFFSET);
    }

    private static long ids(long offsetAndIds) {
        return offsetAndIds >>> NUM_BITS_FOR_OFFSET;
    }

    private static long offsetAndIds(int offset, long ids) {
        return (ids << 4) | (long) offset;
    }

    private void markAsFull(long key) {
        idsMap.put(key, FULL_MARKER);
    }

    boolean isFull(long nodeId, int type) {
        var key = makeKey(nodeId, type);
        return idsMap.getIfAbsent(key, ~FULL_MARKER) == FULL_MARKER;
    }

    // Tries to reserve from cached ids in current offset
    int reserve(long nodeId, int type, int maxId) {
        var key = makeKey(nodeId, type);
        if (!idsMap.containsKey(key)) {
            // Not cached at all
            return NO_ID;
        }
        var offsetAndIds = idsMap.get(key);
        var offset = offset(offsetAndIds);
        var ids = ids(offsetAndIds);
        var index = indexOfFreeId(ids);
        if (index != NO_ID) {
            // Reserve this id and put it back in the cache
            var id = index + (offset * NUM_IDS_PER_OFFSET);
            if (id > maxId) {
                markAsFull(key);
                return NO_ID;
            }
            ids = (1L << index) | ids;
            idsMap.put(key, offsetAndIds(offset, ids));
            return id;
        }
        return NO_ID;
    }

    private boolean readX1Record(long nodeId) {
        return stores.x1Store.relationships.read(storeCursors, x1RelsRecord, nodeId) && x1RelsRecord.inUse();
    }

    int readAndReserve(long nodeId, int type, int maxId, boolean nodeAddedInTx) {
        var key = makeKey(nodeId, type);
        var offset = -1;
        if (idsMap.containsKey(key)) {
            var offsetAndIds = idsMap.get(key);
            offset = offset(offsetAndIds);
            // Should have used all ids from current offset before reading
            assert Long.bitCount(ids(offsetAndIds)) == NUM_IDS_PER_OFFSET;
        }
        // Prepare for next offset
        offset++;
        if (offset > MAX_OFFSET) {
            return NO_ID;
        }

        var ids = 0L;
        if (!nodeAddedInTx && initRelationshipsReading(nodeId, type)) {
            // Clear ids buffer, assume everything free
            Arrays.fill(idsBuffer, 0);
            // Read from storage to determine what ids are in use and not
            readUsedIdsIntoIdsBuffer(nodeId, type);
            ids = idsBuffer[offset];
            while (indexOfFreeId(ids) == NO_ID && offset < MAX_OFFSET) {
                offset++;
                ids = idsBuffer[offset];
            }
        } // else this is a new node

        var index = indexOfFreeId(ids);
        if (index != NO_ID) {
            // Reserve this id and put it back in the cache
            var id = index + (offset * NUM_IDS_PER_OFFSET);
            ids = (1L << index) | ids;
            if (id <= maxId) {
                idsMap.put(key, offsetAndIds(offset, ids));
                return id;
            }
        }
        markAsFull(key);
        return NO_ID;
    }

    private boolean initRelationshipsReading(long nodeId, int type) {
        if (relationshipCursor == null) {
            relationshipCursor = new BlockRelationshipTraversalCursor(
                    stores, accessPatternTracer, cursorContext, storeCursors, memoryTracker);
        }
        return relationshipCursor.init(nodeId, RelationshipSelection.selection(type, Direction.BOTH), NULL, NULL, true);
    }

    int estimateFutureCostOfReading(long nodeId, int type, boolean nodeAddedInTx) {
        // This is unlocked reads.
        if (nodeAddedInTx) {
            // New node, cheapest possible right now
            return READ_COST_FREE;
        }
        boolean exists = readX1Record(nodeId);
        assert exists : nodeId + " should exist";

        var hasXd = x1RelsRecord.hasXd();
        var buffer = x1RelsRecord.data();
        var x1Header = NodeRelsFormat.readRelationshipX1DataHeader(buffer);
        if (NodeRelsFormat.relationshipX1DataHeaderMayHaveDense(x1Header)) {
            // Check if the requested type is dense
            var relationshipsSize = NodeRelsFormat.relationshipX1HeaderRelationshipsSize(x1Header);
            if (readAndEvaluateDense(buffer, relationshipsSize, type)) {
                var key = makeKey(nodeId, type);
                markAsFull(key);
                return READ_COST_DENSE;
            }
        }
        return hasXd ? READ_COST_XD : READ_COST_X1;
    }

    private boolean readAndEvaluateDense(BlockByteBuffer buffer, int relationshipsSize, int type) {
        // Position after the relationships.
        var currentPosition = buffer.position();
        buffer.position(currentPosition + relationshipsSize);
        if (filter == null) {
            filter = RelationshipTypeBloomFilter.empty(stores.recordSizes.relationshipTypeBloomFilterNumLongs);
        }
        filter.deserialize(buffer);
        var isDense = filter.mayHaveType(type);
        // Restore
        buffer.position(currentPosition);
        return isDense;
    }

    private void readUsedIdsIntoIdsBuffer(long nodeId, int type) {
        if (relationshipCursor.typeInDense(type)) {
            Arrays.fill(idsBuffer, FULL_IDS);
            return;
        }

        reserveVisibleIdsInBuffer(nodeId);

        if (relationshipCursor.initializeTombstoneReading(tombstoneReader)) {
            while (tombstoneReader.next(type)) {
                reserveIdInIdsBuffer(tombstoneReader.localId());
            }
        }
    }

    private void reserveVisibleIdsInBuffer(long nodeId) {
        while (relationshipCursor.next()) {
            long relationshipId = relationshipCursor.relationshipId;
            if (!RelationshipId.isMapped(relationshipId)) {
                var scheme = RelationshipId.LocalScheme.decode(relationshipId);
                if (scheme.nodeId(relationshipId) == nodeId) {
                    reserveIdInIdsBuffer(scheme.localId(relationshipId));
                }
            }
        }
    }

    private void reserveIdInIdsBuffer(int localId) {
        var offset = localId / NUM_IDS_PER_OFFSET;
        var index = localId % NUM_IDS_PER_OFFSET;
        idsBuffer[offset] = idsBuffer[offset] | (1L << index);
    }

    private static int indexOfFreeId(long ids) {
        var index = Long.numberOfTrailingZeros(~ids);
        if (index >= NUM_IDS_PER_OFFSET) {
            return NO_ID;
        }
        return index;
    }

    @Override
    public void close() {
        var relationshipCursor = this.relationshipCursor;
        var idsMap = this.idsMap;
        try (relationshipCursor;
                idsMap) {
            this.idsMap = null;
            this.relationshipCursor = null;
        }
    }
}
