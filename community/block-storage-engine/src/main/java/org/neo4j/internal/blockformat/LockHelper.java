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

import static org.neo4j.collection.trackable.HeapTrackingCollections.newLongObjectMap;
import static org.neo4j.internal.blockformat.NodeRelsFormat.readRelationshipX1DataHeader;
import static org.neo4j.internal.blockformat.NodeRelsFormat.relationshipX1DataHeaderMayHaveDense;
import static org.neo4j.internal.blockformat.NodeRelsFormat.x1RelTypeFilterPosition;
import static org.neo4j.memory.HeapEstimator.shallowSizeOfInstance;

import org.eclipse.collections.api.list.primitive.MutableLongList;
import org.eclipse.collections.impl.factory.primitive.LongLists;
import org.neo4j.collection.trackable.HeapTrackingLongObjectHashMap;
import org.neo4j.lock.LockTracer;
import org.neo4j.lock.ResourceLocker;
import org.neo4j.lock.ResourceType;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.storageengine.api.cursor.StoreCursors;
import org.neo4j.storageengine.api.txstate.RelationshipModifications;
import org.neo4j.storageengine.api.txstate.TxStateVisitor;

class LockHelper extends TxStateVisitor.Adapter {
    private final ResourceLocker locks;

    // For checking node isDense from sparse relationship store
    private final LockTracer lockTracer;
    private final SharedStore x1Store;
    private final StoreCursors storeCursors;
    private final X1Record reusableRelsRecord;
    private final HeapTrackingLongObjectHashMap<NodeContext> context;
    private final Stores.InternalRecordSizes recordSizes;
    private final MemoryTracker scopedTracker;

    LockHelper(
            Stores stores,
            ResourceLocker locks,
            StoreCursors storeCursors,
            LockTracer lockTracer,
            MemoryTracker memoryTracker) {
        this.locks = locks;
        this.x1Store = stores.x1Store;
        this.recordSizes = stores.recordSizes;
        this.storeCursors = storeCursors;
        this.lockTracer = lockTracer;
        this.reusableRelsRecord = x1Store.relationships.newRecord();
        this.context = newLongObjectMap(memoryTracker);
        this.scopedTracker = memoryTracker.getScopedMemoryTracker();
    }

    @Override
    public void visitRelationshipModifications(RelationshipModifications modifications) {
        MutableLongList relIds = LongLists.mutable.empty();
        modifications.deletions().forEach((id, type, start, end, aProps, rProps) -> relIds.add(id));
        relIds.sortThis().forEach(id -> locks.acquireExclusive(lockTracer, ResourceType.RELATIONSHIP, id));

        modifications.forEachSplit(node -> {
            long nodeId = node.nodeId();
            NodeContext nodeContext = getOrLoad(nodeId);
            if (nodeContext.locked) {
                return;
            }

            if (!nodeContext.mayHaveDense) {
                lockRelSide(nodeContext);
            } else {
                node.forEachCreationSplitInterruptible(creations -> {
                    if (!nodeContext.denseFilter.mayHaveType(creations.type())) {
                        lockRelSide(nodeContext);
                        return true;
                    }
                    return false;
                });
                if (!nodeContext.locked) {
                    node.forEachDeletionSplitInterruptible(deletions -> {
                        if (!nodeContext.denseFilter.mayHaveType(deletions.type())) {
                            lockRelSide(nodeContext);
                            return true;
                        }
                        return false;
                    });
                }
                if (!nodeContext.locked) {
                    node.forEachUpdateSplitInterruptible(updates -> {
                        if (!nodeContext.denseFilter.mayHaveType(updates.type())) {
                            lockRelSide(nodeContext);
                            return true;
                        }
                        return false;
                    });
                }
            }
        });
    }

    private void lockRelSide(NodeContext context) {
        assert !context.locked;
        locks.acquireExclusive(lockTracer, ResourceType.NODE_RELATIONSHIPS, context.id);
        context.locked = true;
    }

    private NodeContext getOrLoad(long nodeId) {
        return context.getIfAbsentPutWithKey(nodeId, this::load);
    }

    private NodeContext load(long nodeId) {
        // TODO speed up by reading from cursor instead
        if (!x1Store.relationships.read(storeCursors, reusableRelsRecord, nodeId) || !reusableRelsRecord.inUse()) {
            scopedTracker.allocateHeap(NodeContext.SHALLOW_SIZE);
            return new NodeContext(nodeId, false, null);
        }
        var data = reusableRelsRecord.data();
        byte dataHeader = readRelationshipX1DataHeader(data);
        boolean dense = relationshipX1DataHeaderMayHaveDense(dataHeader);
        scopedTracker.allocateHeap(NodeContext.SHALLOW_SIZE
                + (dense ? RelationshipTypeBloomFilter.size(recordSizes.relationshipTypeBloomFilterNumLongs) : 0L));
        return new NodeContext(
                nodeId,
                dense,
                dense
                        ? RelationshipTypeBloomFilter.empty(recordSizes.relationshipTypeBloomFilterNumLongs)
                                .deserialize(reusableRelsRecord.data().position(x1RelTypeFilterPosition(dataHeader)))
                        : null);
    }

    @Override
    public void close() {
        try (context;
                scopedTracker) {}
    }

    private static class NodeContext {
        private static final long SHALLOW_SIZE = shallowSizeOfInstance(NodeContext.class);
        private boolean locked;
        private final long id;
        private final boolean mayHaveDense;
        private final RelationshipTypeBloomFilter denseFilter;

        private NodeContext(long id, boolean mayHaveDense, RelationshipTypeBloomFilter denseFilter) {
            this.id = id;
            this.mayHaveDense = mayHaveDense;
            this.denseFilter = denseFilter;
        }
    }
}
