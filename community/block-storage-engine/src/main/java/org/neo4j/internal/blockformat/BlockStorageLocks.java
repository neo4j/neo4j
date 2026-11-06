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

import org.neo4j.lock.LockTracer;
import org.neo4j.lock.ResourceLocker;
import org.neo4j.lock.ResourceType;
import org.neo4j.storageengine.api.StorageLocks;
import org.neo4j.storageengine.api.txstate.ReadableTransactionState;

class BlockStorageLocks implements StorageLocks {
    private final ResourceLocker locker;

    BlockStorageLocks(ResourceLocker locker) {
        this.locker = locker;
    }

    static void acquireExclusiveNodeLock(ResourceLocker locker, LockTracer lockTracer, long... ids) {
        locker.acquireExclusive(lockTracer, ResourceType.NODE_RELATIONSHIP_GROUP_DELETE, ids);
        locker.acquireExclusive(lockTracer, ResourceType.NODE, ids);
    }

    @Override
    public void acquireExclusiveNodeLock(LockTracer lockTracer, long... ids) {
        acquireExclusiveNodeLock(locker, lockTracer, ids);
    }

    static void releaseExclusiveNodeLock(ResourceLocker locker, long... ids) {
        locker.releaseExclusive(ResourceType.NODE, ids);
        locker.releaseExclusive(ResourceType.NODE_RELATIONSHIP_GROUP_DELETE, ids);
    }

    @Override
    public void releaseExclusiveNodeLock(long... ids) {
        releaseExclusiveNodeLock(locker, ids);
    }

    @Override
    public void acquireSharedNodeLock(LockTracer lockTracer, long... ids) {
        locker.acquireShared(lockTracer, ResourceType.NODE_RELATIONSHIP_GROUP_DELETE, ids);
        locker.acquireShared(lockTracer, ResourceType.NODE, ids);
    }

    @Override
    public void releaseSharedNodeLock(long... ids) {
        locker.releaseShared(ResourceType.NODE, ids);
        locker.releaseShared(ResourceType.NODE_RELATIONSHIP_GROUP_DELETE, ids);
    }

    @Override
    public void acquireExclusiveRelationshipLock(LockTracer lockTracer, long... ids) {
        locker.acquireExclusive(lockTracer, ResourceType.RELATIONSHIP_DELETE, ids);
        locker.acquireExclusive(lockTracer, ResourceType.RELATIONSHIP, ids);
    }

    @Override
    public void releaseExclusiveRelationshipLock(long... ids) {
        locker.releaseExclusive(ResourceType.RELATIONSHIP, ids);
        locker.releaseExclusive(ResourceType.RELATIONSHIP_DELETE, ids);
    }

    @Override
    public void acquireSharedRelationshipLock(LockTracer lockTracer, long... ids) {
        locker.acquireShared(lockTracer, ResourceType.RELATIONSHIP_DELETE, ids);
        locker.acquireShared(lockTracer, ResourceType.RELATIONSHIP, ids);
    }

    @Override
    public void releaseSharedRelationshipLock(long... ids) {
        locker.releaseShared(ResourceType.RELATIONSHIP, ids);
        locker.releaseShared(ResourceType.RELATIONSHIP_DELETE, ids);
    }

    @Override
    public void acquireRelationshipCreationLock(
            LockTracer lockTracer,
            long sourceNode,
            long targetNode,
            boolean sourceNodeAddedInTx,
            boolean targetNodeAddedInTx) {
        lockDeleteAndDegrees(locker, lockTracer, sourceNode, targetNode, sourceNodeAddedInTx, targetNodeAddedInTx);
    }

    @Override
    public void acquireRelationshipDeletionLock(
            LockTracer lockTracer,
            long sourceNode,
            long targetNode,
            long relationship,
            boolean relationshipAddedInTx,
            boolean sourceNodeAddedInTx,
            boolean targetNodeAddedInTx) {
        lockDeleteAndDegrees(locker, lockTracer, sourceNode, targetNode, sourceNodeAddedInTx, targetNodeAddedInTx);
        if (!relationshipAddedInTx) {
            locker.acquireExclusive(lockTracer, ResourceType.RELATIONSHIP_DELETE, relationship);
        }
    }

    @Override
    public void acquireNodeDeletionLock(ReadableTransactionState txState, LockTracer lockTracer, long node) {
        if (!txState.nodeIsAddedInThisBatch(node)) {
            locker.acquireExclusive(lockTracer, ResourceType.NODE_RELATIONSHIP_GROUP_DELETE, node);
            locker.acquireExclusive(lockTracer, ResourceType.NODE, node);
            locker.acquireExclusive(lockTracer, ResourceType.NODE_RELATIONSHIPS, node);
            locker.acquireExclusive(lockTracer, ResourceType.DEGREES, node);
        }
    }

    @Override
    public void acquireNodeLabelChangeLock(LockTracer lockTracer, long node, int labelId) {
        locker.acquireExclusive(lockTracer, ResourceType.DEGREES, node);
    }

    private static void lockDeleteAndDegrees(
            ResourceLocker locker,
            LockTracer lockTracer,
            long sourceNode,
            long targetNode,
            boolean sourceNodeAddedInTx,
            boolean targetNodeAddedInTx) {
        var minNode = Math.min(sourceNode, targetNode);
        lockDeleteAndDegrees(
                locker, lockTracer, minNode, minNode == sourceNode ? sourceNodeAddedInTx : targetNodeAddedInTx);
        if (sourceNode != targetNode) {
            var maxNode = Math.max(sourceNode, targetNode);
            lockDeleteAndDegrees(
                    locker, lockTracer, maxNode, maxNode == sourceNode ? sourceNodeAddedInTx : targetNodeAddedInTx);
        }
    }

    private static void lockDeleteAndDegrees(
            ResourceLocker locker, LockTracer lockTracer, long node, boolean nodeAddedInTx) {
        if (!nodeAddedInTx) {
            locker.acquireShared(lockTracer, ResourceType.NODE_RELATIONSHIP_GROUP_DELETE, node);
            locker.acquireShared(lockTracer, ResourceType.DEGREES, node);
        }
    }
}
