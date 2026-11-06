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

import static org.neo4j.internal.blockformat.RelationshipIdCache.NO_ID;
import static org.neo4j.internal.blockformat.RelationshipIdCache.READ_COST_DENSE;
import static org.neo4j.internal.blockformat.RelationshipIdCache.READ_COST_FREE;
import static org.neo4j.internal.blockformat.RelationshipIdCache.READ_COST_UNKNOWN;

import org.neo4j.internal.blockformat.RelationshipId.LocalScheme;
import org.neo4j.internal.id.IdSequence;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.lock.LockTracer;
import org.neo4j.lock.ResourceLocker;
import org.neo4j.lock.ResourceType;

/**
 * Generates external relationship IDs, i.e. IDs that are handed out from public API.
 * IDs local to a node are favored over mapped IDs due to low indirection and storage space properties.
 * Only if there's no room for a new local ID in either source nor target node then a mapped ID is created.
 * <p>
 * One instance per database.
 * @see RelationshipId
 */
class RelationshipIdGenerator {
    private static final int LOCAL_NODE_FULL = -1;
    private static final int LOCAL_NODE_SHOULD_RETRY = -2;
    private final RelationshipIdMapStore idStore;

    RelationshipIdGenerator(RelationshipIdMapStore idStore) {
        this.idStore = idStore;
    }

    long reserveId(
            long sourceNode,
            long targetNode,
            int type,
            ResourceLocker locks,
            LockTracer tracer,
            RelationshipIdCache idCache,
            boolean sourceNodeAddedInTx,
            boolean targetNodeAddedInTx,
            CursorContext cursorContext) {
        return reserveId(
                sourceNode,
                targetNode,
                type,
                locks,
                tracer,
                idCache,
                sourceNodeAddedInTx,
                targetNodeAddedInTx,
                cursorContext,
                idStore.idGenerator());
    }

    long reserveId(
            long sourceNode,
            long targetNode,
            int type,
            ResourceLocker locks,
            LockTracer tracer,
            RelationshipIdCache idCache,
            boolean sourceNodeAddedInTx,
            boolean targetNodeAddedInTx,
            CursorContext cursorContext,
            IdSequence idSequence) {
        boolean loop = sourceNode == targetNode;

        // Check cache for source node and use if we can
        LocalScheme sourceScheme = LocalScheme.get(sourceNode, type, true);
        boolean sourceUsable = sourceScheme != null;
        if (sourceUsable) {
            int localId = idCache.reserve(sourceNode, type, sourceScheme.maxLocalId());
            if (localId >= 0) {
                return sourceScheme.encode(sourceNode, type, localId);
            }
            sourceUsable = !idCache.isFull(sourceNode, type);
        }

        // Check cache for target node and use if we can
        var targetScheme = !loop ? LocalScheme.get(targetNode, type, false) : null;
        boolean targetUsable = targetScheme != null;
        if (targetUsable) {
            int localId = idCache.reserve(targetNode, type, targetScheme.maxLocalId());
            if (localId >= 0) {
                return targetScheme.encode(targetNode, type, localId);
            }
            targetUsable = !idCache.isFull(targetNode, type);
        }

        if (!sourceUsable && !targetUsable) {
            // Both caches are full, we need to map the id
            return idStore.allocate(cursorContext, idSequence);
        }

        // Neither had a cached id to use, let's check cost of reading and then check store for ids
        int sourceCost = READ_COST_UNKNOWN;
        int targetCost = READ_COST_UNKNOWN;
        if (sourceUsable) {
            sourceCost = idCache.estimateFutureCostOfReading(sourceNode, type, sourceNodeAddedInTx);
        }
        if (targetUsable && sourceCost > READ_COST_FREE) {
            // If source is free (added in tx) we should never end up in a case where we try the target by reading
            // In that case the source will have a full cache and deemed unusable
            targetCost = idCache.estimateFutureCostOfReading(targetNode, type, targetNodeAddedInTx);
        }

        sourceUsable = sourceCost < READ_COST_DENSE;
        targetUsable = targetCost < READ_COST_DENSE;

        if (!sourceUsable && !targetUsable) {
            // Both nodes are dense, we need to map the id
            return idStore.allocate(cursorContext, idSequence);
        }

        // At least one of them is not dense, pick that one as first choice.
        // Read and try to fill the cache and allocate from there
        var fOwningNode = sourceCost <= targetCost ? sourceNode : targetNode;
        var fOutgoing = fOwningNode == sourceNode;
        var fScheme = fOutgoing ? sourceScheme : targetScheme;
        var fAddedInTx = fOutgoing ? sourceNodeAddedInTx : targetNodeAddedInTx;
        int fLocalId;

        var sOutgoing = !fOutgoing;
        var sOwningNode = sOutgoing ? sourceNode : targetNode;
        var sScheme = sOutgoing ? sourceScheme : targetScheme;
        var sAddedInTx = sOutgoing ? sourceNodeAddedInTx : targetNodeAddedInTx;
        int sLocalId = LOCAL_NODE_FULL;

        fLocalId = tryLocalReserve(fScheme, fOwningNode, type, idCache, locks, tracer, fAddedInTx, false);
        if (fLocalId >= 0) {
            return fScheme.encode(fOwningNode, type, fLocalId);
        }

        // How could a node added in this tx by locked, you may ask (i.e. result LOCAL_NODE_SHOULD_RETRY)...
        // well this can happen if there's a tx e.g. creating AND deleting the same node in its tx,
        // where the commit/rollback will unallocate that ID, potentially feeding it straight into
        // the list of free IDs to allocate and therefore potentially ending up (re)allocated by another
        // tx before this first tx has released all its locks.
        assert !fAddedInTx || fLocalId == LOCAL_NODE_SHOULD_RETRY
                : "Should never reach here for node added in this tx. ID cache should deal with that case"
                        + " sourceNodeAddedInTx:"
                        + sourceNodeAddedInTx + " targetNodeAddedInTx:" + targetNodeAddedInTx + " sourceUsable:"
                        + sourceUsable + " targetUsable:" + targetUsable
                        + " sourceCost:" + sourceCost + " targetCost:" + targetCost
                        + " loop:" + loop + " fOutgoing:" + fOutgoing
                        + " fLocalId:" + fLocalId + " fScheme:" + fScheme + " fAddedInTx:" + fAddedInTx;

        // Failed the primary choice, that was either source or target. If possible try the other one.
        // No need to try if only one was possible to start with or loop.
        boolean tryOtherSide = !loop && sourceUsable && targetUsable;
        if (tryOtherSide) {
            sLocalId = tryLocalReserve(sScheme, sOwningNode, type, idCache, locks, tracer, sAddedInTx, false);
            if (sLocalId >= 0) {
                return sScheme.encode(sOwningNode, type, sLocalId);
            }
        }

        // Okay, we tried with try-lock and it didn't work, lets see if we can wait for the lock and still succeed
        if (fLocalId == LOCAL_NODE_SHOULD_RETRY) {
            fLocalId = tryLocalReserve(fScheme, fOwningNode, type, idCache, locks, tracer, fAddedInTx, true);
            if (fLocalId >= 0) {
                return fScheme.encode(fOwningNode, type, fLocalId);
            }
        }

        if (sLocalId == LOCAL_NODE_SHOULD_RETRY) {
            sLocalId = tryLocalReserve(sScheme, sOwningNode, type, idCache, locks, tracer, sAddedInTx, true);
            if (sLocalId >= 0) {
                return sScheme.encode(sOwningNode, type, sLocalId);
            }
        }

        // Last resort
        return idStore.allocate(cursorContext, idSequence);
    }

    private int tryLocalReserve(
            LocalScheme scheme,
            long nodeId,
            int relationshipType,
            RelationshipIdCache idCache,
            ResourceLocker locks,
            LockTracer lockTracer,
            boolean nodeAddedInTx,
            boolean blocking) {
        // Lock the node, find a suitable id and fill the cache for the future
        // If there are no available ids we can still check the other node if that
        // was deemed possible.

        // We lock the NODE_LOCAL_IDS type with node id, as we're only locking to prevent others from allocating
        // rel-ids local to this node
        if (blocking) {
            locks.acquireExclusive(lockTracer, ResourceType.NODE_LOCAL_IDS, nodeId);
        } else if (!locks.tryExclusiveLock(ResourceType.NODE_LOCAL_IDS, nodeId)) {
            return LOCAL_NODE_SHOULD_RETRY;
        }

        var localId = idCache.readAndReserve(nodeId, relationshipType, scheme.maxLocalId(), nodeAddedInTx);
        if (localId == NO_ID) {
            locks.releaseExclusive(ResourceType.NODE_LOCAL_IDS, nodeId);
            return LOCAL_NODE_FULL;
        }
        assert localId >= 0;
        // Need to keep the lock here since the cache is local to this transaction and it
        // is keeping a list of free ids as well as the reserved ones so no one else is
        // allowed to reserve on the same node.
        return localId;
    }
}
