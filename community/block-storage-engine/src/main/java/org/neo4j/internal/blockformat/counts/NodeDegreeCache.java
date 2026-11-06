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
package org.neo4j.internal.blockformat.counts;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.RemovalCause;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.function.Consumer;
import org.neo4j.index.internal.gbptree.GBPTree;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.io.pagecache.context.CursorContextFactory;
import org.neo4j.io.pagecache.impl.muninn.VersionStorageAccessor;
import org.neo4j.monitoring.DatabaseHealth;
import org.neo4j.scheduler.JobScheduler;
import org.neo4j.storageengine.api.Degrees.Mutator;
import org.neo4j.storageengine.api.RelationshipDirection;
import org.neo4j.storageengine.api.RelationshipSelection;
import org.neo4j.util.VisibleForTesting;

/**
 * Write-behind Caffeine cache fronting the degree tree. Dirty evictions are handed to
 * {@link FlushManager}; a cache miss calls {@link FlushManager#claimInFlight} before reading the
 * tree to reclaim entries evicted but not yet written.
 */
class NodeDegreeCache implements AutoCloseable {

    private final GBPTree<BlockDegreeKey, TreeDegreeValue> tree;
    private final VersionStorageAccessor versionStorageAccessor;
    private final Cache<Long, NodeDegreeCacheEntry> cache;
    private final FlushManager flushManager;

    NodeDegreeCache(
            GBPTree<BlockDegreeKey, TreeDegreeValue> tree,
            VersionStorageAccessor versionStorageAccessor,
            CursorContextFactory contextFactory,
            DatabaseHealth databaseHealth,
            JobScheduler jobScheduler,
            long cacheMaxBytes) {
        this.tree = tree;
        this.versionStorageAccessor = versionStorageAccessor;
        this.flushManager = new FlushManager(tree, contextFactory, databaseHealth, jobScheduler, cacheMaxBytes / 2);
        this.cache = Caffeine.newBuilder()
                .maximumWeight(cacheMaxBytes / 2)
                .weigher((Long nodeId, NodeDegreeCacheEntry entry) -> entry.weight())
                .evictionListener((Long nodeId, NodeDegreeCacheEntry entry, RemovalCause cause) -> {
                    if (cause.wasEvicted()) {
                        flushManager.onEvicted(nodeId, entry);
                    }
                })
                .build();
    }

    void degrees(long nodeId, Mutator mutator, RelationshipSelection selection, CursorContext context) {
        NodeDegreeCacheEntry entry = get(nodeId, context);
        entry.readDegrees(mutator, selection, context, versionStorageAccessor);
    }

    /**
     * Applies the delta of one (node, relationship type, direction). A delta of zero is skipped.
     */
    void increment(
            long nodeId,
            int relationshipTypeId,
            RelationshipDirection direction,
            long transactionId,
            long chunkId,
            long horizon,
            long delta,
            CursorContext context) {
        increment(
                nodeId,
                relationshipTypeId,
                transactionId,
                chunkId,
                horizon,
                direction == RelationshipDirection.OUTGOING ? delta : 0,
                direction == RelationshipDirection.INCOMING ? delta : 0,
                direction == RelationshipDirection.LOOP ? delta : 0,
                context);
    }

    /**
     * Applies all three direction deltas of one (node, relationship type) in a single cache access.
     * Deltas of zero are skipped.
     */
    void increment(
            long nodeId,
            int relationshipTypeId,
            long transactionId,
            long chunkId,
            long horizon,
            long outgoingDelta,
            long incomingDelta,
            long loopDelta,
            CursorContext context) {
        if (outgoingDelta == 0 && incomingDelta == 0 && loopDelta == 0) {
            return;
        }
        mutate(nodeId, context, entry -> {
            if (outgoingDelta != 0) {
                entry.increment(
                        relationshipTypeId,
                        RelationshipDirection.OUTGOING,
                        transactionId,
                        chunkId,
                        horizon,
                        outgoingDelta,
                        versionStorageAccessor);
            }
            if (incomingDelta != 0) {
                entry.increment(
                        relationshipTypeId,
                        RelationshipDirection.INCOMING,
                        transactionId,
                        chunkId,
                        horizon,
                        incomingDelta,
                        versionStorageAccessor);
            }
            if (loopDelta != 0) {
                entry.increment(
                        relationshipTypeId,
                        RelationshipDirection.LOOP,
                        transactionId,
                        chunkId,
                        horizon,
                        loopDelta,
                        versionStorageAccessor);
            }
        });
    }

    void rollback(
            long nodeId,
            int relationshipTypeId,
            RelationshipDirection direction,
            long transactionId,
            long chunkId,
            long horizon,
            long delta,
            CursorContext context) {
        mutate(
                nodeId,
                context,
                entry -> entry.rollback(
                        relationshipTypeId, direction, transactionId, chunkId, horizon, delta, versionStorageAccessor));
    }

    /*
     * Cached value modification must be done using entry replacement to trigger eviction if necessary
     */
    private void mutate(long nodeId, CursorContext context, Consumer<NodeDegreeCacheEntry> modification) {
        flushManager.awaitInFlightCapacity();
        cache.asMap().compute(nodeId, (id, existing) -> {
            NodeDegreeCacheEntry entry = (existing != null) ? existing : loadOrClaim(id, context);
            modification.accept(entry);
            return entry;
        });
    }

    void flushDirty(CursorContext context) {
        var toFlush = collectSnapshots();
        if (toFlush.isEmpty()) {
            return;
        }
        toFlush.sort(Comparator.comparingLong(FlushManager.FlushItem::nodeId));
        flushManager.flushBulkAndAwait(toFlush, context);
    }

    @Override
    public void close() {
        flushManager.close();
    }

    private List<FlushManager.FlushItem> collectSnapshots() {
        var pending = new HashMap<Long, NodeDegreeCacheEntry>();
        for (var e : cache.asMap().entrySet()) {
            if (e.getValue().isDirty()) {
                pending.put(e.getKey(), e.getValue());
            }
        }
        for (var e : flushManager.inFlightEntries()) {
            if (e.getValue().isDirty()) {
                pending.putIfAbsent(e.getKey(), e.getValue());
            }
        }

        var collected = new ArrayList<FlushManager.FlushItem>(pending.size());
        for (var e : pending.entrySet()) {
            var degrees = e.getValue().snapshotDirtySlots();
            if (degrees != null) {
                collected.add(new FlushManager.FlushItem(e.getKey(), degrees));
            }
        }
        return collected;
    }

    @VisibleForTesting
    NodeDegreeCacheEntry cachedEntry(long nodeId) {
        return cache.asMap().get(nodeId);
    }

    private NodeDegreeCacheEntry get(long nodeId, CursorContext context) {
        return cache.get(nodeId, id -> loadOrClaim(id, context));
    }

    private NodeDegreeCacheEntry loadOrClaim(long nodeId, CursorContext context) {
        var inflight = flushManager.claimInFlight(nodeId);
        if (inflight != null) {
            return inflight.compact(writeHorizon(context));
        }
        return loadFromTree(nodeId, context);
    }

    private NodeDegreeCacheEntry loadFromTree(long nodeId, CursorContext context) {
        long horizon = writeHorizon(context);
        var entry = new NodeDegreeCacheEntry.Builder();
        var from = new BlockDegreeKey(nodeId, 0, RelationshipDirection.MIN_VALUE);
        var to = new BlockDegreeKey(nodeId + 1, 0, RelationshipDirection.MIN_VALUE);
        try (var seeker = tree.seek(from, to, context)) {
            while (seeker.next()) {
                var key = seeker.key();
                entry.add(
                        key.relationshipTypeId,
                        key.direction,
                        DegreeValueOperations.compactBlockDegree(
                                DegreeSerialization.deserialize(seeker.value()), horizon));
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return entry.build();
    }

    private static long writeHorizon(CursorContext context) {
        var vc = context.getVersionContext();
        return vc.initializedForWrite() ? vc.oldestVisibilityHorizon() : 0L;
    }
}
