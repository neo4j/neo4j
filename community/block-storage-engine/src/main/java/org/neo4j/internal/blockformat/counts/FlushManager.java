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

import static org.neo4j.internal.blockformat.counts.NodeDegreeCacheEntry.DirtyDegrees;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import org.neo4j.index.internal.gbptree.DataTree;
import org.neo4j.index.internal.gbptree.GBPTree;
import org.neo4j.index.internal.gbptree.Writer;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.io.pagecache.context.CursorContextFactory;
import org.neo4j.monitoring.DatabaseHealth;
import org.neo4j.monitoring.Panic;
import org.neo4j.scheduler.Group;
import org.neo4j.scheduler.JobHandle;
import org.neo4j.scheduler.JobScheduler;

/**
 * Single background writer for the degree tree. Evictions and checkpoint flushes are queued here
 * and written by one thread using {@link DataTree#W_BATCHED_SINGLE_THREADED}.
 *
 * The in-flight map keeps evicted dirty entries visible between Caffeine removal and the tree write.
 * A cache miss calls {@link #claimInFlight(long)} before reading the tree to reclaim any such entry.
 */
final class FlushManager {

    private static final int MAX_FLUSH_BATCH = 1024;
    private static final int MAX_WRITE_CHUNK = 256;

    record FlushItem(long nodeId, DirtyDegrees degrees) {}

    private record EvictionItem(long nodeId, NodeDegreeCacheEntry entry, DirtyDegrees degrees) {}

    sealed interface FlushRequest permits FlushRequest.Eviction, FlushRequest.Bulk {
        record Eviction(long nodeId) implements FlushRequest {}

        record Bulk(List<FlushItem> items, CursorContext context, CompletableFuture<Void> completion)
                implements FlushRequest {}
    }

    private final GBPTree<BlockDegreeKey, TreeDegreeValue> tree;
    private final CursorContextFactory contextFactory;
    private final Panic databaseHealth;

    private final ConcurrentHashMap<Long, NodeDegreeCacheEntry> inFlight = new ConcurrentHashMap<>();
    private final LinkedBlockingQueue<FlushRequest> queue = new LinkedBlockingQueue<>();
    private final CountDownLatch flusherTerminated = new CountDownLatch(1);
    private final JobHandle<?> flusherHandle;
    private final ReentrantLock backpressureLock = new ReentrantLock();
    private final Condition belowSoftCap = backpressureLock.newCondition();
    private final AtomicLong inFlightBytes = new AtomicLong();
    private final long inFlightHardCapBytes;
    private final long inFlightSoftCapBytes;
    private volatile boolean running = true;

    FlushManager(
            GBPTree<BlockDegreeKey, TreeDegreeValue> tree,
            CursorContextFactory contextFactory,
            DatabaseHealth databaseHealth,
            JobScheduler jobScheduler,
            long inFlightHardCapBytes) {
        this.tree = tree;
        this.contextFactory = contextFactory;
        this.databaseHealth = databaseHealth;
        this.inFlightHardCapBytes = inFlightHardCapBytes;
        this.inFlightSoftCapBytes = inFlightHardCapBytes / 2;
        this.flusherHandle =
                jobScheduler != null ? jobScheduler.schedule(Group.DEGREE_WRITER, this::flusherLoop) : null;
    }

    void onEvicted(long nodeId, NodeDegreeCacheEntry entry) {
        if (!entry.isDirty()) {
            return;
        }
        checkFlusherThread();
        inFlight.put(nodeId, entry);
        inFlightBytes.addAndGet(entry.weight());
        queue.offer(new FlushRequest.Eviction(nodeId));
    }

    void awaitInFlightCapacity() {
        if (inFlightBytes.get() < inFlightHardCapBytes) {
            return;
        }
        try {
            databaseHealth.assertNoPanic(IOException.class);
            backpressureLock.lock();
            try {
                while (running && inFlightBytes.get() >= inFlightHardCapBytes) {
                    databaseHealth.assertNoPanic(IOException.class);
                    try {
                        belowSoftCap.await();
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        throw new RuntimeException("Interrupted while waiting for degree-flush capacity", ie);
                    }
                }
            } finally {
                backpressureLock.unlock();
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private void signalIfBelowSoftCap() {
        if (inFlightBytes.get() >= inFlightSoftCapBytes) {
            return;
        }
        unblockAll();
    }

    NodeDegreeCacheEntry claimInFlight(long nodeId) {
        var entry = inFlight.remove(nodeId);
        if (entry != null) {
            inFlightBytes.addAndGet(-entry.weight());
        }
        return entry;
    }

    Iterable<Map.Entry<Long, NodeDegreeCacheEntry>> inFlightEntries() {
        return inFlight.entrySet();
    }

    void flushBulkAndAwait(List<FlushItem> items, CursorContext context) {
        if (items.isEmpty()) {
            return;
        }
        checkFlusherThread();
        CompletableFuture<Void> done = new CompletableFuture<>();
        queue.offer(new FlushRequest.Bulk(items, context, done));
        try {
            done.get();
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Interrupted while awaiting bulk flush", ie);
        } catch (ExecutionException ee) {
            throw new RuntimeException(ee);
        }
    }

    private void checkFlusherThread() {
        if (flusherHandle == null) {
            throw new IllegalStateException(
                    "Degree cache has no flush thread — degree store was opened without a scheduler");
        }
    }

    void close() {
        running = false;
        unblockAll();
        if (flusherHandle != null) {
            try {
                flusherTerminated.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    private void unblockAll() {
        backpressureLock.lock();
        try {
            belowSoftCap.signalAll();
        } finally {
            backpressureLock.unlock();
        }
    }

    private void flusherLoop() {
        var batch = new ArrayList<FlushRequest>(MAX_FLUSH_BATCH);
        try {
            while (running) {
                try {
                    FlushRequest first = queue.poll(1, TimeUnit.SECONDS);
                    if (first == null) {
                        continue;
                    }
                    batch.add(first);
                    queue.drainTo(batch, MAX_FLUSH_BATCH - 1);
                    processBatch(batch);
                    batch.clear();
                } catch (InterruptedException e) {
                    if (running) {
                        Thread.currentThread().interrupt();
                    }
                    break;
                } catch (Throwable t) {
                    databaseHealth.panic(t);
                    unblockAll();
                    break;
                }
            }
        } finally {
            drainRemainingBulks();
            flusherTerminated.countDown();
        }
    }

    private void drainRemainingBulks() {
        var remaining = new ArrayList<FlushRequest>();
        queue.drainTo(remaining);
        if (remaining.isEmpty()) {
            return;
        }
        var err = new RuntimeException("Degree flusher shut down");
        for (var req : remaining) {
            if (req instanceof FlushRequest.Bulk bulk) {
                bulk.completion().completeExceptionally(err);
            }
        }
    }

    private void processBatch(List<FlushRequest> batch) {
        var pendingEvictions = new LinkedHashSet<Long>();
        try {
            for (var req : batch) {
                switch (req) {
                    case FlushRequest.Eviction(long nodeId) -> pendingEvictions.add(nodeId);
                    case FlushRequest.Bulk bulk -> {
                        if (!pendingEvictions.isEmpty()) {
                            flushEvictions(pendingEvictions);
                            pendingEvictions.clear();
                        }
                        processBulk(bulk);
                    }
                }
            }
            if (!pendingEvictions.isEmpty()) {
                flushEvictions(pendingEvictions);
            }
        } catch (Throwable t) {
            for (var req : batch) {
                if (req instanceof FlushRequest.Bulk bulk) {
                    bulk.completion().completeExceptionally(t);
                }
            }
            throw t;
        }
    }

    private void flushEvictions(Collection<Long> nodeIds) {
        var toFlush = getEvictionItems(nodeIds);
        if (toFlush == null) {
            signalIfBelowSoftCap();
            return;
        }

        var key = new BlockDegreeKey();
        var value = new TreeDegreeValue();
        for (int from = 0; from < toFlush.size(); from += MAX_WRITE_CHUNK) {
            var chunk = toFlush.subList(from, Math.min(from + MAX_WRITE_CHUNK, toFlush.size()));
            try (var context = contextFactory.create("block-degree-eviction-flush")) {
                long horizon = writeHorizon(context);
                try (var writer = tree.writer(DataTree.W_BATCHED_SINGLE_THREADED, context)) {
                    for (var item : chunk) {
                        writeSnapshot(writer, item.nodeId(), item.degrees(), horizon, key, value);
                    }
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            }
            for (var item : chunk) {
                if (inFlight.remove(item.nodeId(), item.entry())) {
                    inFlightBytes.addAndGet(-item.entry().weight());
                }
            }
            signalIfBelowSoftCap();
        }
    }

    private ArrayList<EvictionItem> getEvictionItems(Collection<Long> nodeIds) {
        var result = new ArrayList<EvictionItem>(nodeIds.size());
        for (long nodeId : nodeIds) {
            var entry = inFlight.get(nodeId);
            if (entry == null) {
                continue;
            }
            var snapshot = entry.snapshotDirtySlots();
            if (snapshot != null) {
                result.add(new EvictionItem(nodeId, entry, snapshot));
            } else if (inFlight.remove(nodeId, entry)) {
                // Already flushed by checkpoint between eviction and our processing.
                inFlightBytes.addAndGet(-entry.weight());
            }
        }
        if (result.isEmpty()) {
            return null;
        }
        result.sort(Comparator.comparingLong(EvictionItem::nodeId));
        return result;
    }

    private void processBulk(FlushRequest.Bulk bulk) {
        try {
            long horizon = writeHorizon(bulk.context());
            var key = new BlockDegreeKey();
            var value = new TreeDegreeValue();
            try (var writer = tree.writer(DataTree.W_BATCHED_SINGLE_THREADED, bulk.context())) {
                for (FlushItem item : bulk.items()) {
                    writeSnapshot(writer, item.nodeId(), item.degrees(), horizon, key, value);
                }
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            bulk.completion().complete(null);
        } catch (Throwable t) {
            bulk.completion().completeExceptionally(t);
        }
    }

    private static long writeHorizon(CursorContext context) {
        var vc = context.getVersionContext();
        return vc.initializedForWrite() ? vc.oldestVisibilityHorizon() : 0L;
    }

    static void writeSnapshot(
            Writer<BlockDegreeKey, TreeDegreeValue> writer,
            long nodeId,
            DirtyDegrees degrees,
            long horizon,
            BlockDegreeKey key,
            TreeDegreeValue value) {
        int size = degrees.size();
        for (int slot = 0; slot < size; slot++) {
            key.initialize(nodeId, degrees.typeIdAt(slot), degrees.directionAt(slot));
            var compacted = DegreeValueOperations.compactBlockDegree(degrees.degreeAt(slot), horizon);
            if (DegreeValueOperations.isEmpty(compacted)) {
                writer.remove(key);
            } else {
                writer.put(key, DegreeSerialization.serialize(compacted, value));
            }
        }
    }
}
