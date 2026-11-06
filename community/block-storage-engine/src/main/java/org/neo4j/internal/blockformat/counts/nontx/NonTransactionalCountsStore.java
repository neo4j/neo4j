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
package org.neo4j.internal.blockformat.counts.nontx;

import static org.neo4j.index.internal.gbptree.DataTree.W_BATCHED_SINGLE_THREADED;
import static org.neo4j.storageengine.AppendIndexProvider.UNKNOWN_APPEND_INDEX;
import static org.neo4j.token.api.TokenConstants.ANY_LABEL;
import static org.neo4j.token.api.TokenConstants.ANY_RELATIONSHIP_TYPE;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.file.OpenOption;
import java.util.HashMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.LongSupplier;
import java.util.function.Supplier;
import org.eclipse.collections.api.set.ImmutableSet;
import org.neo4j.annotations.documented.ReporterFactory;
import org.neo4j.common.EmptyDependencyResolver;
import org.neo4j.counts.CountsStore;
import org.neo4j.counts.CountsUpdater;
import org.neo4j.counts.CountsVisitor;
import org.neo4j.index.internal.gbptree.GBPTree;
import org.neo4j.index.internal.gbptree.MultiRootGBPTree;
import org.neo4j.index.internal.gbptree.RecoveryCleanupWorkCollector;
import org.neo4j.index.internal.gbptree.StructureWriteLog;
import org.neo4j.index.internal.gbptree.TreeNodeLayoutFactory;
import org.neo4j.index.internal.gbptree.ValueMerger;
import org.neo4j.index.internal.gbptree.ValueMerger.MergeResult;
import org.neo4j.index.internal.gbptree.Writer;
import org.neo4j.internal.helpers.progress.ProgressMonitorFactory;
import org.neo4j.io.async.AsyncBlockAccessor;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.io.pagecache.PageCacheOpenOptions;
import org.neo4j.io.pagecache.PageCursor;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.io.pagecache.context.CursorContextFactory;
import org.neo4j.io.pagecache.impl.muninn.StoreFile;
import org.neo4j.io.pagecache.tracing.FileFlushEvent.FileFlushEventProvider;
import org.neo4j.io.pagecache.tracing.PageCacheTracer;
import org.neo4j.logging.InternalLog;
import org.neo4j.logging.InternalLogProvider;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.scheduler.Group;
import org.neo4j.scheduler.JobScheduler;

/**
 * Lightweight counts store for the multi-versioned format. Appliers add deltas to a map in heap and never touch the
 * tree. The checkpoint drains the deltas into the tree. Reads return the tree value plus the pending delta. Counts
 * never go below zero, in reads or in the tree. A read racing with a drain can miss or double-count the deltas being
 * drained. An add racing with a drain's removal of its counter is lost, and a failed drain drops all pending deltas.
 *
 * The number of pending keys has a soft cap. An add that inserts a new key over the cap schedules a background drain
 * and returns. That drain merges into the tree without checkpointing it, so a crash discards its writes and recovery
 * replays them. Every drain swaps in a fresh map, because a map's table never shrinks.
 *
 * The counts of all nodes and of all relationships are totals in two adders in heap. They never enter the map or the
 * tree. A transaction carries them only in its final chunk, so they count committed transactions only. The adders
 * hold raw sums, which drift can make negative; reads clamp at zero.
 *
 * The header holds the watermark W and the two totals. W is the highest gap-free closed batch append index, read
 * before the checkpoint sums the totals and drains. Every batch at or below W is in the checkpointed tree and totals,
 * so recovery re-applies only batches above W, and reverse recovery negates only incomplete batches at or below W.
 * Batches above W that were merged or summed before the checkpoint are re-applied too, so a crash can over-count.
 *
 * Once open, errors never fail a transaction, a read or the database.
 */
public class NonTransactionalCountsStore implements CountsStore {
    private static final String NAME = "Non-transactional counts store";
    private static final ValueMerger<NonTxCountTreeKey, NonTxCountValue> CLAMPING_MERGER =
            (existingKey, newKey, existing, delta) -> {
                existing.count += delta.count;
                return existing.count > 0 ? MergeResult.MERGED : MergeResult.REMOVED;
            };

    private final StoreFile storeFile;
    private final CursorContextFactory contextFactory;
    private final LongSupplier lastClosedBatchAppendIndex;
    private final JobScheduler jobScheduler;
    private final int maxPendingKeys;
    private final InternalLog log;
    private final AtomicBoolean drainScheduled = new AtomicBoolean();
    private final LongAdder allNodes = new LongAdder();
    private final LongAdder allRelationships = new LongAdder();
    private final GBPTree<NonTxCountTreeKey, NonTxCountValue> tree;
    private final CountsUpdater adding = new DeltaUpdater(1);
    private final CountsUpdater negating = new DeltaUpdater(-1);

    private volatile ConcurrentHashMap<NonTxCountKey, AtomicLong> deltas = new ConcurrentHashMap<>();
    private volatile long watermark;
    private volatile boolean failureLogged;
    private volatile boolean closed;

    public NonTransactionalCountsStore(
            PageCache pageCache,
            FileSystemAbstraction fileSystem,
            StoreFile storeFile,
            RecoveryCleanupWorkCollector recoveryCleanupWorkCollector,
            boolean readOnly,
            CursorContextFactory contextFactory,
            PageCacheTracer pageCacheTracer,
            String databaseName,
            InternalLogProvider logProvider,
            ImmutableSet<OpenOption> openOptions,
            LongSupplier lastClosedBatchAppendIndex,
            JobScheduler jobScheduler,
            int maxPendingKeys) {
        this.storeFile = storeFile;
        this.contextFactory = contextFactory;
        this.lastClosedBatchAppendIndex = lastClosedBatchAppendIndex;
        this.jobScheduler = jobScheduler;
        this.maxPendingKeys = maxPendingKeys;
        this.log = logProvider.getLog(getClass());
        this.tree = openTree(
                () -> new GBPTree<>(
                        pageCache,
                        fileSystem,
                        storeFile,
                        new NonTxCountsLayout(),
                        MultiRootGBPTree.NO_MONITOR,
                        this::readHeader,
                        recoveryCleanupWorkCollector,
                        readOnly,
                        openOptions.newWithout(PageCacheOpenOptions.MULTI_VERSIONED),
                        databaseName,
                        NAME,
                        contextFactory,
                        pageCacheTracer,
                        EmptyDependencyResolver.EMPTY_RESOLVER,
                        TreeNodeLayoutFactory.getInstance(),
                        StructureWriteLog.EMPTY),
                fileSystem,
                readOnly);
    }

    private GBPTree<NonTxCountTreeKey, NonTxCountValue> openTree(
            Supplier<GBPTree<NonTxCountTreeKey, NonTxCountValue>> open,
            FileSystemAbstraction fileSystem,
            boolean readOnly) {
        try {
            return open.get();
        } catch (RuntimeException e) {
            if (readOnly) {
                log.warn(NAME + " file " + storeFile + " is unreadable in read-only mode, counts will be zero", e);
                return null;
            }
            log.warn(NAME + " file " + storeFile + " is unreadable and will be recreated", e);
        }
        try {
            storeFile.delete(fileSystem);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        watermark = 0;
        allNodes.reset();
        allRelationships.reset();
        return open.get();
    }

    private void readHeader(ByteBuffer header) {
        watermark = header.remaining() >= Long.BYTES ? header.getLong() : 0;
        if (header.remaining() >= 2 * Long.BYTES) {
            allNodes.add(header.getLong());
            allRelationships.add(header.getLong());
        }
    }

    @Override
    public CountsUpdater updater(long txId, boolean isLast, CursorContext cursorContext) {
        return adding;
    }

    @Override
    public CountsUpdater rollbackUpdater(long txId, CursorContext cursorContext) {
        return negating;
    }

    @Override
    public CountsUpdater recoveryUpdater(long txId, long appendIndex, boolean isLast, CursorContext cursorContext) {
        return appendIndex == UNKNOWN_APPEND_INDEX || appendIndex > watermark ? adding : CountsUpdater.NO_OP_UPDATER;
    }

    @Override
    public CountsUpdater incompleteReverseRecoveryUpdater(long txId, long appendIndex, CursorContext cursorContext) {
        return appendIndex != UNKNOWN_APPEND_INDEX && appendIndex <= watermark ? negating : CountsUpdater.NO_OP_UPDATER;
    }

    @Override
    public CountsUpdater directParallelUpdater(CursorContext cursorContext) {
        return adding;
    }

    @Override
    public void noCountUpdate(long txId, CursorContext cursorContext) {}

    @Override
    public void catchUpToTransactionId(long txId) {}

    @Override
    public long nodeCount(int labelId, CursorContext cursorContext) {
        if (labelId == ANY_LABEL) {
            return Math.max(0, allNodes.sum());
        }
        return read(NonTxCountKey.node(labelId), cursorContext);
    }

    @Override
    public long relationshipCount(int startLabelId, int typeId, int endLabelId, CursorContext cursorContext) {
        if (isAllRelationships(startLabelId, typeId, endLabelId)) {
            return Math.max(0, allRelationships.sum());
        }
        return read(NonTxCountKey.relationship(startLabelId, typeId, endLabelId), cursorContext);
    }

    private static boolean isAllRelationships(int startLabelId, int typeId, int endLabelId) {
        return startLabelId == ANY_LABEL && typeId == ANY_RELATIONSHIP_TYPE && endLabelId == ANY_LABEL;
    }

    private long read(NonTxCountKey key, CursorContext cursorContext) {
        long count = 0;
        if (tree != null) {
            var treeKey = new NonTxCountTreeKey(key);
            try (var seeker = tree.seek(treeKey, treeKey, cursorContext)) {
                if (seeker.next()) {
                    count = seeker.value().count;
                }
            } catch (Exception e) {
                failed("read", e);
            }
        }
        var pending = deltas.get(key);
        return Math.max(0, count + (pending == null ? 0 : pending.get()));
    }

    @Override
    public void accept(CountsVisitor visitor, CursorContext cursorContext) {
        visit(visitor, NonTxCountKey.node(ANY_LABEL), allNodes.sum());
        visit(visitor, NonTxCountKey.relationship(ANY_LABEL, ANY_RELATIONSHIP_TYPE, ANY_LABEL), allRelationships.sum());
        var pending = new HashMap<NonTxCountKey, Long>();
        deltas.forEach((key, delta) -> pending.put(key, delta.get()));
        if (tree != null) {
            var low = new NonTxCountTreeKey(NonTxCountsLayout.LOWEST);
            var high = new NonTxCountTreeKey(NonTxCountsLayout.HIGHEST);
            try (var seeker = tree.seek(low, high, cursorContext)) {
                while (seeker.next()) {
                    var key = seeker.key().key;
                    var delta = pending.remove(key);
                    visit(visitor, key, seeker.value().count + (delta == null ? 0 : delta));
                }
            } catch (Exception e) {
                failed("scan", e);
            }
        }
        pending.forEach((key, delta) -> visit(visitor, key, delta));
    }

    private static void visit(CountsVisitor visitor, NonTxCountKey key, long count) {
        if (count <= 0) {
            return;
        }
        if (key.isNode()) {
            visitor.visitNodeCount(key.startLabel(), count);
        } else {
            visitor.visitRelationshipCount(key.startLabel(), key.type(), key.endLabel(), count);
        }
    }

    @Override
    public void start(CursorContext cursorContext, MemoryTracker memoryTracker) {}

    @Override
    public synchronized void checkpoint(
            FileFlushEventProvider flushEvent, AsyncBlockAccessor asyncBlockAccessor, CursorContext cursorContext) {
        if (tree == null) {
            return;
        }
        try (var fileFlushEvent = flushEvent.beginFileFlush()) {
            long w = lastClosedBatchAppendIndex.getAsLong();
            // summed after reading w, so the totals include every batch at or below w
            long nodes = allNodes.sum();
            long relationships = allRelationships.sum();
            drain();
            tree.checkpoint(
                    cursor -> writeHeader(cursor, w, nodes, relationships),
                    fileFlushEvent,
                    asyncBlockAccessor,
                    cursorContext);
            watermark = w;
        } catch (Exception e) {
            failed("checkpoint", e);
        }
    }

    private static void writeHeader(PageCursor cursor, long w, long nodes, long relationships) {
        cursor.putLong(w);
        cursor.putLong(nodes);
        cursor.putLong(relationships);
    }

    private void maybeScheduleDrain() {
        if (jobScheduler == null
                || closed
                || deltas.size() <= maxPendingKeys
                || !drainScheduled.compareAndSet(false, true)) {
            return;
        }
        try {
            jobScheduler.schedule(Group.STORAGE_MAINTENANCE, this::backgroundDrain);
        } catch (Exception e) {
            drainScheduled.set(false);
            failed("schedule drain", e);
        }
    }

    private synchronized void backgroundDrain() {
        try {
            if (!closed) {
                drain();
            }
        } catch (Exception e) {
            failed("drain", e);
        } finally {
            drainScheduled.set(false);
        }
        maybeScheduleDrain();
    }

    private void drain() throws IOException {
        var drained = deltas;
        if (drained.isEmpty()) {
            return;
        }
        try (var cursorContext = contextFactory.create("nonTxCountsDrain");
                var writer = tree.writer(W_BATCHED_SINGLE_THREADED, cursorContext)) {
            merge(writer, drained);
            deltas = new ConcurrentHashMap<>();
            merge(writer, drained); // second pass to cover inserts happened since the first pass
        } catch (IOException | RuntimeException e) {
            deltas = new ConcurrentHashMap<>();
            throw e;
        }
    }

    private static void merge(
            Writer<NonTxCountTreeKey, NonTxCountValue> writer, ConcurrentHashMap<NonTxCountKey, AtomicLong> drained) {
        var key = new NonTxCountTreeKey();
        var value = new NonTxCountValue();
        for (var entry : drained.entrySet()) {
            drained.remove(entry.getKey(), entry.getValue());
            key.key = entry.getKey();
            value.count = entry.getValue().get();
            if (value.count > 0) {
                writer.merge(key, value, CLAMPING_MERGER);
            } else if (value.count < 0) {
                writer.mergeIfExists(key, value, CLAMPING_MERGER);
            }
        }
    }

    private void failed(String operation, Exception e) {
        if (!failureLogged) {
            failureLogged = true;
            log.error(NAME + " " + operation + " failed, counts may be off", e);
        }
    }

    @Override
    public long pendingKeys() {
        return deltas.size();
    }

    @Override
    public StoreFile storeFile() {
        return storeFile;
    }

    @Override
    public boolean consistencyCheck(
            ReporterFactory reporterFactory,
            CursorContextFactory contextFactory,
            int numThreads,
            ProgressMonitorFactory progressMonitorFactory) {
        return tree == null
                || tree.consistencyCheck(reporterFactory, contextFactory, numThreads, progressMonitorFactory);
    }

    @Override
    public synchronized void close() {
        closed = true;
        try {
            if (tree != null) {
                tree.close();
            }
        } catch (Exception e) {
            log.error(NAME + " failed to close", e);
        }
    }

    private class DeltaUpdater implements CountsUpdater {
        private final int sign;

        DeltaUpdater(int sign) {
            this.sign = sign;
        }

        @Override
        public void incrementNodeCount(int labelId, long delta) {
            if (labelId == ANY_LABEL) {
                allNodes.add(sign * delta);
            } else {
                add(NonTxCountKey.node(labelId), delta);
            }
        }

        @Override
        public void incrementRelationshipCount(int startLabelId, int typeId, int endLabelId, long delta) {
            if (isAllRelationships(startLabelId, typeId, endLabelId)) {
                allRelationships.add(sign * delta);
            } else {
                add(NonTxCountKey.relationship(startLabelId, typeId, endLabelId), delta);
            }
        }

        private void add(NonTxCountKey key, long delta) {
            var map = deltas;
            var counter = map.get(key);
            if (counter == null) {
                map.computeIfAbsent(key, k -> new AtomicLong()).addAndGet(sign * delta);
                maybeScheduleDrain();
            } else {
                counter.addAndGet(sign * delta);
            }
        }

        @Override
        public void close() {}
    }
}
