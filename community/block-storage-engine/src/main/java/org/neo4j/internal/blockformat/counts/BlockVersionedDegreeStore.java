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

import static org.neo4j.storageengine.api.RelationshipSelection.ALL_RELATIONSHIPS;
import static org.neo4j.util.Preconditions.checkState;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.OpenOption;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import org.eclipse.collections.api.set.ImmutableSet;
import org.neo4j.annotations.documented.ReporterFactory;
import org.neo4j.common.DependencyResolver;
import org.neo4j.common.EmptyDependencyResolver;
import org.neo4j.index.internal.gbptree.DataTree;
import org.neo4j.index.internal.gbptree.GBPTree;
import org.neo4j.index.internal.gbptree.Header;
import org.neo4j.index.internal.gbptree.MultiRootGBPTree;
import org.neo4j.index.internal.gbptree.RecoveryCleanupWorkCollector;
import org.neo4j.index.internal.gbptree.StructureWriteLog;
import org.neo4j.index.internal.gbptree.TreeNodeLayoutFactory;
import org.neo4j.index.internal.gbptree.ValueMerger;
import org.neo4j.index.internal.gbptree.Writer;
import org.neo4j.internal.helpers.progress.ProgressMonitorFactory;
import org.neo4j.io.IOUtils;
import org.neo4j.io.async.AsyncBlockAccessor;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.io.pagecache.PageCacheOpenOptions;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.io.pagecache.context.CursorContextFactory;
import org.neo4j.io.pagecache.impl.muninn.StoreFile;
import org.neo4j.io.pagecache.impl.muninn.VersionStorage;
import org.neo4j.io.pagecache.impl.muninn.VersionStorageAccessor;
import org.neo4j.io.pagecache.tracing.FileFlushEvent;
import org.neo4j.io.pagecache.tracing.FileFlushEvent.FileFlushEventProvider;
import org.neo4j.io.pagecache.tracing.PageCacheTracer;
import org.neo4j.kernel.recovery.RecoveryStartupChecker;
import org.neo4j.logging.InternalLog;
import org.neo4j.logging.InternalLogProvider;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.monitoring.DatabaseHealth;
import org.neo4j.scheduler.JobScheduler;
import org.neo4j.storageengine.api.Degrees.Mutator;
import org.neo4j.storageengine.api.RelationshipDirection;
import org.neo4j.storageengine.api.RelationshipSelection;
import org.neo4j.util.VisibleForTesting;

/**
 * design thoughts on versioned degree store
 *
 * degree store stores counters defined by tuple (nodeId, relationshipType, direction)
 * value of the counter is a sequence of pairs (txId, counter) where "counter" at least contains delta and last chunkId applied
 *
 * txId is needed to serve requests matching arbitrary visibility, where some transactions are not visible by the caller
 * chunkId is needed to be able to recover partially committed transactions
 *
 *
 * degree store uses a write-behind cache approach and uses tree for persistence
 *
 * cache caches values both for reads and for writes
 *
 * flushing/writing to tree happens during checkpoint and whenever modified counter is evicted from it due to cache being full
 *
 * should we just use Caffeine cache for it? with wheight limitation
 *
 * checkpoint will go through all entries in cache and flush modified counters one by one marking them unmodified
 * eviction listener from Caffeine will enque entry for write (loads to cache should be aware that there could be pendind write for particular entry)
 * background thread will be writing those entires (synchronized with chekcpoint or whatever)
 *
 * single value size limitation/compaction:
 * compaction happens during flush. so for particular entry cycle willbe something like:
 * 1. entry grows
 * 2. cache decides to evict it
 * 3. background write writes compacted version
 * 4. on next access compacted version is read from the tree
 *
 * flush during checkpoint does not evict entry, so it will need to replace entry in the cache in order to compact it on checkpoint?
 * alterntively, just write compacted value and wait until eviction decides to evict it
 *
 * will need some synchronization between updates and flushes of the single entry
 *
 * when value is to big to fit into tree leaf and also too big to sit in memory, there are two options:
 * 1. on eviction/flush, write entry as broken, when loading entry to the cache, it still loaded as broken.
 *      when value for that counter is requested we fallback to scan of the dense store until it is repaired
 *      but such entry can't be repaired while db is online because we can't get all different counters from store (but may be can from tx log???)
 *      checkpoint should remember that there are broken entries in the tree (via header writer)
 *      on restart degree store will be able to trigger partial or full rebuild
 *
 * 2. if entry became too big, we start writing it into offload (version storage). counter value in cache and in tree is replaced
 *      with the pointer to the offloaded value. since that working with such value should be done in a streaming manner,
 *      i.e. not loading it fully in the memory, eventually it should be possible to shrink it down to the menageable size
 *      or repair on restart
 *      details on that are unclear, but with this approach assumes that entries will be "repairable" even online
 *
 * because all reads are essentially range reads we will need to keep second cache mapping nodeId to reltype-direction pairs
 * otherwise reads almost always endup in scanning tree after looking into the cache to ensure that nothing is missed
 *
 */
@SuppressWarnings("JavadocBlankLines")
public class BlockVersionedDegreeStore implements BlockRelationshipDegreesStore {
    private static final String NAME = "Block degrees deltas store";
    private static final int MAX_BROKEN_DEGREES = 10_000;

    private final StoreFile storeFile;
    private final BlockDegreesRebuilder rebuilder;
    private final BlockDegreeLayout layout;
    private final GBPTree<BlockDegreeKey, TreeDegreeValue> deltaTree;
    private final VersionStorageAccessor versionStorageAccessor;
    private final NodeDegreeCache cache;
    private final boolean readOnly;
    private final InternalLog log;
    private final RecoveryStartupChecker recoveryStartupChecker;

    private volatile boolean started;
    private volatile boolean needsFullRebuild;
    private volatile Set<DegreeDefinition> degreesToRebuild = ConcurrentHashMap.newKeySet();

    public BlockVersionedDegreeStore(
            PageCache pageCache,
            StoreFile storeFile,
            FileSystemAbstraction fileSystem,
            RecoveryCleanupWorkCollector recoveryCollector,
            BlockDegreesRebuilder rebuilder,
            boolean readOnly,
            CursorContextFactory contextFactory,
            PageCacheTracer pageCacheTracer,
            String databaseName,
            InternalLogProvider logProvider,
            ImmutableSet<OpenOption> openOptions,
            DependencyResolver databaseDependencies,
            DatabaseHealth databaseHealth,
            JobScheduler jobScheduler,
            long cacheMaxBytes,
            RecoveryStartupChecker recoveryStartupChecker) {
        this.storeFile = storeFile;
        this.rebuilder = rebuilder;
        this.log = logProvider.getLog(getClass());
        this.recoveryStartupChecker = recoveryStartupChecker;
        var creationChecker = new Header.TreeCreationChecker();
        this.layout = new BlockDegreeLayout();
        this.deltaTree = new GBPTree<>(
                pageCache,
                fileSystem,
                storeFile,
                layout,
                MultiRootGBPTree.NO_MONITOR,
                creationChecker,
                recoveryCollector,
                readOnly,
                openOptions.newWithout(PageCacheOpenOptions.MULTI_VERSIONED),
                databaseName,
                NAME,
                contextFactory,
                pageCacheTracer,
                EmptyDependencyResolver.EMPTY_RESOLVER,
                TreeNodeLayoutFactory.getInstance(),
                StructureWriteLog.EMPTY);
        assertDegreeFits(deltaTree);
        this.needsFullRebuild = creationChecker.wasCreated();
        this.readOnly = readOnly;
        this.versionStorageAccessor = findVersionStoreAccessor(databaseDependencies);
        this.cache = new NodeDegreeCache(
                deltaTree, versionStorageAccessor, contextFactory, databaseHealth, jobScheduler, cacheMaxBytes);
    }

    private void assertDegreeFits(GBPTree<BlockDegreeKey, TreeDegreeValue> tree) {
        int requiredSize = DegreeSerialization.MAX_INLINED_FULL_DEGREE_SIZE + BlockDegreeKey.SIZE;
        if (tree.keyValueSizeCap() < requiredSize) {
            throw new IllegalStateException(String.format(
                    "Insufficient key value size cap. Degree tree must fit key-values of %d, but cap is %d.",
                    requiredSize, tree.keyValueSizeCap()));
        }
    }

    private static VersionStorageAccessor findVersionStoreAccessor(DependencyResolver databaseDependencies) {
        var versionStorageOption = databaseDependencies.resolveOptionalDependency(VersionStorage.class);
        return versionStorageOption
                .orElseThrow(() -> new IllegalStateException("BlockVersionedDegreeStore require dependency of type "
                        + VersionStorage.class + " to be available."))
                .accessor();
    }

    @Override
    public BlockDegreeUpdater updater(long txId, boolean isLast, CursorContext cursorContext) {
        assert started : "getting online updater before start";
        return new CachedOnlineDegreeUpdater(cache, cursorContext);
    }

    @Override
    public BlockDegreeUpdater rollbackUpdater(long transactionId, CursorContext cursorContext) {
        assert started : "getting rollback updater before start";
        return new CachedRollbackDegreeUpdater(cache, cursorContext);
    }

    @Override
    public BlockDegreeUpdater recoveryUpdater(long txId, boolean isLast, CursorContext cursorContext) {
        assert !started : "getting recovery updater after start";
        if (needsFullRebuild) {
            return BlockDegreeUpdater.NO_OP_UPDATER;
        }
        return new DirectDegreeUpdater(deltaTree, cursorContext);
    }

    @Override
    public BlockDegreeUpdater reverseRecoveryUpdater(long txId, CursorContext cursorContext) {
        assert !started : "getting reverse recovery updater after start";
        if (needsFullRebuild) {
            return BlockDegreeUpdater.NO_OP_UPDATER;
        }
        return new ReverseRecoveryUpdater(cursorContext, txId);
    }

    @Override
    public BlockDegreeUpdater directParallelUpdater(CursorContext cursorContext) {
        return new DirectDegreeUpdater(deltaTree, cursorContext);
    }

    @Override
    public void degrees(long nodeId, Mutator degrees, CursorContext cursorContext) {
        cache.degrees(nodeId, degrees, ALL_RELATIONSHIPS, cursorContext);
    }

    @Override
    public void degrees(long nodeId, Mutator degrees, RelationshipSelection selection, CursorContext cursorContext) {
        cache.degrees(nodeId, degrees, selection, cursorContext);
    }

    @Override
    public void accept(NodeDegreeVisitor visitor, CursorContext cursorContext) {
        cache.flushDirty(cursorContext);
        var min = new BlockDegreeKey();
        var max = new BlockDegreeKey();
        layout.initializeAsLowest(min);
        layout.initializeAsHighest(max);
        try (var seeker = deltaTree.seek(min, max, cursorContext)) {
            while (seeker.next()) {
                var key = seeker.key();
                long degree =
                        DegreeValueOperations.calculateDegree(seeker.value(), cursorContext, versionStorageAccessor);
                if (degree != 0) {
                    visitor.degree(key.nodeId, key.relationshipTypeId, key.direction, degree);
                }
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    public void checkpoint(
            FileFlushEventProvider flushEvent, AsyncBlockAccessor asyncBlockAccessor, CursorContext cursorContext)
            throws IOException {
        cache.flushDirty(cursorContext);
        try (FileFlushEvent fileFlushEvent = flushEvent.beginFileFlush()) {
            deltaTree.checkpoint(fileFlushEvent, asyncBlockAccessor, cursorContext);
        }
    }

    @Override
    public long compact(
            FileFlushEventProvider flushEvent, AsyncBlockAccessor asyncBlockAccessor, CursorContext cursorContext)
            throws IOException {
        cache.flushDirty(cursorContext);
        try (FileFlushEvent fileFlushEvent = flushEvent.beginFileFlush()) {
            return deltaTree.compact(fileFlushEvent, asyncBlockAccessor, cursorContext);
        }
    }

    @Override
    public StoreFile storeFile() {
        return storeFile;
    }

    @Override
    public void start(CursorContext context, MemoryTracker memoryTracker) throws IOException {
        if (needsFullRebuild || !degreesToRebuild.isEmpty()) {
            checkState(
                    !readOnly,
                    "VersionedCountsStore needs rebuilding (most likely this database needs to be recovered), but is"
                            + " read-only.");
            try (var updater = new RebuildUpdater(deltaTree, context, recoveryStartupChecker)) {
                if (needsFullRebuild) {
                    rebuilder.rebuild(updater, context, memoryTracker);
                } else {
                    log.info("Rebuild " + degreesToRebuild.size() + " degrees from versioned degree store.");
                    for (var brokenDegree : degreesToRebuild) {
                        rebuilder.rebuild(
                                brokenDegree.nodeId,
                                brokenDegree.relationshipTypeId,
                                brokenDegree.direction,
                                updater,
                                context,
                                memoryTracker);
                    }
                }
            }
        }
        degreesToRebuild = null;
        started = true;
    }

    @Override
    public boolean consistencyCheck(
            ReporterFactory reporterFactory,
            CursorContextFactory contextFactory,
            int numThreads,
            ProgressMonitorFactory progressMonitorFactory) {
        return false;
    }

    @Override
    public void close() {
        IOUtils.closeAllUnchecked(cache, deltaTree);
    }

    @Override
    public void noCountUpdate(long txId, CursorContext cursorContext) {}

    @Override
    public void catchUpToTransactionId(long lastCommittedTransactionId) {}

    @VisibleForTesting
    GBPTree<BlockDegreeKey, TreeDegreeValue> tree() {
        return deltaTree;
    }

    private record CachedOnlineDegreeUpdater(NodeDegreeCache cache, CursorContext cursorContext)
            implements BlockDegreeUpdater {

        @Override
        public boolean increment(long nodeId, int relationshipTypeId, RelationshipDirection direction, long delta) {
            var versionContext = cursorContext.getVersionContext();
            cache.increment(
                    nodeId,
                    relationshipTypeId,
                    direction,
                    versionContext.committingTransactionId(),
                    versionContext.committingChunkId(),
                    versionContext.oldestVisibilityHorizon(),
                    delta,
                    cursorContext);
            return false;
        }

        @Override
        public void incrementAll(long nodeId, int relationshipTypeId, long outgoing, long incoming, long loop) {
            var versionContext = cursorContext.getVersionContext();
            cache.increment(
                    nodeId,
                    relationshipTypeId,
                    versionContext.committingTransactionId(),
                    versionContext.committingChunkId(),
                    versionContext.oldestVisibilityHorizon(),
                    outgoing,
                    incoming,
                    loop,
                    cursorContext);
        }

        @Override
        public void close() {}
    }

    private record CachedRollbackDegreeUpdater(NodeDegreeCache cache, CursorContext cursorContext)
            implements BlockDegreeUpdater {
        @Override
        public boolean increment(long nodeId, int relationshipTypeId, RelationshipDirection direction, long delta) {
            var versionContext = cursorContext.getVersionContext();
            cache.rollback(
                    nodeId,
                    relationshipTypeId,
                    direction,
                    versionContext.committingTransactionId(),
                    versionContext.committingChunkId(),
                    versionContext.oldestVisibilityHorizon(),
                    delta,
                    cursorContext);
            return false;
        }

        @Override
        public void close() {}
    }

    private record DirectDegreeUpdater(GBPTree<BlockDegreeKey, TreeDegreeValue> tree, CursorContext cursorContext)
            implements BlockDegreeUpdater {

        @Override
        public void close() {}

        @Override
        public boolean increment(long nodeId, int relationshipTypeId, RelationshipDirection direction, long delta) {
            try {
                var key = new BlockDegreeKey(nodeId, relationshipTypeId, direction);
                var versionContext = cursorContext.getVersionContext();
                var newValue = DegreeSerialization.wrapSingleDelta(
                        versionContext.committingTransactionId(), versionContext.committingChunkId(), delta);
                try (var writer = tree.writer(cursorContext)) {
                    writer.merge(key, newValue, (ignore1, ignore2, existingDeltas, ignore3) -> {
                        DegreeValueOperations.incrementAsSingleDelta(
                                existingDeltas,
                                versionContext.committingTransactionId(),
                                versionContext.committingChunkId(),
                                delta);
                        return ValueMerger.MergeResult.MERGED;
                    });
                }
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            return false;
        }
    }

    private class ReverseRecoveryUpdater implements BlockDegreeUpdater {
        private final CursorContext cursorContext;
        private final long txId;

        public ReverseRecoveryUpdater(CursorContext cursorContext, long txId) {
            this.cursorContext = cursorContext;
            this.txId = txId;
        }

        @Override
        public void close() {}

        @Override
        public boolean increment(long nodeId, int relationshipTypeId, RelationshipDirection direction, long delta) {
            try (var writer = deltaTree.writer(cursorContext)) {
                writer.mergeIfExists(
                        new BlockDegreeKey(nodeId, relationshipTypeId, direction),
                        new TreeDegreeValue(),
                        (ignore1, ignore2, deltas, ignore3) -> switch (DegreeValueOperations.undoVersionedDelta(
                                deltas, txId, cursorContext.getVersionContext().committingChunkId(), delta)) {
                            case MODIFIED -> ValueMerger.MergeResult.MERGED;
                            case UNCHANGED -> ValueMerger.MergeResult.UNCHANGED;
                            case EMPTY -> ValueMerger.MergeResult.REMOVED;
                            case REBUILD -> {
                                markForRebuild(nodeId, relationshipTypeId, direction);
                                yield ValueMerger.MergeResult.UNCHANGED;
                            }
                        });
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            return false;
        }

        private void markForRebuild(long nodeId, int relationshipTypeId, RelationshipDirection direction) {
            if (needsFullRebuild) {
                return;
            }
            if (degreesToRebuild.size() <= MAX_BROKEN_DEGREES) {
                degreesToRebuild.add(new DegreeDefinition(nodeId, relationshipTypeId, direction));
            } else {
                needsFullRebuild = true;
                degreesToRebuild = null;
            }
        }
    }

    private static final class RebuildUpdater implements BlockDegreeUpdater {
        private final Writer<BlockDegreeKey, TreeDegreeValue> writer;
        private final long transactionId;
        private final long chunkId;
        private final RecoveryStartupChecker recoveryStartupChecker;

        private RebuildUpdater(
                GBPTree<BlockDegreeKey, TreeDegreeValue> tree,
                CursorContext cursorContext,
                RecoveryStartupChecker recoveryStartupChecker)
                throws IOException {
            this.recoveryStartupChecker = recoveryStartupChecker;
            this.writer = tree.writer(DataTree.W_BATCHED_SINGLE_THREADED, cursorContext);
            var versionContext = cursorContext.getVersionContext();
            this.transactionId = versionContext.committingTransactionId();
            this.chunkId = versionContext.committingChunkId();
        }

        @Override
        public void close() {
            IOUtils.closeUnchecked(writer);
        }

        @Override
        public boolean increment(long nodeId, int relationshipTypeId, RelationshipDirection direction, long delta) {
            recoveryStartupChecker.checkIfCanceled();
            var key = new BlockDegreeKey(nodeId, relationshipTypeId, direction);
            var newValue = DegreeSerialization.wrapSingleDelta(transactionId, chunkId, delta);
            writer.put(key, newValue);
            return false;
        }
    }

    private record DegreeDefinition(long nodeId, int relationshipTypeId, RelationshipDirection direction) {}
}
