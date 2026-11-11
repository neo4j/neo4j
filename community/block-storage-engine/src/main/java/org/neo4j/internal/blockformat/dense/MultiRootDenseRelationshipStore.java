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
package org.neo4j.internal.blockformat.dense;

import static org.neo4j.index.internal.gbptree.RootLayerConfiguration.multipleRoots;
import static org.neo4j.index.internal.gbptree.StructureWriteLog.structureWriteLog;
import static org.neo4j.internal.blockformat.dense.NodeIdKey.nodeIdKey;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.OpenOption;
import java.util.OptionalLong;
import org.eclipse.collections.api.set.ImmutableSet;
import org.neo4j.annotations.documented.ReporterFactory;
import org.neo4j.common.DependencyResolver;
import org.neo4j.configuration.Config;
import org.neo4j.configuration.GraphDatabaseInternalSettings;
import org.neo4j.graphdb.Direction;
import org.neo4j.index.internal.gbptree.DataTree;
import org.neo4j.index.internal.gbptree.DataTreeNotFoundException;
import org.neo4j.index.internal.gbptree.MultiRootGBPTree;
import org.neo4j.index.internal.gbptree.RecoveryCleanupWorkCollector;
import org.neo4j.index.internal.gbptree.RootMappingCacheFactory;
import org.neo4j.index.internal.gbptree.Seeker;
import org.neo4j.index.internal.gbptree.SharedMultiRootLfuCache;
import org.neo4j.index.internal.gbptree.TreeNodeLayoutFactory;
import org.neo4j.index.internal.gbptree.Writer;
import org.neo4j.internal.blockformat.BlockByteBuffer;
import org.neo4j.internal.blockformat.BlockFormatVersion;
import org.neo4j.internal.blockformat.BlockLayoutVersion;
import org.neo4j.internal.blockformat.CursorAccessPatternTracer;
import org.neo4j.internal.blockformat.RelationshipId;
import org.neo4j.internal.blockformat.counts.BlockDegreeUpdater;
import org.neo4j.internal.helpers.progress.ProgressMonitorFactory;
import org.neo4j.io.async.AsyncBlockAccessor;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.io.pagecache.context.CursorContextFactory;
import org.neo4j.io.pagecache.impl.muninn.StoreFile;
import org.neo4j.io.pagecache.tracing.FileFlushEvent.FileFlushEventProvider;
import org.neo4j.io.pagecache.tracing.PageCacheTracer;
import org.neo4j.kernel.lifecycle.LifecycleAdapter;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.storageengine.api.RelationshipDirection;

/**
 * Last resort for dense nodes, can contain any number of entries for a node. Although only properties and
 * relationships (and relationship properties) are stored here, not labels.
 */
public final class MultiRootDenseRelationshipStore extends LifecycleAdapter implements DenseRelationshipStore {
    private final DenseLayout layout;
    private final MultiRootGBPTree<NodeIdKey, DenseKey, DenseValue> tree;
    private final CursorContextFactory contextFactory;
    private final CursorAccessPatternTracer accessPatternTracer;
    private final BlockLayoutVersion blockLayoutVersion;
    private final int writerFlags;
    private final boolean allowSortedLoad;
    private final StoreFile storeFile;

    public MultiRootDenseRelationshipStore(
            String databaseName,
            PageCache pageCache,
            FileSystemAbstraction fileSystem,
            StoreFile storeFile,
            RecoveryCleanupWorkCollector collector,
            boolean readOnly,
            CursorContextFactory contextFactory,
            PageCacheTracer pageCacheTracer,
            Config config,
            CursorAccessPatternTracer accessPatternTracer,
            long mappingCacheSizeBytes,
            ImmutableSet<OpenOption> openOptions,
            BlockLayoutVersion blockLayoutVersion,
            DependencyResolver databaseDependencies,
            boolean singleThreadedApply) {
        this.contextFactory = contextFactory;
        this.accessPatternTracer = accessPatternTracer;
        this.layout = new DenseLayout(blockLayoutVersion);
        RootMappingCacheFactory rootMappingCacheFactory = databaseDependencies
                .resolveOptionalDependency(SharedMultiRootLfuCache.class)
                .map(RootMappingCacheFactory.class::cast)
                .orElse(new RootMappingCacheFactory.LocalRootMappingCacheFactory(mappingCacheSizeBytes));
        this.tree = new MultiRootGBPTree<>(
                pageCache,
                fileSystem,
                storeFile,
                layout,
                MultiRootGBPTree.NO_MONITOR,
                MultiRootGBPTree.NO_HEADER_READER,
                collector,
                readOnly,
                openOptions,
                databaseName,
                "Dense relationship store",
                contextFactory,
                multipleRoots(new NodeIdKeyLayout(), rootMappingCacheFactory),
                pageCacheTracer,
                databaseDependencies,
                TreeNodeLayoutFactory.getInstance(),
                structureWriteLog(fileSystem, storeFile, config),
                false);
        this.blockLayoutVersion = blockLayoutVersion;
        this.storeFile = storeFile;
        this.writerFlags = singleThreadedApply ? DataTree.W_BATCHED_SINGLE_THREADED : 0;
        this.allowSortedLoad = config.get(GraphDatabaseInternalSettings.dense_relationships_store_sorted_load);
    }

    @Override
    public void visitAllDenseNodes(CursorContext cursorContext, DenseRelationshipStore.DenseNodeVisitor visitor) {
        try {
            tree.visitAllRoots(cursorContext, nodeIdKey -> visitor.visit(nodeIdKey.nodeId));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    public void visitAllRelationships(
            CursorContext cursorContext, DenseRelationshipStore.DenseRelationshipVisitor visitor) {
        visitAllDenseNodes(cursorContext, nodeId -> visitAllRelationships(nodeId, cursorContext, visitor));
    }

    @Override
    public boolean visitAllRelationships(
            long nodeId, CursorContext cursorContext, DenseRelationshipStore.DenseRelationshipVisitor visitor) {
        if (visitor.visitNodeBefore(nodeId)) {
            return true;
        }

        var nodeIdKey = nodeIdKey(nodeId);
        final var low = new DenseKey();
        final var high = new DenseKey();
        layout.initializeAsLowest(low);
        layout.initializeAsHighest(high);
        try (var seek = tree.access(nodeIdKey).seek(low, high, cursorContext)) {
            while (seek.next()) {
                final var key = seek.key();
                final var relationshipId = RelationshipId.fromCompact(
                        key.compactRelationshipId,
                        nodeId,
                        key.neighbourNodeId,
                        key.typeId,
                        key.direction() != RelationshipDirection.INCOMING);
                if (visitor.visit(
                        relationshipId,
                        nodeId,
                        key.typeId,
                        key.neighbourNodeId,
                        key.direction(),
                        seek.value().data,
                        seek.value().propertiesOffloaded,
                        layout.keySize(seek.key()),
                        layout.valueSize(seek.value()))) {
                    return true;
                }
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }

        return visitor.visitNodeAfter(nodeId);
    }

    @Override
    public OptionalLong rootPageId(long nodeId, CursorContext context) {
        return tree.access(nodeIdKey(nodeId)).rootTreeNodeId(context);
    }

    @Override
    public boolean prefetchableRoots() {
        return true;
    }

    @Override
    public void performUpdates(CursorContext cursorContext, BlockDegreeUpdater updater) {
        DenseStoreUtil.performUpdates(this, cursorContext, contextFactory, updater);
    }

    @Override
    public void performUpdates(
            long nodeId,
            int type,
            RelationshipDirection relationshipDirection,
            CursorContext cursorContext,
            BlockDegreeUpdater updater,
            MemoryTracker memoryTracker)
            throws IOException {
        DenseStoreUtil.performUpdates(this, nodeId, type, relationshipDirection, cursorContext, updater, memoryTracker);
    }

    @Override
    public DenseRelationshipCursor allocateCursor(CursorContext cursorContext, MemoryTracker memoryTracker) {
        return allocateCursor(cursorContext, memoryTracker, true);
    }

    @Override
    public DenseRelationshipCursor allocateCursor(
            CursorContext cursorContext, MemoryTracker memoryTracker, boolean includesChangesFromThisTransaction) {
        return new MultiRootCursor(
                accessPatternTracer.access(), cursorContext, memoryTracker, includesChangesFromThisTransaction);
    }

    @Override
    public void getRelationships(
            DenseRelationshipCursor cursor,
            long nodeId,
            int type,
            Direction direction,
            long neighbourNodeId,
            boolean excludeLoops,
            boolean readProperties) {
        cursor.initializeGroup(nodeId, type, direction, neighbourNodeId, excludeLoops, readProperties);
    }

    @Override
    public void getRelationship(
            DenseRelationshipCursor cursor,
            long nodeId,
            int type,
            Direction direction,
            long neighbourNodeId,
            long relationshipId,
            boolean readProperties) {
        cursor.initializeSingle(nodeId, type, direction, neighbourNodeId, relationshipId, readProperties);
    }

    @Override
    public DenseRelationshipUpdater newUpdater(CursorContext cursorContext) {
        return new MultiRootUpdater(cursorContext, false);
    }

    /**
     * Splits keep everything on the left, so leaves come out full. A root this updater just created is built as a
     * sorted load, which takes its relationships in ascending key order and refuses a key below the last one or a
     * delete.
     */
    @Override
    public DenseRelationshipUpdater newSortedUpdater(CursorContext cursorContext) {
        return new MultiRootUpdater(cursorContext, true);
    }

    @Override
    public void checkpoint(
            FileFlushEventProvider flushEvent, AsyncBlockAccessor asyncBlockAccessor, CursorContext cursorContext) {
        try (var fileFlushEvent = flushEvent.beginFileFlush()) {
            tree.checkpoint(fileFlushEvent, asyncBlockAccessor, cursorContext);
        }
    }

    @Override
    public long compact(
            FileFlushEventProvider flushEvent, AsyncBlockAccessor asyncBlockAccessor, CursorContext cursorContext)
            throws IOException {
        try (var fileFlushEvent = flushEvent.beginFileFlush()) {
            return tree.compact(fileFlushEvent, asyncBlockAccessor, cursorContext);
        }
    }

    @Override
    public StoreFile storeFile() {
        return storeFile;
    }

    @Override
    public void clearCache() {
        tree.clearCache();
    }

    @Override
    public void shutdown() throws IOException {
        close();
    }

    @Override
    public void close() throws IOException {
        tree.close();
    }

    @Override
    public DenseStoreStats gatherStats(
            ProgressMonitorFactory progressMonitor, int numberOfThreads, long numDenseNodes) {
        return DenseStoreUtil.gatherStats(
                this,
                progressMonitor,
                numberOfThreads,
                numDenseNodes,
                tree.sizeInBytes(),
                getClass().getSimpleName());
    }

    @Override
    public boolean consistencyCheck(
            ReporterFactory reporterFactory,
            CursorContextFactory contextFactory,
            int numThreads,
            ProgressMonitorFactory progressMonitorFactory) {
        return tree.consistencyCheck(reporterFactory, contextFactory, numThreads, progressMonitorFactory);
    }

    non-sealed class MultiRootUpdater implements DenseRelationshipUpdater {
        private final DenseKey key = new DenseKey();
        private final DenseValue value = new DenseValue();
        private final CursorContext cursorContext;
        private final int flags;
        private final boolean sortedLoadForNewRoots;
        private long currentNodeId = -1;
        private long pendingNewRootNodeId = -1;
        private Writer<DenseKey, DenseValue> writer;

        MultiRootUpdater(CursorContext cursorContext, boolean sortedInput) {
            this.cursorContext = cursorContext;
            this.flags = sortedInput ? writerFlags | DataTree.W_SPLIT_KEEP_ALL_LEFT : writerFlags;
            this.sortedLoadForNewRoots = sortedInput && allowSortedLoad;
        }

        @Override
        public void insertRelationship(
                long compactRelationshipId,
                long nodeId,
                int type,
                long otherNodeId,
                boolean outgoing,
                BlockFormatVersion version,
                BlockByteBuffer data,
                boolean propertiesOffloaded) {
            blockLayoutVersion.assertValidVersion(version);
            goToCorrectRoot(nodeId);
            Direction direction = outgoing ? Direction.OUTGOING : Direction.INCOMING;
            key.initialize(nodeId, type, direction, otherNodeId, compactRelationshipId);
            value.initialize(version, data, propertiesOffloaded);
            writer.put(key, value);
        }

        @Override
        public void deleteRelationship(
                long compactRelationshipId, long nodeId, int type, long otherNodeId, boolean outgoing) {
            goToCorrectRoot(nodeId);
            Direction direction = outgoing ? Direction.OUTGOING : Direction.INCOMING;
            key.initialize(nodeId, type, direction, otherNodeId, compactRelationshipId);
            writer.remove(key);
        }

        private void goToCorrectRoot(long nodeId) {
            if (nodeId == currentNodeId) {
                return;
            }

            boolean rootJustCreated = nodeId == pendingNewRootNodeId;
            pendingNewRootNodeId = -1;
            try {
                closeWriter();
                boolean sortedLoad = sortedLoadForNewRoots && rootJustCreated;
                writer = tree.access(nodeIdKey(nodeId))
                        .writer(sortedLoad ? flags | DataTree.W_SORTED_LOAD : flags, cursorContext);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            currentNodeId = nodeId;
        }

        @Override
        public void createDenseNode(long nodeId) throws IOException {
            tree.create(nodeIdKey(nodeId), cursorContext);
            pendingNewRootNodeId = nodeId;
        }

        @Override
        public void deleteDenseNode(long nodeId) throws IOException {
            closeWriter();
            tree.delete(nodeIdKey(nodeId), cursorContext);
            currentNodeId = -1;
        }

        @Override
        public void yield() {}

        @Override
        public void close() throws IOException {
            closeWriter();
        }

        private void closeWriter() throws IOException {
            if (writer != null) {
                writer.close();
                writer = null;
            }
        }
    }

    final class MultiRootCursor extends AbstractDenseRelationshipCursor<DenseKey> {
        private boolean deleted;

        public MultiRootCursor(
                CursorAccessPatternTracer.ThreadAccess access,
                CursorContext cursorContext,
                MemoryTracker memoryTracker,
                boolean includesChangesFromThisTransaction) {
            super(access, cursorContext, memoryTracker, includesChangesFromThisTransaction);
        }

        @Override
        protected RelationshipInfo convertKey(DenseKey denseKey) {
            return new RelationshipInfo(
                    denseKey.typeId, denseKey.direction(), denseKey.neighbourNodeId, denseKey.compactRelationshipId);
        }

        @Override
        protected DenseKey createKey(
                long nodeId, int type, Direction direction, long neighbourNodeId, long compactRelationshipId) {
            return new DenseKey()
                    .initialize(
                            nodeId,
                            AbstractDenseRelationshipCursor.fromType(type),
                            direction,
                            neighbourNodeId,
                            compactRelationshipId);
        }

        @Override
        protected DenseKey createGroupBound(
                long nodeId, int type, int directionBits, long neighbourNodeId, long compactRelationshipId) {
            return new DenseKey()
                    .initializeWithDirectionBits(
                            AbstractDenseRelationshipCursor.fromType(type),
                            directionBits,
                            neighbourNodeId,
                            compactRelationshipId);
        }

        @Override
        protected Seeker<DenseKey, DenseValue> allocateSeeker(CursorContext cursorContext) throws IOException {
            return tree.access(new NodeIdKey()).allocateSeeker(cursorContext);
        }

        @Override
        protected void seek(
                Seeker<DenseKey, DenseValue> seeker, long nodeId, DenseKey from, DenseKey to, boolean readProperties)
                throws IOException {
            tree.access(nodeIdKey(nodeId)).seek(seeker, from, to, readProperties);
        }

        @Override
        protected void initializeSeeker(
                long nodeId,
                Direction direction,
                DenseKey from,
                DenseKey to,
                boolean excludeLoops,
                boolean readProperties) {
            deleted = false;
            try {
                super.initializeSeeker(nodeId, direction, from, to, excludeLoops, readProperties);
            } catch (DataTreeNotFoundException e) {
                // The dense node got deleted concurrently.
                deleted = true;
            }
        }

        @Override
        public boolean next() {
            if (deleted) {
                return false;
            }
            try {
                return super.next();
            } catch (DataTreeNotFoundException e) {
                deleted = true;
                return false;
            }
        }
    }
}
