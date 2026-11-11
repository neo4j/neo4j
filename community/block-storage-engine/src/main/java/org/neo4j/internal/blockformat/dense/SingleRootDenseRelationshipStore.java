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

import static org.neo4j.index.internal.gbptree.StructureWriteLog.structureWriteLog;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.OpenOption;
import java.util.OptionalLong;
import org.eclipse.collections.api.set.ImmutableSet;
import org.neo4j.annotations.documented.ReporterFactory;
import org.neo4j.common.DependencyResolver;
import org.neo4j.configuration.Config;
import org.neo4j.graphdb.Direction;
import org.neo4j.index.internal.gbptree.DataTree;
import org.neo4j.index.internal.gbptree.GBPTree;
import org.neo4j.index.internal.gbptree.MultiRootGBPTree;
import org.neo4j.index.internal.gbptree.RecoveryCleanupWorkCollector;
import org.neo4j.index.internal.gbptree.Seeker;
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
public final class SingleRootDenseRelationshipStore extends LifecycleAdapter implements DenseRelationshipStore {
    private final OneRootDenseLayout layout;
    private final GBPTree<NodeRelationshipKey, DenseValue> tree;
    private final CursorContextFactory contextFactory;
    private final CursorAccessPatternTracer accessPatternTracer;
    private final BlockLayoutVersion blockLayoutVersion;
    private final int writerFlags;
    private final StoreFile storeFile;

    public SingleRootDenseRelationshipStore(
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
            ImmutableSet<OpenOption> openOptions,
            BlockLayoutVersion blockLayoutVersion,
            DependencyResolver databaseDependencies,
            boolean singleThreadedApply) {
        this.contextFactory = contextFactory;
        this.accessPatternTracer = accessPatternTracer;
        this.layout = new OneRootDenseLayout(blockLayoutVersion);
        this.tree = new GBPTree<>(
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
                pageCacheTracer,
                databaseDependencies,
                TreeNodeLayoutFactory.getInstance(),
                structureWriteLog(fileSystem, storeFile, config));
        this.blockLayoutVersion = blockLayoutVersion;
        this.storeFile = storeFile;
        this.writerFlags =
                singleThreadedApply ? DataTree.W_BATCHED_SINGLE_THREADED : DataTree.W_ESCALATING_COORDINATION;
    }

    @Override
    public void visitAllDenseNodes(CursorContext cursorContext, DenseNodeVisitor visitor) {
        // TODO better implementation of this is not possible, review usages and change them to use
        // visitAllRelationships or invent something else
        var low = new NodeRelationshipKey();
        var high = new NodeRelationshipKey();
        layout.initializeAsLowest(low);
        layout.initializeAsHighest(high);
        long previousNodeId = Long.MIN_VALUE;
        try (var seek = tree.seek(low, high, cursorContext)) {
            while (seek.next()) {
                var key = seek.key();
                if (previousNodeId != key.nodeId) {
                    previousNodeId = key.nodeId;
                    if (visitor.visit(previousNodeId)) {
                        return;
                    }
                }
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    public void visitAllRelationships(CursorContext cursorContext, DenseRelationshipVisitor visitor) {
        var low = new NodeRelationshipKey();
        var high = new NodeRelationshipKey();
        layout.initializeAsLowest(low);
        layout.initializeAsHighest(high);
        long previousNodeId = Long.MIN_VALUE;
        try (var seek = tree.seek(low, high, cursorContext)) {
            while (seek.next()) {
                var key = seek.key();
                if (key.nodeId != previousNodeId) {
                    if (visitBeforeAndAfter(visitor, previousNodeId, key.nodeId)) {
                        return;
                    }
                    previousNodeId = key.nodeId;
                }
                long relationshipId = RelationshipId.fromCompact(
                        key.compactRelationshipId,
                        key.nodeId,
                        key.neighbourNodeId,
                        key.typeId,
                        key.direction() != RelationshipDirection.INCOMING);
                if (visitor.visit(
                        relationshipId,
                        key.nodeId,
                        key.typeId,
                        key.neighbourNodeId,
                        key.direction(),
                        seek.value().data,
                        seek.value().propertiesOffloaded,
                        layout.keySize(seek.key()),
                        layout.valueSize(seek.value()))) {
                    return;
                }
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static boolean visitBeforeAndAfter(DenseRelationshipVisitor visitor, long previousNodeId, long newNodeId) {
        if (previousNodeId != Long.MIN_VALUE) {
            if (visitor.visitNodeAfter(previousNodeId)) {
                return true;
            }
        }
        return visitor.visitNodeBefore(newNodeId);
    }

    @Override
    public boolean visitAllRelationships(long nodeId, CursorContext cursorContext, DenseRelationshipVisitor visitor) {
        if (visitor.visitNodeBefore(nodeId)) {
            return true;
        }

        var low = new NodeRelationshipKey().initializeNodeIdOnly(nodeId);
        var high = new NodeRelationshipKey().initializeNodeIdOnly(nodeId + 1);
        try (var seek = tree.seek(low, high, cursorContext)) {
            while (seek.next()) {
                var key = seek.key();
                long relationshipId = RelationshipId.fromCompact(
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
        return OptionalLong.empty();
    }

    @Override
    public boolean prefetchableRoots() {
        return false;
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
        return new SingleRootCursor(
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
        return new SingleRootUpdater(cursorContext);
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

    non-sealed class SingleRootUpdater implements DenseRelationshipUpdater {
        private final NodeRelationshipKey key = new NodeRelationshipKey();
        private final DenseValue value = new DenseValue();
        private final CursorContext cursorContext;
        private Writer<NodeRelationshipKey, DenseValue> writer;

        SingleRootUpdater(CursorContext cursorContext) {
            this.cursorContext = cursorContext;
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
            initializeWriter();
            Direction direction = outgoing ? Direction.OUTGOING : Direction.INCOMING;
            key.initialize(nodeId, type, direction, otherNodeId, compactRelationshipId);
            value.initialize(version, data, propertiesOffloaded);
            writer.put(key, value);
        }

        @Override
        public void deleteRelationship(
                long compactRelationshipId, long nodeId, int type, long otherNodeId, boolean outgoing) {
            initializeWriter();
            Direction direction = outgoing ? Direction.OUTGOING : Direction.INCOMING;
            key.initialize(nodeId, type, direction, otherNodeId, compactRelationshipId);
            writer.remove(key);
        }

        private void initializeWriter() {
            try {
                if (writer == null) {
                    writer = tree.writer(writerFlags, cursorContext);
                }
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }

        @Override
        public void createDenseNode(long nodeId) {
            // no-op
        }

        @Override
        public void deleteDenseNode(long nodeId) {
            // no-op
        }

        @Override
        public void yield() {
            if (writer != null) {
                writer.yield();
            }
        }

        @Override
        public void close() throws IOException {
            if (writer != null) {
                writer.close();
                writer = null;
            }
        }
    }

    final class SingleRootCursor extends AbstractDenseRelationshipCursor<NodeRelationshipKey> {

        public SingleRootCursor(
                CursorAccessPatternTracer.ThreadAccess access,
                CursorContext cursorContext,
                MemoryTracker memoryTracker,
                boolean includesChangesFromThisTransaction) {
            super(access, cursorContext, memoryTracker, includesChangesFromThisTransaction);
        }

        @Override
        protected RelationshipInfo convertKey(NodeRelationshipKey denseKey) {
            return new RelationshipInfo(
                    denseKey.typeId, denseKey.direction(), denseKey.neighbourNodeId, denseKey.compactRelationshipId);
        }

        @Override
        protected NodeRelationshipKey createKey(
                long nodeId, int type, Direction direction, long neighbourNodeId, long compactRelationshipId) {
            return new NodeRelationshipKey()
                    .initialize(
                            nodeId,
                            AbstractDenseRelationshipCursor.fromType(type),
                            direction,
                            neighbourNodeId,
                            compactRelationshipId);
        }

        @Override
        protected NodeRelationshipKey createGroupBound(
                long nodeId, int type, int directionBits, long neighbourNodeId, long compactRelationshipId) {
            return new NodeRelationshipKey()
                    .initializeWithDirectionBits(
                            nodeId,
                            AbstractDenseRelationshipCursor.fromType(type),
                            directionBits,
                            neighbourNodeId,
                            compactRelationshipId);
        }

        @Override
        protected Seeker<NodeRelationshipKey, DenseValue> allocateSeeker(CursorContext cursorContext)
                throws IOException {
            return tree.allocateSeeker(cursorContext);
        }

        @Override
        protected void seek(
                Seeker<NodeRelationshipKey, DenseValue> seeker,
                long nodeId,
                NodeRelationshipKey from,
                NodeRelationshipKey to,
                boolean readProperties)
                throws IOException {
            tree.seek(seeker, from, to, readProperties);
        }
    }
}
