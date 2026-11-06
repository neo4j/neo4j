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
package org.neo4j.internal.blockformat.huge;

import static org.neo4j.index.internal.gbptree.MultiRootGBPTree.NO_HEADER_READER;
import static org.neo4j.index.internal.gbptree.StructureWriteLog.structureWriteLog;
import static org.neo4j.internal.blockformat.BlockByteBuffer.copyBuffer;
import static org.neo4j.internal.blockformat.huge.HugeEntityKey.TYPE_NODE_LABELS;
import static org.neo4j.internal.blockformat.huge.HugeEntityKey.TYPE_NODE_PROPERTIES;
import static org.neo4j.internal.blockformat.huge.HugeEntityKey.TYPE_RELATIONSHIP_PROPERTIES;
import static org.neo4j.internal.blockformat.huge.MultiRootHugeEntityStore.propertiesEntityTypeByte;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.OpenOption;
import org.eclipse.collections.api.factory.primitive.IntLists;
import org.eclipse.collections.api.set.ImmutableSet;
import org.eclipse.collections.impl.list.mutable.FastList;
import org.neo4j.annotations.documented.ReporterFactory;
import org.neo4j.common.DependencyResolver;
import org.neo4j.common.EntityType;
import org.neo4j.configuration.Config;
import org.neo4j.index.internal.gbptree.GBPTree;
import org.neo4j.index.internal.gbptree.MultiRootGBPTree;
import org.neo4j.index.internal.gbptree.RecoveryCleanupWorkCollector;
import org.neo4j.index.internal.gbptree.TreeNodeLayoutFactory;
import org.neo4j.index.internal.gbptree.Writer;
import org.neo4j.internal.blockformat.BigPropertyValueStore;
import org.neo4j.internal.blockformat.BlockByteBuffer;
import org.neo4j.internal.blockformat.BlockFormatVersion;
import org.neo4j.internal.blockformat.BlockLayoutVersion;
import org.neo4j.internal.blockformat.PropertyValueFormat;
import org.neo4j.internal.blockformat.TrackedReusableBlockByteBuffer;
import org.neo4j.internal.blockformat.VectorStoreHolder;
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
import org.neo4j.storageengine.api.PropertySelection;
import org.neo4j.storageengine.api.cursor.StoreCursors;
import org.neo4j.util.VisibleForTesting;
import org.neo4j.values.storable.Value;
import org.neo4j.values.storable.Values;

/**
 * Single-root GBPTree implementation of {@link HugeEntityStore}, intended for multiversion (MVCC) databases.
 * All entities (node properties, relationship properties, node labels) share one tree root, using a composite key
 * of (type, entityId, propertyKey)
 */
public final class SingleRootHugeEntityStore extends LifecycleAdapter implements HugeEntityStore {
    private final SingleRootHugeEntityLayout layout;
    private final GBPTree<HugeEntityKey, HugeEntityValue> tree;
    private final StoreFile storeFile;
    private final BigPropertyValueStore bigPropertyValueStore;
    private final VectorStoreHolder vectorStores;
    private final BlockLayoutVersion blockLayoutVersion;

    public SingleRootHugeEntityStore(
            PageCache pageCache,
            FileSystemAbstraction fs,
            StoreFile storeFile,
            RecoveryCleanupWorkCollector recoveryCleanupWorkCollector,
            boolean readOnly,
            CursorContextFactory contextFactory,
            PageCacheTracer cacheTracer,
            Config config,
            String databaseName,
            BigPropertyValueStore bigPropertyValueStore,
            VectorStoreHolder vectorStores,
            ImmutableSet<OpenOption> openOptions,
            BlockLayoutVersion blockLayoutVersion,
            DependencyResolver databaseDependencies) {
        this.storeFile = storeFile;
        this.bigPropertyValueStore = bigPropertyValueStore;
        this.vectorStores = vectorStores;
        this.blockLayoutVersion = blockLayoutVersion;
        this.layout = new SingleRootHugeEntityLayout(blockLayoutVersion);
        this.tree = new GBPTree<>(
                pageCache,
                fs,
                storeFile,
                layout,
                MultiRootGBPTree.NO_MONITOR,
                NO_HEADER_READER,
                recoveryCleanupWorkCollector,
                readOnly,
                openOptions,
                databaseName,
                "HugeEntityStore S",
                contextFactory,
                cacheTracer,
                databaseDependencies,
                TreeNodeLayoutFactory.getInstance(),
                structureWriteLog(fs, storeFile, config));
    }

    @Override
    public HugeProperties readProperties(
            long entityId,
            EntityType entityType,
            PropertySelection selection,
            StoreCursors storeCursors,
            CursorContext cursorContext,
            boolean includeRawValues,
            TrackedReusableBlockByteBuffer reusedBigValueBuffer) {
        if (selection.isEmpty()) {
            return EMPTY_PROPERTIES;
        }

        byte type = propertiesEntityTypeByte(entityType);
        var from = new HugeEntityKey(type, entityId, selection.lowestKey());
        var to = new HugeEntityKey(type, entityId, selection.highestKey() + 1);

        try (var seek = tree.seek(from, to, cursorContext)) {
            var keys = IntLists.mutable.empty();
            var values = new FastList<Value>();
            var rawValues = includeRawValues ? new FastList<BlockByteBuffer>() : null;
            while (seek.next()) {
                var key = seek.key().elementKey;
                if (selection.test(key)) {
                    keys.add(key);
                    var buffer = seek.value().data;
                    if (selection.includeValue(key)) {
                        values.add(PropertyValueFormat.read(
                                buffer, bigPropertyValueStore, vectorStores, storeCursors, reusedBigValueBuffer));
                    } else {
                        values.add(Values.NO_VALUE);
                    }
                    if (includeRawValues) {
                        rawValues.add(copyBuffer(buffer));
                    }
                }
            }
            return new HugeProperties(
                    keys.toArray(),
                    values.toArray(Value[]::new),
                    includeRawValues ? rawValues.toArray(BlockByteBuffer[]::new) : null);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    @VisibleForTesting
    public HugeVersions readVersions(
            long entityId, EntityType entityType, PropertySelection selection, CursorContext cursorContext) {
        byte type = propertiesEntityTypeByte(entityType);
        var from = new HugeEntityKey(type, entityId, selection.lowestKey());
        var to = new HugeEntityKey(type, entityId, selection.highestKey() + 1);

        try (var seek = tree.seek(from, to, cursorContext)) {
            var keys = IntLists.mutable.empty();
            var versions = new FastList<BlockFormatVersion>();
            while (seek.next()) {
                var key = seek.key().elementKey;
                if (selection.test(key)) {
                    keys.add(key);
                    versions.add(seek.value().version);
                }
            }
            return new HugeVersions(keys.toArray(), versions.toArray(BlockFormatVersion[]::new));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    public boolean hasProperties(long entityId, EntityType entityType, CursorContext cursorContext) {
        return hasEntries(entityId, cursorContext, propertiesEntityTypeByte(entityType));
    }

    private boolean hasEntries(long entityId, CursorContext cursorContext, byte type) {
        var from = new HugeEntityKey(type, entityId, 0);
        @SuppressWarnings("NumericOverflow")
        var to = new HugeEntityKey(type, entityId, Integer.MAX_VALUE + 1);
        try (var seek = tree.seek(from, to, cursorContext)) {
            return seek.next();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    public void createHugeProperties(long entityId, EntityType entityType, CursorContext cursorContext) {}

    @Override
    public void deleteHugeProperties(long entityId, EntityType entityType, CursorContext cursorContext) {}

    @Override
    public HugeStoreUpdater updater(BlockFormatVersion version, CursorContext cursorContext) {
        return new SingleRootUpdater(version, cursorContext);
    }

    @Override
    public void createHugeNodeLabels(long entityId, CursorContext cursorContext) {}

    @Override
    public void deleteHugeNodeLabels(long entityId, CursorContext cursorContext) {}

    @Override
    public int[] readNodeLabels(long nodeId, CursorContext cursorContext) {
        var from = new HugeEntityKey(TYPE_NODE_LABELS, nodeId, 0);
        @SuppressWarnings("NumericOverflow")
        var to = new HugeEntityKey(TYPE_NODE_LABELS, nodeId, Integer.MAX_VALUE + 1);
        try (var seek = tree.seek(from, to, cursorContext)) {
            var result = IntLists.mutable.empty();
            while (seek.next()) {
                result.add(seek.key().elementKey);
            }
            return result.toArray();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    public boolean hasNodeLabel(long nodeId, int label, CursorContext cursorContext) {
        var key = new HugeEntityKey(TYPE_NODE_LABELS, nodeId, label);
        try (var seek = tree.seek(key, key, cursorContext)) {
            return seek.next();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    public boolean hasNodeLabels(long nodeId, CursorContext cursorContext) {
        return hasEntries(nodeId, cursorContext, HugeEntityKey.TYPE_NODE_LABELS);
    }

    @Override
    public boolean consistencyCheck(
            ReporterFactory reporterFactory,
            CursorContextFactory contextFactory,
            int numThreads,
            ProgressMonitorFactory progressMonitorFactory) {
        return tree.consistencyCheck(reporterFactory, contextFactory, numThreads, progressMonitorFactory);
    }

    @Override
    public void visitEntities(CursorContext cursorContext, HugeEntityVisitor visitor) throws IOException {
        var low = new HugeEntityKey();
        var high = new HugeEntityKey();
        layout.initializeAsLowest(low);
        layout.initializeAsHighest(high);
        byte previousType = -1;
        long previousEntityId = Long.MIN_VALUE;
        try (var seek = tree.seek(low, high, cursorContext)) {
            while (seek.next()) {
                var key = seek.key();
                if (key.type != previousType || key.entityId != previousEntityId) {
                    previousType = key.type;
                    previousEntityId = key.entityId;
                    switch (key.type) {
                        case TYPE_NODE_LABELS -> visitor.nodeLabels(key.entityId);
                        case TYPE_NODE_PROPERTIES -> visitor.nodeProperties(key.entityId);
                        case TYPE_RELATIONSHIP_PROPERTIES -> visitor.relationshipProperties(key.entityId);
                        default -> throw new IllegalArgumentException("Unknown entry type " + key.type);
                    }
                }
            }
        }
    }

    @Override
    public void checkpoint(
            FileFlushEventProvider event, AsyncBlockAccessor asyncBlockAccessor, CursorContext cursorContext) {
        try (var fileEvent = event.beginFileFlush()) {
            tree.checkpoint(fileEvent, asyncBlockAccessor, cursorContext);
        }
    }

    @Override
    public long compact(
            FileFlushEventProvider event, AsyncBlockAccessor asyncBlockAccessor, CursorContext cursorContext)
            throws IOException {
        try (var fileEvent = event.beginFileFlush()) {
            return tree.compact(fileEvent, asyncBlockAccessor, cursorContext);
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
    public void shutdown() throws Exception {
        close();
    }

    @Override
    public void close() throws IOException {
        tree.close();
    }

    private class SingleRootUpdater implements HugeStoreUpdater {
        private final BlockFormatVersion version;
        private final CursorContext cursorContext;
        private Writer<HugeEntityKey, HugeEntityValue> writer;

        SingleRootUpdater(BlockFormatVersion version, CursorContext cursorContext) {
            this.version = version;
            this.cursorContext = cursorContext;
        }

        @Override
        public void setProperty(long entityId, EntityType entityType, int key, BlockByteBuffer value)
                throws IOException {
            blockLayoutVersion.assertValidVersion(version);
            initializeWriter();
            writer.put(
                    new HugeEntityKey(propertiesEntityTypeByte(entityType), entityId, key),
                    new HugeEntityValue(version, value));
        }

        @Override
        public void removeProperty(long entityId, EntityType entityType, int key) throws IOException {
            initializeWriter();
            writer.remove(new HugeEntityKey(propertiesEntityTypeByte(entityType), entityId, key));
        }

        @Override
        public void addNodeLabel(long nodeId, int label) throws IOException {
            blockLayoutVersion.assertValidVersion(version);
            initializeWriter();
            writer.put(new HugeEntityKey(TYPE_NODE_LABELS, nodeId, label), new HugeEntityValue(version, null));
        }

        @Override
        public void removeNodeLabel(long nodeId, int label) throws IOException {
            initializeWriter();
            writer.remove(new HugeEntityKey(TYPE_NODE_LABELS, nodeId, label));
        }

        private void initializeWriter() throws IOException {
            if (writer == null) {
                writer = tree.writer(0, cursorContext);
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
}
