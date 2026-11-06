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
import static org.neo4j.index.internal.gbptree.MultiRootGBPTree.NO_MONITOR;
import static org.neo4j.index.internal.gbptree.StructureWriteLog.structureWriteLog;
import static org.neo4j.internal.blockformat.BlockByteBuffer.copyBuffer;
import static org.neo4j.io.ByteUnit.kibiBytes;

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
import org.neo4j.function.ThrowingFunction;
import org.neo4j.index.internal.gbptree.MultiRootGBPTree;
import org.neo4j.index.internal.gbptree.RecoveryCleanupWorkCollector;
import org.neo4j.index.internal.gbptree.RootLayerConfiguration;
import org.neo4j.index.internal.gbptree.Seeker;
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

public final class MultiRootHugeEntityStore extends LifecycleAdapter implements HugeEntityStore {
    private final HugeEntityDataLayout layout;
    private final MultiRootGBPTree<HugeEntityRootKey, HugeEntityDataKey, HugeEntityValue> tree;
    private final StoreFile storeFile;
    private final BigPropertyValueStore bigPropertyValueStore;
    private final VectorStoreHolder vectorStores;

    public MultiRootHugeEntityStore(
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
        this.layout = new HugeEntityDataLayout(blockLayoutVersion);
        this.tree = new MultiRootGBPTree<>(
                pageCache,
                fs,
                storeFile,
                layout,
                NO_MONITOR,
                NO_HEADER_READER,
                recoveryCleanupWorkCollector,
                readOnly,
                openOptions,
                databaseName,
                "HugeEntityStore",
                contextFactory,
                RootLayerConfiguration.multipleRoots(new HugeEntityRootLayout(), (int) kibiBytes(1)),
                cacheTracer,
                databaseDependencies,
                TreeNodeLayoutFactory.getInstance(),
                structureWriteLog(fs, storeFile, config),
                false);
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

        var from = new HugeEntityDataKey();
        var to = new HugeEntityDataKey();
        initializeKeysFromSelection(selection, from, to);

        try (var seek = tree.access(new HugeEntityRootKey(propertiesEntityTypeByte(entityType), entityId))
                .seek(from, to, cursorContext)) {
            var keys = IntLists.mutable.empty();
            var values = new FastList<Value>();
            var rawValues = includeRawValues ? new FastList<BlockByteBuffer>() : null;
            while (seek.next()) {
                var key = seek.key().key;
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
        var from = new HugeEntityDataKey();
        var to = new HugeEntityDataKey();
        initializeKeysFromSelection(selection, from, to);

        try (var seek = tree.access(new HugeEntityRootKey(propertiesEntityTypeByte(entityType), entityId))
                .seek(from, to, cursorContext)) {
            var keys = IntLists.mutable.empty();
            var versions = new FastList<BlockFormatVersion>();
            while (seek.next()) {
                var key = seek.key().key;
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
        var from = new HugeEntityDataKey();
        layout.initializeAsLowest(from);
        var to = new HugeEntityDataKey();
        layout.initializeAsHighest(to);
        try (var seek = tree.access(new HugeEntityRootKey(propertiesEntityTypeByte(entityType), entityId))
                .seek(from, to, cursorContext)) {
            return seek.next();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    public void createHugeProperties(long entityId, EntityType entityType, CursorContext cursorContext)
            throws IOException {
        tree.create(new HugeEntityRootKey(propertiesEntityTypeByte(entityType), entityId), cursorContext);
    }

    @Override
    public void deleteHugeProperties(long entityId, EntityType entityType, CursorContext cursorContext)
            throws IOException {
        tree.delete(new HugeEntityRootKey(propertiesEntityTypeByte(entityType), entityId), cursorContext);
    }

    @Override
    public HugeStoreUpdater updater(BlockFormatVersion version, CursorContext cursorContext) {
        return new MultiRootUpdater(version, cursorContext);
    }

    @Override
    public void createHugeNodeLabels(long entityId, CursorContext cursorContext) throws IOException {
        tree.create(new HugeEntityRootKey(HugeEntityRootKey.TYPE_NODE_LABELS, entityId), cursorContext);
    }

    @Override
    public void deleteHugeNodeLabels(long entityId, CursorContext cursorContext) throws IOException {
        tree.delete(new HugeEntityRootKey(HugeEntityRootKey.TYPE_NODE_LABELS, entityId), cursorContext);
    }

    @Override
    public int[] readNodeLabels(long nodeId, CursorContext cursorContext) {
        return readLabelData(nodeId, cursorContext, seek -> {
            var result = IntLists.mutable.empty();
            while (seek.next()) {
                result.add(seek.key().key);
            }
            return result.toArray();
        });
    }

    @Override
    public boolean hasNodeLabel(long nodeId, int label, CursorContext cursorContext) {
        var key = new HugeEntityDataKey(label);
        return readLabelData(nodeId, key, key, cursorContext, Seeker::next);
    }

    @Override
    public boolean hasNodeLabels(long nodeId, CursorContext cursorContext) {
        return readLabelData(nodeId, cursorContext, Seeker::next);
    }

    private <T> T readLabelData(
            long nodeId,
            CursorContext cursorContext,
            ThrowingFunction<Seeker<HugeEntityDataKey, HugeEntityValue>, T, IOException> reader) {
        var from = new HugeEntityDataKey();
        var to = new HugeEntityDataKey();
        layout.initializeAsLowest(from);
        layout.initializeAsHighest(to);
        return readLabelData(nodeId, from, to, cursorContext, reader);
    }

    private <T> T readLabelData(
            long nodeId,
            HugeEntityDataKey from,
            HugeEntityDataKey to,
            CursorContext cursorContext,
            ThrowingFunction<Seeker<HugeEntityDataKey, HugeEntityValue>, T, IOException> reader) {
        try {
            try (var seek = tree.access(new HugeEntityRootKey(HugeEntityRootKey.TYPE_NODE_LABELS, nodeId))
                    .seek(from, to, cursorContext)) {
                return reader.apply(seek);
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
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
        tree.visitAllRoots(cursorContext, root -> {
            switch (root.type) {
                case HugeEntityRootKey.TYPE_NODE_LABELS -> visitor.nodeLabels(root.entityId);
                case HugeEntityRootKey.TYPE_NODE_PROPERTIES -> visitor.nodeProperties(root.entityId);
                case HugeEntityRootKey.TYPE_RELATIONSHIP_PROPERTIES -> visitor.relationshipProperties(root.entityId);
                default -> throw new IllegalArgumentException("Unknown root type " + root.type);
            }
            return false;
        });
    }

    @Override
    public void shutdown() throws Exception {
        close();
    }

    @Override
    public void close() throws IOException {
        tree.close();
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

    static byte propertiesEntityTypeByte(EntityType entityType) {
        return switch (entityType) {
            case NODE -> HugeEntityRootKey.TYPE_NODE_PROPERTIES;
            case RELATIONSHIP -> HugeEntityRootKey.TYPE_RELATIONSHIP_PROPERTIES;
        };
    }

    private static void initializeKeysFromSelection(
            PropertySelection selection, HugeEntityDataKey from, HugeEntityDataKey to) {
        from.key = selection.lowestKey();
        to.key = selection.highestKey() + 1;
    }

    public class MultiRootUpdater implements HugeStoreUpdater {
        private final CursorContext cursorContext;
        private final HugeEntityDataKey writerKey = new HugeEntityDataKey();
        private final HugeEntityValue writerValue = new HugeEntityValue();
        private Writer<HugeEntityDataKey, HugeEntityValue> writer;
        private boolean currentIsProperties;
        private long currentEntityId = -1;
        private EntityType currentEntityType;

        MultiRootUpdater(BlockFormatVersion version, CursorContext cursorContext) {
            this.cursorContext = cursorContext;
            writerValue.version = version;
        }

        @Override
        public void setProperty(long entityId, EntityType entityType, int key, BlockByteBuffer value)
                throws IOException {
            placeWriterAt(entityId, entityType, true);
            writerValue.data = value;
            writer.put(key(key), writerValue);
        }

        @Override
        public void removeProperty(long entityId, EntityType entityType, int key) throws IOException {
            placeWriterAt(entityId, entityType, true);
            writer.remove(key(key));
        }

        @Override
        public void addNodeLabel(long nodeId, int label) throws IOException {
            placeWriterAt(nodeId, EntityType.NODE, false);
            writerValue.data = null;
            writer.put(key(label), writerValue);
        }

        @Override
        public void removeNodeLabel(long nodeId, int label) throws IOException {
            placeWriterAt(nodeId, EntityType.NODE, false);
            writer.remove(key(label));
        }

        private HugeEntityDataKey key(int key) {
            writerKey.key = key;
            return writerKey;
        }

        private void placeWriterAt(long entityId, EntityType entityType, boolean isProperties) throws IOException {
            if (currentEntityId != entityId || currentEntityType != entityType || currentIsProperties != isProperties) {
                if (writer != null) {
                    writer.close();
                }
                var rootKey = isProperties ? propertiesEntityTypeByte(entityType) : HugeEntityRootKey.TYPE_NODE_LABELS;
                writer = tree.access(new HugeEntityRootKey(rootKey, entityId)).writer(cursorContext);
                currentEntityId = entityId;
                currentEntityType = entityType;
                currentIsProperties = isProperties;
            }
        }

        @Override
        public void close() throws IOException {
            if (writer != null) {
                writer.close();
            }
        }
    }
}
