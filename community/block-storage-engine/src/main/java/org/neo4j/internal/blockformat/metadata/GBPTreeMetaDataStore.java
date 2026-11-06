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
package org.neo4j.internal.blockformat.metadata;

import static org.eclipse.collections.impl.factory.Sets.immutable;
import static org.neo4j.index.internal.gbptree.GBPTree.NO_HEADER_READER;
import static org.neo4j.index.internal.gbptree.RecoveryCleanupWorkCollector.immediate;
import static org.neo4j.io.async.AsyncBlockAccessor.EMPTY_ASYNC_BLOCK_ACCESSOR;
import static org.neo4j.storageengine.api.StoreIdSerialization.MAX_STORE_ID_LENGTH;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.OpenOption;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.UUID;
import java.util.function.Supplier;
import org.eclipse.collections.api.set.ImmutableSet;
import org.neo4j.annotations.documented.ReporterFactory;
import org.neo4j.common.DependencyResolver;
import org.neo4j.index.internal.gbptree.GBPTree;
import org.neo4j.index.internal.gbptree.Layout;
import org.neo4j.index.internal.gbptree.MultiRootGBPTree;
import org.neo4j.index.internal.gbptree.Writer;
import org.neo4j.internal.blockformat.BlockByteBuffer;
import org.neo4j.internal.helpers.progress.ProgressMonitorFactory;
import org.neo4j.io.async.AsyncBlockAccessor;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.io.pagecache.PageCacheOpenOptions;
import org.neo4j.io.pagecache.PageCursor;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.io.pagecache.context.CursorContextFactory;
import org.neo4j.io.pagecache.impl.muninn.StoreFile;
import org.neo4j.io.pagecache.tracing.DatabaseFlushEvent;
import org.neo4j.io.pagecache.tracing.FileFlushEvent;
import org.neo4j.io.pagecache.tracing.FileFlushEvent.FileFlushEventProvider;
import org.neo4j.io.pagecache.tracing.PageCacheTracer;
import org.neo4j.kernel.impl.index.schema.ConsistencyCheckable;
import org.neo4j.storageengine.CheckpointableStore;
import org.neo4j.storageengine.StoreIds;
import org.neo4j.storageengine.api.ExternalStoreId;
import org.neo4j.storageengine.api.MetadataProvider;
import org.neo4j.storageengine.api.StoreId;
import org.neo4j.storageengine.api.StoreIdSerialization;

public class GBPTreeMetaDataStore implements MetadataProvider, ConsistencyCheckable, CheckpointableStore {
    public static final OnCreationHook EMPTY_CREATION_HOOK = metaDataStore -> {};
    private static final ImmutableSet<OpenOption> FORBIDDEN_OPTIONS =
            immutable.of(PageCacheOpenOptions.MULTI_VERSIONED);

    private static final byte ID_STORE_ID = 0;
    private static final byte ID_EXTERNAL_STORE_UUID = 1;
    private static final byte ID_DATABASE_ID = 2;
    private static final byte ID_X1_NODE_RECORD_UNIT_SIZE = 3;
    private static final byte ID_X1_RELATIONSHIP_RECORD_UNIT_SIZE = 4;
    private static final byte ID_XD_NODE_RECORD_UNIT_SIZE = 5;
    private static final byte ID_XD_RELATIONSHIP_RECORD_UNIT_SIZE = 6;
    private static final byte ID_STORE_SEGMENT_SIZE = 7;
    private static final byte RESERVED_IDS_MAX = 20;

    private final GBPTree<MDKey, MDValue> tree;
    private final MDLayout layout;
    private final StoreFile storeFile;
    private final boolean readOnly;
    private final CursorContextFactory contextFactory;
    private final PageCacheTracer pageCacheTracer;
    private final boolean standalone;
    private final ByteOrder byteOrder;
    private final boolean initialized;

    private volatile ExternalStoreId externalStoreId;
    private volatile UUID databaseId;
    private volatile StoreId storeId;

    /**
     * @param onCreation invoked if the meta-data store is created as part of invoking this constructor.
     * When invoked the store is in a state where any modifications to it can be made and those modifications
     * will be check-pointed afterward.
     */
    public GBPTreeMetaDataStore(
            String databaseName,
            PageCache pageCache,
            FileSystemAbstraction fileSystem,
            StoreFile storeFile,
            boolean readOnly,
            CursorContextFactory contextFactory,
            PageCacheTracer pageCacheTracer,
            ImmutableSet<OpenOption> openOptions,
            boolean standalone,
            DependencyResolver databaseDependencies,
            Supplier<StoreIds> storeIdGenerationOnCreation,
            OnCreationHook onCreation,
            MultiRootGBPTree.Monitor treeMonitor) {
        this.storeFile = storeFile;
        this.readOnly = readOnly;
        this.contextFactory = contextFactory;
        this.pageCacheTracer = pageCacheTracer;
        this.standalone = standalone;
        this.byteOrder =
                openOptions.contains(PageCacheOpenOptions.BIG_ENDIAN) ? ByteOrder.BIG_ENDIAN : ByteOrder.LITTLE_ENDIAN;
        layout = new MDLayout();
        tree = new GBPTree<>(
                pageCache,
                fileSystem,
                storeFile,
                layout,
                treeMonitor,
                NO_HEADER_READER,
                immediate(),
                readOnly,
                buildOptions(openOptions),
                databaseName,
                "Meta-data store",
                contextFactory,
                pageCacheTracer,
                databaseDependencies);
        try (var cursorContext = contextFactory.create("Open meta data store")) {
            initialize(cursorContext, storeIdGenerationOnCreation, onCreation);
            initialized = true;
        } catch (Throwable t) {
            try {
                tree.close();
            } catch (Throwable e) {
                t.addSuppressed(e);
            }
            throw t;
        }
    }

    private void initialize(
            CursorContext cursorContext, Supplier<StoreIds> storeIdGenerationOnCreation, OnCreationHook onCreation) {
        try {
            if (isInitialized(cursorContext)) {
                storeId = StoreIdSerialization.deserializeWithFixedSize(
                        ByteBuffer.wrap(readValue(ID_STORE_ID, cursorContext).orElseThrow().data)
                                .order(byteOrder));
                externalStoreId = new ExternalStoreId(
                        asUuid(readValue(ID_EXTERNAL_STORE_UUID, cursorContext).orElseThrow()));
                var databaseUuidValue = readValue(ID_DATABASE_ID, cursorContext).orElse(null);
                databaseId = databaseUuidValue != null ? asUuid(databaseUuidValue) : null;
            } else {
                onCreation.onCreation(this);
                StoreIds storeIds = storeIdGenerationOnCreation.get();
                regenerateMetadata(
                        storeIds.storeId(), storeIds.externalStoreId().id(), cursorContext);
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static ImmutableSet<OpenOption> buildOptions(ImmutableSet<OpenOption> openOptions) {
        return openOptions.newWithoutAll(FORBIDDEN_OPTIONS);
    }

    @Override
    public void regenerateMetadata(StoreId storeId, UUID externalStoreUUID, CursorContext cursorContext) {
        this.storeId = storeId;
        this.externalStoreId = new ExternalStoreId(externalStoreUUID);
        try (var writer = tree.writer(cursorContext)) {
            writeValue(writer, ID_STORE_ID, storeIdAsValue());
            writeValue(writer, ID_EXTERNAL_STORE_UUID, uuidAsValue(externalStoreId.id()));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        checkpoint(DatabaseFlushEvent.NULL, EMPTY_ASYNC_BLOCK_ACCESSOR, cursorContext);
    }

    public void writeCustomField(byte key, byte[] value) {
        if (key <= RESERVED_IDS_MAX) {
            throw new IllegalArgumentException("Custom key " + key + " needs to be greater than " + RESERVED_IDS_MAX);
        }
        try (var cursorContext = contextFactory.create("Write custom field")) {
            try (var writer = tree.writer(cursorContext)) {
                writeValue(writer, key, layout.newValue(value));
            }

            // Don't checkpoint the tree if this is done during initialization of this store,
            // which ends in a checkpoint anyway.
            if (initialized) {
                checkpoint(pageCacheTracer, EMPTY_ASYNC_BLOCK_ACCESSOR, cursorContext);
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    public Optional<byte[]> getCustomField(byte key) {
        if (key <= RESERVED_IDS_MAX) {
            throw new IllegalArgumentException("Custom key " + key + " needs to be greater than " + RESERVED_IDS_MAX);
        }
        try (var cursorContext = contextFactory.create("Read custom field")) {
            return readValue(key, cursorContext).map(v -> v.data);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private void writeCoreFields(CursorContext cursorContext) {
        try (var writer = tree.writer(cursorContext)) {
            writeValue(writer, ID_STORE_ID, storeIdAsValue());
            writeValue(writer, ID_EXTERNAL_STORE_UUID, uuidAsValue(externalStoreId.id()));
            if (databaseId != null) {
                writeValue(writer, ID_DATABASE_ID, uuidAsValue(databaseId));
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private MDValue storeIdAsValue() throws IOException {
        var storeIdBuffer = ByteBuffer.wrap(new byte[MAX_STORE_ID_LENGTH]).order(byteOrder);
        StoreIdSerialization.serializeWithFixedSize(storeId, storeIdBuffer);
        storeIdBuffer.flip();
        return layout.newValue(storeIdBuffer.array());
    }

    private MDValue uuidAsValue(UUID uuid) {
        var buffer = ByteBuffer.wrap(new byte[Long.BYTES * 2]).order(byteOrder);
        buffer.putLong(uuid.getMostSignificantBits()).putLong(uuid.getLeastSignificantBits());
        return layout.newValue(buffer.array());
    }

    private UUID asUuid(MDValue value) {
        var buffer = ByteBuffer.wrap(value.data).order(byteOrder);
        return new UUID(buffer.getLong(), buffer.getLong());
    }

    private void writeValue(Writer<MDKey, MDValue> writer, byte id, MDValue value) {
        writer.put(layout.newKey().set(id), value);
    }

    private void writeValue(byte id, MDValue value) throws IOException {
        try (var cursorContext = contextFactory.create("Write value");
                var writer = tree.writer(cursorContext)) {
            writeValue(writer, id, value);
        }
    }

    private void writeValueUnchecked(byte id, MDValue value) {
        try {
            writeValue(id, value);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private Optional<MDValue> readValueUnchecked(byte id) {
        try {
            return readValue(id);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private Optional<MDValue> readValue(byte id) throws IOException {
        try (var cursorContext = contextFactory.create("Read value")) {
            return readValue(id, cursorContext);
        }
    }

    private Optional<MDValue> readValue(byte id, CursorContext cursorContext) throws IOException {
        var key = layout.newKey().set(id);
        try (var seek = tree.seek(key, key, cursorContext)) {
            return seek.next() ? Optional.of(seek.value()) : Optional.empty();
        }
    }

    private boolean isInitialized(CursorContext cursorContext) throws IOException {
        var key = new MDKey().set(ID_STORE_ID);
        try (var seek = tree.seek(key, key, cursorContext)) {
            return seek.next();
        }
    }

    @Override
    public StoreId getStoreId() {
        return storeId;
    }

    @Override
    public ExternalStoreId getExternalStoreId() {
        return externalStoreId;
    }

    @Override
    public void setDatabaseIdUuid(UUID uuid, CursorContext cursorContext) {
        this.databaseId = uuid;
        try (var writer = tree.writer(cursorContext)) {
            writeValue(writer, ID_DATABASE_ID, uuidAsValue(databaseId));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        checkpoint(DatabaseFlushEvent.NULL, EMPTY_ASYNC_BLOCK_ACCESSOR, cursorContext);
    }

    @Override
    public Optional<UUID> getDatabaseIdUuid(CursorContext cursorTracer) {
        return Optional.ofNullable(databaseId);
    }

    @Override
    public void checkpoint(
            FileFlushEventProvider flushEvent, AsyncBlockAccessor asyncBlockAccessor, CursorContext cursorContext) {
        try (FileFlushEvent fileFlushEvent = flushEvent.beginFileFlush()) {
            tree.checkpoint(fileFlushEvent, asyncBlockAccessor, cursorContext);
        }
    }

    @Override
    public StoreFile storeFile() {
        return storeFile;
    }

    @Override
    public void close() throws IOException {
        if (standalone && !readOnly) {
            try (var cursorContext = contextFactory.create("Auto checkpoint on close")) {
                checkpoint(pageCacheTracer, EMPTY_ASYNC_BLOCK_ACCESSOR, cursorContext);
            }
        }
        tree.close();
    }

    public void setX1NodeRecordUnitSize(int x1NodeRecordUnitSize) {
        writeValueUnchecked(ID_X1_NODE_RECORD_UNIT_SIZE, new MDValue().set(intToByteArray(x1NodeRecordUnitSize)));
    }

    public OptionalInt getX1NodeRecordUnitSize() {
        return readValueUnchecked(ID_X1_NODE_RECORD_UNIT_SIZE).stream()
                .mapToInt(v -> byteArrayToInt(v.data))
                .findFirst();
    }

    public void setX1RelationshipRecordUnitSize(int x1RelationshipRecordUnitSize) {
        writeValueUnchecked(
                ID_X1_RELATIONSHIP_RECORD_UNIT_SIZE, new MDValue().set(intToByteArray(x1RelationshipRecordUnitSize)));
    }

    public OptionalInt getX1RelationshipRecordUnitSize() {
        return readValueUnchecked(ID_X1_RELATIONSHIP_RECORD_UNIT_SIZE).stream()
                .mapToInt(v -> byteArrayToInt(v.data))
                .findFirst();
    }

    public void setXdNodeRecordUnitSize(int xdNodeRecordUnitSize) {
        writeValueUnchecked(ID_XD_NODE_RECORD_UNIT_SIZE, new MDValue().set(intToByteArray(xdNodeRecordUnitSize)));
    }

    public OptionalInt getXdNodeRecordUnitSize() {
        return readValueUnchecked(ID_XD_NODE_RECORD_UNIT_SIZE).stream()
                .mapToInt(v -> byteArrayToInt(v.data))
                .findFirst();
    }

    public void setXdRelationshipRecordUnitSize(int xdRelationshipRecordUnitSize) {
        writeValueUnchecked(
                ID_XD_RELATIONSHIP_RECORD_UNIT_SIZE, new MDValue().set(intToByteArray(xdRelationshipRecordUnitSize)));
    }

    public OptionalInt getXdRelationshipRecordUnitSize() {
        return readValueUnchecked(ID_XD_RELATIONSHIP_RECORD_UNIT_SIZE).stream()
                .mapToInt(v -> byteArrayToInt(v.data))
                .findFirst();
    }

    public void setStoreSegmentSize(long storeSegmentSize) {
        writeValueUnchecked(ID_STORE_SEGMENT_SIZE, new MDValue().set(longToByteArray(storeSegmentSize)));
    }

    public OptionalLong getStoreSegmentSize() {
        return readValueUnchecked(ID_STORE_SEGMENT_SIZE).stream()
                .mapToLong(v -> byteArrayToLong(v.data))
                .findFirst();
    }

    public static byte[] intToByteArray(int value) {
        byte[] bytes = new byte[Integer.BYTES];
        BlockByteBuffer.wrap(bytes).putInt(value);
        return bytes;
    }

    public static int byteArrayToInt(byte[] bytes) {
        return BlockByteBuffer.wrap(bytes).getInt();
    }

    public static byte[] longToByteArray(long value) {
        byte[] bytes = new byte[Long.BYTES];
        BlockByteBuffer.wrap(bytes).putLong(value);
        return bytes;
    }

    public static long byteArrayToLong(byte[] bytes) {
        return BlockByteBuffer.wrap(bytes).getLong();
    }

    private static class MDKey implements Comparable<MDKey> {
        static final int SIZE = Byte.BYTES;
        private byte id;

        MDKey set(byte id) {
            this.id = id;
            return this;
        }

        @Override
        public int compareTo(MDKey other) {
            return Byte.compare(id, other.id);
        }
    }

    private static class MDValue {
        private byte[] data;

        MDValue set(byte[] data) {
            this.data = data;
            return this;
        }
    }

    private static class MDLayout extends Layout.Adapter<MDKey, MDValue> {
        MDLayout() {
            super(false, 192837, 0, 2);
        }

        @Override
        public MDKey newKey() {
            return new MDKey();
        }

        @Override
        public MDKey copyKey(MDKey from, MDKey into) {
            into.set(from.id);
            return into;
        }

        @Override
        public MDValue newValue() {
            return new MDValue();
        }

        private MDValue newValue(byte[] data) {
            return newValue().set(data);
        }

        @Override
        public int keySize(MDKey mdKey) {
            return MDKey.SIZE;
        }

        @Override
        public int valueSize(MDValue mdValue) {
            return mdValue.data.length;
        }

        @Override
        public void writeKey(PageCursor cursor, MDKey key) {
            cursor.putByte(key.id);
        }

        @Override
        public void writeValue(PageCursor cursor, MDValue value) {
            cursor.putBytes(value.data);
        }

        @Override
        public void readKey(PageCursor cursor, MDKey into, int keySize) {
            into.set(cursor.getByte());
        }

        @Override
        public void readValue(PageCursor cursor, MDValue into, int valueSize) {
            if (valueSize < 1) {
                cursor.setCursorException("Invalid value size:" + valueSize);
                return;
            }
            byte[] data = new byte[valueSize];
            cursor.getBytes(data);
            into.set(data);
        }

        @Override
        public void initializeAsLowest(MDKey key) {
            key.id = Byte.MIN_VALUE;
        }

        @Override
        public void initializeAsHighest(MDKey key) {
            key.id = Byte.MAX_VALUE;
        }

        @Override
        public int compare(MDKey o1, MDKey o2) {
            return o1.compareTo(o2);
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

    public interface OnCreationHook {
        void onCreation(GBPTreeMetaDataStore metaDataStore);
    }
}
