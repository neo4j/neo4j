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

import static org.neo4j.internal.blockformat.BareBoneSingleFileStore.NO_MONITOR;
import static org.neo4j.internal.blockformat.BlockDatabaseFile.VECTORS_STORES_STORE;
import static org.neo4j.kernel.lifecycle.LifecycleAdapter.onShutdown;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.NoSuchFileException;
import java.nio.file.OpenOption;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;
import org.eclipse.collections.api.set.ImmutableSet;
import org.neo4j.collection.trackable.HeapTrackingConcurrentHashMap;
import org.neo4j.common.DependencyResolver;
import org.neo4j.configuration.Config;
import org.neo4j.function.ThrowingConsumer;
import org.neo4j.graphdb.Vector;
import org.neo4j.index.internal.gbptree.GBPTree;
import org.neo4j.index.internal.gbptree.MultiRootGBPTree;
import org.neo4j.index.internal.gbptree.RecoveryCleanupWorkCollector;
import org.neo4j.index.internal.gbptree.Writer;
import org.neo4j.internal.blockformat.VectorStoresLayout.Key;
import org.neo4j.internal.id.IdGenerator;
import org.neo4j.internal.id.IdGeneratorFactory;
import org.neo4j.io.async.AsyncBlockAccessor;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.io.pagecache.PageCacheOpenOptions;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.io.pagecache.context.CursorContextFactory;
import org.neo4j.io.pagecache.impl.muninn.StoreFile;
import org.neo4j.io.pagecache.tracing.FileFlushEvent;
import org.neo4j.io.pagecache.tracing.FileFlushEvent.FileFlushEventProvider;
import org.neo4j.io.pagecache.tracing.PageCacheTracer;
import org.neo4j.kernel.impl.index.schema.NullValue;
import org.neo4j.kernel.lifecycle.LifeContainer;
import org.neo4j.kernel.lifecycle.LifeSupport;
import org.neo4j.logging.InternalLog;
import org.neo4j.logging.InternalLogProvider;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.storageengine.api.StorageFileSelection;
import org.neo4j.storageengine.api.TransactionApplicationMode;
import org.neo4j.util.Preconditions;
import org.neo4j.util.VisibleForTesting;

/// Vector stores are created dynamically, when we first try to write to them.
/// This class encapsulates all currently open vector stores.
///
/// On startup, we open all existing vector stores.
/// We never close a vector store.
/// We open a new vector store when trying to write to a vector store that does not
/// yet exist.
///
abstract class AbstractVectorStoreHolder extends LifeContainer implements VectorStoreHolder {
    static final String VECTOR_STORES_TREE_NAME = "GBPTreeStore VectorsStore";

    final BlockDatabaseLayout blockDatabaseLayout;
    final String databaseName;
    final PageCache pageCache;
    final IdGeneratorFactory idGeneratorFactory;
    final boolean readOnly;
    final CursorContextFactory contextFactory;
    final Config config;
    final BlockLayoutVersion blockLayoutVersion;
    final InternalLog log;
    final ImmutableSet<OpenOption> openOptions;
    final boolean allowExistingStore;
    final boolean allowMissingStore;
    final FileSystemAbstraction filesystem;
    final MemoryTracker memoryTracker;
    final StoreFile storeFile;
    final RecoveryCleanupWorkCollector cleanupWorkCollector;
    final PageCacheTracer pageCacheTracer;
    final DependencyResolver dependencyResolver;

    GBPTree<Key, NullValue> tree;
    /// The GBP-Tree this class is backed by only stores for which (CoordinateType, dimensions) tuples
    /// stores should exist. It does not store actual Java pointers to these stores.
    /// This map has pointers to the actual VectorStores and mirrors the GBP-Tree.
    ///
    /// We only write to this as part of transaction apply,
    /// which is single-threaded. But reading can happen from multiple threads.
    /// We have this double Map structure to avoid creating new key tuples on every read.
    /// Since there are few [coordinate types][Vector.CoordinateType], we can populate the
    /// outer list on creation, so it needs no synchronization.
    ///
    /// Map structure: coordinateType -> dimensions -> vectorStore
    Map<Vector.CoordinateType, Map<Integer, VectorStore>> vectorStores;

    AbstractVectorStoreHolder(
            FileSystemAbstraction filesystem,
            BlockDatabaseLayout blockDatabaseLayout,
            String databaseName,
            PageCache pageCache,
            IdGeneratorFactory idGeneratorFactory,
            boolean readOnly,
            CursorContextFactory contextFactory,
            Config config,
            BlockLayoutVersion blockLayoutVersion,
            MemoryTracker memoryTracker,
            InternalLogProvider internalLogProvider,
            StoreFile storeFile,
            RecoveryCleanupWorkCollector cleanupWorkCollector,
            PageCacheTracer pageCacheTracer,
            ImmutableSet<OpenOption> openOptions,
            boolean allowExistingStore,
            boolean allowMissingStore,
            DependencyResolver dependencyResolver) {
        this.filesystem = filesystem;
        this.memoryTracker = memoryTracker;
        this.storeFile = storeFile;
        this.cleanupWorkCollector = cleanupWorkCollector;
        this.pageCacheTracer = pageCacheTracer;
        this.dependencyResolver = dependencyResolver;
        this.blockDatabaseLayout = blockDatabaseLayout;
        this.databaseName = databaseName;
        this.pageCache = pageCache;
        this.idGeneratorFactory = idGeneratorFactory;
        this.readOnly = readOnly;
        this.contextFactory = contextFactory;
        this.config = config;
        this.blockLayoutVersion = blockLayoutVersion;
        this.log = internalLogProvider.getLog(getClass());
        this.openOptions = openOptions;
        this.allowExistingStore = allowExistingStore;
        this.allowMissingStore = allowMissingStore;
    }

    void instantiateHolder() {
        assert this.vectorStores == null : "start cycle detected";
        this.vectorStores = instantiateVectorStoresCache(life, memoryTracker);
        this.tree = instantiateVectorStoresTree(
                pageCache,
                filesystem,
                storeFile,
                cleanupWorkCollector,
                readOnly,
                openOptions.newWithout(PageCacheOpenOptions.MULTI_VERSIONED),
                databaseName,
                contextFactory,
                pageCacheTracer,
                dependencyResolver);
        life.add(onShutdown(tree::close));
        openAllVectorStores();
    }

    @Override
    public void close() {
        life.shutdown();
    }

    private static Map<Vector.CoordinateType, Map<Integer, VectorStore>> instantiateVectorStoresCache(
            LifeSupport life, MemoryTracker memoryTracker) {
        final Map<Vector.CoordinateType, Map<Integer, VectorStore>> vectorStores =
                new EnumMap<>(Vector.CoordinateType.class);
        for (final Vector.CoordinateType coordinateType : Vector.CoordinateType.values()) {
            final HeapTrackingConcurrentHashMap<Integer, VectorStore> storesForCoordinateType =
                    HeapTrackingConcurrentHashMap.newMap(memoryTracker);
            vectorStores.put(coordinateType, storesForCoordinateType);
            life.add(onShutdown(storesForCoordinateType::close));
        }
        return Collections.unmodifiableMap(vectorStores);
    }

    // This tree must never use MVCC. The reason is that entries are added to this tree in
    // isolated transaction, and these isolated transactions are started after the transaction that
    // needs to write to a new vector store. Had this tree been versioned, the following would happen:
    // tx 1 wants to write vector([1, 2, 3], 3, INT8)
    //  tx 2 is spawned to create a (Int8, 3) vector store and add it to the tree
    //  tx 2 commits
    // tx 1 tries to read from to tree (`return storesForCoordinateType.get(dimensions);`), last line
    //  of `getOrCreateNew`. tx 1 cannot read the just created store from the tree, since it is not allowed
    //  to see updates from later transactions, and tx 2 is later than tx 1
    //
    // Since we only ever add to this tree as well (except in reverse recovery), and since the values
    // are always null, there can not really be any MVCC relevant conflict in the tree either. The tree
    // is therefore not checked in `BlockTransactionCommandValidator`.
    static GBPTree<Key, NullValue> instantiateVectorStoresTree(
            PageCache pageCache,
            FileSystemAbstraction filesystem,
            StoreFile storeFile,
            RecoveryCleanupWorkCollector cleanupWorkCollector,
            boolean readOnly,
            ImmutableSet<OpenOption> openOptions,
            String databaseName,
            CursorContextFactory contextFactory,
            PageCacheTracer pageCacheTracer,
            DependencyResolver dependencyResolver) {
        return new GBPTree<>(
                pageCache,
                filesystem,
                storeFile,
                VectorStoresLayout.VECTOR_STORES_LAYOUT,
                MultiRootGBPTree.NO_MONITOR,
                MultiRootGBPTree.NO_HEADER_READER,
                cleanupWorkCollector,
                readOnly,
                openOptions.newWithout(PageCacheOpenOptions.MULTI_VERSIONED),
                databaseName,
                VECTOR_STORES_TREE_NAME,
                contextFactory,
                pageCacheTracer,
                dependencyResolver);
    }

    // should only be called on initialize, before other writes, thus no additional synchronization is needed
    private void openAllVectorStores() {
        try (final CursorContext cursorContext = contextFactory.create("open all vector stores");
                final VectorFilesIterator vectorFiles =
                        new VectorFilesIterator(tree, blockDatabaseLayout, cursorContext)) {
            while (vectorFiles.hasNext()) {
                try {
                    final VectorFile file = vectorFiles.next();
                    final VectorStore store = life.add(openVectorStore(file.coordinateType(), file.dimensions()));
                    vectorStores.get(file.coordinateType()).put(file.dimensions(), store);
                } catch (FileNotFoundException | NoSuchFileException e) {
                    if (!allowMissingStore) {
                        throw new UncheckedIOException(e);
                    }
                    // otherwise should be in recovery and can ignore
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            }
        }
    }

    @VisibleForTesting
    VectorStore openVectorStore(Vector.CoordinateType coordinateType, int dimensions) throws IOException {
        return VectorStore.open(
                coordinateType,
                dimensions,
                databaseName,
                blockDatabaseLayout.vectorStore(coordinateType, dimensions),
                pageCache,
                idGeneratorFactory,
                readOnly,
                contextFactory,
                config,
                NO_MONITOR,
                openOptions,
                blockLayoutVersion);
    }

    @Override
    public void ensureAllowedToCreateStore(Vector.CoordinateType coordinateType, int dimensions) {
        final VectorStore store = maybeGet(coordinateType, dimensions);
        Preconditions.checkState(
                store == null,
                "%s unexpectedly exists and cached in %s",
                store,
                VectorStoreHolder.class.getSimpleName());

        final VectorFile file = blockDatabaseLayout.vectorFile(coordinateType, dimensions);
        Preconditions.checkState(
                !blockDatabaseLayout.file(file).exists(filesystem),
                "Store file `%s` unexpectedly already exists",
                file);
    }

    @Override
    public void createAndAddVectorStore(Vector.CoordinateType coordinateType, int dimensions) throws IOException {
        touchForWrite(coordinateType, dimensions);

        try (final CursorContext cursorContext = contextFactory.create("create new vector store")) {
            final Key key = new Key(coordinateType, dimensions);
            try (final Writer<Key, NullValue> writer = tree.writer(cursorContext)) {
                writer.put(key, NullValue.INSTANCE);
            }
        }

        final Map<Integer, VectorStore> storesForCoordinateType = vectorStores.get(coordinateType);
        storesForCoordinateType.computeIfAbsent(dimensions, d -> createNewInLife(coordinateType, d));
    }

    private VectorStore createNewInLife(Vector.CoordinateType coordinateType, int dimensions) {
        try {
            final VectorStore vectorStore = openVectorStore(coordinateType, dimensions);
            return life.add(vectorStore);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    public void removeVectorStore(Vector.CoordinateType coordinateType, int dimensions, TransactionApplicationMode mode)
            throws IOException {
        Preconditions.checkState(mode.isReverseStep(), "Should only be called in reverse transaction application.");

        try {
            final VectorStore store = vectorStores.get(coordinateType).remove(dimensions);
            if (store != null) {
                life.remove(store);
            }
        } finally {
            try (final CursorContext cursorContext = contextFactory.create("remove vector store")) {
                final Key key = new Key(coordinateType, dimensions);
                try (final Writer<Key, NullValue> writer = tree.writer(cursorContext)) {
                    writer.remove(key);
                }
            }
        }

        // keep file on disk, we'll use it in forward recovery
    }

    @Override
    public VectorValueReader maybeReaderFor(Vector.CoordinateType coordinateType, int dimensions) {
        return maybeGet(coordinateType, dimensions);
    }

    @Override
    public VectorStore maybeGet(Vector.CoordinateType coordinateType, int dimensions) {
        return vectorStores.get(coordinateType).get(dimensions);
    }

    @Override
    public VectorStore get(Vector.CoordinateType coordinateType, int dimensions) {
        final VectorStore store = maybeGet(coordinateType, dimensions);
        if (store == null) {
            throw new IllegalStateException("Vector store for coordinate type %s and dimension %d not found"
                    .formatted(coordinateType, dimensions));
        }
        return store;
    }

    /// Open relevant file to ensure it is created and exists, much like POSIX `touch`.
    /// Important to create the physical file first, to ensure that any file existence checks pass if tree is
    /// added to concurrently to iterating through.
    void touchForWrite(Vector.CoordinateType coordinateType, int dimensions) throws IOException {
        final Path file =
                blockDatabaseLayout.vectorStore(coordinateType, dimensions).baseSegment();
        final Set<OpenOption> options = allowExistingStore
                ? Set.of(StandardOpenOption.CREATE, StandardOpenOption.WRITE)
                : Set.of(StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE);
        // noinspection EmptyTryBlock
        try (var ignored = filesystem.open(file, options)) {}
    }

    @Override
    public void checkpoint(
            FileFlushEventProvider flushEvent, AsyncBlockAccessor asyncBlockAccessor, CursorContext cursorContext)
            throws IOException {
        log.debug("Checkpointing %s", blockDatabaseLayout.fileName(VECTORS_STORES_STORE));
        try (final FileFlushEvent fileFlushEvent = flushEvent.beginFileFlush()) {
            tree.checkpoint(fileFlushEvent, asyncBlockAccessor, cursorContext);
        }
        for (final var typeToDimStore : vectorStores.entrySet()) {
            final Vector.CoordinateType coordinateType = typeToDimStore.getKey();
            for (final var dimToStore : typeToDimStore.getValue().entrySet()) {
                final int dimensions = dimToStore.getKey();
                log.debug(
                        "Checkpointing %s",
                        blockDatabaseLayout
                                .vectorFile(coordinateType, dimensions)
                                .getName());
                final VectorStore store = dimToStore.getValue();
                store.checkpoint(flushEvent, asyncBlockAccessor, cursorContext);
            }
        }
    }

    @Override
    public StoreFile storeFile() {
        return storeFile;
    }

    @Override
    public void idGenerators(Consumer<IdGenerator> visitor) {
        for (final Map<Integer, VectorStore> storesForCoordinateType : vectorStores.values()) {
            for (final VectorStore store : storesForCoordinateType.values()) {
                visitor.accept(store.idGenerator());
            }
        }
    }

    @Override
    public <E extends Throwable> void visitAllStores(ThrowingConsumer<VectorStore, E> visitor) throws E {
        for (final Map<Integer, VectorStore> storesForCoordinateType : vectorStores.values()) {
            for (final VectorStore store : storesForCoordinateType.values()) {
                visitor.accept(store);
            }
        }
    }

    @Override
    public long estimateAvailableReservedSpace() {
        long sum = 0L;
        for (final Map<Integer, VectorStore> storesForCoordinateType : vectorStores.values()) {
            for (final VectorStore store : storesForCoordinateType.values()) {
                sum += store.estimateAvailableReservedSpace();
            }
        }
        return sum;
    }

    @Override
    public boolean containsVectorData() {
        if (vectorStores == null || vectorStores.isEmpty()) {
            return false;
        }

        for (Map<Integer, VectorStore> storesForCoordinateType : vectorStores.values()) {
            for (VectorStore store : storesForCoordinateType.values()) {
                if (store.containsVectorData()) {
                    return true;
                }
            }
        }
        return false;
    }

    @Override
    public Collection<Path> listFiles(StorageFileSelection selection) {
        final List<Path> files = new ArrayList<>();
        if (selection.includeAtomicStoreFiles()) {
            files.addAll(blockDatabaseLayout.vectorStoresStore().allSegments(filesystem));
        }

        if (selection.includeReplayableStoreFiles() || selection.includeIdFiles()) {
            for (final var mapEntry : vectorStores.entrySet()) {
                final Vector.CoordinateType coordinateType = mapEntry.getKey();
                for (final int dimensions : mapEntry.getValue().keySet()) {
                    // All vector stores are replayable
                    if (selection.includeReplayableStoreFiles()) {
                        files.addAll(selection
                                .segmentsFilter()
                                .filter(blockDatabaseLayout
                                        .vectorStore(coordinateType, dimensions)
                                        .allSegments(filesystem)));
                    }
                    if (selection.includeIdFiles()) {
                        files.addAll(blockDatabaseLayout
                                .idFile(blockDatabaseLayout.vectorFile(coordinateType, dimensions))
                                .orElseThrow()
                                .allSegments(filesystem));
                    }
                }
            }
        }
        return files;
    }

    @Override
    public long numVectorStores() {
        int result = 0;
        for (final var storesForCoordinateType : vectorStores.values()) {
            result += storesForCoordinateType.size();
        }
        return result;
    }
}
