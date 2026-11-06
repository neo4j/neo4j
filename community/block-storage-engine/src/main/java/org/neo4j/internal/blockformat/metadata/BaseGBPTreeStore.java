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

import static org.neo4j.index.internal.gbptree.GBPTree.NO_MONITOR;
import static org.neo4j.internal.id.IdSlotDistribution.SINGLE_IDS;
import static org.neo4j.io.layout.DatabaseFile.ID_FILE_SUFFIX;

import java.io.Closeable;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.OpenOption;
import java.util.ArrayList;
import java.util.function.Consumer;
import java.util.function.LongSupplier;
import org.apache.commons.lang3.mutable.MutableLong;
import org.eclipse.collections.api.set.ImmutableSet;
import org.neo4j.annotations.documented.ReporterFactory;
import org.neo4j.common.DependencyResolver;
import org.neo4j.configuration.Config;
import org.neo4j.index.internal.gbptree.GBPTree;
import org.neo4j.index.internal.gbptree.Header.TreeCreationChecker;
import org.neo4j.index.internal.gbptree.Layout;
import org.neo4j.index.internal.gbptree.RecoveryCleanupWorkCollector;
import org.neo4j.index.internal.gbptree.Writer;
import org.neo4j.internal.helpers.progress.ProgressMonitorFactory;
import org.neo4j.internal.id.FreeIds;
import org.neo4j.internal.id.IdGenerator;
import org.neo4j.internal.id.IdGeneratorFactory;
import org.neo4j.internal.id.IdType;
import org.neo4j.io.IOUtils;
import org.neo4j.io.async.AsyncBlockAccessor;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.io.pagecache.context.CursorContextFactory;
import org.neo4j.io.pagecache.impl.muninn.StoreFile;
import org.neo4j.io.pagecache.tracing.FileFlushEvent.FileFlushEventProvider;
import org.neo4j.io.pagecache.tracing.PageCacheTracer;
import org.neo4j.kernel.impl.index.schema.ConsistencyCheckable;
import org.neo4j.kernel.lifecycle.LifecycleAdapter;
import org.neo4j.storageengine.CheckpointableStore;

/**
 * A store which is backed by the {@link GBPTree} and uses an {@link IdGenerator} for its ID management.
 * This base implementation contains mostly life-cycle and ID generator management.
 */
public abstract class BaseGBPTreeStore<KEY, VALUE> extends LifecycleAdapter
        implements Closeable, ConsistencyCheckable, CheckpointableStore {
    private final GBPTree<KEY, VALUE> tree;
    private final IdGenerator idGenerator;
    private final String name;
    private final Layout<KEY, VALUE> layout;
    private final StoreFile storeFile;
    private final CursorContextFactory contextFactory;

    protected BaseGBPTreeStore(
            String databaseName,
            String name,
            Layout<KEY, VALUE> layout,
            PageCache pageCache,
            FileSystemAbstraction fileSystem,
            StoreFile storeFile,
            Config config,
            IdGeneratorFactory idGeneratorFactory,
            IdType idType,
            long maxId,
            RecoveryCleanupWorkCollector cleanupWorkCollector,
            boolean readOnly,
            CursorContextFactory contextFactory,
            PageCacheTracer pageCacheTracer,
            ImmutableSet<OpenOption> openOptions,
            DependencyResolver databaseDependencies)
            throws IOException {
        this.name = name;
        this.layout = layout;
        this.storeFile = storeFile;
        this.contextFactory = contextFactory;
        final var creationChecker = new TreeCreationChecker();
        this.tree = new GBPTree<>(
                pageCache,
                fileSystem,
                storeFile,
                layout,
                NO_MONITOR,
                creationChecker,
                cleanupWorkCollector,
                readOnly,
                openOptions,
                databaseName,
                name,
                contextFactory,
                pageCacheTracer,
                databaseDependencies);
        final var idFile = new StoreFile(storeFile
                .baseSegment()
                .toAbsolutePath()
                .getParent()
                .resolve(storeFile.storeBaseFileName() + ID_FILE_SUFFIX));
        try (var cursorContext = contextFactory.create("Open ID generator for " + name)) {
            final var highId = highIdScanner(cursorContext);
            idGenerator = creationChecker.wasCreated()
                    ? idGeneratorFactory.create(
                            pageCache,
                            idFile,
                            idType,
                            highId.getAsLong(),
                            false,
                            maxId,
                            readOnly,
                            config,
                            contextFactory,
                            openOptions,
                            SINGLE_IDS)
                    : idGeneratorFactory.open(
                            pageCache,
                            idFile,
                            idType,
                            highId,
                            maxId,
                            readOnly,
                            config,
                            contextFactory,
                            openOptions,
                            SINGLE_IDS);
        }
    }

    protected abstract long idOf(KEY key);

    public IdGenerator idGenerator() {
        return idGenerator;
    }

    @Override
    public void checkpoint(
            FileFlushEventProvider flushEvent, AsyncBlockAccessor asyncBlockAccessor, CursorContext cursorContext) {
        try (var fileFlushEvent = flushEvent.beginFileFlush()) {
            tree.checkpoint(fileFlushEvent, asyncBlockAccessor, cursorContext);
            idGenerator.checkpoint(fileFlushEvent, asyncBlockAccessor, cursorContext);
        }
    }

    protected void write(long id, Consumer<Writer<KEY, VALUE>> entryWriter, CursorContext cursorContext)
            throws IOException {
        write(id, 1, entryWriter, cursorContext);
    }

    protected void write(long id, int numIds, Consumer<Writer<KEY, VALUE>> entryWriter, CursorContext cursorContext)
            throws IOException {
        try (var writer = tree.writer(cursorContext)) {
            entryWriter.accept(writer);
            try (var marker = idGenerator.transactionalMarker(cursorContext)) {
                marker.markUsed(id, numIds);
            }
        }
    }

    /**
     * Deletes an entry from the store.
     *
     * @param id id to delete.
     * @param from low end of key range to delete.
     * @param to high end of key range to delete.
     * @param cursorContext for tracing page access.
     * @return {@code true} if the id was deleted, otherwise {@code false} if it didn't exist (deletes are idempotent).
     * @throws IOException on I/O error.
     */
    protected boolean delete(long id, KEY from, KEY to, CursorContext cursorContext) throws IOException {
        return delete(id, 1, from, to, cursorContext);
    }

    protected boolean delete(long id, int numberOfIds, KEY from, KEY to, CursorContext cursorContext)
            throws IOException {
        // Which entries to delete?
        final var keysToDelete = new ArrayList<KEY>();
        try (var seek = tree.seek(from, to, cursorContext)) {
            while (seek.next()) {
                keysToDelete.add(layout.copyKey(seek.key(), layout.newKey()));
            }
        }

        // Delete them
        try (var writer = tree.writer(cursorContext)) {
            keysToDelete.forEach(writer::remove);
        }
        if (keysToDelete.isEmpty()) {
            return false;
        }
        try (var marker = idGenerator.transactionalMarker(cursorContext)) {
            marker.markDeleted(id, numberOfIds);
        }
        return true;
    }

    @Override
    public void start() throws Exception {
        try (var cursorContext = contextFactory.create("Start ID generator for " + name)) {
            idGenerator.start(
                    new FreeIds() {
                        @Override
                        public boolean visitsDeletedIds() {
                            return false;
                        }

                        @Override
                        public long accept(IdVisitor visitor) {
                            var highestId = new MutableLong(-1);
                            BaseGBPTreeStore.this.visitEntries(cursorContext, true, (key, value) -> {
                                var id = BaseGBPTreeStore.this.idOf(key);
                                visitor.accept(id);
                                highestId.setValue(id);
                                return false;
                            });
                            return highestId.longValue();
                        }
                    },
                    cursorContext);
        }
    }

    @Override
    public void shutdown() throws IOException {
        close();
    }

    @Override
    public void close() throws IOException {
        IOUtils.closeAll(tree, idGenerator);
    }

    private LongSupplier highIdScanner(CursorContext cursorContext) {
        return () -> {
            final var highestId = new MutableLong(-1);
            visitEntries(cursorContext, false, (key, value) -> {
                highestId.setValue(idOf(key));
                return true; // i.e. abort the scan
            });
            return highestId.longValue() + 1;
        };
    }

    protected <E extends Exception, V extends EntryVisitor<KEY, VALUE, E>> void visitEntries(
            CursorContext cursorContext, boolean forwards, V visitor) throws E {
        final var low = layout.newKey();
        final var high = layout.newKey();
        layout.initializeAsLowest(low);
        layout.initializeAsHighest(high);
        visitEntries(cursorContext, forwards, low, high, visitor);
    }

    protected <E extends Exception, V extends EntryVisitor<KEY, VALUE, E>> void visitEntries(
            CursorContext cursorContext, boolean forwards, KEY low, KEY high, V visitor) throws E {
        try (var seek = tree.seek(forwards ? low : high, forwards ? high : low, cursorContext)) {
            while (seek.next()) {
                if (visitor.accept(seek.key(), seek.value())) {
                    break;
                }
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @FunctionalInterface
    public interface EntryVisitor<KEY, VALUE, E extends Exception> {
        boolean accept(KEY key, VALUE value) throws E;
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
    public StoreFile storeFile() {
        return storeFile;
    }
}
