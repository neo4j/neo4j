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
package org.neo4j.kernel.impl.index.schema;

import static org.neo4j.collection.Dependencies.dependenciesOf;
import static org.neo4j.index.internal.gbptree.RecoveryCleanupWorkCollector.immediate;
import static org.neo4j.io.IOUtils.closeAll;
import static org.neo4j.io.async.AsyncBlockAccessor.EMPTY_ASYNC_BLOCK_ACCESSOR;
import static org.neo4j.io.pagecache.impl.muninn.VersionStorage.EMPTY_STORAGE;
import static org.neo4j.kernel.impl.api.index.IndexUpdateMode.ONLINE;

import java.io.IOException;
import java.nio.file.OpenOption;
import java.util.concurrent.atomic.AtomicInteger;
import org.eclipse.collections.api.set.ImmutableSet;
import org.neo4j.batchimport.api.IndexImporter;
import org.neo4j.internal.schema.AllIndexProviderDescriptors;
import org.neo4j.internal.schema.IndexDescriptor;
import org.neo4j.internal.schema.StorageEngineIndexingBehaviour;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.layout.DatabaseLayout;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.io.pagecache.context.CursorContextFactory;
import org.neo4j.io.pagecache.tracing.FileFlushEvent;
import org.neo4j.io.pagecache.tracing.PageCacheTracer;
import org.neo4j.kernel.api.exceptions.index.IndexEntryConflictException;
import org.neo4j.kernel.api.index.IndexDirectoryStructure;
import org.neo4j.kernel.api.index.IndexUpdater;
import org.neo4j.storageengine.api.TokenIndexEntryUpdate;
import org.neo4j.util.Preconditions;

public class TokenIndexImporter implements IndexImporter {
    private static final String INDEX_TOKEN_IMPORTER_TAG = "indexTokenImporter";
    private final IndexDescriptor index;
    private final PageCacheTracer pageCacheTracer;
    private final TokenIndexAccessor<?> accessor;
    private final CursorContext cursorContext;
    private final AtomicInteger openWriters = new AtomicInteger();

    TokenIndexImporter(
            IndexDescriptor index,
            DatabaseLayout layout,
            FileSystemAbstraction fs,
            PageCache cache,
            CursorContextFactory contextFactory,
            PageCacheTracer pageCacheTracer,
            ImmutableSet<OpenOption> openOptions,
            StorageEngineIndexingBehaviour indexingBehaviour) {
        this.index = index;
        this.pageCacheTracer = pageCacheTracer;
        this.accessor = tokenIndexAccessor(
                index, layout, fs, cache, contextFactory, pageCacheTracer, openOptions, indexingBehaviour);
        this.cursorContext = contextFactory.create(INDEX_TOKEN_IMPORTER_TAG);
    }

    @Override
    public Writer writer(boolean parallel) {
        IndexUpdater actual = accessor.newUpdater(ONLINE, cursorContext, parallel);
        openWriters.incrementAndGet();
        return new Writer() {
            @Override
            public void change(long entity, int[] removals, int[] additions) {
                try {
                    actual.process(TokenIndexEntryUpdate.tokenChange(entity, index, removals, additions));
                } catch (IndexEntryConflictException e) {
                    throw new RuntimeException(e);
                }
            }

            @Override
            public void yield() {
                actual.yield();
            }

            @Override
            public void close() throws IOException {
                try {
                    actual.close();
                } catch (IndexEntryConflictException e) {
                    throw new IOException(e);
                } finally {
                    openWriters.decrementAndGet();
                }
            }
        };
    }

    @Override
    public void checkpoint() {
        // An open writer holds the tree's checkpoint read lock, so checkpointing past it would block, forever if on
        // this thread.
        int open = openWriters.get();
        Preconditions.checkState(open == 0, "Cannot checkpoint while %d writers are open", open);
        try (FileFlushEvent flushEvent = pageCacheTracer.beginFileFlush()) {
            accessor.force(flushEvent, EMPTY_ASYNC_BLOCK_ACCESSOR, cursorContext);
        }
    }

    @Override
    public void close() throws IOException {
        closeAll(this::checkpoint, accessor);
    }

    static TokenIndexAccessor<?> tokenIndexAccessor(
            IndexDescriptor index,
            DatabaseLayout layout,
            FileSystemAbstraction fs,
            PageCache pageCache,
            CursorContextFactory contextFactory,
            PageCacheTracer pageCacheTracer,
            ImmutableSet<OpenOption> openOptions,
            StorageEngineIndexingBehaviour indexingBehaviour) {
        DatabaseIndexContext context = DatabaseIndexContext.builder(
                        pageCache, fs, contextFactory, pageCacheTracer, layout.getDatabaseName())
                .withDependencyResolver(dependenciesOf(EMPTY_STORAGE))
                .build();
        IndexDirectoryStructure indexDirectoryStructure = IndexDirectoryStructure.directoriesByProvider(
                        layout.databaseDirectory())
                .forProvider(AllIndexProviderDescriptors.TOKEN_DESCRIPTOR);
        IndexFiles indexFiles = TokenIndexProvider.indexFiles(index, fs, indexDirectoryStructure);
        TokenIndexFormat<?> format =
                TokenIndexFormatFactory.select(openOptions, index.schema().entityType(), indexingBehaviour);
        return new TokenIndexAccessor<>(context, indexFiles, index, immediate(), openOptions, false, format);
    }
}
