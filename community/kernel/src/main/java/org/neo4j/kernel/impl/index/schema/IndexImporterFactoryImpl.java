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

import static org.neo4j.io.async.AsyncBlockAccessor.EMPTY_ASYNC_BLOCK_ACCESSOR;

import java.io.Closeable;
import java.io.IOException;
import java.nio.file.OpenOption;
import java.util.Map;
import org.eclipse.collections.api.set.ImmutableSet;
import org.neo4j.batchimport.api.IndexImporter;
import org.neo4j.batchimport.api.IndexImporterFactory;
import org.neo4j.batchimport.api.IndexesLifecycleManager;
import org.neo4j.internal.schema.IndexDescriptor;
import org.neo4j.internal.schema.StorageEngineIndexingBehaviour;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.layout.DatabaseLayout;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.io.pagecache.context.CursorContextFactory;
import org.neo4j.io.pagecache.tracing.FileFlushEvent;
import org.neo4j.io.pagecache.tracing.PageCacheTracer;
import org.neo4j.kernel.api.index.ImporterIndexProviders;
import org.neo4j.kernel.api.index.IndexSample;
import org.neo4j.kernel.api.index.KernelSchemaLifecycleContext;
import org.neo4j.kernel.impl.api.index.IndexProviderMap;
import org.neo4j.kernel.lifecycle.Lifespan;
import org.neo4j.util.Preconditions;

public class IndexImporterFactoryImpl implements IndexImporterFactory, ImporterIndexProviders {
    @Override
    public IndexImporter getImporter(
            IndexDescriptor index,
            DatabaseLayout layout,
            FileSystemAbstraction fs,
            PageCache pageCache,
            CursorContextFactory contextFactory,
            PageCacheTracer pageCacheTracer,
            ImmutableSet<OpenOption> openOptions,
            StorageEngineIndexingBehaviour indexingBehaviour) {
        return new TokenIndexImporter(
                index, layout, fs, pageCache, contextFactory, pageCacheTracer, openOptions, indexingBehaviour);
    }

    @Override
    public IndexesLifecycleManager getLifecycleManager(LifecycleContext context) throws IOException {
        Preconditions.checkState(
                context instanceof KernelSchemaLifecycleContext,
                "Index creation requires an instance of BulkIndexCreationContext");
        return new KernelIndexesLifecycleManager((KernelSchemaLifecycleContext) context);
    }

    @Override
    public Providers open(KernelSchemaLifecycleContext context) {
        // In the NONE state for the same reason as the lifecycle manager's: the scheduler is already running.
        Lifespan lifespan = Lifespan.createWithNoneState();
        IndexProviderMap providers;
        try {
            providers = KernelIndexesLifecycleManager.createIndexProviderMap(lifespan, context);
            lifespan.start();
        } catch (Throwable t) {
            try {
                lifespan.close();
            } catch (Throwable closeError) {
                t.addSuppressed(closeError);
            }
            throw t;
        }
        return new Providers() {
            @Override
            public IndexProviderMap providers() {
                return providers;
            }

            @Override
            public void close() {
                lifespan.close();
            }
        };
    }

    @Override
    public void writeSamples(KernelSchemaLifecycleContext context, Map<Long, IndexSample> samples) throws IOException {
        var store = KernelIndexesLifecycleManager.createIndexStatisticsStore(context);
        try (Closeable shutdown = store::shutdown;
                CursorContext cursorContext = context.contextFactory().create("writeImportedIndexSamples")) {
            samples.forEach(store::setSampleStats);
            store.checkpoint(FileFlushEvent.NULL, EMPTY_ASYNC_BLOCK_ACCESSOR, cursorContext);
        }
    }
}
