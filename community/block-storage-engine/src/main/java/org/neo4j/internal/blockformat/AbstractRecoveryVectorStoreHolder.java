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

import java.io.IOException;
import java.nio.file.OpenOption;
import org.eclipse.collections.api.set.ImmutableSet;
import org.neo4j.common.DependencyResolver;
import org.neo4j.configuration.Config;
import org.neo4j.graphdb.Vector;
import org.neo4j.index.internal.gbptree.RecoveryCleanupWorkCollector;
import org.neo4j.internal.id.IdGeneratorFactory;
import org.neo4j.io.async.AsyncBlockAccessor;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.io.pagecache.context.CursorContextFactory;
import org.neo4j.io.pagecache.impl.muninn.StoreFile;
import org.neo4j.io.pagecache.tracing.FileFlushEvent.FileFlushEventProvider;
import org.neo4j.io.pagecache.tracing.PageCacheTracer;
import org.neo4j.logging.InternalLogProvider;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.storageengine.api.TransactionApplicationMode;

abstract class AbstractRecoveryVectorStoreHolder extends AbstractVectorStoreHolder {
    private final boolean shouldInstantiateHolder;

    AbstractRecoveryVectorStoreHolder(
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
            DependencyResolver dependencyResolver,
            boolean forceInstantiateHolder) {
        super(
                filesystem,
                blockDatabaseLayout,
                databaseName,
                pageCache,
                idGeneratorFactory,
                readOnly,
                contextFactory,
                config,
                blockLayoutVersion,
                memoryTracker,
                internalLogProvider,
                storeFile,
                cleanupWorkCollector,
                pageCacheTracer,
                openOptions,
                true,
                true,
                dependencyResolver);
        this.shouldInstantiateHolder = forceInstantiateHolder || storeFile.exists(filesystem);
    }

    @Override
    public void init() {
        super.init();
        if (shouldInstantiateHolder) {
            instantiateHolder();
        }
    }

    @Override
    public VectorStore getOrCreateNew(Vector.CoordinateType coordinateType, int dimensions) {
        throw new IllegalStateException(
                "Should not be called during recovery. Creation of %ss in recovery should be handled by the application of %ss"
                        .formatted(
                                VectorStore.class.getSimpleName(),
                                BlockCommand.VectorStoreCreateCommand.class.getSimpleName()));
    }

    @Override
    public void ensureAllowedToCreateStore(Vector.CoordinateType coordinateType, int dimensions) {
        throw new IllegalStateException(
                "Should not be called during recovery. Creation of %ss in recovery should be handled by the application of %ss"
                        .formatted(
                                VectorStore.class.getSimpleName(),
                                BlockCommand.VectorStoreCreateCommand.class.getSimpleName()));
    }

    @Override
    public void removeVectorStore(Vector.CoordinateType coordinateType, int dimensions, TransactionApplicationMode mode)
            throws IOException {
        if (tree != null) {
            super.removeVectorStore(coordinateType, dimensions, mode);
        }
    }

    @Override
    public VectorValueReader maybeReaderFor(Vector.CoordinateType coordinateType, int dimensions) {
        return maybeGet(coordinateType, dimensions);
    }

    @Override
    public VectorValueReader readerFor(Vector.CoordinateType coordinateType, int dimensions) {
        final VectorValueReader reader = maybeGet(coordinateType, dimensions);
        return reader != null ? reader : VectorValueReader.EMPTY;
    }

    @Override
    public VectorValueWriter writerFor(Vector.CoordinateType coordinateType, int dimensions) {
        final VectorValueWriter writer = maybeGet(coordinateType, dimensions);
        return writer != null ? writer : VectorValueWriter.EMPTY;
    }

    @Override
    public void checkpoint(
            final FileFlushEventProvider flushEvent,
            AsyncBlockAccessor asyncBlockAccessor,
            final CursorContext cursorContext)
            throws IOException {
        if (tree != null) {
            super.checkpoint(flushEvent, asyncBlockAccessor, cursorContext);
        }
    }
}
