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
import java.util.Map;
import org.eclipse.collections.api.set.ImmutableSet;
import org.neo4j.common.DependencyResolver;
import org.neo4j.configuration.Config;
import org.neo4j.exceptions.KernelException;
import org.neo4j.graphdb.TransactionFailureHelper;
import org.neo4j.graphdb.Vector;
import org.neo4j.index.internal.gbptree.RecoveryCleanupWorkCollector;
import org.neo4j.internal.id.IdGeneratorFactory;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.io.pagecache.context.CursorContextFactory;
import org.neo4j.io.pagecache.impl.muninn.StoreFile;
import org.neo4j.io.pagecache.tracing.PageCacheTracer;
import org.neo4j.logging.InternalLogProvider;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.storageengine.VectorStoreCreator;

class DefaultVectorStoreHolder extends AbstractVectorStoreHolder {
    private final VectorStoreCreator vectorStoreCreator;

    DefaultVectorStoreHolder(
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
            VectorStoreCreator vectorStoreCreator)
            throws IOException {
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
                false,
                false,
                dependencyResolver);
        this.vectorStoreCreator = vectorStoreCreator;

        // Make sure vector subdirectory exists.
        filesystem.mkdirs(blockDatabaseLayout.vectorStoresDirectory());
    }

    @Override
    public boolean enabled() {
        return true;
    }

    @Override
    public void init() {
        super.init();
        super.instantiateHolder();
    }

    @Override
    public VectorStore getOrCreateNew(Vector.CoordinateType coordinateType, int dimensions) {
        final Map<Integer, VectorStore> storesForCoordinateType = vectorStores.get(coordinateType);
        VectorStore store = storesForCoordinateType.get(dimensions);
        if (store != null) {
            return store;
        }

        synchronized (storesForCoordinateType) {
            store = storesForCoordinateType.get(dimensions);
            if (store != null) {
                return store;
            }

            try {
                // Delegate creation of the store, wait here until that operation completes.
                vectorStoreCreator.createVectorStore(coordinateType, dimensions);
            } catch (KernelException e) {
                throw TransactionFailureHelper.genericFailure(e);
            }

            // VectorStoreCreator::createVectorStore should call VectorStoreHolderMutator::createAndAddVectorStore
            // thus the VectorStore should now be in the map
            return storesForCoordinateType.get(dimensions);
        }
    }

    @Override
    public VectorValueReader readerFor(Vector.CoordinateType coordinateType, int dimensions) {
        return get(coordinateType, dimensions);
    }

    @Override
    public VectorValueWriter writerFor(Vector.CoordinateType coordinateType, int dimensions) {
        return get(coordinateType, dimensions);
    }
}
