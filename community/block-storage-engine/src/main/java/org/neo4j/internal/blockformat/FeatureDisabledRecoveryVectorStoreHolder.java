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

import java.nio.file.OpenOption;
import org.eclipse.collections.api.set.ImmutableSet;
import org.neo4j.common.DependencyResolver;
import org.neo4j.configuration.Config;
import org.neo4j.graphdb.Vector;
import org.neo4j.index.internal.gbptree.RecoveryCleanupWorkCollector;
import org.neo4j.internal.id.IdGeneratorFactory;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.io.pagecache.context.CursorContextFactory;
import org.neo4j.io.pagecache.impl.muninn.StoreFile;
import org.neo4j.io.pagecache.tracing.PageCacheTracer;
import org.neo4j.kernel.KernelVersion;
import org.neo4j.logging.InternalLogProvider;
import org.neo4j.memory.MemoryTracker;

// Even a FeatureDisabledRecoveryVectorStoreHolder needs to operate on an existing tree.
// This can happen if we crash after up kernel version upgrade, before making a checkpoint.
// On the next startup, during reverse recovery, we will still assume the old kernel version,
// and thus use a FeatureDisabledRecoveryVectorStoreHolder.
class FeatureDisabledRecoveryVectorStoreHolder extends AbstractRecoveryVectorStoreHolder {
    FeatureDisabledRecoveryVectorStoreHolder(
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
            DependencyResolver dependencyResolver) {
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
                dependencyResolver,
                false);
    }

    @Override
    public boolean enabled() {
        return false;
    }

    @Override
    public void createAndAddVectorStore(Vector.CoordinateType coordinateType, int dimensions) {
        throw new UnsupportedOperationException(
                "Cannot create %ss in current version. Required version for operation is %s."
                        .formatted(VectorStore.class.getSimpleName(), KernelVersion.VERSION_VECTOR_TYPE_INTRODUCED));
    }
}
