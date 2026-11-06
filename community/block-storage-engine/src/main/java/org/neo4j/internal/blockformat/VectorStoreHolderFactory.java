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
import java.util.function.Function;
import org.eclipse.collections.api.set.ImmutableSet;
import org.neo4j.common.DependencyResolver;
import org.neo4j.configuration.Config;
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
import org.neo4j.storageengine.OperationMode;
import org.neo4j.storageengine.VectorStoreCreator;

public sealed interface VectorStoreHolderFactory {
    VectorStoreHolderFactory FAILING = defaultWith(VectorStoreCreator.FAILING);
    VectorStoreHolderFactory RECOVERY = new RecoveryVectorStoreHolderFactory();

    /// Use [OperationMode] to determine which factory to use, the default or recovery.
    static VectorStoreHolderFactory with(OperationMode mode, VectorStoreCreator vectorStoreCreator) {
        return switch (mode) {
            case DEFAULT -> defaultWith(vectorStoreCreator);
            case RECOVERY -> RECOVERY;
        };
    }

    /// Provide a default factory using the given [VectorStoreCreator].
    static VectorStoreHolderFactory defaultWith(VectorStoreCreator vectorStoreCreator) {
        return new DefaultVectorStoreHolderFactory(vectorStoreCreator);
    }

    /// Provide the [VectorStoreHolder] for when the feature is enabled.
    VectorStoreHolder enabledWith(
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
            DependencyResolver dependencyResolver)
            throws IOException;

    /// Provide the [VectorStoreHolder] for when the feature is enabled via upgrade.
    /// Allows for customizations and checks during upgrade over normal enabling.
    default VectorStoreHolder enabledViaUpgradeWith(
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
            DependencyResolver dependencyResolver)
            throws IOException {
        return enabledWith(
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
                dependencyResolver);
    }

    /// Provide the [VectorStoreHolder] for when the feature is disabled.
    VectorStoreHolder disabledWith(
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
            DependencyResolver dependencyResolver)
            throws IOException;

    /// Use the [KernelVersion] to determine if the feature is enabled and return the respective [VectorStoreHolder].
    default VectorStoreHolder with(
            KernelVersion kernelVersion,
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
            DependencyResolver dependencyResolver)
            throws IOException {
        return kernelVersion.isAtLeast(KernelVersion.VERSION_VECTOR_TYPE_INTRODUCED)
                ? enabledWith(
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
                        dependencyResolver)
                : disabledWith(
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
                        dependencyResolver);
    }

    /// Helper interface that generically fits the enabled/disabled [VectorStoreHolderFactory] methods.
    interface Method {
        Function<VectorStoreHolderFactory, Method> ENABLE = factory -> factory::enabledWith;
        Function<VectorStoreHolderFactory, Method> ENABLE_VIA_UPGRADE = factory -> factory::enabledViaUpgradeWith;
        Function<VectorStoreHolderFactory, Method> DISABLE = factory -> factory::disabledWith;

        VectorStoreHolder invoke(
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
                DependencyResolver dependencyResolver)
                throws IOException;
    }

    final class DefaultVectorStoreHolderFactory implements VectorStoreHolderFactory {
        private final VectorStoreCreator vectorStoreCreator;

        private DefaultVectorStoreHolderFactory(VectorStoreCreator vectorStoreCreator) {
            this.vectorStoreCreator = vectorStoreCreator;
        }

        @Override
        public VectorStoreHolder enabledWith(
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
                DependencyResolver dependencyResolver)
                throws IOException {
            return new DefaultVectorStoreHolder(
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
                    vectorStoreCreator);
        }

        @Override
        public VectorStoreHolder disabledWith(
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
            return FeatureDisabledVectorStoreHolder.INSTANCE;
        }
    }

    final class RecoveryVectorStoreHolderFactory implements VectorStoreHolderFactory {
        private RecoveryVectorStoreHolderFactory() {}

        @Override
        public VectorStoreHolder enabledWith(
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
            return new RecoveryVectorStoreHolder(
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
        public VectorStoreHolder enabledViaUpgradeWith(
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
            return new RecoveryVectorStoreHolder(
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
                    true);
        }

        @Override
        public VectorStoreHolder disabledWith(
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
            return new FeatureDisabledRecoveryVectorStoreHolder(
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
                    dependencyResolver);
        }
    }
}
