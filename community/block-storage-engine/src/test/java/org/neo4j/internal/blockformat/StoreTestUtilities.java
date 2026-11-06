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

import static org.assertj.core.api.Assertions.fail;
import static org.neo4j.index.internal.gbptree.RecoveryCleanupWorkCollector.immediate;
import static org.neo4j.internal.blockformat.Stores.DEFAULT_RECORD_SIZES;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.file.OpenOption;
import org.apache.commons.lang3.mutable.MutableObject;
import org.eclipse.collections.api.set.ImmutableSet;
import org.neo4j.common.EmptyDependencyResolver;
import org.neo4j.configuration.Config;
import org.neo4j.consistency.checking.ConsistencyCheckIncompleteException;
import org.neo4j.consistency.checking.ConsistencyCheckMonitor;
import org.neo4j.consistency.checking.ConsistencyFlags;
import org.neo4j.consistency.report.ConsistencySummaryStatistics;
import org.neo4j.index.internal.gbptree.RecoveryCleanupWorkCollector;
import org.neo4j.internal.blockformat.Stores.InternalRecordSizes;
import org.neo4j.internal.blockformat.consistency.BlockConsistencyChecker;
import org.neo4j.internal.helpers.progress.ProgressMonitorFactory;
import org.neo4j.internal.id.DefaultIdGeneratorFactory;
import org.neo4j.internal.id.IdGeneratorFactory;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.io.pagecache.context.CursorContextFactory;
import org.neo4j.io.pagecache.impl.muninn.StoreFile;
import org.neo4j.io.pagecache.tracing.PageCacheTracer;
import org.neo4j.kernel.impl.api.index.IndexProviderMap;
import org.neo4j.logging.AssertableLogProvider;
import org.neo4j.logging.NullLogProvider;
import org.neo4j.memory.EmptyMemoryTracker;
import org.neo4j.storageengine.api.LogMetadataProvider;
import org.neo4j.storageengine.api.LogMetadataProviderImpl;
import org.neo4j.values.ElementIdMapper;
import org.neo4j.wal.EmptyLogTailMetadata;

public class StoreTestUtilities {
    public static final BlockLayoutVersion LATEST_LAYOUT_VERSION = BlockLayoutVersion_V1.INSTANCE;
    public static final InternalRecordSizes DEFAULT_INTERNAL_RECORD_SIZES =
            new InternalRecordSizes(DEFAULT_RECORD_SIZES);

    static BigPropertyValueStore startBigPropertyValuesStore(
            FileSystemAbstraction filesystem, Config config, BlockDatabaseLayout layout, PageCache pageCache)
            throws IOException {
        return BigPropertyValueStore.create(
                layout.getDatabaseName(),
                layout.bigPropertyStore(),
                pageCache,
                new DefaultIdGeneratorFactory(filesystem, immediate(), PageCacheTracer.NULL, layout.getDatabaseName()),
                false,
                CursorContextFactory.NULL_CONTEXT_FACTORY,
                config,
                BareBoneSingleFileStore.NO_MONITOR,
                Stores.openOptions(config, pageCache),
                ctx -> null,
                LATEST_LAYOUT_VERSION);
    }

    static VectorStoreHolder startVectorStores(
            FileSystemAbstraction filesystem, Config config, BlockDatabaseLayout layout, PageCache pageCache)
            throws IOException {
        var vectorStores = new MutableObject<VectorStoreHolder>();
        var factory = VectorStoreHolderFactory.defaultWith(DirectVectorStoreCreator.of(vectorStores::get));
        String databaseName = layout.getDatabaseName();
        IdGeneratorFactory idGeneratorFactory =
                new DefaultIdGeneratorFactory(filesystem, immediate(), PageCacheTracer.NULL, layout.getDatabaseName());
        StoreFile storeFile = layout.vectorStoresStore();
        RecoveryCleanupWorkCollector cleanupWorkCollector = RecoveryCleanupWorkCollector.ignore();
        ImmutableSet<OpenOption> openOptions = Stores.openOptions(config, pageCache);
        vectorStores.setValue(factory.enabledWith(
                filesystem,
                layout,
                databaseName,
                pageCache,
                idGeneratorFactory,
                false,
                CursorContextFactory.NULL_CONTEXT_FACTORY,
                config,
                LATEST_LAYOUT_VERSION,
                EmptyMemoryTracker.INSTANCE,
                NullLogProvider.getInstance(),
                storeFile,
                cleanupWorkCollector,
                PageCacheTracer.NULL,
                openOptions,
                EmptyDependencyResolver.EMPTY_RESOLVER));
        return vectorStores.get();
    }

    public static ConsistencySummaryStatistics assertGraphConsistent(Stores stores)
            throws ConsistencyCheckIncompleteException {
        var summary = new ConsistencySummaryStatistics();
        var logProvider = new AssertableLogProvider(true);
        var checker = new BlockConsistencyChecker(
                new ConsistencyFlags(false, false, ConsistencyFlags.ConstraintFlags.NO_CONSTRAINTS, true, true, true),
                Config.defaults(),
                stores,
                new DefaultIdGeneratorFactory(
                        stores.fs, immediate(), PageCacheTracer.NULL, stores.databaseLayout.getDatabaseName()),
                stores.loadTokens(CursorContext.NULL_CONTEXT),
                ElementIdMapper.PLACEHOLDER,
                IndexProviderMap.EMPTY,
                BlockConsistencyChecker.configuration().withNumberOfThreads(4).withParallelWorkIdsPerChunk(1),
                logProvider.getLog(BlockConsistencyChecker.class),
                summary,
                ProgressMonitorFactory.NONE,
                OutputStream.nullOutputStream(),
                CursorContextFactory.NULL_CONTEXT_FACTORY,
                EmptyMemoryTracker.INSTANCE,
                ConsistencyCheckMonitor.NO_MONITOR);
        checker.check();
        if (!summary.isConsistent()) {
            var message = new StringBuilder("Inconsistencies:");
            var lineIterator = logProvider.logLines();
            for (int i = 0; i < 50 && lineIterator.hasNext(); i++) {
                message.append(String.format("%n%s", lineIterator.next()));
            }
            if (lineIterator.hasNext()) {
                message.append(String.format("%n....."));
            }
            fail(message.toString());
        }
        return summary;
    }

    public static Stores.Builder blockStoresForLatestKernelVersion(
            FileSystemAbstraction fs, BlockDatabaseLayout databaseLayout, PageCache pageCache) {
        return blockStoresForLatestKernelVersion(fs, databaseLayout, pageCache, BlockStoreVersions.INSTANCE);
    }

    public static Stores.Builder blockStoresForLatestKernelVersion(
            FileSystemAbstraction fs,
            BlockDatabaseLayout databaseLayout,
            PageCache pageCache,
            LogMetadataProvider logMetadataProvider) {
        return blockStoresForLatestKernelVersion(
                fs, databaseLayout, pageCache, BlockStoreVersions.INSTANCE, logMetadataProvider);
    }

    public static Stores.Builder blockStoresForLatestKernelVersion(
            FileSystemAbstraction fs,
            BlockDatabaseLayout databaseLayout,
            PageCache pageCache,
            BlockStoreVersions supportedVersions) {
        return Stores.blockStores(
                fs,
                databaseLayout,
                pageCache,
                supportedVersions,
                new LogMetadataProviderImpl(new EmptyLogTailMetadata(Config.defaults())));
    }

    public static Stores.Builder blockStoresForLatestKernelVersion(
            FileSystemAbstraction fs,
            BlockDatabaseLayout databaseLayout,
            PageCache pageCache,
            BlockStoreVersions supportedVersions,
            LogMetadataProvider logMetadataProvider) {
        return Stores.blockStores(fs, databaseLayout, pageCache, supportedVersions, logMetadataProvider);
    }
}
