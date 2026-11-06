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

import static org.neo4j.dbms.database.readonly.DatabaseReadOnlyChecker.readOnly;
import static org.neo4j.kernel.impl.factory.DbmsInfo.TOOL;
import static org.neo4j.kernel.impl.index.schema.SchemaIndexExtensionLoader.instantiateExtensions;

import org.neo4j.collection.Dependencies;
import org.neo4j.configuration.Config;
import org.neo4j.dbms.systemgraph.TopologyGraphDbmsModel.HostedOnMode;
import org.neo4j.index.internal.gbptree.RecoveryCleanupWorkCollector;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.layout.DatabaseLayout;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.io.pagecache.context.CursorContextFactory;
import org.neo4j.io.pagecache.impl.muninn.VersionStorage;
import org.neo4j.io.pagecache.tracing.PageCacheTracer;
import org.neo4j.kernel.KernelVersionProviders;
import org.neo4j.kernel.impl.api.index.IndexProviderMap;
import org.neo4j.kernel.lifecycle.LifeSupport;
import org.neo4j.logging.internal.LogService;
import org.neo4j.monitoring.Monitors;
import org.neo4j.scheduler.JobScheduler;
import org.neo4j.token.TokenHolders;

/**
 * A real {@link IndexProviderMap} for a tool that is about to read somebody else's store.
 *
 * <h2>Why {@code IndexProviderMap.EMPTY} is not good enough</h2>
 * It looks like "this tool has no opinion about indexes" and it means "resolve every index to
 * {@code IndexProvider.EMPTY}". The consistency checker then gets an {@code IndexAccessor.Adapter} for every
 * rule in the store. A property index survives that - the checker does nothing with the accessor it cannot
 * do with a stub - but a <em>token</em> index does not: the checker calls {@code newAllEntriesTokenReader} on
 * it unconditionally and the adapter answers {@code UnsupportedOperationException: Not supported for Adapter},
 * which surfaces as "Consistency check did not complete" with no mention of indexes anywhere in it.
 * <p>
 * This went unnoticed because this pipeline's stores had no indexes in them at all until the importer started
 * writing the two lookup indexes every store is supposed to have. Passing the real providers is not just a way
 * to stop that error: it is what makes the checker read the index contents and check them against the store,
 * which for these stores it has never done.
 */
public final class BlockIndexProviders {
    private BlockIndexProviders() {}

    /**
     * @param life the caller's lifecycle; the providers and the extensions behind them are added to it and
     * are usable until it is shut down.
     * @return providers for every index type the product ships, over this store.
     */
    public static IndexProviderMap create(
            LifeSupport life,
            Config config,
            DatabaseLayout layout,
            FileSystemAbstraction fileSystem,
            PageCache pageCache,
            JobScheduler jobScheduler,
            LogService logService,
            TokenHolders tokenHolders,
            CursorContextFactory contextFactory,
            PageCacheTracer pageCacheTracer) {
        Monitors monitors = new Monitors();
        RecoveryCleanupWorkCollector cleanup = RecoveryCleanupWorkCollector.ignore();
        var extensions = life.add(instantiateExtensions(
                layout,
                fileSystem,
                config,
                logService,
                pageCache,
                jobScheduler,
                cleanup,
                TOOL,
                monitors,
                tokenHolders,
                pageCacheTracer,
                readOnly()));
        var dependencies = new Dependencies(extensions);
        dependencies.satisfyDependency(VersionStorage.EMPTY_STORAGE);
        return life.add(org.neo4j.kernel.impl.transaction.state.StaticIndexProviderMapFactory.create(
                life,
                config,
                KernelVersionProviders.latestFromConfig(config),
                pageCache,
                fileSystem,
                logService,
                monitors,
                readOnly(),
                HostedOnMode.SINGLE,
                cleanup,
                layout,
                tokenHolders,
                jobScheduler,
                contextFactory,
                pageCacheTracer,
                dependencies));
    }
}
