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

import static org.neo4j.index.internal.gbptree.RecoveryCleanupWorkCollector.immediate;
import static org.neo4j.internal.blockformat.BlockLimitations.MAX_NODE_ID;
import static org.neo4j.internal.id.IdSlotDistribution.SINGLE_IDS;
import static org.neo4j.io.async.AsyncBlockAccessor.EMPTY_ASYNC_BLOCK_ACCESSOR;

import java.io.IOException;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import org.neo4j.configuration.Config;
import org.neo4j.internal.blockformat.importer.Completion;
import org.neo4j.internal.helpers.progress.ProgressMonitorFactory;
import org.neo4j.internal.id.DefaultIdGeneratorFactory;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.io.pagecache.context.CursorContextFactory;
import org.neo4j.io.pagecache.impl.muninn.StoreFile;
import org.neo4j.io.pagecache.tracing.PageCacheTracer;

public class BlockX1IdGeneratorRebuilder implements Completion {
    private final FileSystemAbstraction fileSystem;
    private final PageCache pageCache;
    private final BlockDatabaseLayout databaseLayout;
    private final Config config;
    private final Stores stores;
    private final ProgressMonitorFactory progressFactory;
    private final PageCacheTracer pageCacheTracer;
    private final CursorContextFactory contextFactory;
    private Path rebuiltIdFile;
    private Path idFile;

    public BlockX1IdGeneratorRebuilder(
            FileSystemAbstraction fileSystem,
            PageCache pageCache,
            BlockDatabaseLayout databaseLayout,
            Config config,
            Stores stores,
            ProgressMonitorFactory progressFactory,
            PageCacheTracer pageCacheTracer,
            CursorContextFactory contextFactory) {
        this.fileSystem = fileSystem;
        this.pageCache = pageCache;
        this.databaseLayout = databaseLayout;
        this.config = config;
        this.stores = stores;
        this.progressFactory = progressFactory;
        this.pageCacheTracer = pageCacheTracer;
        this.contextFactory = contextFactory;
    }

    @Override
    public void run() throws IOException {
        var idGeneratorFactory = new DefaultIdGeneratorFactory(
                fileSystem, immediate(), pageCacheTracer, databaseLayout.getDatabaseName());
        idFile = databaseLayout.idFile(BlockDatabaseFile.SHARED_X1_STORE).get().baseSegment();
        rebuiltIdFile = idFile.resolveSibling("rebuilt-x1.id");
        try (var idGenerator = idGeneratorFactory.open(
                        pageCache,
                        new StoreFile(rebuiltIdFile),
                        BlockStoreIdType.X1,
                        () -> 0,
                        MAX_NODE_ID,
                        false,
                        config,
                        contextFactory,
                        stores.openOptions,
                        SINGLE_IDS);
                var cursorContext = contextFactory.create("Rebuild ID generator")) {
            idGenerator.start(stores.x1Store.freeIdsForRebuild(cursorContext, progressFactory), cursorContext);
            try (var flushEvent = pageCacheTracer.beginFileFlush()) {
                idGenerator.checkpoint(flushEvent, EMPTY_ASYNC_BLOCK_ACCESSOR, cursorContext);
            }
        }
    }

    @Override
    public void close() throws Exception {
        if (rebuiltIdFile != null) {
            fileSystem.renameFile(rebuiltIdFile, idFile, StandardCopyOption.REPLACE_EXISTING);
        }
    }
}
