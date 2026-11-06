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
package org.neo4j.internal.blockformat.importer;

import static org.neo4j.index.internal.gbptree.RecoveryCleanupWorkCollector.ignore;

import java.io.IOException;
import java.nio.file.OpenOption;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;
import java.util.function.LongSupplier;
import org.eclipse.collections.api.set.ImmutableSet;
import org.neo4j.configuration.Config;
import org.neo4j.internal.blockformat.BlockStoreIdType;
import org.neo4j.internal.blockformat.InMemoryXdIdGenerator;
import org.neo4j.internal.id.DefaultIdGeneratorFactory;
import org.neo4j.internal.id.IdGenerator;
import org.neo4j.internal.id.IdGeneratorFactory;
import org.neo4j.internal.id.IdSlotDistribution;
import org.neo4j.internal.id.IdType;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.io.pagecache.context.CursorContextFactory;
import org.neo4j.io.pagecache.impl.muninn.StoreFile;
import org.neo4j.io.pagecache.tracing.PageCacheTracer;

public class BlockImportIdGeneratorFactory implements IdGeneratorFactory {
    private final IdGeneratorFactory actual;
    /**
     * Vector stores can be added after `BlockBatchImporterLogic#initialize`, by any `BatchNodeWorker` (i.e. Thread)
     * creating a vector of a certain type for the first time. `VectorStore#VectorStore` calls
     * `idGeneratorFactory.open`, which in turn leads to a modification of this map. Therefore, we need a
     * thread-safe map.
     */
    private final Map<IdType, IdGenerator> overridden = new ConcurrentHashMap<>();

    public BlockImportIdGeneratorFactory(FileSystemAbstraction fs, PageCacheTracer pageCacheTracer, String dbName) {
        this.actual = new DefaultIdGeneratorFactory(fs, ignore(), pageCacheTracer, dbName);
    }

    @Override
    public IdGenerator open(
            PageCache pageCache,
            StoreFile storeFile,
            IdType idType,
            LongSupplier highIdScanner,
            long maxId,
            boolean readOnly,
            Config config,
            CursorContextFactory contextFactory,
            ImmutableSet<OpenOption> openOptions,
            IdSlotDistribution slotDistribution)
            throws IOException {
        var actialIdGenerator = actual.open(
                pageCache,
                storeFile,
                idType,
                highIdScanner,
                maxId,
                readOnly,
                config,
                contextFactory,
                openOptions,
                slotDistribution);
        return potentiallyWrap(actialIdGenerator, slotDistribution);
    }

    @Override
    public IdGenerator create(
            PageCache pageCache,
            StoreFile storeFile,
            IdType idType,
            long highId,
            boolean throwIfFileExists,
            long maxId,
            boolean readOnly,
            Config config,
            CursorContextFactory contextFactory,
            ImmutableSet<OpenOption> openOptions,
            IdSlotDistribution slotDistribution)
            throws IOException {
        var actualIdGenerator = actual.create(
                pageCache,
                storeFile,
                idType,
                highId,
                throwIfFileExists,
                maxId,
                readOnly,
                config,
                contextFactory,
                openOptions,
                slotDistribution);
        return potentiallyWrap(actualIdGenerator, slotDistribution);
    }

    private IdGenerator potentiallyWrap(IdGenerator actualIdGenerator, IdSlotDistribution slotDistribution) {
        var idType = actualIdGenerator.idType();
        if (idType == BlockStoreIdType.XD_RELATIONSHIP || idType == BlockStoreIdType.XD_NODE) {
            var overriddenIdGenerator = new InMemoryXdIdGenerator(actualIdGenerator, slotDistribution.idsPerEntry());
            overridden.put(idType, overriddenIdGenerator);
            return overriddenIdGenerator;
        }
        return actualIdGenerator;
    }

    @Override
    public IdGenerator get(IdType idType) {
        return overridden.getOrDefault(idType, actual.get(idType));
    }

    @Override
    public void visit(Consumer<IdGenerator> visitor) {
        throw new UnsupportedOperationException();
    }

    @Override
    public void clearCache(boolean allocationEnabled, CursorContext cursorContext) {
        throw new UnsupportedOperationException();
    }
}
