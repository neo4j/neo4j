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

import static org.neo4j.io.async.AsyncBlockAccessor.EMPTY_ASYNC_BLOCK_ACCESSOR;

import java.io.IOException;
import org.neo4j.exceptions.UnderlyingStorageException;
import org.neo4j.internal.blockformat.metadata.GBPTreeSchemaStore;
import org.neo4j.internal.kernel.api.exceptions.schema.MalformedSchemaRuleException;
import org.neo4j.internal.schema.SchemaRule;
import org.neo4j.io.IOUtils;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.io.pagecache.tracing.DatabaseFlushEvent;
import org.neo4j.io.pagecache.tracing.PageCacheTracer;
import org.neo4j.kernel.KernelVersion;
import org.neo4j.storageengine.migration.SchemaRuleMigrationAccessExtended;
import org.neo4j.token.TokenHolders;

public class SchemaRuleMigrationAccessImplExtended implements SchemaRuleMigrationAccessExtended {

    private final GBPTreeSchemaStore schemaStore;
    private final Stores stores;
    private final PageCache pageCache;
    private final PageCacheTracer pageCacheTracer;
    private final CursorContext cursorContext;
    private final TokenHolders tokenHolders;
    private final KernelVersion kernelVersion;

    SchemaRuleMigrationAccessImplExtended(
            Stores stores,
            KernelVersion kernelVersion,
            PageCache pageCache,
            PageCacheTracer pageCacheTracer,
            CursorContext cursorContext,
            TokenHolders tokenHolders) {
        this.stores = stores;
        this.schemaStore = stores.schemaStore;
        this.pageCache = pageCache;
        this.pageCacheTracer = pageCacheTracer;
        this.cursorContext = cursorContext;
        this.tokenHolders = tokenHolders;
        this.kernelVersion = kernelVersion;
    }

    @Override
    public TokenHolders tokenHolders() {
        return tokenHolders;
    }

    @Override
    public Iterable<SchemaRule> getAll() {
        try {
            return schemaStore.loadRules(false, cursorContext);
        } catch (MalformedSchemaRuleException e) {
            throw new RuntimeException(e);
        }
    }

    @Override
    public void writeSchemaRule(SchemaRule rule) {
        try {
            schemaStore.writeRule(rule, kernelVersion, cursorContext);
            schemaStore.idGenerator().setHighestPossibleIdInUse(rule.getId());
        } catch (IOException e) {
            throw new UnderlyingStorageException(e);
        }
    }

    @Override
    public void deleteSchemaRule(long id) {
        try {
            schemaStore.deleteRule(id, cursorContext);
        } catch (IOException e) {
            throw new UnderlyingStorageException(e);
        }
    }

    @Override
    public long nextId() {
        return schemaStore.idGenerator().nextId(cursorContext);
    }

    @Override
    public void close() throws IOException {
        try (DatabaseFlushEvent databaseFlushEvent = pageCacheTracer.beginDatabaseFlush()) {
            pageCache.flushAndForce(databaseFlushEvent);
            // The stores are trees - checkpoint to get the data into the stable generation.
            stores.checkpoint(databaseFlushEvent, EMPTY_ASYNC_BLOCK_ACCESSOR, cursorContext);
        }
        IOUtils.closeAllUnchecked(stores, cursorContext);
    }
}
