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
package org.neo4j.internal.blockformat.indexcommand;

import static org.neo4j.common.EntityType.RELATIONSHIP;
import static org.neo4j.internal.blockformat.indexcommand.IndexCommandConversion.convertCommandToIndexEntryUpdate;

import java.io.IOException;
import org.neo4j.internal.blockformat.BlockApplier;
import org.neo4j.internal.blockformat.NodeCommand;
import org.neo4j.internal.blockformat.RelationshipsCommand;
import org.neo4j.internal.blockformat.Stores;
import org.neo4j.internal.schema.SchemaCache;
import org.neo4j.io.pagecache.PageCursor;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.storageengine.api.StorageCommand;
import org.neo4j.storageengine.api.TransactionApplicationMode;

/**
 * This applier applies {@link IndexUpdateCommand}s to the store. When encounter such command it processes it and does NOT pass to the delegate.
 */
public class BlockIndexUpdateCommandApplier implements BlockApplier {
    private final BlockApplier delegate;
    private final DirectIndexUpdatesListener indexUpdatesListener;
    private final SchemaCache schemaCache;
    private final IndexCommandSelector commandSelector;
    private final Stores stores;
    private final CursorContext cursorContext;

    public BlockIndexUpdateCommandApplier(
            BlockApplier delegate,
            DirectIndexUpdatesListener indexUpdatesListener,
            SchemaCache schemaCache,
            TransactionApplicationMode mode,
            Stores stores,
            CursorContext cursorContext) {
        this.delegate = delegate;
        this.indexUpdatesListener = indexUpdatesListener;
        this.schemaCache = schemaCache;
        this.commandSelector = mode.isReverseStep() ? IndexCommandSelector.REVERSE : IndexCommandSelector.NORMAL;
        this.stores = stores;
        this.cursorContext = cursorContext;
    }

    @Override
    public void beginTx(long transactionId, long appendIndex, boolean isLast) {
        delegate.beginTx(transactionId, appendIndex, isLast);
    }

    @Override
    public void forDirectApplication(boolean counts, boolean degrees) {
        delegate.forDirectApplication(counts, degrees);
    }

    @Override
    public boolean visit(StorageCommand element) throws IOException {
        if (element instanceof IndexUpdateCommand<?> indexUpdateCommand) {
            convertCommandToIndexEntryUpdate(indexUpdateCommand, schemaCache::getIndex, commandSelector)
                    .ifPresent(indexUpdatesListener::indexUpdate);
            if (indexUpdateCommand instanceof TokenIndexUpdateCommand tic && RELATIONSHIP == tic.getEntityType()) {
                try (PageCursor pageCursor = stores.x1Store.openWriteCursor(cursorContext)) {
                    if (!stores.x1Store.node.positionCursor(pageCursor, indexUpdateCommand.getEntityId())) {
                        throw new IOException("X1 page does not exist for node " + indexUpdateCommand.getEntityId());
                    }
                }
            }
            return false;
        }
        assert noIndexData(element) : "Index data should be null for " + element;
        return delegate.visit(element);
    }

    private boolean noIndexData(StorageCommand element) {
        if (element instanceof NodeCommand nodeCommand) {
            return nodeCommand.indexData == null;
        }
        if (element instanceof RelationshipsCommand relationshipsCommand) {
            if (relationshipsCommand.sparseIndexData != null) {
                return false;
            }
            if (relationshipsCommand.denseRelationships != null) {
                for (var denseRelationship : relationshipsCommand.denseRelationships) {
                    if (denseRelationship.getIndexData() != null) {
                        return false;
                    }
                }
            }
        }
        return true;
    }

    @Override
    public void close() throws Exception {
        try (delegate;
                indexUpdatesListener) {}
    }
}
