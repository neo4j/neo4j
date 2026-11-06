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
package org.neo4j.internal.blockformat.counts;

import java.io.IOException;
import java.io.UncheckedIOException;
import org.neo4j.internal.blockformat.dense.DenseRelationshipStore;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.storageengine.api.RelationshipDirection;
import org.neo4j.storageengine.api.TransactionIdStore;

/**
 * Scans the store and rebuilds the {@link BlockGBPTreeRelationshipDegreesStore} contents if the file is missing.
 */
public class BlockDegreesRebuildFromStore implements BlockDegreesRebuilder {
    private final TransactionIdStore txIdStore;

    private final DenseRelationshipStore denseRelationshipStore;

    public BlockDegreesRebuildFromStore(TransactionIdStore txIdStore, DenseRelationshipStore denseRelationshipStore) {
        this.txIdStore = txIdStore;
        this.denseRelationshipStore = denseRelationshipStore;
    }

    @Override
    public long lastCommittedTxId() {
        return txIdStore.getLastCommittedTransactionId();
    }

    @Override
    public void rebuild(BlockDegreeUpdater updater, CursorContext cursorContext, MemoryTracker memoryTracker) {
        try {
            denseRelationshipStore.performUpdates(cursorContext, updater);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    public void rebuild(
            long nodeId,
            int typeId,
            RelationshipDirection direction,
            BlockDegreeUpdater updater,
            CursorContext cursorContext,
            MemoryTracker memoryTracker) {
        try {
            denseRelationshipStore.performUpdates(nodeId, typeId, direction, cursorContext, updater, memoryTracker);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
