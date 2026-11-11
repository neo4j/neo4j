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
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.kernel.impl.index.schema.ConsistencyCheckable;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.storageengine.CheckpointableStore;
import org.neo4j.storageengine.api.Degrees;
import org.neo4j.storageengine.api.RelationshipDirection;
import org.neo4j.storageengine.api.RelationshipSelection;

public interface BlockRelationshipDegreesStore extends AutoCloseable, ConsistencyCheckable, CheckpointableStore {

    BlockDegreeUpdater updater(long txId, boolean isLast, CursorContext cursorContext);

    BlockDegreeUpdater recoveryUpdater(long txId, boolean isLast, CursorContext cursorContext);

    BlockDegreeUpdater reverseRecoveryUpdater(long txId, CursorContext cursorContext);

    BlockDegreeUpdater rollbackUpdater(long transactionId, CursorContext cursorContext);

    /**
     * For transactions that don't have any updates, this shortcut that notifies the store about the transaction
     * having been processed can be used instead of getting an Updater.
     *
     * @param txId id of the transaction that had no changes but should still be seen.
     * @param cursorContext underlying page cursor context
     */
    void noCountUpdate(long txId, CursorContext cursorContext);

    BlockDegreeUpdater directParallelUpdater(CursorContext cursorContext);

    void degrees(long nodeId, Degrees.Mutator degrees, CursorContext cursorContext);

    void degrees(long nodeId, Degrees.Mutator degrees, RelationshipSelection selection, CursorContext cursorContext);

    /**
     * Iterates over all non-zero relationship-degree counts and feeds them to the provided visitor, used in consistency checking
     *
     * @param visitor receives each degree entry via {@link NodeDegreeVisitor#degree(long, int, RelationshipDirection, long)}.
     * @param cursorContext cursor context used for page-cache access/tracing during the scan.
     */
    void accept(NodeDegreeVisitor visitor, CursorContext cursorContext);

    void start(CursorContext context, MemoryTracker memoryTracker) throws IOException;

    void catchUpToTransactionId(long lastCommittedTransactionId);
}
