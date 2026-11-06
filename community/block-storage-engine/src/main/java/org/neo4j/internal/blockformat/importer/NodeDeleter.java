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

import static org.neo4j.token.api.TokenConstants.ANY_LABEL;

import java.io.Closeable;
import java.io.IOException;
import org.neo4j.internal.blockformat.BlockTransactionApplier;
import org.neo4j.internal.blockformat.GraphUpdates.SerializationContext;
import org.neo4j.internal.blockformat.MutableNode;
import org.neo4j.internal.blockformat.MutableRelationships;
import org.neo4j.internal.blockformat.importer.BlockBatchImporterLogic.BatchingCounts;
import org.neo4j.internal.blockformat.importer.RangeImportContext.ApplyingPassContext;
import org.neo4j.internal.kernel.api.exceptions.DeletedNodeStillHasRelationshipsException;
import org.neo4j.storageengine.api.CountsDelta;

/**
 * Deletes nodes from the store, one id at a time, through a shared {@link RangeImportContext}. Used to remove nodes that
 * were written but later found to violate a schema constraint (see {@link StoreWritingStep}). The node's empty
 * relationships record is deleted along with it; the node is expected to have no actual relationships by this point
 * (violating relationships are deleted first).
 */
class NodeDeleter implements Closeable {
    private final BlockTransactionApplier applier;
    private final SerializationContext serializationContext;
    private final BatchingCounts countsUpdater;
    private final CountsDelta counts = new CountsDelta();

    NodeDeleter(ApplyingPassContext writeContext, BatchingCounts countsUpdater) {
        this.applier = writeContext.applier();
        this.serializationContext = writeContext.serializationContext();
        this.countsUpdater = countsUpdater;
    }

    void delete(long nodeId) throws IOException {
        var command = MutableNode.delete().serialize(nodeId, serializationContext);
        applier.handle(command);
        try {
            applier.handle(MutableRelationships.delete().delete(nodeId, serializationContext));
        } catch (DeletedNodeStillHasRelationshipsException e) {
            throw new IllegalStateException(e);
        }

        // Adjust label counts and remove from label index. If the node had no labels there will be no index data.
        for (int label : command.removedAndAddedLabels().getLeft()) {
            counts.incrementNodeCount(label, -1);
        }
        counts.incrementNodeCount(ANY_LABEL, -1);
    }

    @Override
    public void close() throws IOException {
        countsUpdater.flush(counts);
    }
}
