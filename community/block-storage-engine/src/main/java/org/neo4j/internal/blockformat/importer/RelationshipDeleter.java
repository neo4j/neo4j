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

import static org.neo4j.internal.blockformat.BlockNodeCursor.BlockCursorType.IMPORT;
import static org.neo4j.internal.blockformat.CursorAccessPatternTracer.NO_TRACING;
import static org.neo4j.internal.blockformat.importer.BatchRelationshipsWorker.gatherCounts;

import java.io.Closeable;
import java.io.IOException;
import java.util.List;
import org.eclipse.collections.api.factory.primitive.IntLists;
import org.eclipse.collections.api.list.primitive.MutableIntList;
import org.eclipse.collections.api.map.primitive.LongObjectMap;
import org.neo4j.internal.blockformat.BlockNodeCursor;
import org.neo4j.internal.blockformat.BlockTransactionApplier;
import org.neo4j.internal.blockformat.GraphUpdates.SerializationContext;
import org.neo4j.internal.blockformat.MutableRelationships;
import org.neo4j.internal.blockformat.MutableRelationships.Relationship;
import org.neo4j.internal.blockformat.Stores;
import org.neo4j.internal.blockformat.importer.BlockBatchImporterLogic.BatchingCounts;
import org.neo4j.internal.blockformat.importer.RangeImportContext.ApplyingPassContext;
import org.neo4j.internal.blockformat.importer.RelationshipDeletions.RelationshipData;
import org.neo4j.io.IOUtils;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.storageengine.api.CountsDelta;

/**
 * Deletes relationships from the store, through a shared {@link RangeImportContext}. Used to remove relationships that
 * were written but later found to violate a schema constraint (see {@link StoreWritingStep}). Consumes the
 * per-node data produced by {@link RelationshipDeletions#asPerNodeDeletions}.
 */
class RelationshipDeleter implements Closeable {
    private final BlockTransactionApplier applier;
    private final SerializationContext serializationContext;
    private final BatchingCounts countsUpdater;
    private final CountsDelta counts = new CountsDelta();
    private final MutableIntList labels = IntLists.mutable.empty();
    private final BlockNodeCursor nodeCursor;

    RelationshipDeleter(
            ApplyingPassContext writeContext,
            Stores stores,
            CursorContext cursorContext,
            MemoryTracker memoryTracker,
            BatchingCounts countsUpdater) {
        this.applier = writeContext.applier();
        this.serializationContext = writeContext.serializationContext();
        this.countsUpdater = countsUpdater;
        this.nodeCursor = new BlockNodeCursor(
                stores, NO_TRACING, cursorContext, writeContext.storeCursors(), memoryTracker, IMPORT);
    }

    void delete(LongObjectMap<List<RelationshipData>> relationshipsPerNode) throws IOException {
        // Every node referenced here still exists (relationships are deleted before nodes), so each side of a
        // relationship is removed from the node it belongs to.
        for (long nodeId : relationshipsPerNode.keySet().toSortedArray()) {
            readLabelsForNode(nodeId);
            var relationships = MutableRelationships.update(true, true);
            for (RelationshipData relationship : relationshipsPerNode.get(nodeId)) {
                boolean outgoing = relationship.startNode() == nodeId;
                long otherNodeId = outgoing ? relationship.endNode() : relationship.startNode();
                gatherCounts(counts, labels, outgoing, nodeId == otherNodeId, relationship.type(), -1);
                relationships.track(Relationship.delete(
                        relationship.relationshipId(), nodeId, otherNodeId, relationship.type(), outgoing));
            }
            applier.handle(relationships.update(nodeId, serializationContext));
        }
    }

    private void readLabelsForNode(long nodeId) {
        labels.clear();
        nodeCursor.single(nodeId);
        if (!nodeCursor.next()) {
            throw new IllegalStateException("X1(" + nodeId + ") doesn't exist");
        }
        labels.addAll(nodeCursor.labels());
    }

    @Override
    public void close() throws IOException {
        // The store cursors belong to the write context, which closes them.
        IOUtils.closeAll(() -> countsUpdater.flush(counts), nodeCursor);
    }
}
