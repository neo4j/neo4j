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

import static org.neo4j.internal.blockformat.CursorAccessPatternTracer.NO_TRACING;

import java.util.ArrayList;
import java.util.List;
import org.eclipse.collections.api.block.comparator.primitive.LongComparator;
import org.eclipse.collections.api.factory.primitive.LongObjectMaps;
import org.eclipse.collections.api.list.primitive.LongList;
import org.eclipse.collections.api.map.primitive.LongObjectMap;
import org.eclipse.collections.api.map.primitive.MutableLongObjectMap;
import org.eclipse.collections.api.set.primitive.LongSet;
import org.neo4j.batchimport.api.input.ApplicationMode;
import org.neo4j.internal.blockformat.BlockCachedStoreCursors;
import org.neo4j.internal.blockformat.BlockRelationshipScanCursor;
import org.neo4j.internal.blockformat.RelationshipId;
import org.neo4j.internal.blockformat.Stores;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.io.pagecache.context.CursorContextFactory;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.storageengine.api.cursor.StoreCursors;

/**
 * Contains logic around gathering relationship IDs to be deleted, reading their data (nodes, type and direction)
 * as efficiently and sequentially as possible and finally converting this data into a
 * {@link org.neo4j.internal.blockformat.importer.BatchCollector.RelationshipBatch} which naturally can be
 * applied using a {@link org.neo4j.internal.blockformat.importer.BatchRelationshipsWorker.RelationshipDataApplier}.
 */
class RelationshipDeletions implements AutoCloseable {
    private final CursorContext cursorContext;
    private final StoreCursors storeCursors;
    private final BlockRelationshipScanCursor relationshipCursor;

    RelationshipDeletions(Stores stores, CursorContextFactory contextFactory, MemoryTracker memoryTracker) {
        this.cursorContext = contextFactory.create("Read violating relationships");
        this.storeCursors = new BlockCachedStoreCursors(stores, cursorContext);
        this.relationshipCursor = new BlockRelationshipScanCursor(
                stores, NO_TRACING, cursorContext, storeCursors, memoryTracker, stores.cursorSelector());
    }

    BatchCollector.RelationshipBatch asRelationshipBatch(LongSet relationshipIds) {
        var relationshipsPerNode = LongObjectMaps.mutable.<List<RelationshipData>>empty();
        trackRelationshipIdsByNode(relationshipIds, true, relationshipsPerNode);
        return wrap(relationshipsPerNode);
    }

    /**
     * Reads the given relationships and groups them per node.
     * @param startAndEndNodeRelationshipIds the relationships to group by both its start and end nodes
     * @param lowerRangeNodeRelationshipIds the relationships to group by only its start node
     * @return the relationships grouped by a node ID
     */
    LongObjectMap<List<RelationshipData>> asPerNodeDeletions(
            LongSet startAndEndNodeRelationshipIds, List<LongSet> lowerRangeNodeRelationshipIds) {
        var relationshipsPerNode = LongObjectMaps.mutable.<List<RelationshipData>>empty();
        trackRelationshipIdsByNode(startAndEndNodeRelationshipIds, true, relationshipsPerNode);
        for (var relationshipIds : lowerRangeNodeRelationshipIds) {
            trackRelationshipIdsByNode(relationshipIds, false, relationshipsPerNode);
        }
        return relationshipsPerNode;
    }

    private void trackRelationshipIdsByNode(
            LongSet relationshipIds,
            boolean trackBothSideOfRelationship,
            MutableLongObjectMap<List<RelationshipData>> relationshipsPerNode) {
        var semiSortedRelationshipIds = sortByNodeId(relationshipIds).longIterator();
        while (semiSortedRelationshipIds.hasNext()) {
            var relationshipId = semiSortedRelationshipIds.next();
            relationshipCursor.single(relationshipId);
            if (!relationshipCursor.next()) {
                throw new IllegalStateException("Couldn't find relationship with ID " + relationshipId);
            }
            var data = new RelationshipData(
                    relationshipCursor.entityReference(),
                    relationshipCursor.sourceNodeReference(),
                    relationshipCursor.targetNodeReference(),
                    relationshipCursor.type());
            relationshipsPerNode
                    .getIfAbsentPut(data.startNode(), ArrayList::new)
                    .add(data);
            if (trackBothSideOfRelationship && data.startNode() != data.endNode()) {
                relationshipsPerNode
                        .getIfAbsentPut(data.endNode(), ArrayList::new)
                        .add(data);
            }
        }
    }

    private BatchCollector.RelationshipBatch wrap(MutableLongObjectMap<List<RelationshipData>> relationshipsPerNode) {
        var x1Ids = relationshipsPerNode.keySet().toSortedArray();
        return new BatchCollector.RelationshipBatch() {
            private int x1IdsIndex = -1;

            @Override
            public boolean nextNode() {
                if (x1IdsIndex + 1 < x1Ids.length) {
                    x1IdsIndex++;
                    return true;
                }
                return false;
            }

            @Override
            public BatchCollector.RelationshipIterator relationships() {
                long nodeId = x1Ids[x1IdsIndex];
                var relationships = relationshipsPerNode.get(nodeId).iterator();
                return new BatchCollector.RelationshipIterator() {
                    private RelationshipData relationship;
                    private boolean outgoing;

                    @Override
                    public boolean next() {
                        if (!relationships.hasNext()) {
                            return false;
                        }
                        relationship = relationships.next();
                        outgoing = relationship.startNode == nodeId;
                        return true;
                    }

                    @Override
                    public long relationshipId() {
                        return relationship.relationshipId();
                    }

                    @Override
                    public long nodeId() {
                        return nodeId;
                    }

                    @Override
                    public long otherNodeId() {
                        return outgoing ? relationship.endNode : relationship.startNode;
                    }

                    @Override
                    public long startNodeId() {
                        return relationship.startNode;
                    }

                    @Override
                    public int type() {
                        return relationship.type;
                    }

                    @Override
                    public boolean outgoing() {
                        return outgoing;
                    }

                    @Override
                    public byte[] properties() {
                        return null;
                    }

                    @Override
                    public boolean propertiesOffloaded() {
                        return false;
                    }

                    @Override
                    public ApplicationMode mode() {
                        return ApplicationMode.DELETE;
                    }
                };
            }
        };
    }

    private LongList sortByNodeId(LongSet relationshipIdIterator) {
        return relationshipIdIterator.toSortedList(
                (LongComparator) (id1, id2) -> Long.compare(nodeIdOf(id1), nodeIdOf(id2)));
    }

    private static long nodeIdOf(long relationshipId) {
        return RelationshipId.isMapped(relationshipId)
                ? Long.MAX_VALUE
                : RelationshipId.LocalScheme.decode(relationshipId).nodeId(relationshipId);
    }

    @Override
    public void close() {
        //noinspection EmptyTryBlock
        try (cursorContext;
                storeCursors;
                relationshipCursor) {
            // just close them all
        }
    }

    record RelationshipData(long relationshipId, long startNode, long endNode, int type) {}
}
