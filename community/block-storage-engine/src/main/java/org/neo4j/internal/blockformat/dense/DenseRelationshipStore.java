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
package org.neo4j.internal.blockformat.dense;

import java.io.Closeable;
import java.io.IOException;
import java.util.OptionalLong;
import org.eclipse.collections.api.factory.primitive.LongLists;
import org.eclipse.collections.api.list.primitive.MutableLongList;
import org.neo4j.graphdb.Direction;
import org.neo4j.internal.blockformat.BlockByteBuffer;
import org.neo4j.internal.blockformat.counts.BlockDegreeUpdater;
import org.neo4j.internal.helpers.progress.ProgressMonitorFactory;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.io.pagecache.impl.muninn.StoreFile;
import org.neo4j.kernel.impl.index.schema.ConsistencyCheckable;
import org.neo4j.kernel.lifecycle.Lifecycle;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.storageengine.CheckpointableStore;
import org.neo4j.storageengine.api.RelationshipDirection;
import org.neo4j.util.VisibleForTesting;

/**
 * Store for dense node relationships
 */
public sealed interface DenseRelationshipStore extends Lifecycle, Closeable, ConsistencyCheckable, CheckpointableStore
        permits MultiRootDenseRelationshipStore, SingleRootDenseRelationshipStore {

    void visitAllDenseNodes(CursorContext cursorContext, DenseNodeVisitor visitor);

    default void visitAllDenseNodesBatched(
            CursorContext cursorContext, int initialBatchSize, DenseNodeBatchVisitor visitor) {
        MutableLongList currentBatch = LongLists.mutable.withInitialCapacity(initialBatchSize);
        visitAllDenseNodes(cursorContext, new DenseNodeVisitor() {
            private int batchSize = initialBatchSize;

            @Override
            public boolean visit(long nodeId) {
                currentBatch.add(nodeId);
                if (currentBatch.size() == batchSize) {
                    batchSize = visitor.visit(currentBatch.toArray());
                    currentBatch.clear();
                }
                return batchSize == 0;
            }
        });
        if (!currentBatch.isEmpty()) {
            visitor.visit(currentBatch.toArray());
        }
    }

    void visitAllRelationships(CursorContext cursorContext, DenseRelationshipVisitor visitor);

    boolean visitAllRelationships(long nodeId, CursorContext cursorContext, DenseRelationshipVisitor visitor);

    /**
     * @param nodeId node ID to find the internal tree node (page) ID for.
     * @param context context to use for potentially looking up this page ID.
     * @return the tree node (page) ID of the current root of the data tree for {@code nodeId}.
     */
    OptionalLong rootPageId(long nodeId, CursorContext context);

    /**
     * @return true if store has any prefetchable roots that can cause page fault on lookup
     */
    boolean prefetchableRoots();

    void performUpdates(CursorContext cursorContext, BlockDegreeUpdater updater) throws IOException;

    void performUpdates(
            long nodeId,
            int type,
            RelationshipDirection relationshipDirection,
            CursorContext cursorContext,
            BlockDegreeUpdater updater,
            MemoryTracker memoryTracker)
            throws IOException;

    DenseRelationshipCursor allocateCursor(CursorContext cursorContext, MemoryTracker memoryTracker);

    DenseRelationshipCursor allocateCursor(
            CursorContext cursorContext, MemoryTracker memoryTracker, boolean includesChangesFromThisTransaction);

    void getRelationships(
            DenseRelationshipCursor cursor,
            long nodeId,
            int type,
            Direction direction,
            long neighbourNodeId,
            boolean excludeLoops,
            boolean readProperties);

    void getRelationship(
            DenseRelationshipCursor cursor,
            long nodeId,
            int type,
            Direction direction,
            long neighbourNodeId,
            long relationshipId,
            boolean readProperties);

    DenseRelationshipUpdater newUpdater(CursorContext cursorContext);

    /** An updater for a writer that inserts each node's relationships in key order. */
    default DenseRelationshipUpdater newSortedUpdater(CursorContext cursorContext) {
        return newUpdater(cursorContext);
    }

    @Override
    StoreFile storeFile();

    @VisibleForTesting
    void clearCache();

    DenseStoreStats gatherStats(ProgressMonitorFactory progressMonitor, int numberOfThreads, long numDenseNodes);

    interface DenseRelationshipVisitor {
        /**
         * Called before dense relationships for a node are visited.
         * @param nodeId the node ID whose relationships are being visited.
         * @return <code>true</code> to terminate the iteration, <code>false</code> to continue.
         */
        default boolean visitNodeBefore(long nodeId) {
            return false;
        }

        /**
         * @param relationshipId the ID of the relationship
         * @param nodeId the source node
         * @param type the relationship type
         * @param neighbourId the target node of the relationship
         * @param direction the direction of the relationship between the source and target nodes
         * @param properties the properties associated with this relationship
         * @param effectiveKeySize the size in bytes of the key (effective size, not including tree overhead)
         * @param effectiveValueSize the size in bytes of the value (effective size, not including tree overhead)
         * @return <code>true</code> to terminate the iteration, <code>false</code> to continue.
         */
        boolean visit(
                long relationshipId,
                long nodeId,
                int type,
                long neighbourId,
                RelationshipDirection direction,
                BlockByteBuffer properties,
                boolean propertiesOffloaded,
                int effectiveKeySize,
                int effectiveValueSize);

        /**
         * Called after all relationships for a certain node has been visited.
         * @param nodeId the node ID whose relationships were just visited, also the same as that of the most recent
         * call to {@link #visitNodeBefore(long)}.
         * @return <code>true</code> to terminate the iteration, <code>false</code> to continue.
         */
        default boolean visitNodeAfter(long nodeId) {
            return false;
        }
    }

    interface DenseNodeVisitor {
        boolean visit(long nodeId);
    }

    interface DenseNodeBatchVisitor {
        /**
         * @param nodeIds the batch of node IDs.
         * @return the batch size to use after this batch. This can be used to reduce adapt batch size dynamically
         * throughout the scan. Or {@code 0} meaning stop the scan.
         */
        int visit(long[] nodeIds);
    }
}
