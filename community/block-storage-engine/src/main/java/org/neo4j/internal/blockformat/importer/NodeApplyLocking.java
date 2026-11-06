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

import java.util.function.IntPredicate;
import org.neo4j.internal.blockformat.RelationshipTypeBloomFilter;
import org.neo4j.internal.helpers.collection.LfuCache;

/**
 * Combines {@link NodeLocks} with information about which node's relationship types are dense to
 * potentially avoid locking in some scenarios. Typically, during the "apply" phase of relationship import
 * there's no need for locking since there are no applier threads applying concurrently to the same node,
 * however when applying relationships during the "register" phase if there are a lot of relationships
 * for a given node there may be a need for multiple threads to apply relationships for the same node
 * concurrently. In this scenario locking can be avoided if the applied relationships are known to be dense already.
 */
public interface NodeApplyLocking {
    /**
     * @param nodeId the node ID for which all checks will be made.
     * @return an instance to checking locking of various relationship types for the given node.
     * The interaction with this checker may end up locking the node, which will then be unlocked on closing it.
     */
    LockChecker checker(long nodeId);

    /**
     * Locks the given node, first awaiting the lock to be available.
     * @param nodeId the node ID to lock.
     */
    void lockNode(long nodeId);

    /**
     * Unlocks a node ID previously locked with {@link #lockNode(long)}.
     * @param nodeId the node ID to unlock.
     */
    void unlockNode(long nodeId);

    /**
     * Updates information about which types are dense for the given node.
     * @param nodeId node ID to update dense relationship type information about.
     * @param relationshipTypeBloomFilter the relationship type filter containing the information about
     * dense relationship types.
     */
    void updateDenseTypeInformation(long nodeId, RelationshipTypeBloomFilter relationshipTypeBloomFilter);

    interface LockChecker extends AutoCloseable {
        /**
         * Checks dense relationship type information and potentially locks the node, if the given type
         * for the given node isn't dense.
         * @param relationshipType the relationship type to check.
         */
        void maybeLock(int relationshipType);

        /**
         * @return {@code true} if the node was locked in any of the previous calls to {@link #maybeLock(int)},
         * otherwise {@code false}.
         */
        boolean wasLocked();

        /**
         * Unlocks the node, if it was locked in any of the previous calls to {@link #maybeLock(int)}.
         */
        @Override
        void close();
    }

    class NodeApplyLocker implements NodeApplyLocking {
        // Amounts to ~10MiB worth of heap space
        private static final int DEFAULT_NUM_TRACKED_DENSE = 100_000;

        private final LfuCache<Long, RelationshipTypeBloomFilter> denseNodeFilters;
        private final NodeLocks nodeLocks;

        NodeApplyLocker(long highNodeId) {
            this(highNodeId, DEFAULT_NUM_TRACKED_DENSE);
        }

        NodeApplyLocker(long highNodeId, int maxNumTrackedNodes) {
            this.denseNodeFilters = new LfuCache<>("denseNodeFilters", Math.max(maxNumTrackedNodes, 10));
            this.nodeLocks = new NodeLocks(highNodeId);
        }

        @Override
        public LockChecker checker(long nodeId) {
            var filter = denseNodeFilters.get(nodeId);
            return new DenseAwareLockChecker(
                    nodeLocks, nodeId, relationshipType -> filter != null && filter.mayHaveType(relationshipType));
        }

        @Override
        public void lockNode(long nodeId) {
            nodeLocks.lock(nodeId);
        }

        @Override
        public void unlockNode(long nodeId) {
            nodeLocks.unlock(nodeId);
        }

        @Override
        public void updateDenseTypeInformation(long nodeId, RelationshipTypeBloomFilter relationshipTypeBloomFilter) {
            denseNodeFilters.put(nodeId, relationshipTypeBloomFilter);
        }
    }

    /**
     * Basic implementation of a {@link LockChecker} which uses an {@link IntPredicate} for checking whether
     * a node is dense {@link NodeLocks} to lock, and eventually unlock it.
     */
    class DenseAwareLockChecker implements LockChecker {
        private final NodeLocks nodeLocks;
        private final long nodeId;
        private final IntPredicate isDenseCheck;
        private int prevType = -1;
        private boolean prevIsDense;
        private boolean locked;

        protected DenseAwareLockChecker(NodeLocks nodeLocks, long nodeId, IntPredicate isDenseCheck) {
            this.nodeLocks = nodeLocks;
            this.nodeId = nodeId;
            this.isDenseCheck = isDenseCheck;
        }

        @Override
        public void maybeLock(int relationshipType) {
            if (!locked && !isDense(relationshipType)) {
                this.nodeLocks.lock(nodeId);
                locked = true;
            }
        }

        @Override
        public boolean wasLocked() {
            return locked;
        }

        @Override
        public void close() {
            if (locked) {
                this.nodeLocks.unlock(nodeId);
                locked = false;
            }
        }

        private boolean isDense(int relationshipType) {
            if (relationshipType == prevType) {
                return prevIsDense;
            }

            prevType = relationshipType;
            prevIsDense = isDenseCheck.test(relationshipType);
            return prevIsDense;
        }
    }

    LockChecker EMPTY_CHECKER = new LockChecker() {
        @Override
        public void maybeLock(int relationshipType) {}

        @Override
        public boolean wasLocked() {
            return false;
        }

        @Override
        public void close() {}
    };

    NodeApplyLocking EMPTY = new NodeApplyLocking() {
        @Override
        public LockChecker checker(long nodeId) {
            return EMPTY_CHECKER;
        }

        @Override
        public void updateDenseTypeInformation(long nodeId, RelationshipTypeBloomFilter relationshipTypeBloomFilter) {}

        @Override
        public void lockNode(long nodeId) {}

        @Override
        public void unlockNode(long nodeId) {}
    };
}
