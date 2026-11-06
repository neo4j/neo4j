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

import static org.neo4j.util.Preconditions.checkState;

import org.neo4j.lock.LockType;
import org.neo4j.lock.ResourceLocker;
import org.neo4j.lock.ResourceType;
import org.neo4j.storageengine.api.StorageCommand;
import org.neo4j.storageengine.api.txstate.ReadableTransactionState;

public interface CommandLockVerification {
    void verifySufficientlyLocked(StorageCommand command);

    default void assertLocked(
            ResourceLocker locker, long id, ResourceType resource, LockType type, StorageCommand command) {
        checkState(
                locker.holdsLock(id, resource, type),
                "%s [%s,%s] modified without %s lock, command:%s.",
                locker,
                resource,
                id,
                type,
                command);
    }

    class Impl implements CommandLockVerification {
        private final ResourceLocker locker;
        private final ReadableTransactionState txState;

        Impl(ResourceLocker locker, ReadableTransactionState txState) {
            this.locker = locker;
            this.txState = txState;
        }

        @Override
        public void verifySufficientlyLocked(StorageCommand command) {
            if (command instanceof NodeCommand nc) {
                verifyNodeLocks(nc);
            } else if (command instanceof RelationshipsCommand rc) {
                verifyRelationshipsLocks(rc);
            }
        }

        private void verifyNodeLocks(NodeCommand command) {
            if (command.mode == BlockCommand.Mode.CREATE) {
                return;
            }
            assertLocked(locker, command.nodeId, ResourceType.NODE, LockType.EXCLUSIVE, command);
        }

        private void verifyRelationshipsLocks(RelationshipsCommand command) {
            // Nothing to lock, could perhaps check created big properties
            if (command.mode == BlockCommand.Mode.CREATE) {
                return;
            }
            if (command.hasForwardSparseChanges()) {
                assertLocked(locker, command.nodeId, ResourceType.NODE_RELATIONSHIPS, LockType.EXCLUSIVE, command);
            }
            // Check dense relationship changes if not all relationships on the node has been locked
            if (command.hasDenseChanges()
                    && command.denseRelationships != null
                    && !locker.holdsLock(command.nodeId, ResourceType.NODE_RELATIONSHIPS, LockType.EXCLUSIVE)) {
                for (var rel : command.denseRelationships) {
                    var relationshipId = rel.relationshipId(command.nodeId);
                    if (!txState.relationshipIsAddedInThisBatch(relationshipId)) {
                        assertLocked(locker, relationshipId, ResourceType.RELATIONSHIP, LockType.EXCLUSIVE, command);
                    }
                }
            }
        }
    }
}
