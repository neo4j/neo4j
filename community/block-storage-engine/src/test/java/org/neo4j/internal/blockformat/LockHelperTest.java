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

import static org.assertj.core.api.Assertions.assertThat;
import static org.neo4j.internal.blockformat.BlockConstants.NULL;
import static org.neo4j.kernel.impl.api.FlatRelationshipModifications.relationship;
import static org.neo4j.memory.EmptyMemoryTracker.INSTANCE;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.neo4j.kernel.impl.api.FlatRelationshipModifications;
import org.neo4j.lock.ActiveLock;
import org.neo4j.lock.LockTracer;
import org.neo4j.lock.LockType;
import org.neo4j.lock.ResourceLocker;
import org.neo4j.lock.ResourceType;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.storageengine.util.IdUpdateListener;

class LockHelperTest extends AbstractMutableTest {
    private static final int TYPE = 1;

    @Test
    void shouldLockRelationshipSideOfNodesWithoutStoredRecord() {
        var locker = new TrackingLocker();

        try (var lockHelper = new LockHelper(stores, locker, storeCursors, LockTracer.NONE, INSTANCE)) {
            lockHelper.visitRelationshipModifications(
                    new FlatRelationshipModifications(relationship(0, TYPE, nodeId, otherNodeId)));
        }

        assertThat(locker.exclusiveLocks.get(ResourceType.NODE_RELATIONSHIPS))
                .containsExactlyInAnyOrder(nodeId, otherNodeId);
    }

    @Test
    void shouldLockRelationshipSideOfNodeWithoutStoredRecordAfterLoadingDenseNode() throws Exception {
        writeDenseRelationshipsRecord(nodeId);
        var locker = new TrackingLocker();

        try (var lockHelper = new LockHelper(stores, locker, storeCursors, LockTracer.NONE, INSTANCE)) {
            lockHelper.visitRelationshipModifications(
                    new FlatRelationshipModifications(relationship(0, TYPE, nodeId, otherNodeId)));
        }

        assertThat(locker.exclusiveLocks.get(ResourceType.NODE_RELATIONSHIPS)).containsExactly(otherNodeId);
    }

    private void writeDenseRelationshipsRecord(long nodeId) throws Exception {
        var payload = BlockByteBuffer.allocate(stores.recordSizes.x1RelationshipsRecordUnitSize - X1Record.HEADER_SIZE);
        NodeRelsFormat.writeRelationshipX1DataHeader(payload, 0, true, false);
        long[] filter = new long[stores.recordSizes.relationshipTypeBloomFilterNumLongs];
        Arrays.fill(filter, -1L);
        RelationshipTypeBloomFilter.from(filter).serialize(payload);
        payload.flip();
        byte[] data = new byte[payload.limit()];
        payload.get(data);
        try (var writeCursor = stores.x1Store.openWriteCursor(cursorContext)) {
            stores.x1Store.relationships.write(
                    nodeId, version, NULL, data, writeCursor, IdUpdateListener.IGNORE, cursorContext);
        }
    }

    private static class TrackingLocker implements ResourceLocker {
        private final Map<ResourceType, List<Long>> exclusiveLocks = new HashMap<>();

        @Override
        public boolean tryExclusiveLock(ResourceType resourceType, long resourceId) {
            return false;
        }

        @Override
        public boolean trySharedLock(ResourceType resourceType, long resourceId) {
            return false;
        }

        @Override
        public void acquireExclusive(LockTracer tracer, ResourceType resourceType, long... resourceIds) {
            List<Long> ids = exclusiveLocks.computeIfAbsent(resourceType, k -> new ArrayList<>());
            for (long id : resourceIds) {
                ids.add(id);
            }
        }

        @Override
        public void releaseExclusive(ResourceType resourceType, long... resourceIds) {}

        @Override
        public void acquireShared(LockTracer tracer, ResourceType resourceType, long... resourceIds) {}

        @Override
        public void releaseShared(ResourceType resourceType, long... resourceIds) {}

        @Override
        public Collection<ActiveLock> activeLocks(MemoryTracker memoryTracker) {
            return List.of();
        }

        @Override
        public boolean holdsLock(long id, ResourceType resource, LockType lockType) {
            return false;
        }
    }
}
