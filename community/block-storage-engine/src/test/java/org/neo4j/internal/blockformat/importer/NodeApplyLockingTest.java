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

import static org.assertj.core.api.Assertions.assertThat;
import static org.neo4j.internal.blockformat.StoreTestUtilities.DEFAULT_INTERNAL_RECORD_SIZES;

import org.junit.jupiter.api.Test;
import org.neo4j.internal.blockformat.RelationshipTypeBloomFilter;
import org.neo4j.internal.blockformat.importer.NodeApplyLocking.NodeApplyLocker;

class NodeApplyLockingTest {
    private final NodeApplyLocking locking = new NodeApplyLocker(20, 10);
    private final long nodeId = 10;

    @Test
    void shouldLockSparseNode() {
        // when/then
        try (var lockChecker = locking.checker(nodeId)) {
            assertThat(lockChecker.wasLocked()).isFalse();
            lockChecker.maybeLock(1);
            assertThat(lockChecker.wasLocked()).isTrue();
        }
    }

    @Test
    void shouldLockDenseNodeForNoRelevantAppliedRelationshipTypes() {
        // given
        locking.updateDenseTypeInformation(nodeId, filter(1));

        // when/then
        try (var lockChecker = locking.checker(nodeId)) {
            assertThat(lockChecker.wasLocked()).isFalse();
            lockChecker.maybeLock(0);
            assertThat(lockChecker.wasLocked()).isTrue();
            lockChecker.maybeLock(2);
            assertThat(lockChecker.wasLocked()).isTrue();
        }
    }

    @Test
    void shouldLockDenseNodeForSomeRelevantAppliedRelationshipTypes() {
        // given
        locking.updateDenseTypeInformation(nodeId, filter(1));

        // when/then
        try (var lockChecker = locking.checker(nodeId)) {
            assertThat(lockChecker.wasLocked()).isFalse();
            lockChecker.maybeLock(1);
            assertThat(lockChecker.wasLocked()).isFalse();
            lockChecker.maybeLock(0);
            assertThat(lockChecker.wasLocked()).isTrue();
        }
    }

    @Test
    void shouldNotLockNodeForAllRelevantAppliedRelationshipTypes() {
        // given
        locking.updateDenseTypeInformation(nodeId, filter(1, 3));

        // when/then
        try (var lockChecker = locking.checker(nodeId)) {
            assertThat(lockChecker.wasLocked()).isFalse();
            lockChecker.maybeLock(1);
            assertThat(lockChecker.wasLocked()).isFalse();
            lockChecker.maybeLock(3);
            assertThat(lockChecker.wasLocked()).isFalse();
        }
    }

    private RelationshipTypeBloomFilter filter(int... types) {
        var filter =
                RelationshipTypeBloomFilter.empty(DEFAULT_INTERNAL_RECORD_SIZES.relationshipTypeBloomFilterNumLongs);
        for (int type : types) {
            filter.add(type);
        }
        return filter;
    }
}
