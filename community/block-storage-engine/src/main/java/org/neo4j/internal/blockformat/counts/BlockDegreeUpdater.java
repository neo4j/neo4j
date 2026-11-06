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

import org.neo4j.storageengine.api.RelationshipDirection;

public interface BlockDegreeUpdater extends AutoCloseable {

    BlockDegreeUpdater NO_OP_UPDATER = new BlockDegreeUpdater() {
        @Override
        public void close() {}

        @Override
        public boolean increment(long nodeId, int relationshipType, RelationshipDirection direction, long delta) {
            return false;
        }
    };

    @Override
    void close();

    /**
     * Changes the degree of the given nodeId, relationship type and direction.
     *
     * @param nodeId           the node ID to make the change for.
     * @param relationshipType the relationship type to look for
     * @param direction        the direction to make the change for.
     * @param delta            delta value to apply, can be either positive or negative.
     * @return {@code true} if the absolute value either was 0 before this change, or became zero. Otherwise {@code false}.
     */
    boolean increment(long nodeId, int relationshipType, RelationshipDirection direction, long delta);

    /**
     * Changes the degrees of all three directions of the given nodeId and relationship type in one operation.
     */
    default void incrementAll(long nodeId, int relationshipType, long outgoing, long incoming, long loop) {
        if (outgoing != 0) {
            increment(nodeId, relationshipType, RelationshipDirection.OUTGOING, outgoing);
        }
        if (incoming != 0) {
            increment(nodeId, relationshipType, RelationshipDirection.INCOMING, incoming);
        }
        if (loop != 0) {
            increment(nodeId, relationshipType, RelationshipDirection.LOOP, loop);
        }
    }
}
