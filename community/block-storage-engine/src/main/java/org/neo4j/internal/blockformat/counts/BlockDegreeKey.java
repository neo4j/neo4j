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

public class BlockDegreeKey {
    public static final int SIZE = Long.BYTES + Integer.BYTES + Byte.BYTES;

    long nodeId;
    int relationshipTypeId;
    RelationshipDirection direction;

    public BlockDegreeKey() {}

    public BlockDegreeKey(long nodeId, int relationshipTypeId, RelationshipDirection direction) {
        initialize(nodeId, relationshipTypeId, direction);
    }

    public BlockDegreeKey initialize(long nodeId, int relationshipTypeId, RelationshipDirection direction) {
        this.nodeId = nodeId;
        this.relationshipTypeId = relationshipTypeId;
        this.direction = direction;
        return this;
    }

    @Override
    public String toString() {
        return "BlockDegreeKey{ nodeId=" + nodeId + ", relationshipTypeId=" + relationshipTypeId + ", direction="
                + direction + '}';
    }
}
