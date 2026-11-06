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

import static java.lang.String.format;
import static org.neo4j.storageengine.api.RelationshipDirection.LOOP;

import org.neo4j.graphdb.Direction;
import org.neo4j.storageengine.api.RelationshipDirection;

/**
 * A full relationship key, or with {@link #nodeIdOnly} just the node id, sorting before all full keys of that node.
 * Node id only key is used as a minimal splitter
 */
public class NodeRelationshipKey {
    long nodeId;
    boolean nodeIdOnly;
    int typeId;
    int directionBits;
    long neighbourNodeId;
    long compactRelationshipId;

    int cachedKeySize;

    NodeRelationshipKey initializeNodeIdOnly(long nodeId) {
        this.nodeId = nodeId;
        this.nodeIdOnly = true;
        this.cachedKeySize = 0;
        return this;
    }

    NodeRelationshipKey initialize(
            long originNodeId, int type, Direction direction, long neighbourNodeId, long compactRelationshipId) {
        boolean isLoop = originNodeId == neighbourNodeId;
        int directionBits = (isLoop || direction == Direction.OUTGOING ? DenseStoreUtil.DIRECTION_BIT_OUTGOING : 0)
                | (isLoop || direction == Direction.INCOMING ? DenseStoreUtil.DIRECTION_BIT_INCOMING : 0);
        return initializeWithDirectionBits(originNodeId, type, directionBits, neighbourNodeId, compactRelationshipId);
    }

    NodeRelationshipKey initializeWithDirectionBits(
            long originNodeId, int type, int directionBits, long neighbourNodeId, long compactRelationshipId) {
        this.nodeId = originNodeId;
        this.nodeIdOnly = false;
        this.typeId = type;
        this.directionBits = directionBits;
        this.neighbourNodeId = neighbourNodeId;
        this.compactRelationshipId = compactRelationshipId;
        this.cachedKeySize = 0;
        return this;
    }

    RelationshipDirection direction() {
        return switch (directionBits) {
            case DenseStoreUtil.DIRECTION_BIT_OUTGOING -> RelationshipDirection.OUTGOING;
            case DenseStoreUtil.DIRECTION_BIT_INCOMING -> RelationshipDirection.INCOMING;
            case DenseStoreUtil.DIRECTION_BITS_LOOP -> LOOP;
            default -> throw new IllegalStateException("Unknown direction for directionBits:" + directionBits);
        };
    }

    @Override
    public String toString() {
        if (nodeIdOnly) {
            return format("NodeRelationship{source:%d}", nodeId);
        }
        return format(
                "NodeRelationship{source:%d, type:%d, %s, target:%d}", nodeId, typeId, direction(), neighbourNodeId);
    }
}
