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
import static org.neo4j.internal.blockformat.VByte.intValueSizeCode;
import static org.neo4j.internal.blockformat.VByte.longValueSizeCode;
import static org.neo4j.internal.blockformat.VByte.sizeOfIntSizeIndex;
import static org.neo4j.internal.blockformat.VByte.sizeOfLongSizeIndex;
import static org.neo4j.storageengine.api.RelationshipDirection.LOOP;

import org.neo4j.graphdb.Direction;
import org.neo4j.storageengine.api.RelationshipDirection;
import org.neo4j.util.VisibleForTesting;

public class DenseKey {
    // the order of these fields should match the order in which they are compared
    int typeId;
    int directionBits;
    long neighbourNodeId;
    long compactRelationshipId;

    transient int cachedKeySize;
    transient byte headerByte;

    @VisibleForTesting
    public DenseKey initialize(
            long originNodeId, int type, Direction direction, long neighbourNodeId, long compactRelationshipId) {
        boolean isLoop = originNodeId == neighbourNodeId;
        int directionBits = (isLoop || direction == Direction.OUTGOING ? DenseStoreUtil.DIRECTION_BIT_OUTGOING : 0)
                | (isLoop || direction == Direction.INCOMING ? DenseStoreUtil.DIRECTION_BIT_INCOMING : 0);
        return initializeWithDirectionBits(type, directionBits, neighbourNodeId, compactRelationshipId);
    }

    DenseKey initializeWithDirectionBits(
            int type, int directionBits, long neighbourNodeId, long compactRelationshipId) {
        this.typeId = type;
        this.directionBits = directionBits;
        this.neighbourNodeId = neighbourNodeId;
        this.compactRelationshipId = compactRelationshipId;
        this.cachedKeySize = 0;
        return this;
    }

    int getOrCalculateSize() {
        if (cachedKeySize == 0) {
            int typeIdSize = intValueSizeCode(typeId);
            int neighbourIdSize = longValueSizeCode(neighbourNodeId);
            int compactRelationshipIdSize = longValueSizeCode(compactRelationshipId);
            cachedKeySize = 1
                    + sizeOfIntSizeIndex(typeIdSize)
                    + sizeOfLongSizeIndex(neighbourIdSize)
                    + sizeOfLongSizeIndex(compactRelationshipIdSize);
            headerByte = (byte)
                    (typeIdSize | (neighbourIdSize << 2) | (compactRelationshipIdSize << 4) | (directionBits << 6));
        }
        return cachedKeySize;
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
        return format("Relationship{type:%d,%s,%d,id:%d}", typeId, direction(), neighbourNodeId, compactRelationshipId);
    }
}
