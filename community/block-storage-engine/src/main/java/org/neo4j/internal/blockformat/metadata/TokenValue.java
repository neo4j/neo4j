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
package org.neo4j.internal.blockformat.metadata;

import static org.apache.commons.lang3.ArrayUtils.EMPTY_BYTE_ARRAY;

import org.neo4j.string.UTF8;

class TokenValue {
    byte[] nameBytes = EMPTY_BYTE_ARRAY;

    boolean isPartitioned; // Following fields can be ignored if this is false
    int numberOfPartitions;
    boolean isLastPartition;
    boolean isFirstPartition;
    boolean nextPartitionIsConsecutive; // This field is always true for partitioned tokens currently. It's mostly here
    // for future proofing

    TokenValue set(byte[] nameBytes) {
        this.nameBytes = nameBytes;
        this.isPartitioned = false;
        return this;
    }

    TokenValue setPartitioned(
            byte[] nameBytes, int numberOfPartitions, boolean isFirst, boolean isLast, boolean isConsecutive) {
        this.nameBytes = nameBytes;
        this.isPartitioned = true;
        this.numberOfPartitions = numberOfPartitions;
        this.isFirstPartition = isFirst;
        this.isLastPartition = isLast;
        this.nextPartitionIsConsecutive = isConsecutive;
        return this;
    }

    @Override
    public String toString() {
        return String.format("TokenValue[name:%s]", UTF8.decode(nameBytes));
    }
}
