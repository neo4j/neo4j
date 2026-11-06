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

import org.neo4j.util.SimpleHistogram;

public class DenseStoreStats {
    private final long totalTreeByteSize;
    final SimpleHistogram relationshipsPerNode =
            new SimpleHistogram(10, 50, 100, 200, 300, 400, 500, 700, 1000, 2000, 5000, 7000, 10000);
    final SimpleHistogram relationshipsPerNodeAndType =
            new SimpleHistogram(10, 50, 100, 200, 300, 400, 500, 700, 1000, 2000, 5000, 7000, 10000);
    final SimpleHistogram relationshipTypesPerNode =
            new SimpleHistogram(1, 2, 3, 4, 5, 7, 10, 15, 20, 30, 40, 50, 70, 100);
    long numberOfNodes;
    long numberOfRelationships;
    long effectiveKeyByteSize;
    long effectiveValueByteSize;

    DenseStoreStats(long totalTreeByteSize) {
        this.totalTreeByteSize = totalTreeByteSize;
    }

    public long numberOfRelationships() {
        return numberOfRelationships;
    }

    public long numberOfNodes() {
        return numberOfNodes;
    }

    public long effectiveKeyByteSize() {
        return effectiveKeyByteSize;
    }

    public long effectiveValueByteSize() {
        return effectiveValueByteSize;
    }

    public long effectiveByteSize() {
        return effectiveKeyByteSize + effectiveValueByteSize;
    }

    public long totalTreeByteSize() {
        return totalTreeByteSize;
    }

    public SimpleHistogram relationshipsPerNode() {
        return relationshipsPerNode;
    }

    public SimpleHistogram relationshipTypesPerNode() {
        return relationshipTypesPerNode;
    }

    public SimpleHistogram relationshipsPerNodeAndType() {
        return relationshipsPerNodeAndType;
    }

    void addFrom(DenseStoreStats other) {
        relationshipsPerNode.addFrom(other.relationshipsPerNode);
        relationshipsPerNodeAndType.addFrom(other.relationshipsPerNodeAndType);
        relationshipTypesPerNode.addFrom(other.relationshipTypesPerNode);
        numberOfNodes += other.numberOfNodes;
        numberOfRelationships += other.numberOfRelationships;
        effectiveKeyByteSize += other.effectiveKeyByteSize;
        effectiveValueByteSize += other.effectiveValueByteSize;
    }
}
