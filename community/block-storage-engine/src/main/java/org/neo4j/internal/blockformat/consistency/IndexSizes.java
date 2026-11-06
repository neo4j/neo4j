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
package org.neo4j.internal.blockformat.consistency;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import org.neo4j.common.EntityType;
import org.neo4j.consistency.checking.index.IndexAccessors;
import org.neo4j.internal.schema.IndexDescriptor;
import org.neo4j.io.pagecache.context.CursorContextFactory;

class IndexSizes {
    private static final String SIZE_CALCULATOR_TAG = "sizeCalculator";
    private static final double SMALL_INDEX_FACTOR_THRESHOLD = 0.05;

    private final IndexAccessors indexAccessors;
    private final ConcurrentMap<IndexDescriptor, Long> nodeIndexSizes = new ConcurrentHashMap<>();
    private final ConcurrentMap<IndexDescriptor, Long> relationshipIndexSizes = new ConcurrentHashMap<>();
    private final long numberOfNodes;
    private final long numberOfRelationships;
    private final CursorContextFactory contextFactory;

    IndexSizes(
            IndexAccessors indexAccessors,
            long numberOfNodes,
            long numberOfRelationships,
            CursorContextFactory contextFactory) {
        this.indexAccessors = indexAccessors;
        this.numberOfNodes = numberOfNodes;
        this.numberOfRelationships = numberOfRelationships;
        this.contextFactory = contextFactory;
    }

    void initialize() {
        calculateSizes(EntityType.NODE, nodeIndexSizes);
        calculateSizes(EntityType.RELATIONSHIP, relationshipIndexSizes);
    }

    private void calculateSizes(EntityType entityType, ConcurrentMap<IndexDescriptor, Long> indexSizes) {
        var indexes = indexAccessors.onlineRules(entityType);
        for (var index : indexes) {
            try (var cursorContext = contextFactory.create(SIZE_CALCULATOR_TAG)) {
                var accessor = indexAccessors.accessorFor(index);
                indexSizes.put(index, accessor.estimateNumberOfEntries(cursorContext));
            }
        }
    }

    boolean isIndexLarge(IndexDescriptor index) {
        return getSizeFactor(index) > SMALL_INDEX_FACTOR_THRESHOLD;
    }

    private double getSizeFactor(IndexDescriptor index) {
        return index.schema().entityType() == EntityType.RELATIONSHIP
                ? (double) relationshipIndexSizes.get(index) / numberOfRelationships
                : (double) nodeIndexSizes.get(index) / numberOfNodes;
    }
}
