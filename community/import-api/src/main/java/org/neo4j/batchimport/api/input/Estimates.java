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
package org.neo4j.batchimport.api.input;

import java.io.Serializable;

/**
 * Estimates of an entire input.
 *
 * @param numberOfNodes estimated number of nodes for the entire input.
 * @param numberOfRelationships estimated number of relationships for the entire input.
 * @param numberOfNodeProperties estimated number of node properties.
 * @param numberOfRelationshipProperties estimated number of relationship properties.
 * @param sizeOfNodeProperties estimated size that the estimated number of node properties will require on disk.
 * This is a separate estimate since it depends on the type and size of the actual properties.
 * @param sizeOfRelationshipProperties estimated size that the estimated number of relationship properties will require on disk.
 * This is a separate estimate since it depends on the type and size of the actual properties.
 * @param numberOfNodeLabels estimated number of node labels. Examples:
 * <ul>
 * <li>2 nodes, 1 label each ==> 2</li>
 * <li>1 node, 2 labels each ==> 2</li>
 * <li>2 nodes, 2 labels each ==> 4</li>
 * </ul>
 */
public record Estimates(
        long numberOfNodes,
        long numberOfRelationships,
        long numberOfNodeProperties,
        long numberOfRelationshipProperties,
        long sizeOfNodeProperties,
        long sizeOfRelationshipProperties,
        long numberOfNodeLabels,
        boolean containsNodeUpdates,
        boolean containsRelationshipUpdates)
        implements Serializable {
    public static Estimates knownEstimates(
            long numberOfNodes,
            long numberOfRelationships,
            long numberOfNodeProperties,
            long numberOfRelationshipProperties,
            long sizeOfNodeProperties,
            long sizeOfRelationshipProperties,
            long numberOfNodeLabels) {
        return knownEstimates(
                numberOfNodes,
                numberOfRelationships,
                numberOfNodeProperties,
                numberOfRelationshipProperties,
                sizeOfNodeProperties,
                sizeOfRelationshipProperties,
                numberOfNodeLabels,
                false,
                false);
    }

    public static Estimates knownEstimates(
            long numberOfNodes,
            long numberOfRelationships,
            long numberOfNodeProperties,
            long numberOfRelationshipProperties,
            long sizeOfNodeProperties,
            long sizeOfRelationshipProperties,
            long numberOfNodeLabels,
            boolean containsNodeUpdates,
            boolean containsRelationshipUpdates) {
        return new Estimates(
                numberOfNodes,
                numberOfRelationships,
                numberOfNodeProperties,
                numberOfRelationshipProperties,
                sizeOfNodeProperties,
                sizeOfRelationshipProperties,
                numberOfNodeLabels,
                containsNodeUpdates,
                containsRelationshipUpdates);
    }
}
