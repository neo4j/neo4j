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

import org.neo4j.graphdb.Vector;
import org.neo4j.values.storable.VectorValue;

public record VectorStoreIdType(Vector.CoordinateType coordinate, int dimensions) implements BlockIdType {
    @Override
    public String name() {
        return "vector_" + coordinate + "_" + dimensions;
    }

    @Override
    public boolean highActivity() {
        return true;
    }

    @Override
    public boolean respectsReservedId() {
        return false;
    }

    @Override
    public boolean isSchemaType() {
        return false;
    }

    /**
     * An ID that is unique for each combination of {@link Vector.CoordinateType} and number of dimensions.
     * IDs start with 0 and are consecutive.
     *
     * @return an ID that is unique for each combination of {@link Vector.CoordinateType} and number of dimensions.
     */
    public int uniqueId() {
        return coordinate().ordinal() * (VectorValue.MAX_VECTOR_DIMENSIONS - VectorValue.MIN_VECTOR_DIMENSIONS + 1)
                + dimensions()
                - VectorValue.MIN_VECTOR_DIMENSIONS;
    }
}
