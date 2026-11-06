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

/**
 * Static methods to determine the size of a vector value for {@link org.neo4j.internal.blockformat.PropertyValueFormat}.
 */
final class VectorFormatSizes {

    // No instances, please.
    private VectorFormatSizes() {}

    private static final int SIZE_OF_INT8_IN_VECTOR = Byte.BYTES;
    private static final int SIZE_OF_INT16_IN_VECTOR = Short.BYTES;
    private static final int SIZE_OF_INT32_IN_VECTOR = Integer.BYTES;
    private static final int SIZE_OF_INT64_IN_VECTOR = Long.BYTES;
    private static final int SIZE_OF_FLOAT16_IN_VECTOR = Short.BYTES;
    private static final int SIZE_OF_FLOAT32_IN_VECTOR = Float.BYTES;
    private static final int SIZE_OF_FLOAT64_IN_VECTOR = Double.BYTES;

    public static int sizeOfVector(Vector.CoordinateType coordinateType, int dimensions) {
        return switch (coordinateType) {
            case INTEGER8 -> sizeOfInt8Vector(dimensions);
            case INTEGER16 -> sizeOfInt16Vector(dimensions);
            case INTEGER32 -> sizeOfInt32Vector(dimensions);
            case INTEGER64 -> sizeOfInt64Vector(dimensions);
            case FLOAT16, BFLOAT16 -> sizeOfFloat16Vector(dimensions);
            case FLOAT32 -> sizeOfFloat32Vector(dimensions);
            case FLOAT64 -> sizeOfFloat64Vector(dimensions);
        };
    }

    static int sizeOfInt8Vector(int dimensions) {
        return SIZE_OF_INT8_IN_VECTOR * dimensions;
    }

    static int sizeOfInt16Vector(int dimensions) {
        return SIZE_OF_INT16_IN_VECTOR * dimensions;
    }

    static int sizeOfInt32Vector(int dimensions) {
        return SIZE_OF_INT32_IN_VECTOR * dimensions;
    }

    static int sizeOfInt64Vector(int dimensions) {
        return SIZE_OF_INT64_IN_VECTOR * dimensions;
    }

    static int sizeOfFloat16Vector(int dimensions) {
        return SIZE_OF_FLOAT16_IN_VECTOR * dimensions;
    }

    static int sizeOfFloat32Vector(int dimensions) {
        return SIZE_OF_FLOAT32_IN_VECTOR * dimensions;
    }

    static int sizeOfFloat64Vector(int dimensions) {
        return SIZE_OF_FLOAT64_IN_VECTOR * dimensions;
    }
}
