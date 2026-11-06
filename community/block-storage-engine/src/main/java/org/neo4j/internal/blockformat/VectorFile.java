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
import org.neo4j.io.layout.DatabaseFile;

public record VectorFile(Vector.CoordinateType coordinateType, int dimensions, String prefix) implements DatabaseFile {
    public VectorFile(Vector.CoordinateType coordinateType, int dimensions) {
        this(coordinateType, dimensions, BlockDatabaseFile.PREFIX);
    }

    private static String coordinateTypeToString(Vector.CoordinateType coordinateType) {
        return switch (coordinateType) {
            case INTEGER8 -> "int8";
            case INTEGER16 -> "int16";
            case INTEGER32 -> "int32";
            case INTEGER64 -> "int64";
            case FLOAT16 -> "float16";
            case BFLOAT16 -> "bfloat16";
            case FLOAT32 -> "float32";
            case FLOAT64 -> "float64";
        };
    }

    @Override
    public String getName() {
        return String.format(
                "%svector_%s_%d%s", prefix, coordinateTypeToString(coordinateType), dimensions, DATABASE_FILE_SUFFIX);
    }

    @Override
    public boolean hasIdFile() {
        return true;
    }

    @Override
    public boolean isVector() {
        return true;
    }
}
