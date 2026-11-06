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
package org.neo4j.internal.blockformat.indexcommand.encode;

public enum ValueType {
    /** You know what this is */
    BOOLEAN,
    /** 64-bit signed integer */
    INTEGER,
    /** 64-bit floating point number */
    FLOAT,
    /** Binary data */
    BYTES,
    /** Unicode string */
    STRING,
    /** Sequence of zero or more values */
    ARRAY,
    POINT_2D,
    POINT_3D,
    DATE,
    TIME,
    LOCAL_TIME,
    LOCAL_DATE_TIME,
    DATE_TIME_WITH_ZONE_OFFSET,
    DATE_TIME_WITH_ZONE_NAME,
    DURATION,
    NULL,
    INT_8_VECTOR,
    INT_16_VECTOR,
    INT_32_VECTOR,
    INT_64_VECTOR,
    FLOAT_16_VECTOR,
    BFLOAT_16_VECTOR,
    FLOAT_32_VECTOR,
    FLOAT_64_VECTOR,
    UUID,
    /** Undefined type, reserved for future use */
    RESERVED
}
