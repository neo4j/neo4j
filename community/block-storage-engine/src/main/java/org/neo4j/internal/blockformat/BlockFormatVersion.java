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

/**
 * We store version on X1 on both node and rel side, large properties and in dense relationship store (if properties are present)
 * This version together with the {@link BlockLayoutVersion} gives which readers to use.
 */
public enum BlockFormatVersion {
    UNKNOWN((byte) 0),
    V1((byte) 1),
    GLORIOUS_FUTURE((byte) 0b1_1111); // Highest mask supports

    public final byte versionByte;

    public static final int SIZE = 1;
    public static final byte MASK = 0b1_1111;

    BlockFormatVersion(byte version) {
        assert (version & MASK) == version : "Version can be max 5 bits";
        this.versionByte = version;
    }
}
