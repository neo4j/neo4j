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
 * Cursor types that are used by {@link BareBoneSingleFileStore}.
 */
public enum BlockCursorTypes implements BlockAndVectorCursorType {
    X1_CURSOR,
    XD_NODE_CURSOR,
    XD_RELATIONSHIPS_CURSOR,
    BIG_PROPERTY_CURSOR,
    RELATIONSHIP_ID_CURSOR;

    private static final int COUNT = values().length;

    @Override
    public int value() {
        return ordinal();
    }

    public static int count() {
        return COUNT;
    }
}
