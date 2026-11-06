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

public enum BlockStoreIdType implements BlockIdType {
    X1(true, false),
    XD_NODE(true, false),
    XD_RELATIONSHIP(true, false),
    MAPPED_RELATIONSHIP(true, false),
    BIG_PROPERTY_VALUE(true, false),
    PROPERTY_KEY_TOKEN(false, true),
    LABEL_TOKEN(false, true),
    RELATIONSHIP_TYPE_TOKEN(false, true),
    SCHEMA(false, true);

    public static final BlockStoreIdType[] STORE_ID_TYPES = values();
    private static final int COUNT = STORE_ID_TYPES.length;
    private final boolean highActivity;
    private final boolean schemaType;

    BlockStoreIdType(boolean highActivity, boolean schemaType) {
        this.highActivity = highActivity;
        this.schemaType = schemaType;
    }

    public static int count() {
        return COUNT;
    }

    @Override
    public boolean isSchemaType() {
        return schemaType;
    }

    @Override
    public boolean highActivity() {
        return highActivity;
    }

    @Override
    public boolean respectsReservedId() {
        return false;
    }
}
