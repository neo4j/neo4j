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
package org.neo4j.internal.blockformat.huge;

import java.util.Objects;

class HugeEntityRootKey {
    static final byte TYPE_NODE_PROPERTIES = 1;
    static final byte TYPE_RELATIONSHIP_PROPERTIES = 2;
    static final byte TYPE_NODE_LABELS = 3;

    byte type;
    long entityId;

    HugeEntityRootKey() {}

    HugeEntityRootKey(byte type, long entityId) {
        this.type = type;
        this.entityId = entityId;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        var key = (HugeEntityRootKey) o;
        return type == key.type && entityId == key.entityId;
    }

    @Override
    public int hashCode() {
        return Objects.hash(type, entityId);
    }

    @Override
    public String toString() {
        return String.format("[type:%d, entityId:%d]", type, entityId);
    }
}
