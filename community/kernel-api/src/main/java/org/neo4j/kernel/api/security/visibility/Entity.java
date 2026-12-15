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
package org.neo4j.kernel.api.security.visibility;

import java.util.function.BiConsumer;
import org.neo4j.values.storable.Value;

/**
 * A read-only view of one node or relationship, valid only during {@link BoundFilter#accept}.
 */
public interface Entity {
    /**
     * @return {@code true} for a node, {@code false} for a relationship.
     */
    boolean isNode();

    /**
     * @return the node's label token ids, or a one-element array with the relationship's type token id.
     */
    int[] labelsOrType();

    /**
     * @param key a property key name.
     * @return the value, or {@link org.neo4j.values.storable.Values#NO_VALUE} when the entity has no such property.
     */
    Value property(String key);

    /**
     * Visits every property of the entity.
     *
     * @param action called with each property key name and value.
     */
    void forEachProperty(BiConsumer<String, Value> action);
}
