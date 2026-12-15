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

import org.neo4j.values.storable.Value;

/**
 * A visibility class: the declared input values shared by every entity of the class.
 */
public interface VisibilityClass {
    /**
     * @return {@code true} for a class of nodes, {@code false} for a class of relationships.
     */
    boolean isNode();

    /**
     * @return the number of declared inputs.
     */
    int size();

    /**
     * @param index position in {@link DeclaredInputs#nodeKeys()} or {@link DeclaredInputs#relationshipKeys()}.
     * @return the input value, or {@link org.neo4j.values.storable.Values#NO_VALUE} if absent.
     */
    Value input(int index);

    /**
     * @param key a declared property key name.
     * @return the input value for that key, or {@code NO_VALUE} if absent or not declared.
     */
    Value input(String key);
}
