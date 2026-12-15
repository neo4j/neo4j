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
 * The performance contract. A filter that returns this from {@link EntityVisibilityFilter#declaredInputs}
 * promises that its decision for an entity depends on the declared property values and the bound caller, and on
 * nothing else: not on other properties, not on labels beyond scope, not on the clock. The kernel then caches
 * decisions per visibility class with no invalidation.
 */
public interface DeclaredInputs {
    /**
     * @return the property keys a node decision depends on, in a fixed order.
     */
    String[] nodeKeys();

    /**
     * @return the property keys a relationship decision depends on, in a fixed order.
     */
    String[] relationshipKeys();

    /**
     * Canonicalizes one entity's input values into a class key. Two entities with equal keys are in the same class.
     * For example, a filter that treats a list as a set sorts it here. Must be deterministic.
     *
     * @param inputs the entity's values for the declared keys, in declared order;
     *        {@link org.neo4j.values.storable.Values#NO_VALUE} for a missing property.
     * @return the class key, with {@code equals} and {@code hashCode}; or {@code null} if the inputs are invalid,
     *         which hides every entity with them.
     */
    Object classKey(Value[] inputs);
}
