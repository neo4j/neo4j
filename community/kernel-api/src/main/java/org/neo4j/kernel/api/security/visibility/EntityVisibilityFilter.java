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

/**
 * A database's entity visibility filter. One instance serves the whole database and must be thread-safe.
 *
 * <p>Contract for every implementation:
 * <ul>
 *   <li><b>Narrow only.</b> The filter can hide entities that RBAC and PBAC show. It can never show an entity that
 *       they hide: the kernel asks the filter only about entities the caller may already traverse.</li>
 *   <li><b>Local.</b> A decision depends only on the entity's own labels or type, its own properties and the bound
 *       caller. No graph access and no I/O. This is what lets the kernel decide again whenever an entity changes,
 *       and call the filter from any worker of the parallel runtime.</li>
 *   <li><b>Fail closed.</b> Missing or malformed input, or an exception, means hidden.</li>
 * </ul>
 */
public interface EntityVisibilityFilter {
    /**
     * @return a version string. It is part of every cache key; a new version drops all cached decisions and
     *         classes.
     */
    String version();

    /**
     * Scope for nodes. A node is in scope if any of its labels is filtered, or if this method returns {@code true}
     * for {@link org.neo4j.token.api.TokenConstants#ANY_LABEL}, which puts every node in scope, including nodes
     * without labels. Nodes out of scope are never hidden by the filter and keep all kernel fast paths.
     *
     * @param labelId a label token id, or {@code ANY_LABEL}.
     * @return whether nodes with this label can be hidden by the filter.
     */
    boolean filtersLabel(int labelId);

    /**
     * Scope for relationships. {@link org.neo4j.token.api.TokenConstants#ANY_RELATIONSHIP_TYPE} puts every
     * relationship in scope.
     *
     * @param typeId a relationship type token id, or {@code ANY_RELATIONSHIP_TYPE}.
     * @return whether relationships of this type can be hidden by the filter.
     */
    boolean filtersRelationshipType(int typeId);

    /**
     * Write protection. A filtered caller may not set or remove a protected property: otherwise a caller could
     * change who sees an entity. The kernel always protects the {@link #declaredInputs declared inputs} as well.
     * Callers that {@link #bind} does not filter are trusted writers.
     *
     * @param propertyKey a property key name.
     * @return whether filtered callers may not write this property.
     */
    boolean isProtected(String propertyKey);

    /**
     * Called once per transaction, when the kernel authorizes it.
     *
     * @param caller what the kernel knows about the caller.
     * @return the filter bound to this caller, or {@code null} if this caller is not filtered at all.
     */
    BoundFilter bind(Caller caller);

    /**
     * The optional performance contract. The filter class declares its own inputs, because only its code knows which
     * properties its logic reads. The kernel asks again whenever the binding changes, and refuses a binding whose
     * administrator-declared inputs ({@link FilterConfig#DECLARED_NODE_INPUTS}) disagree with the answer.
     *
     * @param config the settings of the binding.
     * @return the properties the decision depends on, or {@code null} if the decision may depend on any property,
     *         in which case only the general contract applies.
     */
    default DeclaredInputs declaredInputs(FilterConfig config) {
        return null;
    }
}
