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
 * A filter bound to the caller of one transaction. The parallel runtime calls one bound filter from several
 * workers, so implementations must be thread-safe.
 */
public interface BoundFilter {
    /**
     * The general contract: decide for one node or relationship, with every property it has. The kernel calls this
     * only for entities that are in scope and that RBAC and PBAC let the caller traverse.
     *
     * @param entity a read-only view of the entity, valid only during this call.
     * @return {@code true} if the caller may see the entity.
     */
    boolean accept(Entity entity);

    /**
     * The performance contract: decide for a whole visibility class. Called at most once per class per transaction,
     * never per entity. Must agree with {@link #accept} for every entity of the class.
     *
     * @param visibilityClass the declared input values shared by every entity of the class.
     * @return {@code true} if the caller may see the entities of this class.
     */
    default boolean acceptClass(VisibilityClass visibilityClass) {
        throw new UnsupportedOperationException("A filter that declares inputs must implement acceptClass: "
                + getClass().getName());
    }
}
