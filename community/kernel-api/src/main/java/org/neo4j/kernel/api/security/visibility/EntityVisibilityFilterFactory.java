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

import org.neo4j.annotations.service.Service;

/**
 * Creates the {@link EntityVisibilityFilter} of a database. Factories are found with {@link java.util.ServiceLoader}
 * and selected by {@link #name()} through the setting {@code db.security.visibility_filter}.
 */
@Service
public interface EntityVisibilityFilterFactory {
    /**
     * @return the name that the setting {@code db.security.visibility_filter} uses to select this factory.
     */
    String name();

    /**
     * Called once when a database that selects this factory starts.
     *
     * @param context the database the filter is for.
     * @return the filter for that database, never {@code null}.
     */
    EntityVisibilityFilter create(FilterContext context);
}
