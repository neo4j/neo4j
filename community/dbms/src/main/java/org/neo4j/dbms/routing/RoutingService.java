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
package org.neo4j.dbms.routing;

import java.util.Map;
import org.neo4j.values.virtual.MapValue;

public interface RoutingService {
    RoutingResult route(String databaseName, String user, MapValue routingContext, boolean isDefaultDatabase)
            throws RoutingException;

    /**
     * Routes on behalf of a caller that is not the Bolt {@code ROUTE} message, such as the routing procedure.
     *
     * @param connectionContext the routing context the client supplied when establishing its connection. Implementations
     *                          may use it to answer as {@code ROUTE} would have, but are not required to.
     */
    default RoutingResult route(
            String databaseName,
            String user,
            MapValue routingContext,
            Map<String, String> connectionContext,
            boolean isDefaultDatabase)
            throws RoutingException {
        return route(databaseName, user, routingContext, isDefaultDatabase);
    }
}
