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

import org.neo4j.configuration.Config;
import org.neo4j.logging.InternalLog;

/**
 * What a filter factory learns about the database it creates a filter for.
 *
 * @param databaseName the name of the database.
 * @param config the database configuration.
 * @param filterConfig the settings of this binding, given by an administrator with {@code db.visibility.bind}.
 * @param log a log for the filter's own messages.
 */
public record FilterContext(String databaseName, Config config, FilterConfig filterConfig, InternalLog log) {}
