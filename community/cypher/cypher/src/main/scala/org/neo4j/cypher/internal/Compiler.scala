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
package org.neo4j.cypher.internal

import org.neo4j.cypher.internal.cache.CypherQueryCaches.CacheStrategy
import org.neo4j.cypher.internal.frontend.phases.CompilationPhaseTracer
import org.neo4j.cypher.internal.notification.InternalNotificationLogger
import org.neo4j.cypher.internal.planner.spi.TraverseAccessSnapshot
import org.neo4j.cypher.internal.preparser.InputQuery
import org.neo4j.exceptions.Neo4jException
import org.neo4j.kernel.database.DatabaseReference
import org.neo4j.kernel.impl.query.TransactionalContext
import org.neo4j.values.virtual.MapValue

/**
 * Cypher compiler, which compiles either pre-parsed or fully-parsed queries into executable queries.
 */
trait Compiler {

  /**
   * Compile [[InputQuery]] into [[ExecutableQuery]].
   *
   * @param query                   query to convert
   * @param tracer                  compilation tracer to which events of the compilation process are reported
   * @param transactionalContext    transactional context to use during compilation (in logical and physical planning)
   * @param isOutermostQuery        whether this is the outermost, user-facing query, as opposed to an inner query
   *                                issued on its behalf (e.g. by an administration command)
   * @throws Neo4jException public cypher exceptions on compilation problems
   * @return a compiled and executable query
   */
  @throws[Neo4jException]
  def compile(
    query: InputQuery,
    tracer: CompilationPhaseTracer,
    transactionalContext: TransactionalContext,
    params: MapValue,
    notificationLogger: InternalNotificationLogger,
    sessionDatabase: DatabaseReference,
    cacheStrategy: CacheStrategy,
    maybeTraverseAccessSnapshot: Option[TraverseAccessSnapshot],
    isOutermostQuery: Boolean
  ): ExecutableQuery
}
