/*
 * Copyright (c) "Neo4j"
 * Neo4j Sweden AB [https://neo4j.com]
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.neo4j.cypher.internal.expressions

import org.neo4j.cypher.internal.util.InputPosition

/** Planner-only edge of an instant's representation window. */
case class TemporalInstantBound(expr: Expression, edge: TemporalInstantBound.Edge)(val position: InputPosition)
    extends Expression {

  override def asCanonicalStringVal: String = s"${edge.canonicalName}(${expr.asCanonicalStringVal})"

  override def isConstantForQuery: Boolean = expr.isConstantForQuery
}

object TemporalInstantBound {

  sealed trait Edge {
    def canonicalName: String
  }

  case object Lower extends Edge {
    override val canonicalName: String = "instant_lower"
  }

  case object Upper extends Edge {
    override val canonicalName: String = "instant_upper"
  }
}
