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
package org.neo4j.cypher.internal.expressions.functions

import org.neo4j.cypher.internal.expressions.FunctionTypeSignature
import org.neo4j.cypher.internal.util.symbols.CTList
import org.neo4j.cypher.internal.util.symbols.CTPath

/**
 * Pseudo function: `shortestPath(pattern)` is parsed into a shortest path pattern or expression when its argument
 * is a path pattern. These functions exist so that they are listed by SHOW FUNCTIONS and so that any other form of
 * invocation is rejected with a dedicated error instead of an unknown function error.
 */
case object ShortestPathFunction extends Function {
  def name = "shortestPath"

  override val signatures: Vector[FunctionTypeSignature] = Vector(
    FunctionTypeSignature(
      function = this,
      outputType = CTPath,
      names = Vector("pathPattern"),
      description =
        "Returns the shortest path for a given path pattern with a variable-length relationship. If multiple shortest paths exist, one is returned non-deterministically.",
      category = Category.PATH,
      argumentTypes = Vector(CTPath),
      argumentDescriptions = Map(
        "pathPattern" -> "A path pattern containing a variable-length relationship."
      )
    )
  )
}

case object AllShortestPathsFunction extends Function {
  def name = "allShortestPaths"

  override val signatures: Vector[FunctionTypeSignature] = Vector(
    FunctionTypeSignature(
      function = this,
      outputType = CTList(CTPath),
      names = Vector("pathPattern"),
      description =
        "Returns all shortest paths for a given path pattern with a variable-length relationship.",
      category = Category.LIST,
      argumentTypes = Vector(CTPath),
      argumentDescriptions = Map(
        "pathPattern" -> "A path pattern containing a variable-length relationship."
      )
    )
  )
}
