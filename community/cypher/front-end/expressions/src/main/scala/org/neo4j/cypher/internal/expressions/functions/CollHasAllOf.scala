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

import org.neo4j.cypher.internal.CypherVersion
import org.neo4j.cypher.internal.expressions.FunctionTypeSignature
import org.neo4j.cypher.internal.util.symbols.CTAny
import org.neo4j.cypher.internal.util.symbols.CTBoolean
import org.neo4j.cypher.internal.util.symbols.CTList

case object CollHasAllOf extends Function {
  def name = "coll.hasAllOf"

  override val signatures: Vector[FunctionTypeSignature] = Vector(
    FunctionTypeSignature(
      function = this,
      names = Vector("list", "subset"),
      argumentTypes = Vector(CTList(CTAny), CTList(CTAny)),
      outputType = CTBoolean,
      description =
        "Returns true if every element of `subset` is in `list`, false if any is missing, and null if the result cannot be determined.",
      category = Category.LIST,
      argumentDescriptions = Map(
        "list" -> "The list to search for the elements of `subset`.",
        "subset" -> "The elements that must all be present in `list`."
      ),
      scopes = Set(CypherVersion.Cypher25)
    )
  )
}
