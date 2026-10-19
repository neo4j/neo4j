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
import org.neo4j.cypher.internal.util.symbols.CTList

case object CollZip extends Function {
  def name = "coll.zip"

  override val signatures: Vector[FunctionTypeSignature] = Vector(
    FunctionTypeSignature(
      function = this,
      names = Vector("list1", "list2"),
      argumentTypes = Vector(CTList(CTAny), CTList(CTAny)),
      outputType = CTList(CTAny),
      description =
        "Returns the given lists zipped together.",
      category = Category.LIST,
      argumentDescriptions = Map(
        "list1" -> "A list to be zipped.",
        "list2" -> "A list to be zipped."
      ),
      overrideDefaultAsString = Some(
        name + "(list1 :: LIST<ANY>, list2 :: LIST<ANY> ...) :: LIST<ANY>"
      ),
      scopes = Set(CypherVersion.Cypher25)
    )
  )
}
