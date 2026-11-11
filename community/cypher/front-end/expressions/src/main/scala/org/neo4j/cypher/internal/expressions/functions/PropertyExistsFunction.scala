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
import org.neo4j.cypher.internal.util.InputPosition
import org.neo4j.cypher.internal.util.symbols.CTBoolean
import org.neo4j.cypher.internal.util.symbols.CTNode
import org.neo4j.cypher.internal.util.symbols.CTRelationship
import org.neo4j.cypher.internal.util.symbols.CTString
import org.neo4j.cypher.internal.util.symbols.ClosedDynamicUnionType

/**
 * Pseudo function: `property_exists(element, key)` is parsed into a [[org.neo4j.cypher.internal.expressions.PropertyExists]]
 * predicate when `key` is an identifier. This function exists so that it is listed correctly by SHOW FUNCTIONS and so that
 * any other form of invocation is reported as a type error instead of an unknown function.
 */
case object PropertyExistsFunction extends Function {
  def name = "property_exists"

  override val signatures: Vector[FunctionTypeSignature] = Vector(
    FunctionTypeSignature(
      function = this,
      outputType = CTBoolean,
      names = Vector("element", "propertyKeyName"),
      description =
        "Returns true if the given node or relationship has a property with the given key, otherwise false. Returns null if the first argument is null.",
      category = Category.PREDICATE,
      argumentTypes = Vector(
        ClosedDynamicUnionType(Set(CTNode, CTRelationship))(InputPosition.NONE),
        CTString
      ),
      overrideDefaultAsString =
        Some("property_exists(element :: NODE | RELATIONSHIP, propertyKeyName :: IDENTIFIER) :: BOOLEAN"),
      overriddenArgumentTypeName = Some(Map("propertyKeyName" -> "IDENTIFIER")),
      argumentDescriptions = Map(
        "element" -> "A node or relationship to check for the property.",
        "propertyKeyName" -> "The name of the property to check for."
      ),
      scopes = Set(CypherVersion.Cypher25)
    )
  )
}
