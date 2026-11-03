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

import org.neo4j.cypher.internal.expressions.TemporalInstantBound.Lower
import org.neo4j.cypher.internal.expressions.TemporalInstantBound.Upper
import org.neo4j.cypher.internal.util.InputPosition
import org.neo4j.cypher.internal.util.test_helpers.CypherFunSuite

class TemporalInstantBoundTest extends CypherFunSuite {

  private val pos: InputPosition.Range = InputPosition.NONE

  test("canonical string renders the edge and the inner expression") {
    TemporalInstantBound(varFor("x"), Lower)(pos).asCanonicalStringVal shouldBe "instant_lower(x)"
    TemporalInstantBound(varFor("x"), Upper)(pos).asCanonicalStringVal shouldBe "instant_upper(x)"
    TemporalInstantBound(literal(1), Lower)(pos).asCanonicalStringVal shouldBe "instant_lower(1)"
  }

  test("dup replaces the child and keeps the edge and position") {
    val other = varFor("y")
    val bound = TemporalInstantBound(varFor("x"), Upper)(pos)

    val duped = bound.dup(Seq(other, Upper))

    duped.expr shouldBe other
    duped.edge shouldBe Upper
    duped.position shouldBe pos
  }

  test("dependencies are the child's dependencies") {
    val x = varFor("x")

    TemporalInstantBound(x, Lower)(pos).dependencies shouldBe Set(x)
  }

  test("isConstantForQuery delegates to the child") {
    TemporalInstantBound(varFor("x"), Lower)(pos).isConstantForQuery shouldBe false
    TemporalInstantBound(literal(1), Upper)(pos).isConstantForQuery shouldBe true
  }

  private def varFor(name: String): Variable = Variable(name)(pos, Variable.isIsolatedDefault)

  private def literal(value: Long): SignedDecimalIntegerLiteral =
    SignedDecimalIntegerLiteral(value.toString)(pos)
}
