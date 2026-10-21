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
package org.neo4j.cypher.internal.ast.semantics

import org.neo4j.cypher.internal.ast.AstConstructionTestSupport
import org.neo4j.cypher.internal.ast.SemanticCheckInTest.SemanticCheckWithDefaultContext
import org.neo4j.cypher.internal.ast.semantics.SemanticExpressionCheck.checkExpressionIsNumber
import org.neo4j.cypher.internal.ast.semantics.SemanticExpressionCheck.checkExpressionIsStaticInt
import org.neo4j.cypher.internal.expressions.Expression
import org.neo4j.cypher.internal.util.test_helpers.CypherFunSuite

class SemanticExpressionCheckTest extends CypherFunSuite with AstConstructionTestSupport {

  private def errors(check: SemanticCheck): Seq[SemanticErrorDef] = check.run(SemanticState.clean).errors

  private def errorMessage(check: SemanticCheck): String = {
    val result = errors(check)
    result should have size 1
    result.head.msg
  }

  private def staticInt(expression: Expression, lowerBound: Long, upperBound: Long = Long.MaxValue): SemanticCheck =
    checkExpressionIsStaticInt(expression, "X", lowerBound, upperBound)

  private def number(expression: Expression, lowerBound: Double, upperBound: Double = Double.MaxValue): SemanticCheck =
    checkExpressionIsNumber(expression, "X", lowerBound, upperBound)

  test("static integer check accepts a literal within a custom range") {
    errors(staticInt(literal(5L), lowerBound = 5, upperBound = 10)) shouldBe empty
  }

  test("static integer check rejects a literal below a custom lower bound") {
    errorMessage(staticInt(literal(4L), lowerBound = 5, upperBound = 10)) should equal(
      "Invalid input. '4' is not a valid value. Must be an integer greater than or equal to 5 smaller than or equal to 10."
    )
  }

  test("static integer check keeps the non-negative wording for a lower bound of 0") {
    errorMessage(staticInt(literal(-1L), lowerBound = 0)) should equal(
      "Invalid input. '-1' is not a valid value. Must be a non-negative integer."
    )
  }

  test("static integer check keeps the positive wording for a lower bound of 1") {
    errorMessage(staticInt(literal(0L), lowerBound = 1)) should equal(
      "Invalid input. '0' is not a valid value. Must be a positive integer."
    )
  }

  test("number check accepts a negative literal for a negative lower bound") {
    errors(number(literal(-2.5), lowerBound = -3.0)) shouldBe empty
  }

  test("number check rejects a literal below a custom lower bound") {
    errorMessage(number(literal(-4.5), lowerBound = -3.0)) should equal(
      "Invalid input. '-4.5' is not a valid value. Must be a number greater than or equal to -3.0."
    )
  }

  test("number check keeps the non-negative wording for a lower bound of 0") {
    errorMessage(number(literal(-1.5), lowerBound = 0.0)) should equal(
      "Invalid input. '-1.5' is not a valid value. Must be a non-negative number."
    )
  }
}
