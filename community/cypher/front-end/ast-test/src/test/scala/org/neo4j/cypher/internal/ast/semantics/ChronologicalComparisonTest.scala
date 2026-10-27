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

import org.neo4j.cypher.internal.ast.ChronologicalComparison
import org.neo4j.cypher.internal.ast.DummyExpression
import org.neo4j.cypher.internal.ast.IsAfter
import org.neo4j.cypher.internal.ast.IsBefore
import org.neo4j.cypher.internal.ast.IsNotAfter
import org.neo4j.cypher.internal.ast.IsNotBefore
import org.neo4j.cypher.internal.ast.IsNotSameInstant
import org.neo4j.cypher.internal.ast.IsNotSameRepresentation
import org.neo4j.cypher.internal.ast.IsSameInstant
import org.neo4j.cypher.internal.ast.IsSameRepresentation
import org.neo4j.cypher.internal.ast.SemanticCheckInTest.SemanticCheckWithDefaultContext
import org.neo4j.cypher.internal.expressions.Expression
import org.neo4j.cypher.internal.util.symbols.CTAny
import org.neo4j.cypher.internal.util.symbols.CTBoolean
import org.neo4j.cypher.internal.util.symbols.CTDate
import org.neo4j.cypher.internal.util.symbols.CTDateTime
import org.neo4j.cypher.internal.util.symbols.CTDuration
import org.neo4j.cypher.internal.util.symbols.CTInteger
import org.neo4j.cypher.internal.util.symbols.CTString
import org.neo4j.cypher.internal.util.symbols.StorableType.storableType
import org.neo4j.cypher.internal.util.symbols.invariantTypeSpec
import org.neo4j.gqlstatus.GqlStatusInfoCodes

class ChronologicalComparisonTest extends SemanticFunSuite {

  test("accepts non-temporal operands") {
    for {
      (name, expr) <- allOperators(DummyExpression(CTInteger), DummyExpression(CTString))
    } {
      withClue(name) {
        val result = check(expr)
        result.errors shouldBe empty
      }
    }
  }

  test("accepts a temporal operand paired with a non-temporal operand") {
    val (expr, result) = checkWithExpectedType(
      IsBefore(DummyExpression(CTDateTime), DummyExpression(CTInteger))(pos)
    )

    result.errors shouldBe empty
    result.state.typeTable.get(expr).map(_.specified) shouldBe Some(CTBoolean.invariant)
  }

  test("accepts operands of different temporal types") {
    for {
      (name, expr) <- Seq(
        "DATE and ZONED DATETIME" -> IsBefore(
          DummyExpression(CTDate),
          DummyExpression(CTDateTime)
        )(pos),
        "negated ZONED DATETIME and DATE" -> IsNotAfter(
          DummyExpression(CTDateTime),
          DummyExpression(CTDate)
        )(pos)
      )
    } {
      withClue(name) {
        val result = check(expr)
        result.errors shouldBe empty
      }
    }
  }

  test("accepts operands of the same temporal type") {
    for {
      temporal <- Seq(CTDate, CTDateTime)
      (name, expr) <- allOperators(DummyExpression(temporal), DummyExpression(temporal))
    } {
      withClue(name) {
        val result = check(expr)
        result.errors shouldBe empty
      }
    }
  }

  test("accepts unknown operands and defers to runtime") {
    val (expr, result) = checkWithExpectedType(
      IsSameInstant(DummyExpression(CTAny.covariant), DummyExpression(CTDateTime))(pos)
    )

    result.errors shouldBe empty
    result.state.typeTable.get(expr).map(_.specified) shouldBe Some(CTBoolean.invariant)
  }

  test("accepts a property-like operand and defers to runtime") {
    val result = check(IsBefore(DummyExpression(storableType), DummyExpression(CTDateTime))(pos))

    result.errors shouldBe empty
  }

  test("accepts two unknown operands, including null") {
    val result = check(
      IsSameRepresentation(DummyExpression(CTAny.covariant), DummyExpression(CTAny.covariant))(pos)
    )

    result.errors shouldBe empty
  }

  test("renders canonical operator symbols") {
    val lhs = DummyExpression(CTDate)
    val rhs = DummyExpression(CTDate)

    IsBefore(lhs, rhs)(pos).canonicalOperatorSymbol shouldBe "IS BEFORE"
    IsNotBefore(lhs, rhs)(pos).canonicalOperatorSymbol shouldBe "IS NOT BEFORE"
    IsAfter(lhs, rhs)(pos).canonicalOperatorSymbol shouldBe "IS AFTER"
    IsNotAfter(lhs, rhs)(pos).canonicalOperatorSymbol shouldBe "IS NOT AFTER"
    IsSameInstant(lhs, rhs)(pos).canonicalOperatorSymbol shouldBe "IS SAME INSTANT"
    IsNotSameInstant(lhs, rhs)(pos).canonicalOperatorSymbol shouldBe "IS NOT SAME INSTANT"
    IsSameRepresentation(lhs, rhs)(pos).canonicalOperatorSymbol shouldBe "IS SAME REPRESENTATION"
    IsNotSameRepresentation(lhs, rhs)(pos).canonicalOperatorSymbol shouldBe
      "IS NOT SAME REPRESENTATION"
  }

  test("accepts duration operands") {
    val result = check(IsSameInstant(DummyExpression(CTDuration), DummyExpression(CTDuration))(pos))

    result.errors shouldBe empty
  }

  private def allOperators(lhs: Expression, rhs: Expression): Seq[(String, ChronologicalComparison)] =
    Seq(
      "IS BEFORE" -> IsBefore(lhs, rhs)(pos),
      "IS AFTER" -> IsAfter(lhs, rhs)(pos),
      "IS SAME INSTANT" -> IsSameInstant(lhs, rhs)(pos),
      "IS SAME REPRESENTATION" -> IsSameRepresentation(lhs, rhs)(pos)
    )

  test("is rejected with 42001 and cause 51N26 when the feature is disabled") {
    for {
      (name, expr) <- allOperators(DummyExpression(CTDate), DummyExpression(CTDate))
    } {
      withClue(name) {
        val result = SemanticExpressionCheck.simple(expr).run(SemanticState.clean)

        result.errors should have size 1
        result.errors.head.msg shouldBe s"The `$name` expression is not supported."
        result.errors.head.gqlStatusObject.gqlStatus() shouldBe
          GqlStatusInfoCodes.STATUS_42001.getStatusString
        result.errors.head.gqlStatusObject.cause().get().gqlStatus() shouldBe
          GqlStatusInfoCodes.STATUS_51N26.getStatusString
      }
    }
  }

  private val enabledState = SemanticState.clean.withFeature(SemanticFeature.ChronologicalComparisons)

  private def check(expr: ChronologicalComparison): SemanticCheckResult =
    SemanticExpressionCheck.simple(expr).run(enabledState)

  private def checkWithExpectedType(expr: ChronologicalComparison): (ChronologicalComparison, SemanticCheckResult) =
    expr -> check(expr)
}
