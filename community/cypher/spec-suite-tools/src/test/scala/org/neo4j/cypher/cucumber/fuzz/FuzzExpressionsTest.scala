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
package org.neo4j.cypher.cucumber.fuzz

import org.neo4j.cypher.internal.CypherVersion
import org.neo4j.cypher.internal.parser.AstParserFactory
import org.neo4j.cypher.internal.util.Neo4jCypherExceptionFactory
import org.neo4j.cypher.internal.util.test_helpers.CypherFunSuite

import scala.util.Random

class FuzzExpressionsTest extends CypherFunSuite {

  private val allVersions = CypherVersion.values().toSet

  private val seeds: Seq[(FuzzType, AnyRef)] = Seq(
    FuzzType.StringType -> "hello",
    FuzzType.StringType -> "",
    FuzzType.StringType -> " padded ",
    FuzzType.StringType -> "MiXeD~Case",
    FuzzType.IntegerType -> java.lang.Long.valueOf(42L),
    FuzzType.IntegerType -> java.lang.Long.valueOf(0L),
    FuzzType.IntegerType -> java.lang.Long.valueOf(-17L),
    FuzzType.IntegerType -> java.lang.Long.valueOf(Long.MinValue),
    FuzzType.FloatType -> java.lang.Double.valueOf(1.5d),
    FuzzType.FloatType -> java.lang.Double.valueOf(0.0d),
    FuzzType.FloatType -> java.lang.Double.valueOf(-2.25d),
    FuzzType.BooleanType -> java.lang.Boolean.TRUE,
    FuzzType.BooleanType -> java.lang.Boolean.FALSE,
    FuzzType.ListType -> java.util.List.of("a", java.lang.Long.valueOf(1L)),
    FuzzType.ListType -> java.util.List.of(),
    FuzzType.MapType -> java.util.Map.of("a", java.lang.Long.valueOf(1L)),
    FuzzType.AnyType -> "anything"
  )

  test("generated expressions parse in every Cypher version") {
    forEachGenerated(allVersions) { (_, _, expression) =>
      CypherVersion.values().foreach(version => parse(version, s"RETURN $expression AS x"))
    }
  }

  test("generated expressions are balanced and bounded") {
    forEachGenerated(allVersions) { (_, _, expression) =>
      expression.count(_ == '(') shouldBe expression.count(_ == ')')
      expression.length should be < 20000
    }
  }

  test("null seeds do not get null sensitive rewrites") {
    val expressions = (0 until 200).map { seed =>
      new FuzzExpressions(allVersions, new Random(seed))
        .generate(FuzzType.AnyType, ValueSeed(null), notNull = false, budget = 8)
    }
    expressions.foreach(_ should not include "coalesce((null), ")
    expressions.foreach(expression => parse(CypherVersion.Cypher25, s"RETURN $expression AS x"))
  }

  test("expression seeds only get value independent rewrites") {
    val expressions = (0 until 200).map { seed =>
      new FuzzExpressions(allVersions, new Random(seed))
        .generate(FuzzType.StringType, ExpressionSeed("n.name"), notNull = false, budget = 8)
    }
    val valueDependentParent = "(left|trim|ltrim|rtrim|toLower|toUpper|replace|split)\\(\\(n\\.name\\)".r
    expressions.foreach(_ should include("n.name"))
    expressions.foreach(expression =>
      withClue(s"$expression: ")(valueDependentParent.findFirstIn(expression) shouldBe None)
    )
    expressions.foreach(expression => parse(CypherVersion.Cypher25, s"MATCH (n) RETURN $expression AS x"))
  }

  test("version scoped rewrites are excluded when the run covers Cypher 5") {
    val cypher25Only = (0 until 300).map { seed =>
      new FuzzExpressions(Set(CypherVersion.Cypher25), new Random(seed))
        .generate(FuzzType.StringType, ValueSeed("a~b"), notNull = true, budget = 12)
    }
    val bothVersions = (0 until 300).map { seed =>
      new FuzzExpressions(allVersions, new Random(seed))
        .generate(FuzzType.StringType, ValueSeed("a~b"), notNull = true, budget = 12)
    }
    withClue("four argument replace is Cypher 25 only and should appear when only Cypher 25 runs: ") {
      cypher25Only.exists(fourArgumentReplace) shouldBe true
    }
    withClue("four argument replace must never appear when Cypher 5 also runs: ") {
      bothVersions.exists(fourArgumentReplace) shouldBe false
    }
  }

  test("shape adjectives change the size of the generated expression") {
    def averageLength(budget: Int): Double = (0 until 100).map { seed =>
      new FuzzExpressions(allVersions, new Random(seed))
        .generate(FuzzType.IntegerType, ValueSeed(java.lang.Long.valueOf(42L)), notNull = true, budget)
        .length
    }.sum / 100.0

    averageLength(FuzzScenario.budgetOf("simple")) should be < averageLength(FuzzScenario.budgetOf("default"))
    averageLength(FuzzScenario.budgetOf("default")) should be < averageLength(FuzzScenario.budgetOf("deep"))
  }

  test("-0.0 is rejected as a seed, no Cypher source text evaluates to it") {
    an[IllegalArgumentException] should be thrownBy {
      new FuzzExpressions(allVersions, new Random(1))
        .generate(FuzzType.FloatType, ValueSeed(java.lang.Double.valueOf(-0.0d)), notNull = true, budget = 4)
    }
  }

  test("NaN and Infinity seed via their own Cypher literals") {
    new FuzzExpressions(allVersions, new Random(1))
      .generate(FuzzType.FloatType, ValueSeed(java.lang.Double.valueOf(Double.NaN)), notNull = true, budget = 4)
    new FuzzExpressions(allVersions, new Random(1))
      .generate(
        FuzzType.FloatType,
        ValueSeed(java.lang.Double.valueOf(Double.PositiveInfinity)),
        notNull = true,
        budget = 4
      )
    new FuzzExpressions(allVersions, new Random(1))
      .generate(
        FuzzType.FloatType,
        ValueSeed(java.lang.Double.valueOf(Double.NegativeInfinity)),
        notNull = true,
        budget = 4
      )
  }

  test("an empty scope weaves nothing, so the same seed keeps its unwoven text") {
    (0 until 200).foreach { seed =>
      def generate(scope: Seq[String]) = new FuzzExpressions(allVersions, new Random(seed), scope)
        .generate(FuzzType.StringType, ValueSeed("hello"), notNull = true, budget = 12)

      withClue(s"rng $seed: ") { generate(Seq.empty) shouldBe generate(Seq.empty) }
      generate(Seq.empty) should not include "zzvar"
    }
  }

  test("a scope weaves its variables in and the same seed still gives the same text") {
    val scope = Seq("zzother", "zzvar")
    def generate(seed: Int) = new FuzzExpressions(allVersions, new Random(seed), scope)
      .generate(FuzzType.StringType, ValueSeed("hello"), notNull = true, budget = 12)

    val expressions = (0 until 200).map(generate)
    withClue("weaving should reach the generated text: ") {
      expressions.count(expression => expression.contains("zzvar") || expression.contains("zzother")) should be > 0
    }
    expressions.zipWithIndex.foreach { case (expression, seed) => generate(seed) shouldBe expression }
  }

  test("woven expressions parse with the variables bound") {
    for {
      (declaredType, value) <- seeds
      seed <- 0 until 40
    } {
      val expression = new FuzzExpressions(allVersions, new Random(seed), Seq("m", "n"))
        .generate(declaredType, ValueSeed(value), notNull = value != null, budget = 12)
      withClue(s"$declaredType seed $value rng $seed produced $expression: ") {
        CypherVersion.values().foreach(version =>
          parse(version, s"MATCH (n)-[r]->(m) RETURN $expression AS x")
        )
      }
    }
  }

  test("a null seed is never woven into coalesce, whose fallback would be taken") {
    val expressions = (0 until 300).map { seed =>
      new FuzzExpressions(allVersions, new Random(seed), Seq("n"))
        .generate(FuzzType.AnyType, ValueSeed(null), notNull = false, budget = 12)
    }
    expressions.foreach(expression =>
      withClue(s"$expression: ") {
        "coalesce\\([^,]*, \\(n\\)\\)".r.findFirstIn(expression) shouldBe None
      }
    )
  }

  private def fourArgumentReplace(expression: String): Boolean =
    "replace\\(".r.findAllMatchIn(expression).exists(m => topLevelArguments(expression, m.end) == 4)

  private def topLevelArguments(text: String, openIndex: Int): Int = {
    var depth = 1
    var arguments = 1
    var i = openIndex
    while (i < text.length && depth > 0) {
      text.charAt(i) match {
        case '('               => depth += 1
        case ')'               => depth -= 1
        case ',' if depth == 1 => arguments += 1
        case _                 =>
      }
      i += 1
    }
    arguments
  }

  private def forEachGenerated(versions: Set[CypherVersion])(check: (FuzzType, AnyRef, String) => Unit): Unit =
    for {
      (declaredType, value) <- seeds
      seed <- 0 until 40
      budget <- Seq(3, 8, 20)
    } {
      val expression = new FuzzExpressions(versions, new Random(seed))
        .generate(declaredType, ValueSeed(value), notNull = value != null, budget)
      withClue(s"$declaredType seed $value rng $seed budget $budget produced $expression: ") {
        check(declaredType, value, expression)
      }
    }

  private def parse(version: CypherVersion, query: String): Unit = {
    AstParserFactory(version)
      .apply(query, Neo4jCypherExceptionFactory(query, None), None, Seq())
      .singleStatement()
    ()
  }
}
