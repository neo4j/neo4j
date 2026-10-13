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
import org.neo4j.cypher.internal.util.test_helpers.CypherFunSuite

/**
 * `FuzzScenario.reset` needs a real `io.cucumber.scala.Scenario`, which isn't reachable from a plain unit
 * test, so these construct a `FuzzScenario` directly and declare into it - that path only needs `tags` to
 * be non-`@fails` and `scenarioId` to exist, both satisfied by the class's own defaults without `reset`.
 */
class FuzzScenarioSweepTest extends CypherFunSuite {

  private val AllVersions = CypherVersion.values().toSet

  /** `SweepCount` re-reads the system property on every call, so this is safe to toggle per test. */
  private def withSweepCount[T](n: Int)(block: => T): T = {
    val previous = Option(System.getProperty(FuzzScenario.SweepProperty))
    System.setProperty(FuzzScenario.SweepProperty, n.toString)
    try block
    finally previous match {
        case Some(value) => System.setProperty(FuzzScenario.SweepProperty, value)
        case None        => System.clearProperty(FuzzScenario.SweepProperty)
      }
  }

  /** A declaration with an author-written seed: `literalSource` is set, so it is not "unseeded". */
  private def seededScenario(): (FuzzScenario, String) = {
    val fuzz = new FuzzScenario
    fuzz.declare(
      name = "x",
      declaredType = FuzzType.StringType,
      seed = ValueSeed("hello"),
      literalSource = Some("'hello'"),
      notNull = false,
      budget = FuzzScenario.budgetOf(FuzzScenario.DefaultShape),
      versions = AllVersions
    )
    (fuzz, "RETURN **x** AS r")
  }

  /**
   * A declaration with no author-written seed and budget 0: with no candidate rewrites, every variant is
   * the literal printing of the drawn value and nothing else, so a difference between variants can only
   * come from the value itself having been redrawn.
   */
  private def unseededScenario(): (FuzzScenario, String) = {
    val fuzz = new FuzzScenario
    fuzz.declare(
      name = "x",
      declaredType = FuzzType.IntegerType,
      seed = ValueSeed(fuzz.randomValueOf(FuzzType.IntegerType, "x")),
      literalSource = None,
      notNull = false,
      budget = 0,
      versions = AllVersions
    )
    (fuzz, "RETURN **x** AS r")
  }

  test("sweep count 1 produces exactly what query produces") {
    withSweepCount(1) {
      val (fuzz, cypher) = seededScenario()
      fuzz.queryVariants(cypher) should equal(Seq(fuzz.query(cypher)))
    }
  }

  test("no declarations produces exactly what query produces, regardless of sweep count") {
    withSweepCount(10) {
      val fuzz = new FuzzScenario
      val cypher = "RETURN 1 AS r"
      fuzz.queryVariants(cypher) should equal(Seq(fuzz.query(cypher)))
    }
  }

  test("sweep count N > 1 produces N variants, the first matching query") {
    withSweepCount(5) {
      val (fuzz, cypher) = seededScenario()
      val variants = fuzz.queryVariants(cypher)
      variants.size shouldBe 5
      variants.head should equal(fuzz.query(cypher))
    }
  }

  test("sweep count N > 1 produces variants that are not all identical") {
    withSweepCount(30) {
      val (fuzz, cypher) = seededScenario()
      fuzz.queryVariants(cypher).distinct.size should be > 1
    }
  }

  test("an unseeded declaration redraws its value on every iteration, not just its rewrite shape") {
    withSweepCount(10) {
      val (fuzz, cypher) = unseededScenario()
      val variants = fuzz.queryVariants(cypher)
      variants.size shouldBe 10
      variants.distinct.size should be > 1
    }
  }

  test("a sweep tag is read from the scenario tags, alongside whatever else is tagged") {
    FuzzScenario.sweepTagOf(Set.empty) shouldBe None
    FuzzScenario.sweepTagOf(Set("@cypher-25")) shouldBe None
    FuzzScenario.sweepTagOf(Set("@sweep:1")) shouldBe Some(1)
    FuzzScenario.sweepTagOf(Set("@cypher-25", "@sweep:25")) shouldBe Some(25)
  }

  test("a sweep tag that does not parse is rejected rather than ignored") {
    Seq(Set("@sweep"), Set("@sweep:"), Set("@sweep:0"), Set("@sweep:many"), Set("@sweep:2", "@sweep:3"))
      .foreach(tags =>
        withClue(s"$tags: ") {
          a[IllegalArgumentException] should be thrownBy FuzzScenario.sweepTagOf(tags)
        }
      )
  }
}
