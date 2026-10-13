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

import io.cucumber.scala.Scenario
import org.mockito.Mockito.when
import org.neo4j.cypher.internal.CypherVersion
import org.neo4j.cypher.internal.util.test_helpers.CypherFunSuite

import java.util.{List => JList}

class FuzzDeclarationTest extends CypherFunSuite {

  private val AllVersions = CypherVersion.values().toSet

  private def scenarioTagged(tags: String*): Scenario = {
    val scenario = mock[Scenario]
    when(scenario.getUri).thenReturn(java.net.URI.create("classpath:test.feature"))
    when(scenario.getLine).thenReturn(1)
    when(scenario.getSourceTagNames).thenReturn(JList.of(tags: _*))
    scenario
  }

  private def declareInto(fuzz: FuzzScenario): Unit =
    fuzz.declare(
      name = "x",
      declaredType = FuzzType.StringType,
      seed = ValueSeed("hello"),
      literalSource = Some("'hello'"),
      notNull = false,
      budget = 4,
      versions = AllVersions
    )

  test("reads the types the generator supports in Cypher notation") {
    FuzzTypeNotation.parse("STRING") should equal((FuzzType.StringType, false))
    FuzzTypeNotation.parse("INTEGER") should equal((FuzzType.IntegerType, false))
    FuzzTypeNotation.parse("FLOAT") should equal((FuzzType.FloatType, false))
    FuzzTypeNotation.parse("BOOLEAN") should equal((FuzzType.BooleanType, false))
    FuzzTypeNotation.parse("MAP") should equal((FuzzType.MapType, false))
    FuzzTypeNotation.parse("ANY") should equal((FuzzType.AnyType, false))
    FuzzTypeNotation.parse("LIST<STRING>") should equal((FuzzType.ListType, false))
  }

  test("reads NOT NULL as a type modifier") {
    FuzzTypeNotation.parse("STRING NOT NULL") should equal((FuzzType.StringType, true))
    FuzzTypeNotation.parse("LIST<STRING NOT NULL> NOT NULL") should equal((FuzzType.ListType, true))
    FuzzTypeNotation.parse("LIST<STRING NOT NULL>") should equal((FuzzType.ListType, false))
  }

  test("rejects types the generator does not support") {
    the[IllegalArgumentException] thrownBy FuzzTypeNotation.parse("DATE") should have message
      "'DATE' is a Cypher type the fuzzed expression generator does not support (DATE)," +
      " expected one of STRING, INTEGER, FLOAT, BOOLEAN, LIST<...>, MAP, ANY, each optionally NOT NULL"
  }

  test("rejects text that is not Cypher type notation") {
    (the[IllegalArgumentException] thrownBy FuzzTypeNotation.parse("LIST")).getMessage should
      startWith("'LIST' is not a Cypher type")
    (the[IllegalArgumentException] thrownBy FuzzTypeNotation.parse("not null STRING")).getMessage should
      startWith("'not null STRING' is not a Cypher type")
  }

  test("takes the shape adjective off the front of the type") {
    FuzzSpec("simple STRING") should equal(FuzzSpec("simple", FuzzType.StringType, notNull = false))
    FuzzSpec("deep STRING NOT NULL") should equal(FuzzSpec("deep", FuzzType.StringType, notNull = true))
    FuzzSpec("STRING") should equal(FuzzSpec(FuzzScenario.DefaultShape, FuzzType.StringType, notNull = false))
  }

  test("a seed the data table notation can express is a known value") {
    FuzzSeed.of("'hello'") should equal(ValueSeed("hello"))
    FuzzSeed.of("42") should equal(ValueSeed(java.lang.Long.valueOf(42L)))
    FuzzSeed.of("true") should equal(ValueSeed(java.lang.Boolean.TRUE))
    FuzzSeed.of("['a', 'b']") should equal(ValueSeed(java.util.List.of("a", "b")))
    FuzzSeed.of("null") should equal(ValueSeed(null))
  }

  test("any other seed is opaque Cypher") {
    FuzzSeed.of("n.name") should equal(ExpressionSeed("n.name"))
    FuzzSeed.of("3 + 4") should equal(ExpressionSeed("3 + 4"))
    FuzzSeed.of("size(keys(n))") should equal(ExpressionSeed("size(keys(n))"))
  }

  test("a scenario tagged @fails:parallel-runtime and @fails:read-only-user may still declare a fuzzed expression") {
    val fuzz = new FuzzScenario
    fuzz.reset(scenarioTagged("@fails:parallel-runtime", "@fails:read-only-user"))
    noException should be thrownBy declareInto(fuzz)
  }

  test("a scenario tagged with any other @fails tag may not declare a fuzzed expression") {
    val fuzz = new FuzzScenario
    fuzz.reset(scenarioTagged("@fails:graph-engine", "@fails:parallel-runtime"))
    the[IllegalStateException] thrownBy declareInto(fuzz) should have message
      "Scenario is tagged Set(@fails:graph-engine) and cannot declare a fuzzed expression:" +
      " whether it fails would depend on the seed"
  }
}
