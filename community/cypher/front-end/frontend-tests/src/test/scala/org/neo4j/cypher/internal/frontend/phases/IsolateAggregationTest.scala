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
package org.neo4j.cypher.internal.frontend.phases

import org.neo4j.cypher.internal.CypherVersion
import org.neo4j.cypher.internal.CypherVersionHelpers.arbitrarySemanticContext
import org.neo4j.cypher.internal.ast.AddedInRewriteGeneral
import org.neo4j.cypher.internal.ast.AstConstructionTestSupport
import org.neo4j.cypher.internal.ast.DefaultWith
import org.neo4j.cypher.internal.ast.Statement
import org.neo4j.cypher.internal.ast.With
import org.neo4j.cypher.internal.ast.semantics.SemanticChecker
import org.neo4j.cypher.internal.ast.semantics.SemanticState
import org.neo4j.cypher.internal.expressions.Variable
import org.neo4j.cypher.internal.frontend.helpers.TestState
import org.neo4j.cypher.internal.frontend.phases.parserTransformers.scoping.ScopeSurveyor
import org.neo4j.cypher.internal.frontend.phases.rewriting.cnf.TestContext
import org.neo4j.cypher.internal.rewriting.RewriteTest
import org.neo4j.cypher.internal.rewriting.rewriters.computeDependenciesForExpressions
import org.neo4j.cypher.internal.rewriting.rewriters.preparatoryRewriters.NormalizeWithAndReturnClauses
import org.neo4j.cypher.internal.util.FunctionName
import org.neo4j.cypher.internal.util.Neo4jCypherExceptionFactory
import org.neo4j.cypher.internal.util.Rewriter
import org.neo4j.cypher.internal.util.bottomUp
import org.neo4j.cypher.internal.util.inSequence
import org.neo4j.cypher.internal.util.test_helpers.CypherFunSuite

import java.util.IdentityHashMap

class IsolateAggregationTest extends CypherFunSuite with RewriteTest with AstConstructionTestSupport {
  override def sendStatementToRewriterConstructor: Boolean = true

  def rewriterUnderTest: Rewriter = rewriterUnderTest(None)

  override def rewriterUnderTest(statement: Statement): Rewriter = rewriterUnderTest(Some(statement))

  private def rewriterUnderTest(statement: Option[Statement]): Rewriter = {
    val scopeState = statement.map(s =>
      ScopeSurveyor.run(s, None, CypherVersion.Cypher5, Seq.empty)
    )
    isolateAggregation.instance(TestState(statement, scopeState), new TestContext(mock[Monitors]))
  }

  test("refers to renamed variable in where clause") {
    assertRewrite(
      """
        |MATCH (owner)
        |WITH owner, count(*) > 0 AS collected
        |WHERE (owner)-->()
        |RETURN owner
      """.stripMargin,
      """
        |MATCH (owner)
        |WITH count(*) AS `  UNNAMED0`, owner AS owner
        |WITH owner AS owner, `  UNNAMED0` > 0 AS collected
        |  WHERE (owner)-->()
        |RETURN owner AS owner
      """.stripMargin,
      additionalExpectedAstUpdates = markGeneratedWith
    )
  }

  test("refers to renamed variable in order by clause") {
    assertRewrite(
      """
        |MATCH (owner)
        |WITH owner, count(*) > 0 AS collected
        |ORDER BY owner.foo
        |RETURN owner
      """.stripMargin,
      """
        |MATCH (owner)
        |WITH count(*) AS `  UNNAMED0`, owner AS owner
        |WITH owner AS owner, `  UNNAMED0` > 0 AS collected
        |  ORDER BY owner.foo
        |RETURN owner AS owner
      """.stripMargin,
      additionalExpectedAstUpdates = markGeneratedWith
    )
  }

  test("rewrites query inside Full Exists Expression") {
    assertRewrite(
      """
        |MATCH (owner)
        |WHERE EXISTS {
        | WITH owner, count(*) > 0 AS collected
        | MATCH (dog)
        | WHERE dog.ownerCount = collected
        | RETURN owner
        |}
        |RETURN owner
      """.stripMargin,
      """
        |MATCH (owner)
        |  WHERE EXISTS { WITH count(*) AS `  UNNAMED0`, owner AS owner
        |WITH owner AS owner, `  UNNAMED0` > 0 AS collected
        |MATCH (dog)
        |  WHERE dog.ownerCount = collected
        |RETURN owner AS owner }
        |RETURN owner AS owner
      """.stripMargin,
      additionalExpectedAstUpdates = markGeneratedWith
    )
  }

  test("rewrites query inside Full Count Expression") {
    assertRewrite(
      """
        |MATCH (owner)
        |WHERE COUNT {
        | WITH owner, count(*) > 0 AS collected
        | MATCH (dog)
        | WHERE dog.ownerCount = collected
        | RETURN owner
        |} > 2
        |RETURN owner
      """.stripMargin,
      """
        |MATCH (owner)
        |  WHERE COUNT { WITH count(*) AS `  UNNAMED0`, owner AS owner
        |WITH owner AS owner, `  UNNAMED0` > 0 AS collected
        |MATCH (dog)
        |  WHERE dog.ownerCount = collected
        |RETURN owner AS owner } > 2
        |RETURN owner AS owner
      """.stripMargin,
      additionalExpectedAstUpdates = markGeneratedWith
    )
  }

  test("does not rewrite things that should not be rewritten") {
    assertIsNotRewritten("MATCH (n) RETURN n AS n")
    assertIsNotRewritten("MATCH (n) RETURN n AS n, count(*) AS count, max(n.prop) AS max")
  }

  test("MATCH (n) RETURN { name: n.name, count: count(*) } AS result") {
    assertRewrite(
      "MATCH (n) RETURN { name: n.name, count: count(*) } AS result",
      "MATCH (n) WITH n.name AS `  UNNAMED0`, count(*) AS `  UNNAMED1` RETURN { name: `  UNNAMED0`, count: `  UNNAMED1` } AS result",
      additionalExpectedAstUpdates = expectedStatement => {
        expectedStatement.endoRewrite(bottomUp(Rewriter.lift {
          // The original/rewritten statement will have AddedInRewriteGeneral,
          // the explicit WITH in the expected will have DefaultWith
          // so let's update that before checking the equality
          case w: With if w.withType == DefaultWith =>
            w.copy(withType = AddedInRewriteGeneral())(w.position)
        }))
      }
    )
  }

  test("MATCH (n) RETURN n.foo + count(*) AS result") {
    assertRewrite(
      "MATCH (n) RETURN n.foo + count(*) AS result",
      "MATCH (n) WITH n.foo AS `  UNNAMED0`, count(*) AS `  UNNAMED1` RETURN `  UNNAMED0` + `  UNNAMED1` AS result",
      additionalExpectedAstUpdates = expectedStatement => {
        expectedStatement.endoRewrite(bottomUp(Rewriter.lift {
          // The original/rewritten statement will have AddedInRewriteGeneral,
          // the explicit WITH in the expected will have DefaultWith
          // so let's update that before checking the equality
          case w: With if w.withType == DefaultWith =>
            w.copy(withType = AddedInRewriteGeneral())(w.position)
        }))
      }
    )
  }

  test("MATCH (n) RETURN count(*)/60/42 AS result") {
    assertRewrite(
      "MATCH (n) RETURN count(*)/60/42 AS result",
      "MATCH (n) WITH count(*) AS `  UNNAMED0` RETURN `  UNNAMED0`/60/42 AS result",
      additionalExpectedAstUpdates = expectedStatement => {
        expectedStatement.endoRewrite(bottomUp(Rewriter.lift {
          // The original/rewritten statement will have AddedInRewriteGeneral,
          // the explicit WITH in the expected will have DefaultWith
          // so let's update that before checking the equality
          case w: With if w.withType == DefaultWith =>
            w.copy(withType = AddedInRewriteGeneral())(w.position)
        }))
      }
    )
  }

  test("WITH 60 as sixty, 42 as fortytwo MATCH (n) RETURN count(*)/sixty/fortytwo AS result") {
    assertRewrite(
      "WITH 60 as sixty, 42 as fortytwo MATCH (n) RETURN count(*)/sixty/fortytwo AS result",
      "WITH 60 as sixty, 42 as fortytwo MATCH (n) WITH count(*) AS `  UNNAMED0`, sixty AS `  UNNAMED1`, fortytwo AS `  UNNAMED2` RETURN `  UNNAMED0`/`  UNNAMED1`/`  UNNAMED2` AS result",
      additionalExpectedAstUpdates = markGeneratedWith
    )
  }

  test("WITH 1 AS node, [] AS nodes1 RETURN ANY (n IN collect(distinct node) WHERE n IN nodes1) as count") {
    assertRewrite(
      """WITH 1 AS node, [] AS nodes1
        |RETURN ANY (n IN collect(distinct node) WHERE n IN nodes1) as count""".stripMargin,
      """WITH 1 AS node, [] AS nodes1
        |WITH collect(distinct node) AS `  UNNAMED0`, nodes1 AS `  UNNAMED1`
        |RETURN ANY (n IN `  UNNAMED0` WHERE n IN `  UNNAMED1`) as count""".stripMargin,
      additionalExpectedAstUpdates = markGeneratedWith
    )
  }

  test("WITH 1 AS node, [] AS nodes1 RETURN NONE(n IN collect(distinct node) WHERE n IN nodes1) as count") {
    assertRewrite(
      """WITH 1 AS node, [] AS nodes1
        |RETURN NONE(n IN collect(distinct node) WHERE n IN nodes1) as count""".stripMargin,
      """WITH 1 AS node, [] AS nodes1
        |WITH collect(distinct node) AS `  UNNAMED0`, nodes1 AS `  UNNAMED1`
        |RETURN NONE(n IN `  UNNAMED0` WHERE n IN `  UNNAMED1`) as count""".stripMargin,
      additionalExpectedAstUpdates = markGeneratedWith
    )
  }

  test("MATCH (n)-->() RETURN (n)-->({k: count(*)}) AS result") {
    assertRewrite(
      "MATCH (n)-->() RETURN (n)-->({k: count(*)}) AS result",
      "MATCH (n)-->() WITH n as `  UNNAMED0`, count(*) AS `  UNNAMED1` RETURN (`  UNNAMED0`)-->({k:`  UNNAMED1`}) AS result",
      additionalExpectedAstUpdates = expectedStatement => {
        expectedStatement.endoRewrite(bottomUp(Rewriter.lift {
          // The original/rewritten statement will have AddedInRewriteGeneral,
          // the explicit WITH in the expected will have DefaultWith
          // so let's update that before checking the equality
          case w: With if w.withType == DefaultWith =>
            w.copy(withType = AddedInRewriteGeneral())(w.position)
        }))
      }
    )
  }

  test("MATCH (n) RETURN n.prop AS prop, n.foo + count(*) AS count") {
    assertRewrite(
      "MATCH (n) RETURN n.prop AS prop, n.foo + count(*) AS count",
      "MATCH (n) WITH n.foo AS `  UNNAMED0`, count(*) AS `  UNNAMED1`, n.prop AS prop RETURN prop AS prop, `  UNNAMED0` + `  UNNAMED1` AS count",
      additionalExpectedAstUpdates = expectedStatement => {
        expectedStatement.endoRewrite(bottomUp(Rewriter.lift {
          // The original/rewritten statement will have AddedInRewriteGeneral,
          // the explicit WITH in the expected will have DefaultWith
          // so let's update that before checking the equality
          case w: With if w.withType == DefaultWith =>
            w.copy(withType = AddedInRewriteGeneral())(w.position)
        }))
      }
    )
  }

  test("MATCH (n) RETURN n AS n, count(n) + 3 AS count") {
    assertRewrite(
      "MATCH (n) RETURN n AS n, count(n) + 3 AS count",
      "MATCH (n) WITH count(n) as `  UNNAMED0`, n AS n RETURN n AS n, `  UNNAMED0` + 3 AS count",
      additionalExpectedAstUpdates = expectedStatement => {
        expectedStatement.endoRewrite(bottomUp(Rewriter.lift {
          // The original/rewritten statement will have AddedInRewriteGeneral,
          // the explicit WITH in the expected will have DefaultWith
          // so let's update that before checking the equality
          case w: With if w.withType == DefaultWith =>
            w.copy(withType = AddedInRewriteGeneral())(w.position)
        }))
      }
    )
  }

  test("UNWIND [1,2,3] AS a RETURN reduce(y=0, x IN collect(a) | x) AS z") {
    assertRewrite(
      "UNWIND [1,2,3] AS a RETURN reduce(y=0, x IN collect(a) | x) AS z",
      "UNWIND [1,2,3] AS a WITH collect(a) AS `  UNNAMED0` RETURN reduce(y=0, x IN `  UNNAMED0` | x) AS z",
      additionalExpectedAstUpdates = expectedStatement => {
        expectedStatement.endoRewrite(bottomUp(Rewriter.lift {
          // The original/rewritten statement will have AddedInRewriteGeneral,
          // the explicit WITH in the expected will have DefaultWith
          // so let's update that before checking the equality
          case w: With if w.withType == DefaultWith =>
            w.copy(withType = AddedInRewriteGeneral())(w.position)
        }))
      }
    )
  }

  test("UNWIND [1,2,3] AS a RETURN [x IN collect(a) | x] AS z") {
    assertRewrite(
      "UNWIND [1,2,3] AS a RETURN [x IN collect(a) | x] AS z",
      "UNWIND [1,2,3] AS a WITH collect(a) AS `  UNNAMED0` RETURN [x IN `  UNNAMED0` | x] AS z",
      additionalExpectedAstUpdates = expectedStatement => {
        expectedStatement.endoRewrite(bottomUp(Rewriter.lift {
          // The original/rewritten statement will have AddedInRewriteGeneral,
          // the explicit WITH in the expected will have DefaultWith
          // so let's update that before checking the equality
          case w: With if w.withType == DefaultWith =>
            w.copy(withType = AddedInRewriteGeneral())(w.position)
        }))
      }
    )
  }

  test("Nodes that are needed in the projection are also added to the WITH in a list comprehension") {
    assertRewrite(
      "MATCH (v:player)--(n:team) return [x in collect(v.age) where x>40| x+n.age] as res",
      "MATCH (v:player)--(n:team) WITH collect(v.age) AS `  UNNAMED0`, n as `  UNNAMED1` return [x in `  UNNAMED0` where x>40| x+`  UNNAMED1`.age] as res",
      additionalExpectedAstUpdates = expectedStatement => {
        expectedStatement.endoRewrite(bottomUp(Rewriter.lift {
          // The original/rewritten statement will have AddedInRewriteGeneral,
          // the explicit WITH in the expected will have DefaultWith
          // so let's update that before checking the equality
          case w: With if w.withType == DefaultWith =>
            w.copy(withType = AddedInRewriteGeneral())(w.position)
        }))
      }
    )
  }

  test("Nodes that are needed in the projection are also added to the WITH in a map comprehension") {
    assertRewrite(
      CypherVersion.Cypher25,
      "MATCH (v:player)--(n:team) RETURN { x IN collect(v.age) WHERE x>40 | toString(x): n.age} AS res",
      "MATCH (v:player)--(n:team) WITH collect(v.age) AS `  UNNAMED0`, n as `  UNNAMED1` " +
        "RETURN { x IN `  UNNAMED0` WHERE x>40 | toString(x): `  UNNAMED1`.age} AS res",
      additionalExpectedAstUpdates = expectedStatement => {
        expectedStatement.endoRewrite(bottomUp(Rewriter.lift {
          // The original/rewritten statement will have AddedInRewriteGeneral,
          // the explicit WITH in the expected will have DefaultWith
          // so let's update that before checking the equality
          case w: With if w.withType == DefaultWith =>
            w.copy(withType = AddedInRewriteGeneral())(w.position)
        }))
      }
    )
  }

  test("Nodes that are needed in the projection are also added to the WITH in a map entries comprehension") {
    assertRewrite(
      CypherVersion.Cypher25,
      "MATCH (v:player)--(n:team) RETURN { k: x IN collect(v.stats) WHERE x>40 | k: n.age} AS res",
      "MATCH (v:player)--(n:team) WITH collect(v.stats) AS `  UNNAMED0`, n as `  UNNAMED1` " +
        "RETURN { k: x IN `  UNNAMED0` WHERE x>40 | k: `  UNNAMED1`.age} AS res",
      additionalExpectedAstUpdates = expectedStatement => {
        expectedStatement.endoRewrite(bottomUp(Rewriter.lift {
          // The original/rewritten statement will have AddedInRewriteGeneral,
          // the explicit WITH in the expected will have DefaultWith
          // so let's update that before checking the equality
          case w: With if w.withType == DefaultWith =>
            w.copy(withType = AddedInRewriteGeneral())(w.position)
        }))
      }
    )
  }

  test("Nodes that are needed in the projection are also added to the WITH in a reduce expression") {
    assertRewrite(
      "MATCH (k:player) RETURN reduce(totalAge = 0, n IN collect(k.age) | totalAge + k.age) AS reduction",
      "MATCH (k:player) WITH collect(k.age) AS `  UNNAMED0`, k as `  UNNAMED1` RETURN reduce(totalAge = 0, n IN `  UNNAMED0` | totalAge + `  UNNAMED1`.age) AS reduction",
      additionalExpectedAstUpdates = expectedStatement => {
        expectedStatement.endoRewrite(bottomUp(Rewriter.lift {
          // The original/rewritten statement will have AddedInRewriteGeneral,
          // the explicit WITH in the expected will have DefaultWith
          // so let's update that before checking the equality
          case w: With if w.withType == DefaultWith =>
            w.copy(withType = AddedInRewriteGeneral())(w.position)
        }))
      }
    )
  }

  test("MATCH (n) WITH 60/60/count(*) AS x RETURN x AS x") {
    assertRewrite(
      "MATCH (n) WITH 60/60/count(*) AS x RETURN x AS x",
      "MATCH (n) WITH count(*) AS `  UNNAMED0` WITH 60/60/`  UNNAMED0` AS x RETURN x AS x",
      additionalExpectedAstUpdates = markGeneratedWith
    )
  }

  test("MATCH (a:Start)<-[:R]-(b) RETURN { foo:a.prop=42, bar:collect(b.prop2) } AS result") {
    assertRewrite(
      "MATCH (a:Start)<-[:R]-(b) " +
        "RETURN { foo:a.prop=42, bar:collect(b.prop2) } AS result",
      "MATCH (a:Start)<-[:R]-(b) " +
        "WITH a.prop=42 AS `  UNNAMED0`, collect(b.prop2) AS `  UNNAMED1` " +
        "RETURN { foo:`  UNNAMED0`, bar:`  UNNAMED1`} AS result",
      additionalExpectedAstUpdates = expectedStatement => {
        expectedStatement.endoRewrite(bottomUp(Rewriter.lift {
          // The original/rewritten statement will have AddedInRewriteGeneral,
          // the explicit WITH in the expected will have DefaultWith
          // so let's update that before checking the equality
          case w: With if w.withType == DefaultWith =>
            w.copy(withType = AddedInRewriteGeneral())(w.position)
        }))
      }
    )
  }

  test("MATCH (n) RETURN count(*) + max(id(n)) AS r") {
    assertRewrite(
      "MATCH (n) RETURN count(*) + max(id(n)) AS r",
      "MATCH (n) WITH count(*) AS `  UNNAMED0`, max(id(n)) AS `  UNNAMED1` RETURN `  UNNAMED0`+`  UNNAMED1` AS r",
      additionalExpectedAstUpdates = expectedStatement => {
        expectedStatement.endoRewrite(bottomUp(Rewriter.lift {
          // The original/rewritten statement will have AddedInRewriteGeneral,
          // the explicit WITH in the expected will have DefaultWith
          // so let's update that before checking the equality
          case w: With if w.withType == DefaultWith =>
            w.copy(withType = AddedInRewriteGeneral())(w.position)
        }))
      }
    )
  }

  test("MATCH (a) RETURN size(collect(a)) AS size") {
    assertRewrite(
      "MATCH (a) RETURN size(collect(a)) AS size",
      "MATCH (a) WITH collect(a) AS `  UNNAMED0` RETURN size(`  UNNAMED0`) AS size",
      additionalExpectedAstUpdates = expectedStatement => {
        expectedStatement.endoRewrite(bottomUp(Rewriter.lift {
          // The original/rewritten statement will have AddedInRewriteGeneral,
          // the explicit WITH in the expected will have DefaultWith
          // so let's update that before checking the equality
          case w: With if w.withType == DefaultWith =>
            w.copy(withType = AddedInRewriteGeneral())(w.position)
        }))
      }
    )
  }

  test("MATCH (a) RETURN count(a) > 0 AS bool") {
    assertRewrite(
      "MATCH (a) RETURN count(a) > 0 AS bool",
      "MATCH (a) WITH count(a) AS `  UNNAMED0` RETURN `  UNNAMED0` > 0 AS bool",
      additionalExpectedAstUpdates = expectedStatement => {
        expectedStatement.endoRewrite(bottomUp(Rewriter.lift {
          // The original/rewritten statement will have AddedInRewriteGeneral,
          // the explicit WITH in the expected will have DefaultWith
          // so let's update that before checking the equality
          case w: With if w.withType == DefaultWith =>
            w.copy(withType = AddedInRewriteGeneral())(w.position)
        }))
      }
    )
  }

  test("MATCH (a) RETURN count(a) > $param AS bool") {
    assertRewrite(
      "MATCH (a) RETURN count(a) > $param AS bool",
      "MATCH (a) WITH count(a) AS `  UNNAMED0` RETURN `  UNNAMED0` > $param AS bool",
      additionalExpectedAstUpdates = expectedStatement => {
        expectedStatement.endoRewrite(bottomUp(Rewriter.lift {
          // The original/rewritten statement will have AddedInRewriteGeneral,
          // the explicit WITH in the expected will have DefaultWith
          // so let's update that before checking the equality
          case w: With if w.withType == DefaultWith =>
            w.copy(withType = AddedInRewriteGeneral())(w.position)
        }))
      }
    )
  }

  test("should not introduce multiple return items for the same expression") {
    assertRewrite(
      "WITH 1 AS x, 2 AS y RETURN sum(x)*y AS a, sum(x)*y AS b",
      "WITH 1 AS x, 2 AS y WITH sum(x) as `  UNNAMED0`, y as `  UNNAMED1` RETURN `  UNNAMED0`* `  UNNAMED1` AS a, `  UNNAMED0`*`  UNNAMED1` AS b",
      additionalExpectedAstUpdates = markGeneratedWith
    )
  }

  test("MATCH (a), (b) RETURN coalesce(a.prop, b.prop), b.prop, { x: count(b) }") {
    assertRewrite(
      """MATCH (a), (b)
        |RETURN coalesce(a.prop, b.prop), b.prop, { x: count(b) }""".stripMargin,
      """MATCH (a), (b)
        |WITH count(b) AS `  UNNAMED0`,
        |     coalesce(a.prop, b.prop) AS `coalesce(a.prop, b.prop)`,
        |     b.prop AS `b.prop`
        |RETURN `coalesce(a.prop, b.prop)` AS `coalesce(a.prop, b.prop)`,
        |       `b.prop` AS `b.prop`,
        |       { x: `  UNNAMED0` } AS `{ x: count(b) }`""".stripMargin,
      additionalExpectedAstUpdates = expectedStatement => {
        expectedStatement.endoRewrite(bottomUp(Rewriter.lift {
          // The original/rewritten statement will have AddedInRewriteGeneral,
          // the explicit WITH in the expected will have DefaultWith
          // so let's update that before checking the equality
          case w: With if w.withType == DefaultWith =>
            w.copy(withType = AddedInRewriteGeneral())(w.position)
        }))
      }
    )
  }

  test("should not extract expressions that do not contain on variables as implicit grouping key") {
    assertRewrite(
      """MATCH (user:User {userId: 11})-[friendship:FRIEND]-()
        |WITH user AS user, collect(friendship)[toInteger(rand() * count(friendship))] AS selectedFriendship
        |RETURN id(selectedFriendship) AS friendshipId, selectedFriendship.propFive AS propertyValue""".stripMargin,
      """MATCH (user:User {userId: 11})-[friendship:FRIEND]-()
        |WITH collect(friendship) AS `  UNNAMED0`, count(friendship) AS `  UNNAMED1`, user AS user
        |WITH user AS user, `  UNNAMED0`[toInteger(rand() * `  UNNAMED1`)] AS selectedFriendship
        |RETURN id(selectedFriendship) AS friendshipId, selectedFriendship.propFive AS propertyValue""".stripMargin,
      additionalExpectedAstUpdates = markGeneratedWith
    )
  }

  test("should not rewrite NULL inside a subquery expression") {
    assertRewrite(
      """RETURN
        |  NULL AS x,
        |  COUNT { RETURN 123 ORDER BY NULL } + sum(123) AS result""".stripMargin,
      """WITH sum(123) AS `  UNNAMED0`, NULL AS x
        |RETURN
        |  x AS x,
        |  COUNT { RETURN 123 ORDER BY NULL } + `  UNNAMED0` AS result""".stripMargin,
      additionalExpectedAstUpdates = expectedStatement => {
        expectedStatement.endoRewrite(bottomUp(Rewriter.lift {
          // The original/rewritten statement will have AddedInRewriteGeneral,
          // the explicit WITH in the expected will have DefaultWith
          // so let's update that before checking the equality
          case w: With if w.withType == DefaultWith =>
            w.copy(withType = AddedInRewriteGeneral())(w.position)
        }))
      }
    )
  }

  test("should not rewrite parameter inside a subquery expression") {
    assertRewrite(
      """RETURN
        |  $param AS x,
        |  COUNT { RETURN 123 ORDER BY $param } + sum(123) AS result""".stripMargin,
      """WITH sum(123) AS `  UNNAMED0`, $param AS x
        |RETURN
        |  x AS x,
        |  COUNT { RETURN 123 ORDER BY $param } + `  UNNAMED0` AS result""".stripMargin,
      additionalExpectedAstUpdates = expectedStatement => {
        expectedStatement.endoRewrite(bottomUp(Rewriter.lift {
          // The original/rewritten statement will have AddedInRewriteGeneral,
          // the explicit WITH in the expected will have DefaultWith
          // so let's update that before checking the equality
          case w: With if w.withType == DefaultWith =>
            w.copy(withType = AddedInRewriteGeneral())(w.position)
        }))
      }
    )
  }

  test("duplicate literal expression do not get mixed up") {
    assertRewrite(
      """WITH null AS a0, [ a1 IN collect(0) ] AS a2, null AS a3
        |RETURN 0 AS a4""".stripMargin,
      """WITH collect(0) AS `  UNNAMED0`, null AS a0, null AS a3 
        |WITH a0 AS a0, [ a1 IN `  UNNAMED0` ] AS a2, a3 AS a3
        |RETURN 0 AS a4""".stripMargin,
      additionalExpectedAstUpdates = markGeneratedWith
    )
  }

  test("does not turn a CALL-imported constant into a grouping key") {
    assertRewrite(
      """WITH 0.2 AS tax
        |CALL (tax) {
        |  UNWIND [1, 2] AS y
        |  RETURN sum(y) + tax AS res
        |}
        |RETURN res AS res""".stripMargin,
      """WITH 0.2 AS tax
        |CALL (tax) {
        |  UNWIND [1, 2] AS y
        |  WITH sum(y) AS `  UNNAMED0`
        |  RETURN `  UNNAMED0` + tax AS res
        |}
        |RETURN res AS res""".stripMargin,
      additionalExpectedAstUpdates = markGeneratedWith
    )
  }

  test("does turn a locally reused name into a grouping key once the scope has been cleared") {
    assertRewrite(
      """WITH 0.2 AS tax
        |CALL (tax) {
        |  CALL () {
        |    UNWIND [1, 2] AS tax
        |    UNWIND [1, 2] AS y
        |    RETURN sum(y) + tax AS res
        |  }
        |  RETURN res AS res
        |}
        |RETURN res AS res""".stripMargin,
      """WITH 0.2 AS tax
        |CALL (tax) {
        |  CALL () {
        |    UNWIND [1, 2] AS tax
        |    UNWIND [1, 2] AS y
        |    WITH sum(y) AS `  UNNAMED0`, tax AS `  UNNAMED1`
        |    RETURN `  UNNAMED0` + `  UNNAMED1` AS res
        |  }
        |  RETURN res AS res
        |}
        |RETURN res AS res""".stripMargin,
      additionalExpectedAstUpdates = markGeneratedWith
    )
  }

  private def markGeneratedWith(expectedStatement: Statement): Statement =
    expectedStatement.endoRewrite(bottomUp(Rewriter.lift {
      case w: With if w.returnItems.items.exists(_.name.startsWith("  UNNAMED")) =>
        w.copy(withType = AddedInRewriteGeneral())(w.position)
    }))

  test("evaluates a non-deterministic operand once per group") {
    assertRewrite(
      "UNWIND [1,1,2,2] AS k RETURN k, rand() + k + count(*) AS c",
      "UNWIND [1,1,2,2] AS k WITH count(*) AS `  UNNAMED0`, k AS k RETURN k AS k, rand() + k + `  UNNAMED0` AS c",
      additionalExpectedAstUpdates = markGeneratedWith
    )
  }

  test("a separate non-deterministic item does not enable the per-group rule") {
    assertRewrite(
      "WITH 1 AS n WITH n AS a, rand() AS r, n + count(*) AS c RETURN a, r, c",
      "WITH 1 AS n WITH n AS `  UNNAMED0`, count(*) AS `  UNNAMED1`, n AS a, rand() AS r " +
        "WITH a AS a, r AS r, `  UNNAMED0` + `  UNNAMED1` AS c RETURN a, r, c",
      additionalExpectedAstUpdates = markGeneratedWith
    )
  }

  test("evaluates a non-deterministic operand once per group with sum") {
    assertRewrite(
      "UNWIND [1,1,2,2] AS k RETURN k, rand() + k + sum(k) AS c",
      "UNWIND [1,1,2,2] AS k WITH sum(k) AS `  UNNAMED0`, k AS k RETURN k AS k, rand() + k + `  UNNAMED0` AS c",
      additionalExpectedAstUpdates = markGeneratedWith
    )
  }

  test("evaluates a non-deterministic operand once per group with two aggregates") {
    assertRewrite(
      "UNWIND [1,1,2,2] AS k RETURN k, rand() + k + min(k) + max(k) AS c",
      "UNWIND [1,1,2,2] AS k WITH min(k) AS `  UNNAMED0`, max(k) AS `  UNNAMED1`, k AS k " +
        "RETURN k AS k, rand() + k + `  UNNAMED0` + `  UNNAMED1` AS c",
      additionalExpectedAstUpdates = markGeneratedWith
    )
  }

  test("evaluates a non-deterministic operand once per group with collect") {
    assertRewrite(
      "UNWIND [1,1,2,2] AS k RETURN k, rand() + k + size(collect(k)) AS c",
      "UNWIND [1,1,2,2] AS k WITH collect(k) AS `  UNNAMED0`, k AS k " +
        "RETURN k AS k, rand() + k + size(`  UNNAMED0`) AS c",
      additionalExpectedAstUpdates = markGeneratedWith
    )
  }

  test("extracts an aggregate whose operand is also a grouping item") {
    assertRewrite(
      "UNWIND [1,1,2,2] AS k WITH k, k > 1 AS big, collect(CASE WHEN k > 1 THEN k END)[0..1] + rand() AS c RETURN k, big",
      "UNWIND [1,1,2,2] AS k WITH collect(CASE WHEN k > 1 THEN k END) AS `  UNNAMED0`, k AS k, k > 1 AS big " +
        "WITH k AS k, big AS big, `  UNNAMED0`[0..1] + rand() AS c RETURN k AS k, big AS big",
      additionalExpectedAstUpdates = markGeneratedWith
    )
  }

  test("extracts an aggregate whose parameterised operand is also a grouping item") {
    assertRewrite(
      "UNWIND [1,1,2,2] AS k WITH k, k > $c AS big, collect(CASE WHEN k > $c THEN k END)[0..1] + rand() AS c " +
        "RETURN k, big",
      "UNWIND [1,1,2,2] AS k WITH collect(CASE WHEN k > $c THEN k END) AS `  UNNAMED0`, k AS k, k > $c AS big " +
        "WITH k AS k, big AS big, `  UNNAMED0`[0..1] + rand() AS c RETURN k AS k, big AS big",
      additionalExpectedAstUpdates = markGeneratedWith
    )
  }

  test("extracts an aggregate whose operand is also a grouping item with a function outside the frontend catalogue") {
    assertRewrite(
      "UNWIND [1,1,2,2] AS k WITH k, k > 1 AS big, " +
        "collect(CASE WHEN k > 1 THEN k END)[0..1] + [datetime('2020-01-01T00:00:00Z')] AS c RETURN k, big",
      "UNWIND [1,1,2,2] AS k WITH collect(CASE WHEN k > 1 THEN k END) AS `  UNNAMED0`, k AS k, k > 1 AS big " +
        "WITH k AS k, big AS big, `  UNNAMED0`[0..1] + [datetime('2020-01-01T00:00:00Z')] AS c RETURN k AS k, big AS big",
      additionalExpectedAstUpdates = markGeneratedWith
    )
  }

  test("evaluates a non-deterministic operand once per group with count distinct") {
    assertRewrite(
      "UNWIND [1,1,2,2] AS k RETURN k, rand() + k + count(DISTINCT k) AS c",
      "UNWIND [1,1,2,2] AS k WITH count(DISTINCT k) AS `  UNNAMED0`, k AS k " +
        "RETURN k AS k, rand() + k + `  UNNAMED0` AS c",
      additionalExpectedAstUpdates = markGeneratedWith
    )
  }

  test("publishes a variable item under its own name and aliases it in the original clause") {
    assertRewrite(
      "UNWIND [1,1,2,2] AS k WITH k AS key, rand() + k + count(*) AS c RETURN key, c",
      "UNWIND [1,1,2,2] AS k WITH count(*) AS `  UNNAMED0`, k AS k " +
        "WITH k AS key, rand() + k + `  UNNAMED0` AS c RETURN key, c",
      additionalExpectedAstUpdates = markGeneratedWith
    )
  }

  test("evaluates an operand covered by a published property item once per group") {
    assertRewrite(
      "MATCH (n) RETURN n.x, rand() + n.x + count(*) AS c",
      "MATCH (n) WITH count(*) AS `  UNNAMED0`, n.x AS `n.x` " +
        "RETURN `n.x` AS `n.x`, rand() + `n.x` + `  UNNAMED0` AS c",
      additionalExpectedAstUpdates = markGeneratedWith
    )
  }

  test("evaluates a larger operand covered by a published property item once per group") {
    assertRewrite(
      "MATCH (n) RETURN n.x, rand() + n.x + 1 + count(*) AS c",
      "MATCH (n) WITH count(*) AS `  UNNAMED0`, n.x AS `n.x` " +
        "RETURN `n.x` AS `n.x`, rand() + `n.x` + 1 + `  UNNAMED0` AS c",
      additionalExpectedAstUpdates = markGeneratedWith
    )
  }

  test("evaluates an operand with a correlated subquery on a published variable once per group") {
    assertRewrite(
      "UNWIND [1,1] AS key WITH key AS key, rand() + COUNT { RETURN key } + count(*) AS c RETURN key, c",
      "UNWIND [1,1] AS key WITH count(*) AS `  UNNAMED0`, key AS key " +
        "WITH key AS key, rand() + COUNT { RETURN key } + `  UNNAMED0` AS c RETURN key, c",
      additionalExpectedAstUpdates = markGeneratedWith
    )
  }

  test("evaluates an operand with a correlated subquery on a renamed published variable once per group") {
    assertRewrite(
      "UNWIND [1,1,2,2] AS k WITH k AS key, rand() + COUNT { RETURN k } + count(*) AS c RETURN key, c",
      "UNWIND [1,1,2,2] AS k WITH count(*) AS `  UNNAMED0`, k AS k " +
        "WITH k AS key, rand() + COUNT { RETURN k } + `  UNNAMED0` AS c RETURN key, c",
      additionalExpectedAstUpdates = markGeneratedWith
    )
  }

  test("does not substitute a published property item inside a subquery") {
    assertRewrite(
      "WITH 1 AS n WITH n AS n, n.x AS x, rand() + COUNT { RETURN n.x } + count(*) AS c RETURN n, x, c",
      "WITH 1 AS n WITH count(*) AS `  UNNAMED0`, n AS n, n.x AS x " +
        "WITH n AS n, x AS x, rand() + COUNT { RETURN n.x } + `  UNNAMED0` AS c RETURN n, x, c",
      additionalExpectedAstUpdates = markGeneratedWith
    )
  }

  test("extracts duplicate deterministic variable items separately") {
    assertRewrite(
      "WITH 1 AS n WITH n AS a, n AS b, n + count(*) AS c RETURN a, b, c",
      "WITH 1 AS n WITH n AS `  UNNAMED0`, count(*) AS `  UNNAMED1`, n AS a, n AS b " +
        "WITH a AS a, b AS b, `  UNNAMED0` + `  UNNAMED1` AS c RETURN a, b, c",
      additionalExpectedAstUpdates = markGeneratedWith
    )
  }

  test("extracts a deterministic variable operand") {
    assertRewrite(
      "WITH 1 AS k RETURN k, k + count(*) AS c",
      "WITH 1 AS k WITH k AS `  UNNAMED0`, count(*) AS `  UNNAMED1`, k AS k " +
        "RETURN k AS k, `  UNNAMED0` + `  UNNAMED1` AS c",
      additionalExpectedAstUpdates = markGeneratedWith
    )
  }

  test("extracts a deterministic CASE operand") {
    assertRewrite(
      "MATCH (n) RETURN n.x, CASE WHEN true THEN n.x ELSE 0 END + count(*) AS c",
      "MATCH (n) WITH CASE WHEN true THEN n.x ELSE 0 END AS `  UNNAMED0`, count(*) AS `  UNNAMED1`, n.x AS `n.x` " +
        "RETURN `n.x` AS `n.x`, `  UNNAMED0` + `  UNNAMED1` AS c",
      additionalExpectedAstUpdates = markGeneratedWith
    )
  }

  test("extracts a deterministic list comprehension operand") {
    assertRewrite(
      "MATCH (n) RETURN n.x, [y IN [1] | y + n.x] + count(*) AS c",
      "MATCH (n) WITH [y IN [1] | y + n.x] AS `  UNNAMED0`, count(*) AS `  UNNAMED1`, n.x AS `n.x` " +
        "RETURN `n.x` AS `n.x`, `  UNNAMED0` + `  UNNAMED1` AS c",
      additionalExpectedAstUpdates = markGeneratedWith
    )
  }

  test("extracts a deterministic reduce operand") {
    assertRewrite(
      "MATCH (n) RETURN n.x, reduce(acc = 0, y IN [1, 2] | acc + n.x) + count(*) AS c",
      "MATCH (n) WITH reduce(acc = 0, y IN [1, 2] | acc + n.x) AS `  UNNAMED0`, count(*) AS `  UNNAMED1`, " +
        "n.x AS `n.x` RETURN `n.x` AS `n.x`, `  UNNAMED0` + `  UNNAMED1` AS c",
      additionalExpectedAstUpdates = markGeneratedWith
    )
  }

  test("evaluates an operand with a scope once per group when no binder can capture") {
    assertRewrite(
      "MATCH (n) WITH n.x AS x, [y IN [1] | y + n.x + rand()] + count(*) AS c RETURN x, c",
      "MATCH (n) WITH count(*) AS `  UNNAMED0`, n.x AS x " +
        "WITH x AS x, [y IN [1] | y + x + rand()] + `  UNNAMED0` AS c RETURN x, c",
      additionalExpectedAstUpdates = markGeneratedWith
    )
  }

  test("extracts a deterministic comprehension instead of substituting inside it") {
    assertRewrite(
      "MATCH (n) WITH n AS n, n.x AS x, head([y IN collect(n) | n.x]) + count(*) AS c RETURN n, x, c",
      "MATCH (n) WITH n AS n, collect(n) AS `  UNNAMED0`, n.x AS x, n AS `  UNNAMED1`, count(*) AS `  UNNAMED2` " +
        "WITH n AS n, x AS x, head([y IN `  UNNAMED0` | x]) + `  UNNAMED2` AS c RETURN n, x, c",
      additionalExpectedAstUpdates = markGeneratedWith
    )
  }

  test("extracts a deterministic pattern expression instead of substituting inside it") {
    assertRewrite(
      "MATCH (n) WITH n AS n, n.x AS x, size((m {p: n.x})-->(n)) + count(*) AS c RETURN n, x, c",
      "MATCH (n) WITH size((m {p: n.x})-->(n)) AS `  UNNAMED0`, count(*) AS `  UNNAMED1`, n AS n, n.x AS x " +
        "WITH n AS n, x AS x, `  UNNAMED0` + `  UNNAMED1` AS c RETURN n, x, c",
      additionalExpectedAstUpdates = markGeneratedWith
    )
  }

  test("substitutes a correlated published subquery whole instead of recomputing it") {
    assertRewrite(
      "UNWIND [1] AS k WITH k AS k, COUNT { RETURN k } AS c1, rand() + COUNT { RETURN k } + count(*) AS c2 " +
        "RETURN k, c1",
      "UNWIND [1] AS k WITH count(*) AS `  UNNAMED0`, k AS k, COUNT { RETURN k } AS c1 " +
        "WITH k AS k, c1 AS c1, rand() + c1 + `  UNNAMED0` AS c2 RETURN k, c1",
      additionalExpectedAstUpdates = markGeneratedWith
    )
  }

  test("leaves a dependency-free published subquery inline under the constant guard") {
    assertRewrite(
      "UNWIND [1] AS k WITH COUNT { RETURN 1 } AS c1, rand() + COUNT { RETURN 1 } + count(*) AS c2 RETURN c1, c2",
      "UNWIND [1] AS k WITH count(*) AS `  UNNAMED0`, COUNT { RETURN 1 } AS c1 " +
        "WITH c1 AS c1, rand() + COUNT { RETURN 1 } + `  UNNAMED0` AS c2 RETURN c1, c2",
      additionalExpectedAstUpdates = markGeneratedWith
    )
  }

  test("substitutes a published variable inside an EXISTS subquery operand") {
    assertRewrite(
      "UNWIND [1] AS k WITH k AS k, rand() + CASE WHEN EXISTS { RETURN k } THEN 1 ELSE 0 END + count(*) AS c " +
        "RETURN k, c",
      "UNWIND [1] AS k WITH count(*) AS `  UNNAMED0`, k AS k " +
        "WITH k AS k, rand() + CASE WHEN EXISTS { RETURN k } THEN 1 ELSE 0 END + `  UNNAMED0` AS c RETURN k, c",
      additionalExpectedAstUpdates = markGeneratedWith
    )
  }

  test("substitutes a published variable inside a COLLECT subquery operand") {
    assertRewrite(
      "UNWIND [1] AS k WITH k AS k, rand() + size(COLLECT { RETURN k }) + count(*) AS c RETURN k, c",
      "UNWIND [1] AS k WITH count(*) AS `  UNNAMED0`, k AS k " +
        "WITH k AS k, rand() + size(COLLECT { RETURN k }) + `  UNNAMED0` AS c RETURN k, c",
      additionalExpectedAstUpdates = markGeneratedWith
    )
  }

  test("does not touch projected non-aggregate items when there is no nested aggregate") {
    assertIsNotRewritten("RETURN rand(), count(*)")
  }

  test("evaluates an operand once per group under DISTINCT") {
    assertRewrite(
      "UNWIND [1,1,2,2] AS k WITH DISTINCT k, rand() + k + count(*) AS c RETURN k, c",
      "UNWIND [1,1,2,2] AS k WITH count(*) AS `  UNNAMED0`, k AS k " +
        "WITH DISTINCT k AS k, rand() + k + `  UNNAMED0` AS c RETURN k, c",
      additionalExpectedAstUpdates = markGeneratedWith
    )
  }

  test("replaces a whole kept comprehension by its alias") {
    assertRewrite(
      "MATCH (n) RETURN [y IN [1] | n.x] AS list, rand() + size([y IN [1] | n.x]) + count(*) AS c",
      "MATCH (n) WITH count(*) AS `  UNNAMED0`, [y IN [1] | n.x] AS list " +
        "RETURN list AS list, rand() + size(list) + `  UNNAMED0` AS c",
      additionalExpectedAstUpdates = markGeneratedWith
    )
  }

  test("treats a resolved function invocation as non-deterministic") {
    val resolved = ResolvedFunctionInvocation(
      FunctionName("my.func")(pos),
      None,
      IndexedSeq(varFor("k"))
    )(pos)

    isolateAggregation.isDeterministic(resolved) shouldBe false
  }

  test("treats randomUUID as non-deterministic") {
    assertRewrite(
      "UNWIND [1,1,2,2] AS k RETURN k, size(randomUUID()) + k + count(*) AS c",
      "UNWIND [1,1,2,2] AS k WITH count(*) AS `  UNNAMED0`, k AS k " +
        "RETURN k AS k, size(randomUUID()) + k + `  UNNAMED0` AS c",
      additionalExpectedAstUpdates = markGeneratedWith
    )
  }

  test("classifies uuid overloads by determinism") {
    val name = literalString("00000000-0000-0000-0000-000000000000")

    isolateAggregation.isDeterministic(function("uuid")) shouldBe false
    isolateAggregation.isDeterministic(function("uuid", function("toString", function("uuid")))) shouldBe false
    isolateAggregation.isDeterministic(function("uuid", name)) shouldBe true
    isolateAggregation.isDeterministic(function("uuid", literalInt(0), literalInt(0))) shouldBe true
  }

  test("evaluates a uuid operand once per group") {
    assertRewrite(
      CypherVersion.Cypher25,
      "UNWIND [1,1,2,2] AS k RETURN k AS k, size(toString(uuid())) + k + count(*) AS c",
      "UNWIND [1,1,2,2] AS k WITH count(*) AS `  UNNAMED0`, k AS k " +
        "RETURN k AS k, size(toString(uuid())) + k + `  UNNAMED0` AS c",
      additionalExpectedAstUpdates = markGeneratedWith
    )
  }

  test("treats a deterministic uuid conversion as a deterministic operand") {
    assertRewrite(
      CypherVersion.Cypher25,
      "MATCH (n) RETURN n.x AS `n.x`, " +
        "size(toString(uuid('00000000-0000-0000-0000-000000000000'))) + n.x + count(*) AS c",
      "MATCH (n) WITH size(toString(uuid('00000000-0000-0000-0000-000000000000'))) + n.x AS `  UNNAMED0`, " +
        "count(*) AS `  UNNAMED1`, n.x AS `n.x` " +
        "RETURN `n.x` AS `n.x`, `  UNNAMED0` + `  UNNAMED1` AS c",
      additionalExpectedAstUpdates = markGeneratedWith
    )
  }

  test("keeps a non-deterministic operand around an extracted aggregate once per group") {
    assertRewrite(
      "WITH 1 AS k WITH k, rand() + size(collect(k)) + count(*) AS c RETURN k, c",
      "WITH 1 AS k WITH collect(k) AS `  UNNAMED0`, count(*) AS `  UNNAMED1`, k AS k " +
        "WITH k AS k, rand() + size(`  UNNAMED0`) + `  UNNAMED1` AS c RETURN k, c",
      additionalExpectedAstUpdates = markGeneratedWith
    )
  }

  test("keeps a constant operand of a non-deterministic item above the aggregation") {
    assertRewrite(
      """WITH 0.2 AS tax
        |CALL (tax) {
        |  UNWIND [1, 2] AS y
        |  WITH rand() + tax + count(*) AS res
        |  RETURN res
        |}
        |RETURN res""".stripMargin,
      """WITH 0.2 AS tax
        |CALL (tax) {
        |  UNWIND [1, 2] AS y
        |  WITH count(*) AS `  UNNAMED0`
        |  WITH rand() + tax + `  UNNAMED0` AS res
        |  RETURN res AS res
        |}
        |RETURN res AS res""".stripMargin,
      additionalExpectedAstUpdates = markGeneratedWith
    )
  }

  test("substitutes a grouping alias inside a reduce with a distinct accumulator") {
    assertRewrite(
      "MATCH (n) WITH n.x AS x, reduce(acc = 0, y IN [1] | acc + n.x + rand()) + count(*) AS c RETURN x, c",
      "MATCH (n) WITH count(*) AS `  UNNAMED0`, n.x AS x " +
        "WITH x AS x, reduce(acc = 0, y IN [1] | acc + x + rand()) + `  UNNAMED0` AS c RETURN x, c",
      additionalExpectedAstUpdates = markGeneratedWith
    )
  }

  test("substitutes a grouping alias inside a map comprehension with a distinct binder") {
    assertRewrite(
      CypherVersion.Cypher25,
      "MATCH (n) WITH n.x AS x, size({i IN [1] | toString(i): n.x + rand()}) + count(*) AS c RETURN x, c",
      "MATCH (n) WITH count(*) AS `  UNNAMED0`, n.x AS x " +
        "WITH x AS x, size({i IN [1] | (toString(i)): x + rand()}) + `  UNNAMED0` AS c RETURN x, c",
      additionalExpectedAstUpdates = markGeneratedWith
    )
  }

  test("substitutes a grouping alias inside a map entries comprehension with distinct binders") {
    assertRewrite(
      CypherVersion.Cypher25,
      "MATCH (n) WITH n.x AS x, size({k: v IN [1] | k: n.x + rand()}) + count(*) AS c RETURN x, c",
      "MATCH (n) WITH count(*) AS `  UNNAMED0`, n.x AS x " +
        "WITH x AS x, size({k: v IN [1] | k: x + rand()}) + `  UNNAMED0` AS c RETURN x, c",
      additionalExpectedAstUpdates = markGeneratedWith
    )
  }

  test("substitutes a grouping alias inside an iterable predicate with a distinct binder") {
    assertRewrite(
      "MATCH (n) WITH n.x AS x, " +
        "CASE WHEN any(i IN [1] WHERE n.x + rand() > 0) THEN 1 ELSE 0 END + count(*) AS c RETURN x, c",
      "MATCH (n) WITH count(*) AS `  UNNAMED0`, n.x AS x " +
        "WITH x AS x, CASE WHEN any(i IN [1] WHERE x + rand() > 0) THEN 1 ELSE 0 END + `  UNNAMED0` AS c " +
        "RETURN x, c",
      additionalExpectedAstUpdates = markGeneratedWith
    )
  }

  test("substitutes a grouping alias inside a pattern expression with a distinct pattern variable") {
    assertRewrite(
      "MATCH (n) WITH n AS n, n.x AS x, size((m {p: n.x + rand()})-->(n)) + count(*) AS c RETURN n, x, c",
      "MATCH (n) WITH count(*) AS `  UNNAMED0`, n AS n, n.x AS x " +
        "WITH n AS n, x AS x, size((m {p: x + rand()})-->(n)) + `  UNNAMED0` AS c RETURN n, x, c",
      additionalExpectedAstUpdates = markGeneratedWith
    )
  }

  test("substitutes an extracted aggregate inside a scope in a non-deterministic clause") {
    assertRewrite(
      "WITH 1 AS k WITH k, rand() + [x IN collect(k) | x] + count(*) AS c RETURN k, c",
      "WITH 1 AS k WITH collect(k) AS `  UNNAMED0`, count(*) AS `  UNNAMED1`, k AS k " +
        "WITH k AS k, rand() + [x IN `  UNNAMED0` | x] + `  UNNAMED1` AS c RETURN k, c",
      additionalExpectedAstUpdates = markGeneratedWith
    )
  }

  test("publishes an unaliased variable item under its own name") {
    assertRewrite(
      "WITH 1 AS n WITH n, rand() + n + count(*) AS c RETURN n, c",
      "WITH 1 AS n WITH count(*) AS `  UNNAMED0`, n AS n " +
        "WITH n AS n, rand() + n + `  UNNAMED0` AS c RETURN n, c",
      additionalExpectedAstUpdates = markGeneratedWith
    )
  }

  test("rewrites aggregation in both union branches") {
    assertRewrite(
      "UNWIND [1] AS k RETURN k, rand() + k + count(*) AS c UNION ALL UNWIND [2] AS k RETURN k, rand() + k + count(*) AS c",
      "UNWIND [1] AS k WITH count(*) AS `  UNNAMED0`, k AS k RETURN k AS k, rand() + k + `  UNNAMED0` AS c " +
        "UNION ALL UNWIND [2] AS k WITH count(*) AS `  UNNAMED1`, k AS k RETURN k AS k, rand() + k + `  UNNAMED1` AS c",
      additionalExpectedAstUpdates = markGeneratedWith
    )
  }

  test("extracts a deterministic pattern expression whose pattern variable shares a kept alias name") {
    assertRewrite(
      "MATCH (n) WITH n AS n, n.x AS x, size((x {p: n.x})-->(n)) + count(*) AS c RETURN n, x, c",
      "MATCH (n) WITH size((x {p: n.x})-->(n)) AS `  UNNAMED0`, count(*) AS `  UNNAMED1`, n AS n, n.x AS x " +
        "WITH n AS n, x AS x, `  UNNAMED0` + `  UNNAMED1` AS c RETURN n, x, c",
      additionalExpectedAstUpdates = markGeneratedWith
    )
  }

  test("rewritten aliases use fresh variable instances") {
    val query = "RETURN count(*) + count(*) AS c"
    val (_, result) = getRewrite(query, query)
    val rewritten = result.asInstanceOf[Statement]
    val seen = new IdentityHashMap[Variable, java.lang.Boolean]()
    val duplicates = rewritten.folder.treeCollect[Variable] {
      case variable: Variable => variable
    }.filter(variable => seen.put(variable, java.lang.Boolean.TRUE) != null)
    duplicates shouldBe empty
  }

  override protected def parseForRewriting(queryText: String): Statement = {
    val exceptionFactory = Neo4jCypherExceptionFactory(queryText, Some(pos))
    super.parseForRewriting(queryText).endoRewrite(inSequence(NormalizeWithAndReturnClauses(
      exceptionFactory,
      Some(CypherVersion.Cypher5)
    )))
  }

  override protected def getRewrite(originalQuery: String, expectedQuery: String): (Statement, AnyRef) = {
    val original = parseForRewriting(originalQuery)
    val expected = parseForRewriting(expectedQuery)
    val semanticCheckResult = SemanticChecker.check(original, SemanticState.clean, arbitrarySemanticContext())

    val originalWithDeps = original.endoRewrite(computeDependenciesForExpressions(semanticCheckResult.state))

    val result = rewrite(originalWithDeps, originalQuery)
    (expected, result)

  }
}
