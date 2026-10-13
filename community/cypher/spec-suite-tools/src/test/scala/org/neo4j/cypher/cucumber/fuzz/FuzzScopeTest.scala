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

class FuzzScopeTest extends CypherFunSuite {

  private def scopeOf(cypher: String, names: String*): Map[String, Seq[String]] = {
    val perVersion = CypherVersion.values().toSeq.map(version => FuzzScope.survey(cypher, names, version))
    withClue(s"versions disagreed for: $cypher") { perVersion.distinct.size shouldBe 1 }
    perVersion.head
  }

  test("reads the variables in scope where the placeholder sits") {
    scopeOf("MATCH (n:Person) RETURN **g** AS s", "g") should equal(Map("g" -> Seq("n")))
    scopeOf("MATCH (n)-[r]->(m) RETURN **g** AS s", "g") should equal(Map("g" -> Seq("m", "n", "r")))
    scopeOf("UNWIND [1, 2] AS x WITH x WHERE **g** RETURN count(x) AS c", "g") should equal(Map("g" -> Seq("x")))
    scopeOf("MATCH (n) RETURN **g** AS s ORDER BY n.name", "g") should equal(Map("g" -> Seq("n")))
    scopeOf("MATCH (n) RETURN **g** AS a, count(*) AS c", "g") should equal(Map("g" -> Seq("n")))
    scopeOf("MATCH (n) WHERE **g** RETURN n", "g") should equal(Map("g" -> Seq("n")))
  }

  test("respects shadowing and projection") {
    scopeOf("MATCH (n) WITH n AS renamed RETURN **g** AS s", "g") should equal(Map("g" -> Seq("renamed")))
    scopeOf("MATCH (n) CALL { WITH n RETURN **g** AS y } RETURN y", "g") should equal(Map("g" -> Seq("n")))
  }

  test("a placeholder with nothing in scope yields an empty set") {
    scopeOf("RETURN **g** AS s", "g") should equal(Map("g" -> Seq.empty))
  }

  test("several occurrences of one name yield the intersection") {
    scopeOf("MATCH (n)-[r]->(m) RETURN **g** AS a, **g** AS b", "g") should equal(Map("g" -> Seq("m", "n", "r")))
    scopeOf("MATCH (n) WITH n, 1 AS k RETURN **g** AS a, **g** AS b", "g") should equal(Map("g" -> Seq("k", "n")))
    scopeOf("MATCH (n) RETURN **g** AS a UNION MATCH (m) RETURN **g** AS a", "g") should equal(Map("g" -> Seq.empty))
  }

  test("several names are surveyed independently") {
    scopeOf("MATCH (n) WITH n AS a RETURN **g** AS x, **h** AS y", "g", "h") should equal(
      Map("g" -> Seq("a"), "h" -> Seq("a"))
    )
  }

  test("the expr form is surveyed, the value form is left alone") {
    scopeOf("MATCH (n) RETURN **g.expr** AS s", "g") should equal(Map("g" -> Seq("n")))
    scopeOf("MATCH (n) RETURN **g.value** AS s", "g") should equal(Map.empty)
  }

  test("a name that does not appear is absent") {
    scopeOf("MATCH (n) RETURN n", "g") should equal(Map.empty)
  }

  test("a query that does not parse yields no scope rather than throwing") {
    scopeOf("THIS IS NOT CYPHER **g**", "g") should equal(Map.empty)
    scopeOf("MATCH (n) RETURN **g** AS", "g") should equal(Map.empty)
    scopeOf("", "g") should equal(Map.empty)
  }

  test("markers never leak into the surveyed scope") {
    val scope = scopeOf("MATCH (n) WITH n, **g** AS k RETURN **h** AS s", "g", "h")
    scope("h") should equal(Seq("k", "n"))
  }
}
