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
package org.neo4j.cypher.internal.runtime.interpreted

import org.neo4j.cypher.ExecutionEngineWithoutRestartFunSuite
import org.neo4j.cypher.internal.RewindableExecutionResult

class RangeIndexValueAcceptanceTest extends ExecutionEngineWithoutRestartFunSuite {

  private val storedValues = List(
    Map("kind" -> "float", "value" -> 1.0, "type" -> "FLOAT NOT NULL"),
    Map("kind" -> "integer", "value" -> 1L, "type" -> "INTEGER NOT NULL")
  )
  private val createNodes = "CREATE (:Msg {kind: 'float', id: 1.0}), (:Msg {kind: 'integer', id: 1})"
  private val createNodeIndex = "CREATE RANGE INDEX FOR (e:Msg) ON (e.id)"
  private val projection = "RETURN e.kind AS kind, e.id AS value, valueType(e.id) AS type ORDER BY kind"

  private def createOnlineIndex(statement: String): Unit = {
    execute(statement)
    execute("CALL db.awaitIndexes()")
  }

  private def assertCachedSeek(result: RewindableExecutionResult, operator: String): Unit = {
    result.executionPlanDescription() should includeSomewhere.aPlan(operator)
      .containingArgumentForCachedProperty("e", "id")
  }

  for {
    (entity, pattern, create, createIndex, operator) <- Seq(
      ("node", "(e:Msg)", createNodes, createNodeIndex, "NodeIndexSeek"),
      (
        "relationship",
        "()-[e:Msg]->()",
        "CREATE ()-[:Msg {kind: 'float', id: 1.0}]->(), ()-[:Msg {kind: 'integer', id: 1}]->()",
        "CREATE RANGE INDEX FOR ()-[e:Msg]-() ON (e.id)",
        "DirectedRelationshipIndexSeek"
      )
    )
  } {
    test(s"range index seek returns stored numeric values for $entity") {
      execute(create)
      val predicates = Seq(
        "e.id = 1" -> "",
        "e.id = 1.0" -> "",
        "e.id IN [1]" -> "",
        "e.id >= 1 AND e.id <= 1" -> "ByRange"
      )
      for ((predicate, _) <- predicates) {
        execute(s"MATCH $pattern WHERE $predicate $projection").toList should equal(storedValues)
      }
      createOnlineIndex(createIndex)
      for ((predicate, operatorSuffix) <- predicates) {
        val result = execute(s"MATCH $pattern USING INDEX e:Msg(id) WHERE $predicate $projection")
        assertCachedSeek(result, operator + operatorSuffix)
        result.toList should equal(storedValues)
      }
    }
  }

  test("composite range index exact seek returns stored numeric values") {
    execute("CREATE (:Msg {kind: 'float', category: 'a', id: 1.0}), (:Msg {kind: 'integer', category: 'a', id: 1})")
    createOnlineIndex("CREATE RANGE INDEX FOR (e:Msg) ON (e.category, e.id)")

    val result = execute(
      s"MATCH (e:Msg) USING INDEX e:Msg(category, id) WHERE e.category = 'a' AND e.id = 1 $projection"
    )
    assertCachedSeek(result, "NodeIndexSeek")
    result.toList should equal(storedValues)
  }

  test("range index seek returns stored numeric values through properties and pattern map") {
    execute(createNodes)
    createOnlineIndex(createNodeIndex)

    val result = execute(
      "MATCH (e:Msg) USING INDEX e:Msg(id) WHERE e.id = 1 " +
        "RETURN e.kind AS kind, properties(e).id AS value, valueType(properties(e).id) AS type ORDER BY kind"
    )
    assertCachedSeek(result, "NodeIndexSeek")
    result.toList should equal(storedValues)

    val patternResult = execute(s"MATCH (e:Msg {id: 1}) USING INDEX e:Msg(id) $projection")
    assertCachedSeek(patternResult, "NodeIndexSeek")
    patternResult.toList should equal(storedValues)

    val stringResult = execute(
      "MATCH (e:Msg) USING INDEX e:Msg(id) WHERE e.id = 1 " +
        "RETURN e.kind AS kind, toString(e.id) AS value ORDER BY kind"
    )
    assertCachedSeek(stringResult, "NodeIndexSeek")
    stringResult.toList should equal(List(
      Map("kind" -> "float", "value" -> "1.0"),
      Map("kind" -> "integer", "value" -> "1")
    ))
  }
}
