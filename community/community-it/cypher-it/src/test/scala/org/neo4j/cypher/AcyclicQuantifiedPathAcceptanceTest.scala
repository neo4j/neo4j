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
package org.neo4j.cypher

class AcyclicQuantifiedPathAcceptanceTest extends ExecutionEngineFunSuite {

  test("should find a one-hop acyclic path from an unwound start node") {
    graph.createNodeUniquenessConstraint("L0", "id")
    execute("CREATE (a:L0 {id: 5})-[:T3]->(b:L0 {id: 1})")

    val result = execute(
      """CYPHER 25 runtime=slotted
        |UNWIND [5] AS v0
        |MATCH (v1) WHERE v1.id = v0
        |UNWIND [v1] AS v2
        |MATCH (v3:L0) WHERE v3.id = 1
        |MATCH p = ACYCLIC (v2)((x:L0)-[:T3]->(y) WHERE y.id <> 6){0,1}(v3 {id: 1})
        |RETURN p""".stripMargin
    )

    result.executionPlanDescription() should includeSomewhere
      .aPlan("Repeat(Into, Acyclic)")
      .containingArgumentRegex("""\(v2\).*\(v3\)""".r)
    result.toList should have size 1
  }
}
