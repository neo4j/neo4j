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
package org.neo4j.cypher.internal.compiler.planner.logical

import org.neo4j.cypher.internal.compiler.planner.LogicalPlanningIntegrationTestSupport
import org.neo4j.cypher.internal.util.test_helpers.CypherFunSuite

class AggregationPlanningIntegrationTest extends CypherFunSuite with LogicalPlanningIntegrationTestSupport {

  test("should not group by a non-deterministic operand determined by a projected grouping key") {
    val planner = plannerBuilder().setAllNodesCardinality(100).build()

    val plan = planner.plan(
      "UNWIND [1, 1, 2, 2] AS k RETURN k, rand() + k + count(*) AS c"
    ).stripProduceResults

    plan shouldEqual planner.subPlanBuilder()
      .projection("(rand() + k) + anon_0 AS c")
      .aggregation(Seq("k AS k"), Seq("count(*) AS anon_0"))
      .unwind("[1, 1, 2, 2] AS k")
      .argument()
      .build()
  }

  test("should not group by an operand containing a non-deterministic function") {
    val planner = plannerBuilder().setAllNodesCardinality(100).build()

    val plan = planner.plan(
      """MATCH (person)
        |WITH person, max(person.age) - person.age + rand() AS ageDifference
        |RETURN person.name, ageDifference""".stripMargin
    ).stripProduceResults

    plan shouldEqual planner.subPlanBuilder()
      .projection("person.name AS `person.name`")
      .projection("(anon_0 - cacheN[person.age]) + rand() AS ageDifference")
      .aggregation(Seq("person AS person"), Seq("max(cacheNFromStore[person.age]) AS anon_0"))
      .allNodeScan("person")
      .build()
  }
}
