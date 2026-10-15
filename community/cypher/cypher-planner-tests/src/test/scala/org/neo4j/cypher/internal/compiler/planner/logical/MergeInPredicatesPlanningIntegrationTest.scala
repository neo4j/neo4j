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

import org.neo4j.cypher.internal.compiler.CypherPlannerTestSuite
import org.neo4j.cypher.internal.compiler.planner.LogicalPlanningIntegrationTestSupport
import org.neo4j.cypher.internal.logical.builder.AbstractLogicalPlanBuilder.column
import org.neo4j.cypher.internal.logical.plans.GetValue
import org.neo4j.cypher.internal.logical.plans.LogicalPlanAstConstructionTestSupport

/**
 * MergeInPredicates runs before planning, so the merged list decides the index seek. Merging respects three-valued
 * logic: a list containing null is not merged and stays a filter. See MergeInPredicates for the full analysis.
 */
class MergeInPredicatesPlanningIntegrationTest extends CypherPlannerTestSuite
    with LogicalPlanningIntegrationTestSupport
    with LogicalPlanAstConstructionTestSupport {

  private val planner = plannerBuilder()
    .setAllNodesCardinality(1000)
    .setLabelCardinality("A", 100)
    .addNodeIndex("A", Seq("prop"), 1.0, 0.1)
    .build()

  test("should seek the merged IN lists") {
    val query = "MATCH (n:A) WHERE n.prop IN [1, 2, 3] AND NOT n.prop IN [3] RETURN n"

    planner.plan(query) shouldEqual planner.planBuilder()
      .produceResults(column("n", "cacheN[n.prop]"))
      .nodeIndexOperator("n:A(prop = 1 OR 2)", getValue = _ => GetValue, supportPartitionedScan = false)
      .build()
  }

  // Merging to `n.prop IN [1]` would seek only `n.prop = 1`, but for that node the predicate is null, not TRUE.
  test("should seek the IN list and keep NOT IN containing null as filter") {
    val query = "MATCH (n:A) WHERE n.prop IN [1, 2] AND NOT n.prop IN [2, null] RETURN n"

    planner.plan(query) shouldEqual planner.planBuilder()
      .produceResults(column("n", "cacheN[n.prop]"))
      .filter("NOT cacheN[n.prop] IN [2, NULL]")
      .nodeIndexOperator("n:A(prop = 1 OR 2)", getValue = _ => GetValue, supportPartitionedScan = false)
      .build()
  }
}
