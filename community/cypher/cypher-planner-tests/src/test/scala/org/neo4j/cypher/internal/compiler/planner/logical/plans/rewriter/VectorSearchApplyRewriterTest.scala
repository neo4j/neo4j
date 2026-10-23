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
package org.neo4j.cypher.internal.compiler.planner.logical.plans.rewriter

import org.neo4j.cypher.internal.ast.AstConstructionTestSupport
import org.neo4j.cypher.internal.ast.AstConstructionTestSupport.VariableStringInterpolator
import org.neo4j.cypher.internal.compiler.CypherPlannerTestSuite
import org.neo4j.cypher.internal.compiler.helpers.LogicalPlanBuilder
import org.neo4j.cypher.internal.compiler.helpers.QueryExpressionConstructionTestSupport
import org.neo4j.cypher.internal.compiler.helpers.TestExpressionEvaluator
import org.neo4j.cypher.internal.expressions.LogicalVariable
import org.neo4j.cypher.internal.frontend.phases.ResolvedFunctionInvocation
import org.neo4j.cypher.internal.ir.PlannerQuery
import org.neo4j.cypher.internal.ir.QueryGraph
import org.neo4j.cypher.internal.ir.RegularSinglePlannerQuery
import org.neo4j.cypher.internal.logical.builder.AbstractLogicalPlanBuilder.createNode
import org.neo4j.cypher.internal.logical.plans.LogicalPlan
import org.neo4j.cypher.internal.logical.plans.ordering.DefaultProvidedOrderFactory
import org.neo4j.cypher.internal.planner.spi.PlanningAttributes.ProvidedOrders
import org.neo4j.cypher.internal.planner.spi.PlanningAttributes.Solveds
import org.neo4j.cypher.internal.planner.spi.PlanningAttributesTestStubs
import org.neo4j.cypher.internal.util.InputPosition
import org.neo4j.cypher.internal.util.attribution.Id

class VectorSearchApplyRewriterTest extends CypherPlannerTestSuite with AstConstructionTestSupport
    with PlanningAttributesTestStubs with QueryExpressionConstructionTestSupport {

  test("uncorrelated Apply(lhs, search) with no argument dependencies rewrites to CartesianProduct(search, lhs)") {
    val input = new LogicalPlanBuilder(wholePlan = false)
      .apply()
      .|.nodeVectorIndexSearch(
        node = "x",
        labelNames = Seq("Movie"),
        properties = Seq("plot"),
        indexName = "moviePlots",
        vector = "$embedding",
        limit = "10",
        argumentIds = Set.empty
      )
      .allNodeScan("n")
      .build()

    val result = rewrite(input, new StubSolveds)

    result shouldEqual new LogicalPlanBuilder(wholePlan = false)
      .cartesianProduct()
      .|.allNodeScan("n")
      .nodeVectorIndexSearch(
        node = "x",
        labelNames = Seq("Movie"),
        properties = Seq("plot"),
        indexName = "moviePlots",
        vector = "$embedding",
        limit = "10",
        argumentIds = Set.empty
      )
      .build()
  }

  for {
    (functionName, expression) <- Seq(
      "rand" -> function("rand"),
      "randomUUID" -> function("randomUUID"),
      "UDF" -> ResolvedFunctionInvocation(
        functionName("test", "seededRand"),
        None,
        IndexedSeq.empty
      )(InputPosition.NONE)
    )
    entity <- Seq("node", "directed relationship", "undirected relationship")
  } {
    test(s"keep Apply for a $entity search with a non-deterministic $functionName embedding") {
      val vector = listOf(expression, literalFloat(1.0), literalFloat(0.0))
      val input = if (entity == "node") {
        new LogicalPlanBuilder(wholePlan = false)
          .apply()
          .|.nodeVectorIndexSearch(
            node = "x",
            labelNames = Seq("Movie"),
            properties = Seq("embedding"),
            indexName = "moviePlots",
            vector = vector,
            limit = "10"
          )
          .allNodeScan("n")
          .build()
      } else {
        new LogicalPlanBuilder(wholePlan = false)
          .apply()
          .|.relationshipVectorIndexSearch(
            pattern = if (entity == "directed relationship") "(a)-[r:ACTED_IN]->(b)" else "(a)-[r:ACTED_IN]-(b)",
            typeNames = Seq("ACTED_IN"),
            properties = Seq("embedding"),
            indexName = "actedInEmbedding",
            vector = vector,
            limit = "10"
          )
          .allNodeScan("n")
          .build()
      }

      assertNotRewritten(input)
    }
  }

  test("keep Apply when a search filter contains a non-deterministic expression") {
    val input = new LogicalPlanBuilder(wholePlan = false)
      .apply()
      .|.nodeVectorIndexSearch(
        node = "x",
        labelNames = Seq("Movie"),
        properties = Seq("embedding"),
        indexName = "moviePlots",
        vector = "$embedding",
        limit = "10",
        entityFilter = matchEntities(greaterThan(function("rand"), literalFloat(0.5)))
      )
      .allNodeScan("n")
      .build()

    assertNotRewritten(input)
  }

  test("keep Apply under an equijoin Selection when the search embedding is non-deterministic") {
    val input = new LogicalPlanBuilder(wholePlan = false)
      .filter("x0 = y")
      .apply()
      .|.nodeVectorIndexSearch(
        node = "x0",
        labelNames = Seq("Movie"),
        properties = Seq("embedding"),
        indexName = "moviePlots",
        vector = listOf(function("rand"), literalFloat(1.0), literalFloat(0.0)),
        limit = "10",
        argumentIds = Set("y")
      )
      .allNodeScan("y")
      .build()

    assertNotRewritten(input, solvedsWithPatternNodes(Set(v"y")))
  }

  test("keep Apply under an equijoin Selection when the search property filter is non-deterministic") {
    val input = new LogicalPlanBuilder(wholePlan = false)
      .filter("x0 = y")
      .apply()
      .|.nodeVectorIndexSearch(
        node = "x0",
        labelNames = Seq("Movie"),
        properties = Seq("embedding", "releaseYear"),
        indexName = "moviePlots",
        vector = "$embedding",
        limit = "10",
        argumentIds = Set("y"),
        propertyFilter = Some(rangeExpression(gt(multiply(function("rand"), literalInt(100)))))
      )
      .allNodeScan("y")
      .build()

    assertNotRewritten(input, solvedsWithPatternNodes(Set(v"y")))
  }

  test("Selection with equijoin as the only predicate rewrites to a plain NodeHashJoin without a Selection wrapper") {
    val input = new LogicalPlanBuilder(wholePlan = false)
      .filter("x0 = y")
      .apply()
      .|.nodeVectorIndexSearch(
        node = "x0",
        labelNames = Seq("Movie"),
        properties = Seq("plot"),
        indexName = "moviePlots",
        vector = "$embedding",
        limit = "10",
        argumentIds = Set("y")
      )
      .allNodeScan("y")
      .build()

    val solveds = solvedsWithPatternNodes(Set(v"y"))

    val result = rewrite(input, solveds)

    result shouldEqual new LogicalPlanBuilder(wholePlan = false)
      .nodeHashJoin("y")
      .|.nodeVectorIndexSearch(
        node = "y",
        labelNames = Seq("Movie"),
        properties = Seq("plot"),
        indexName = "moviePlots",
        vector = "$embedding",
        limit = "10",
        argumentIds = Set.empty
      )
      .allNodeScan("y")
      .build()
  }

  test("Selection with equijoin keeps Apply when it provides order") {
    val order = DefaultProvidedOrderFactory.asc(v"y")
    val builder = new LogicalPlanBuilder(wholePlan = false)
      .filter("x0 = y")
      .apply().withProvidedOrder(order)
      .|.nodeVectorIndexSearch(
        node = "x0",
        labelNames = Seq("Movie"),
        properties = Seq("plot"),
        indexName = "moviePlots",
        vector = "$embedding",
        limit = "10",
        argumentIds = Set("y")
      )
      .allNodeScan("y").withProvidedOrder(order)

    val input = builder.build()
    val solveds = solvedsWithPatternNodes(Set(v"y"))

    rewrite(input, solveds, builder.providedOrders) shouldEqual input
  }

  test(
    "identity-correlated Selection(equijoin + assertIsNode, Apply) rewrites to Selection(assertIsNode, NodeHashJoin)"
  ) {
    // Pass assertIsNode("x0") as a typed Expression directly so the builder creates AssertIsNode,
    // not a parsed function-call ResolvedFunctionInvocation.
    val assertIsNodeExpr = assertIsNode("x0")
    val input = new LogicalPlanBuilder(wholePlan = false)
      .filter(equals(v"x0", v"y"), assertIsNodeExpr)
      .apply()
      .|.nodeVectorIndexSearch(
        node = "x0",
        labelNames = Seq("Movie"),
        properties = Seq("plot"),
        indexName = "moviePlots",
        vector = "$embedding",
        limit = "10",
        argumentIds = Set("y")
      )
      .allNodeScan("y")
      .build()

    val solveds = solvedsWithPatternNodes(Set(v"y"))

    val result = rewrite(input, solveds)

    result shouldEqual new LogicalPlanBuilder(wholePlan = false)
      .filter(assertIsNode("y"))
      .nodeHashJoin("y")
      .|.nodeVectorIndexSearch(
        node = "y",
        labelNames = Seq("Movie"),
        properties = Seq("plot"),
        indexName = "moviePlots",
        vector = "$embedding",
        limit = "10",
        argumentIds = Set.empty
      )
      .allNodeScan("y")
      .build()
  }

  test(
    "directed-uncorrelated Apply(lhs, directedRelSearch) with no argument dependencies rewrites to CartesianProduct(relSearch, lhs)"
  ) {
    val input = new LogicalPlanBuilder(wholePlan = false)
      .apply()
      .|.relationshipVectorIndexSearch(
        pattern = "(a)-[r:ACTED_IN]->(b)",
        typeNames = Seq("ACTED_IN"),
        properties = Seq("embedding"),
        indexName = "actedInEmbedding",
        vector = "$embedding",
        limit = "10",
        argumentIds = Set.empty
      )
      .allNodeScan("n")
      .build()

    val result = rewrite(input, new StubSolveds)

    result shouldEqual new LogicalPlanBuilder(wholePlan = false)
      .cartesianProduct()
      .|.allNodeScan("n")
      .relationshipVectorIndexSearch(
        pattern = "(a)-[r:ACTED_IN]->(b)",
        typeNames = Seq("ACTED_IN"),
        properties = Seq("embedding"),
        indexName = "actedInEmbedding",
        vector = "$embedding",
        limit = "10",
        argumentIds = Set.empty
      )
      .build()
  }

  test(
    "undirected-uncorrelated Apply(lhs, undirectedRelSearch) with no argument dependencies rewrites to CartesianProduct(relSearch, lhs)"
  ) {
    val input = new LogicalPlanBuilder(wholePlan = false)
      .apply()
      .|.relationshipVectorIndexSearch(
        pattern = "(a)-[r:ACTED_IN]-(b)",
        typeNames = Seq("ACTED_IN"),
        properties = Seq("embedding"),
        indexName = "actedInEmbedding",
        vector = "$embedding",
        limit = "10",
        argumentIds = Set.empty
      )
      .allNodeScan("n")
      .build()

    val result = rewrite(input, new StubSolveds)

    result shouldEqual new LogicalPlanBuilder(wholePlan = false)
      .cartesianProduct()
      .|.allNodeScan("n")
      .relationshipVectorIndexSearch(
        pattern = "(a)-[r:ACTED_IN]-(b)",
        typeNames = Seq("ACTED_IN"),
        properties = Seq("embedding"),
        indexName = "actedInEmbedding",
        vector = "$embedding",
        limit = "10",
        argumentIds = Set.empty
      )
      .build()
  }

  test(
    "identity-correlated NodeHashJoin rewrite renames the search variable inside the entityFilter"
  ) {
    val input = new LogicalPlanBuilder(wholePlan = false)
      .filter(equals(v"x0", v"y"))
      .apply()
      .|.nodeVectorIndexSearch(
        node = "x0",
        labelNames = Seq("Movie"),
        properties = Seq("plot"),
        indexName = "moviePlots",
        vector = "$embedding",
        limit = "10",
        entityFilter = matchEntities(greaterThan(prop("x0", "releaseYear"), literalInt(2000))),
        argumentIds = Set("y")
      )
      .allNodeScan("y")
      .build()

    val solveds = solvedsWithPatternNodes(Set(v"y"))

    val result = rewrite(input, solveds)

    result shouldEqual new LogicalPlanBuilder(wholePlan = false)
      .nodeHashJoin("y")
      .|.nodeVectorIndexSearch(
        node = "y",
        labelNames = Seq("Movie"),
        properties = Seq("plot"),
        indexName = "moviePlots",
        vector = "$embedding",
        limit = "10",
        entityFilter = matchEntities(greaterThan(prop("y", "releaseYear"), literalInt(2000))),
        argumentIds = Set.empty
      )
      .allNodeScan("y")
      .build()
  }

  test(
    "identity-correlated NodeHashJoin rewrite renames the search variable inside the propertyFilter"
  ) {
    val input = new LogicalPlanBuilder(wholePlan = false)
      .filter(equals(v"x0", v"y"))
      .apply()
      .|.nodeVectorIndexSearch(
        node = "x0",
        labelNames = Seq("Movie"),
        properties = Seq("plot"),
        indexName = "moviePlots",
        vector = "$embedding",
        limit = "10",
        propertyFilter = Some(single(prop("x0", "imdbRating"))),
        argumentIds = Set("y")
      )
      .allNodeScan("y")
      .build()

    val solveds = solvedsWithPatternNodes(Set(v"y"))

    val result = rewrite(input, solveds)

    result shouldEqual new LogicalPlanBuilder(wholePlan = false)
      .nodeHashJoin("y")
      .|.nodeVectorIndexSearch(
        node = "y",
        labelNames = Seq("Movie"),
        properties = Seq("plot"),
        indexName = "moviePlots",
        vector = "$embedding",
        limit = "10",
        propertyFilter = Some(single(prop("y", "imdbRating"))),
        argumentIds = Set.empty
      )
      .allNodeScan("y")
      .build()
  }

  test(
    "identity-correlated NodeHashJoin rewrite renames the search variable inside both the entityFilter and the propertyFilter"
  ) {
    val input = new LogicalPlanBuilder(wholePlan = false)
      .filter(equals(v"x0", v"y"))
      .apply()
      .|.nodeVectorIndexSearch(
        node = "x0",
        labelNames = Seq("Movie"),
        properties = Seq("plot"),
        indexName = "moviePlots",
        vector = "$embedding",
        limit = "10",
        entityFilter = matchEntities(greaterThan(prop("x0", "releaseYear"), literalInt(2000))),
        propertyFilter = Some(rangeExpression(lt(prop("x0", "imdbRating")))),
        argumentIds = Set("y")
      )
      .allNodeScan("y")
      .build()

    val solveds = solvedsWithPatternNodes(Set(v"y"))

    val result = rewrite(input, solveds)

    result shouldEqual new LogicalPlanBuilder(wholePlan = false)
      .nodeHashJoin("y")
      .|.nodeVectorIndexSearch(
        node = "y",
        labelNames = Seq("Movie"),
        properties = Seq("plot"),
        indexName = "moviePlots",
        vector = "$embedding",
        limit = "10",
        entityFilter = matchEntities(greaterThan(prop("y", "releaseYear"), literalInt(2000))),
        propertyFilter = Some(rangeExpression(lt(prop("y", "imdbRating")))),
        argumentIds = Set.empty
      )
      .allNodeScan("y")
      .build()
  }

  test(
    "identity-correlated NodeHashJoin rewrite renames the search variable inside a residual predicate"
  ) {
    val input = new LogicalPlanBuilder(wholePlan = false)
      .filter(equals(v"x0", v"y"), greaterThan(prop("x0", "releaseYear"), literalInt(2000)))
      .apply()
      .|.nodeVectorIndexSearch(
        node = "x0",
        labelNames = Seq("Movie"),
        properties = Seq("plot"),
        indexName = "moviePlots",
        vector = "$embedding",
        limit = "10",
        argumentIds = Set("y")
      )
      .allNodeScan("y")
      .build()

    val solveds = solvedsWithPatternNodes(Set(v"y"))

    val result = rewrite(input, solveds)

    result shouldEqual new LogicalPlanBuilder(wholePlan = false)
      .filter(greaterThan(prop("y", "releaseYear"), literalInt(2000)))
      .nodeHashJoin("y")
      .|.nodeVectorIndexSearch(
        node = "y",
        labelNames = Seq("Movie"),
        properties = Seq("plot"),
        indexName = "moviePlots",
        vector = "$embedding",
        limit = "10",
        argumentIds = Set.empty
      )
      .allNodeScan("y")
      .build()
  }

  test("Apply where the vector expression depends on an argumentId is left unchanged") {
    val input = new LogicalPlanBuilder(wholePlan = false)
      .filter(equals(v"x", v"y"), assertIsNode("x"))
      .apply()
      .|.nodeVectorIndexSearch(
        node = "x",
        labelNames = Seq("Movie"),
        properties = Seq("plot"),
        indexName = "moviePlots",
        vector = "d.embedding",
        limit = "10",
        argumentIds = Set("d", "y")
      )
      .allNodeScan("y")
      .build()

    assertNotRewritten(input, solvedsWithPatternNodes(Set(v"y")))
  }

  test("Apply where the vector search result is equal to multiple LHS nodes rewrites to CartesianProduct") {
    val input = new LogicalPlanBuilder(wholePlan = false)
      .filter(equals(v"x", v"y"), equals(v"x", v"z"), assertIsNode("x"))
      .apply()
      .|.nodeVectorIndexSearch(
        node = "x",
        labelNames = Seq("Movie"),
        properties = Seq("plot"),
        indexName = "moviePlots",
        vector = "$embedding",
        limit = "10",
        argumentIds = Set("y", "z")
      )
      .apply()
      .|.allNodeScan("z")
      .allNodeScan("y")
      .build()

    val result = rewrite(input, solvedsWithPatternNodes(Set(v"y", v"z")))

    result shouldEqual new LogicalPlanBuilder(wholePlan = false)
      .filter(equals(v"x", v"y"), equals(v"x", v"z"), assertIsNode("x"))
      .cartesianProduct()
      .|.apply()
      .|.|.allNodeScan("z")
      .|.allNodeScan("y")
      .nodeVectorIndexSearch(
        node = "x",
        labelNames = Seq("Movie"),
        properties = Seq("plot"),
        indexName = "moviePlots",
        vector = "$embedding",
        limit = "10",
        argumentIds = Set.empty
      )
      .build()
  }

  test("Apply where the vector search result is equal to one LHS node and one non-node rewrites on the node") {
    val input = new LogicalPlanBuilder(wholePlan = false)
      .filter("x0 = y", "x0 = z")
      .apply()
      .|.nodeVectorIndexSearch(
        node = "x0",
        labelNames = Seq("Movie"),
        properties = Seq("plot"),
        indexName = "moviePlots",
        vector = "$embedding",
        limit = "10",
        argumentIds = Set("y", "z")
      )
      .apply()
      .|.allNodeScan("z")
      .allNodeScan("y")
      .build()

    val result = rewrite(input, solvedsWithPatternNodes(Set(v"y")))

    result shouldEqual new LogicalPlanBuilder(wholePlan = false)
      .filter("y = z")
      .nodeHashJoin("y")
      .|.nodeVectorIndexSearch(
        node = "y",
        labelNames = Seq("Movie"),
        properties = Seq("plot"),
        indexName = "moviePlots",
        vector = "$embedding",
        limit = "10",
        argumentIds = Set.empty
      )
      .apply()
      .|.allNodeScan("z")
      .allNodeScan("y")
      .build()
  }

  test("Apply with directed relationship vector search whose start node is already in argumentIds is left unchanged") {
    // The relationship "r" is unbound, but its start node "a" is bound on the lhs, so the search is
    // correlated through the endpoint. Decorrelating to a CartesianProduct would drop the correlation
    // and emit "a" on both branches.
    val input = new LogicalPlanBuilder(wholePlan = false)
      .apply()
      .|.relationshipVectorIndexSearch(
        pattern = "(a)-[r:ACTED_IN]->(b)",
        typeNames = Seq("ACTED_IN"),
        properties = Seq("embedding"),
        indexName = "actedInEmbedding",
        vector = "$embedding",
        limit = "10",
        argumentIds = Set("a")
      )
      .allNodeScan("a")
      .build()

    assertNotRewritten(input)
  }

  test("Apply with directed relationship vector search whose end node is already in argumentIds is left unchanged") {
    val input = new LogicalPlanBuilder(wholePlan = false)
      .apply()
      .|.relationshipVectorIndexSearch(
        pattern = "(a)-[r:ACTED_IN]->(b)",
        typeNames = Seq("ACTED_IN"),
        properties = Seq("embedding"),
        indexName = "actedInEmbedding",
        vector = "$embedding",
        limit = "10",
        argumentIds = Set("b")
      )
      .allNodeScan("b")
      .build()

    assertNotRewritten(input)
  }

  test("directed relationship Apply where the vector expression depends on an argumentId is left unchanged") {
    val input = new LogicalPlanBuilder(wholePlan = false)
      .apply()
      .|.relationshipVectorIndexSearch(
        pattern = "(a)-[r:ACTED_IN]->(b)",
        typeNames = Seq("ACTED_IN"),
        properties = Seq("embedding"),
        indexName = "actedInEmbedding",
        vector = "n.embedding",
        limit = "10",
        argumentIds = Set("n")
      )
      .allNodeScan("n")
      .build()

    assertNotRewritten(input)
  }

  for (pattern <- Seq("(a)-[r0:ACTED_IN]->(b)", "(a)-[r0:ACTED_IN]-(b)")) {
    test(
      s"relationship search $pattern equated to an LHS relationship rewrites to CartesianProduct under the Selection"
    ) {
      val input = new LogicalPlanBuilder(wholePlan = false)
        .filter("r0 = r")
        .apply()
        .|.relationshipVectorIndexSearch(
          pattern = pattern,
          typeNames = Seq("ACTED_IN"),
          properties = Seq("embedding"),
          indexName = "actedInEmbedding",
          vector = "$embedding",
          limit = "10",
          argumentIds = Set("n", "r", "m")
        )
        .expandAll("(n)-[r]->(m)")
        .allNodeScan("n")
        .build()

      rewrite(input, new StubSolveds) shouldEqual new LogicalPlanBuilder(wholePlan = false)
        .filter("r0 = r")
        .cartesianProduct()
        .|.expandAll("(n)-[r]->(m)")
        .|.allNodeScan("n")
        .relationshipVectorIndexSearch(
          pattern = pattern,
          typeNames = Seq("ACTED_IN"),
          properties = Seq("embedding"),
          indexName = "actedInEmbedding",
          vector = "$embedding",
          limit = "10",
          argumentIds = Set.empty
        )
        .build()
    }
  }

  test("relationship search equated to an LHS relationship keeps the other predicates of the Selection") {
    val input = new LogicalPlanBuilder(wholePlan = false)
      .filter("r0 = r", "r0.since > r.since", "r:ACTED_IN")
      .apply()
      .|.relationshipVectorIndexSearch(
        pattern = "(a)-[r0:ACTED_IN]->(b)",
        typeNames = Seq("ACTED_IN"),
        properties = Seq("embedding"),
        indexName = "actedInEmbedding",
        vector = "$embedding",
        limit = "10",
        argumentIds = Set("n", "r", "m")
      )
      .expandAll("(n)-[r]->(m)")
      .allNodeScan("n")
      .build()

    rewrite(input, new StubSolveds) shouldEqual new LogicalPlanBuilder(wholePlan = false)
      .filter("r0 = r", "r0.since > r.since", "r:ACTED_IN")
      .cartesianProduct()
      .|.expandAll("(n)-[r]->(m)")
      .|.allNodeScan("n")
      .relationshipVectorIndexSearch(
        pattern = "(a)-[r0:ACTED_IN]->(b)",
        typeNames = Seq("ACTED_IN"),
        properties = Seq("embedding"),
        indexName = "actedInEmbedding",
        vector = "$embedding",
        limit = "10",
        argumentIds = Set.empty
      )
      .build()
  }

  test("relationship search equated to an argument relationship rewrites to CartesianProduct with the Argument") {
    val input = new LogicalPlanBuilder(wholePlan = false)
      .filter("r0 = r")
      .apply()
      .|.relationshipVectorIndexSearch(
        pattern = "(a)-[r0:ACTED_IN]->(b)",
        typeNames = Seq("ACTED_IN"),
        properties = Seq("embedding"),
        indexName = "actedInEmbedding",
        vector = "$embedding",
        limit = "10",
        argumentIds = Set("r")
      )
      .argument("r")
      .build()

    rewrite(input, new StubSolveds) shouldEqual new LogicalPlanBuilder(wholePlan = false)
      .filter("r0 = r")
      .cartesianProduct()
      .|.argument("r")
      .relationshipVectorIndexSearch(
        pattern = "(a)-[r0:ACTED_IN]->(b)",
        typeNames = Seq("ACTED_IN"),
        properties = Seq("embedding"),
        indexName = "actedInEmbedding",
        vector = "$embedding",
        limit = "10",
        argumentIds = Set.empty
      )
      .build()
  }

  test("relationship search equated to an LHS relationship keeps Apply when an endpoint is an argument") {
    val input = new LogicalPlanBuilder(wholePlan = false)
      .filter("r0 = r")
      .apply()
      .|.relationshipVectorIndexSearch(
        pattern = "(n)-[r0:ACTED_IN]->(b)",
        typeNames = Seq("ACTED_IN"),
        properties = Seq("embedding"),
        indexName = "actedInEmbedding",
        vector = "$embedding",
        limit = "10",
        argumentIds = Set("n", "r", "m")
      )
      .expandAll("(n)-[r]->(m)")
      .allNodeScan("n")
      .build()

    assertNotRewritten(input)
  }

  test("relationship search equated to an LHS relationship keeps Apply when the LHS writes") {
    val input = new LogicalPlanBuilder(wholePlan = false)
      .filter("r0 = r")
      .apply()
      .|.relationshipVectorIndexSearch(
        pattern = "(a)-[r0:ACTED_IN]->(b)",
        typeNames = Seq("ACTED_IN"),
        properties = Seq("embedding"),
        indexName = "actedInEmbedding",
        vector = "$embedding",
        limit = "10",
        argumentIds = Set("n", "r", "m", "c")
      )
      .create(createNode("c"))
      .expandAll("(n)-[r]->(m)")
      .allNodeScan("n")
      .build()

    assertNotRewritten(input)
  }

  test("relationship search equated to an LHS relationship keeps Apply when it provides order") {
    val order = DefaultProvidedOrderFactory.asc(v"r")
    val builder = new LogicalPlanBuilder(wholePlan = false)
      .filter("r0 = r")
      .apply().withProvidedOrder(order)
      .|.relationshipVectorIndexSearch(
        pattern = "(a)-[r0:ACTED_IN]->(b)",
        typeNames = Seq("ACTED_IN"),
        properties = Seq("embedding"),
        indexName = "actedInEmbedding",
        vector = "$embedding",
        limit = "10",
        argumentIds = Set("n", "r", "m")
      )
      .expandAll("(n)-[r]->(m)").withProvidedOrder(order)
      .allNodeScan("n")

    val input = builder.build()

    rewrite(input, new StubSolveds, builder.providedOrders) shouldEqual input
  }

  test("relationship search equated to an LHS relationship keeps Apply when the vector depends on the LHS") {
    val input = new LogicalPlanBuilder(wholePlan = false)
      .filter("r0 = r")
      .apply()
      .|.relationshipVectorIndexSearch(
        pattern = "(a)-[r0:ACTED_IN]->(b)",
        typeNames = Seq("ACTED_IN"),
        properties = Seq("embedding"),
        indexName = "actedInEmbedding",
        vector = "r.embedding",
        limit = "10",
        argumentIds = Set("n", "r", "m")
      )
      .expandAll("(n)-[r]->(m)")
      .allNodeScan("n")
      .build()

    assertNotRewritten(input)
  }

  private def solvedsWithPatternNodes(patternNodes: Set[LogicalVariable]): Solveds = {
    val solved: PlannerQuery =
      RegularSinglePlannerQuery(queryGraph = QueryGraph(patternNodes = patternNodes))
    new Solveds {
      override def isDefinedAt(id: Id): Boolean = true
      override def get(id: Id): PlannerQuery = solved
    }
  }

  private def rewrite(
    p: LogicalPlan,
    solveds: Solveds,
    providedOrders: ProvidedOrders = new StubProvidedOrders
  ): LogicalPlan =
    p.endoRewrite(VectorSearchApplyRewriter(solveds, providedOrders, TestExpressionEvaluator.noEval))

  private def assertNotRewritten(p: LogicalPlan, solveds: Solveds = new StubSolveds): Unit =
    rewrite(p, solveds) should equal(p)
}
