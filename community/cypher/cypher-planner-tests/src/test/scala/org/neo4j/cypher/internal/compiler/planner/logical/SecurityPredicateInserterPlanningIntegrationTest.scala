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

import org.neo4j.configuration.GraphDatabaseInternalSettings
import org.neo4j.cypher.internal.CypherVersionTestSupport
import org.neo4j.cypher.internal.ast.AstConstructionTestSupport
import org.neo4j.cypher.internal.compiler.CypherPlannerTestSuite
import org.neo4j.cypher.internal.compiler.planner.LogicalPlanningAttributesTestSupport
import org.neo4j.cypher.internal.compiler.planner.LogicalPlanningIntegrationTestSupport
import org.neo4j.cypher.internal.compiler.planner.StatisticsBackedLogicalPlanningConfigurationBuilder
import org.neo4j.cypher.internal.expressions.SemanticDirection.OUTGOING
import org.neo4j.cypher.internal.logical.builder.AbstractLogicalPlanBuilder.TrailParameters
import org.neo4j.cypher.internal.logical.builder.AbstractLogicalPlanBuilder.andsReorderable
import org.neo4j.cypher.internal.logical.plans.Expand.ExpandAll
import org.neo4j.cypher.internal.logical.plans.IndexOrderAscending
import org.neo4j.cypher.internal.logical.plans.LogicalPlanAstConstructionTestSupport
import org.neo4j.cypher.internal.logical.plans.TraversalPathMode.Trail
import org.neo4j.cypher.internal.util.UpperBound.Limited
import org.neo4j.internal.kernel.api.security.PropertyRule
import org.neo4j.internal.kernel.api.security.PropertyRule.ComparisonOperator
import org.neo4j.values.storable.DateValue
import org.neo4j.values.storable.Values

class SecurityPredicateInserterPlanningIntegrationTest extends CypherPlannerTestSuite
    with LogicalPlanningIntegrationTestSupport
    with LogicalPlanAstConstructionTestSupport
    with AstConstructionTestSupport with CypherVersionTestSupport with LogicalPlanningAttributesTestSupport {

  private val basePlannerBuilder = plannerBuilder()
    .setAllNodesCardinality(100)
    .setAllRelationshipsCardinality(300)
    .setLabelCardinality("A", 40)
    .setLabelCardinality("B", 33)
    .setLabelCardinality("C", 18)
    .setLabelCardinality("D", 10)
    .setLabelCardinality("E", 23)
    .setLabelCardinality("F", 3)
    .setRelationshipCardinality("()-[:R]->()", 200)
    .setRelationshipCardinality("()-[:S]->()", 130)
    .setRelationshipCardinality("(:A)-[]->()", 50)
    .setRelationshipCardinality("(:B)-[]->()", 50)
    .setRelationshipCardinality("(:C)-[]->()", 50)
    .setRelationshipCardinality("(:D)-[]->()", 50)
    .setRelationshipCardinality("(:E)-[]->()", 50)
    .setRelationshipCardinality("()-[]->(:A)", 40)
    .setRelationshipCardinality("()-[]->(:B)", 40)
    .setRelationshipCardinality("()-[]->(:C)", 40)
    .setRelationshipCardinality("()-[]->(:D)", 40)
    .setRelationshipCardinality("()-[]->(:E)", 40)
    .setRelationshipCardinality("(:A)-[]->(:A)", 30)
    .setRelationshipCardinality("(:A)-[]->(:B)", 30)
    .setRelationshipCardinality("(:A)-[]->(:C)", 30)
    .setRelationshipCardinality("(:A)-[]->(:D)", 30)
    .setRelationshipCardinality("(:A)-[]->(:E)", 30)
    .setRelationshipCardinality("(:B)-[]->(:A)", 30)
    .setRelationshipCardinality("(:B)-[]->(:B)", 30)
    .setRelationshipCardinality("(:B)-[]->(:C)", 30)
    .setRelationshipCardinality("(:B)-[]->(:D)", 30)
    .setRelationshipCardinality("(:B)-[]->(:E)", 30)
    .setRelationshipCardinality("(:C)-[]->(:A)", 30)
    .setRelationshipCardinality("(:C)-[]->(:B)", 30)
    .setRelationshipCardinality("(:C)-[]->(:C)", 30)
    .setRelationshipCardinality("(:C)-[]->(:D)", 30)
    .setRelationshipCardinality("(:C)-[]->(:E)", 30)
    .setRelationshipCardinality("(:D)-[]->(:A)", 30)
    .setRelationshipCardinality("(:D)-[]->(:B)", 30)
    .setRelationshipCardinality("(:D)-[]->(:C)", 30)
    .setRelationshipCardinality("(:D)-[]->(:D)", 30)
    .setRelationshipCardinality("(:D)-[]->(:E)", 30)
    .setRelationshipCardinality("(:E)-[]->(:A)", 30)
    .setRelationshipCardinality("(:E)-[]->(:B)", 30)
    .setRelationshipCardinality("(:E)-[]->(:C)", 30)
    .setRelationshipCardinality("(:E)-[]->(:D)", 30)
    .setRelationshipCardinality("(:E)-[]->(:E)", 30)
    .setRelationshipCardinality("(:A)-[:R]->()", 40)
    .setRelationshipCardinality("(:B)-[:R]->()", 40)
    .setRelationshipCardinality("(:C)-[:R]->()", 40)
    .setRelationshipCardinality("(:D)-[:R]->()", 40)
    .setRelationshipCardinality("(:E)-[:R]->()", 40)
    .setRelationshipCardinality("()-[:R]->(:A)", 30)
    .setRelationshipCardinality("()-[:R]->(:B)", 30)
    .setRelationshipCardinality("()-[:R]->(:C)", 30)
    .setRelationshipCardinality("()-[:R]->(:D)", 30)
    .setRelationshipCardinality("()-[:R]->(:E)", 30)
    .setRelationshipCardinality("(:A)-[:R]->(:A)", 20)
    .setRelationshipCardinality("(:A)-[:R]->(:B)", 20)
    .setRelationshipCardinality("(:A)-[:R]->(:C)", 20)
    .setRelationshipCardinality("(:A)-[:R]->(:D)", 20)
    .setRelationshipCardinality("(:A)-[:R]->(:E)", 20)
    .setRelationshipCardinality("(:B)-[:R]->(:A)", 20)
    .setRelationshipCardinality("(:B)-[:R]->(:B)", 20)
    .setRelationshipCardinality("(:B)-[:R]->(:C)", 20)
    .setRelationshipCardinality("(:B)-[:R]->(:D)", 20)
    .setRelationshipCardinality("(:B)-[:R]->(:E)", 20)
    .setRelationshipCardinality("(:C)-[:R]->(:A)", 20)
    .setRelationshipCardinality("(:C)-[:R]->(:B)", 20)
    .setRelationshipCardinality("(:C)-[:R]->(:C)", 20)
    .setRelationshipCardinality("(:C)-[:R]->(:D)", 20)
    .setRelationshipCardinality("(:C)-[:R]->(:E)", 20)
    .setRelationshipCardinality("(:D)-[:R]->(:A)", 20)
    .setRelationshipCardinality("(:D)-[:R]->(:B)", 20)
    .setRelationshipCardinality("(:D)-[:R]->(:C)", 20)
    .setRelationshipCardinality("(:D)-[:R]->(:D)", 20)
    .setRelationshipCardinality("(:D)-[:R]->(:E)", 20)
    .setRelationshipCardinality("(:E)-[:R]->(:A)", 20)
    .setRelationshipCardinality("(:E)-[:R]->(:B)", 20)
    .setRelationshipCardinality("(:E)-[:R]->(:C)", 20)
    .setRelationshipCardinality("(:E)-[:R]->(:D)", 20)
    .setRelationshipCardinality("(:E)-[:R]->(:E)", 20)
    .setRelationshipCardinality("(:A)-[:S]->()", 30)
    .setRelationshipCardinality("(:B)-[:S]->()", 30)
    .setRelationshipCardinality("(:C)-[:S]->()", 30)
    .setRelationshipCardinality("(:D)-[:S]->()", 30)
    .setRelationshipCardinality("(:E)-[:S]->()", 30)
    .setRelationshipCardinality("()-[:S]->(:A)", 20)
    .setRelationshipCardinality("()-[:S]->(:B)", 20)
    .setRelationshipCardinality("()-[:S]->(:C)", 20)
    .setRelationshipCardinality("()-[:S]->(:D)", 20)
    .setRelationshipCardinality("()-[:S]->(:E)", 20)
    .setRelationshipCardinality("(:A)-[:S]->(:A)", 10)
    .setRelationshipCardinality("(:A)-[:S]->(:B)", 10)
    .setRelationshipCardinality("(:A)-[:S]->(:C)", 10)
    .setRelationshipCardinality("(:A)-[:S]->(:D)", 10)
    .setRelationshipCardinality("(:A)-[:S]->(:E)", 10)
    .setRelationshipCardinality("(:B)-[:S]->(:A)", 10)
    .setRelationshipCardinality("(:B)-[:S]->(:B)", 10)
    .setRelationshipCardinality("(:B)-[:S]->(:C)", 10)
    .setRelationshipCardinality("(:B)-[:S]->(:D)", 10)
    .setRelationshipCardinality("(:B)-[:S]->(:E)", 10)
    .setRelationshipCardinality("(:C)-[:S]->(:A)", 10)
    .setRelationshipCardinality("(:C)-[:S]->(:B)", 10)
    .setRelationshipCardinality("(:C)-[:S]->(:C)", 10)
    .setRelationshipCardinality("(:C)-[:S]->(:D)", 10)
    .setRelationshipCardinality("(:C)-[:S]->(:E)", 10)
    .setRelationshipCardinality("(:D)-[:S]->(:A)", 10)
    .setRelationshipCardinality("(:D)-[:S]->(:B)", 10)
    .setRelationshipCardinality("(:D)-[:S]->(:C)", 10)
    .setRelationshipCardinality("(:D)-[:S]->(:D)", 10)
    .setRelationshipCardinality("(:D)-[:S]->(:E)", 10)
    .setRelationshipCardinality("(:E)-[:S]->(:A)", 10)
    .setRelationshipCardinality("(:E)-[:S]->(:B)", 10)
    .setRelationshipCardinality("(:E)-[:S]->(:C)", 10)
    .setRelationshipCardinality("(:E)-[:S]->(:D)", 10)
    .setRelationshipCardinality("(:E)-[:S]->(:E)", 10)

  test("By default a user is not allowed to traverse any node or relationship") {
    val builder = basePlannerBuilder.enableSecurityAwarePlanner()
      .setDefaultSecurityAwarePlannerContext()
      .build()

    val plan = builder.plan("MATCH (n1)-[r]->(n2:C)-[]-(n3:A&B)--() RETURN n1, n2, n3").stripProduceResults

    plan shouldEqual builder.subPlanBuilder()
      .projection(
        "NULL AS anon_0",
        "NULL AS anon_1",
        "NULL AS r",
        "NULL AS n2",
        "NULL AS n3",
        "NULL AS n1",
        "NULL AS anon_2"
      )
      .limit(0)
      .argument()
      .build()
  }

  test(
    "When traversing all labels and types is granted and nothing is denied, then no security predicates should be added"
  ) {
    val builder = basePlannerBuilder.enableSecurityAwarePlanner()
      .grantTraversingAllLabelsByDefault()
      .grantTraversingAllRelTypesByDefault()
      .build()

    val plan = builder.plan("MATCH (n1)-[r]->(n2:C)-[]-(n3:A&B)--() RETURN n1, n2, n3").stripProduceResults

    plan shouldEqual builder.subPlanBuilder()
      .filter("NOT anon_1 = r", "NOT anon_1 = anon_0")
      .expandAll("(n3)-[anon_1]-()")
      .filter("NOT anon_0 = r")
      .expandAll("(n2)<-[r]-(n1)")
      .filter("n2:C")
      .expandAll("(n3)-[anon_0]-(n2)")
      .intersectionNodeByLabelsScan("n3", Seq("A", "B"))
      .build()
  }

  test("When all nodes are not allowed to be traversed then the query should become unfulfillable") {
    val builder = basePlannerBuilder.enableSecurityAwarePlanner()
      .grantTraversingAllLabelsByDefault()
      .grantTraversingAllRelTypesByDefault()
      .denyTraversingAllLabels()
      .build()

    val plan = builder.plan("MATCH (n) RETURN n").stripProduceResults

    plan shouldEqual builder.subPlanBuilder()
      .projection("NULL AS n")
      .limit(0)
      .argument()
      .build()
  }

  test(
    "When all relationships are not allowed to be traversed then the query involving at least one relationship should become unfulfillable"
  ) {
    val builder = basePlannerBuilder.enableSecurityAwarePlanner()
      .grantTraversingAllLabelsByDefault()
      .grantTraversingAllRelTypesByDefault()
      .denyTraversingAllRelTypes()
      .build()

    val plan = builder.plan("MATCH (n)-[r]-(m) RETURN n").stripProduceResults

    plan shouldEqual builder.subPlanBuilder()
      .projection("NULL AS n", "NULL AS m", "NULL AS r")
      .limit(0)
      .argument()
      .build()
  }

  test(
    "When all relationships are not allowed to be traversed then the query involving no relationship should not become unfulfillable"
  ) {
    val builder = basePlannerBuilder.enableSecurityAwarePlanner()
      .grantTraversingAllLabelsByDefault()
      .grantTraversingAllRelTypesByDefault()
      .denyTraversingAllRelTypes()
      .build()

    val plan = builder.plan("MATCH (n) RETURN n").stripProduceResults

    plan shouldEqual builder.subPlanBuilder()
      .allNodeScan("n")
      .build()
  }

  test("Single label granted - Each traversed node should have the granted label") {
    val builder = basePlannerBuilder.enableSecurityAwarePlanner()
      .setGrantedLabels(Set("C"))
      .grantTraversingAllRelTypesByDefault()
      .build()

    val plan = builder.plan("MATCH (n1)-[r]->(n2:C)-[]-(n3:A&B)--() RETURN n1, n2, n3").stripProduceResults

    plan shouldEqual builder.subPlanBuilder()
      .filter("NOT anon_1 = r", "NOT anon_0 = r", "n1:C")
      .expandAll("(n2)<-[r]-(n1)")
      .filter("NOT anon_1 = anon_0", "n2:C")
      .expandAll("(n3)-[anon_0]-(n2)")
      .filter("anon_2:C")
      .expandAll("(n3)-[anon_1]-(anon_2)")
      .intersectionNodeByLabelsScan("n3", Seq("A", "B", "C"))
      .build()
  }

  test("Single type granted - Each traversed relationship should have the granted label") {
    val builder = basePlannerBuilder.enableSecurityAwarePlanner()
      .setGrantedRelTypes(Set("R"))
      .grantTraversingAllLabelsByDefault()
      .build()

    val plan = builder.plan("MATCH (n1)-[r]->(n2:C)-[]-(n3:A&B)--() RETURN n1, n2, n3").stripProduceResults

    plan shouldEqual builder.subPlanBuilder()
      .filter("NOT anon_1 = r", "NOT anon_1 = anon_0")
      .expandAll("(n3)-[anon_1:R]-()")
      .filter("NOT anon_0 = r")
      .expandAll("(n2)<-[r:R]-(n1)")
      .filter("n2:C")
      .expandAll("(n3)-[anon_0:R]-(n2)")
      .intersectionNodeByLabelsScan("n3", Seq("A", "B"))
      .build()
  }

  test(
    "Single type granted - Each traversed relationship should have the granted label - query already specifies another label"
  ) {
    val builder = basePlannerBuilder.enableSecurityAwarePlanner()
      .setGrantedRelTypes(Set("R"))
      .grantTraversingAllLabelsByDefault()
      .build()

    val plan = builder.plan("MATCH (n1)-[r:S]->(n2:C)-[]-(n3:A&B)--() RETURN n1, n2, n3").stripProduceResults

    plan shouldEqual builder.subPlanBuilder()
      .filter("NOT anon_1 = r", "NOT anon_1 = anon_0")
      .expandAll("(n3)-[anon_1:R]-()")
      // The predicate r:R can never be true, since the relationship already has the type S.
      // Do we want to capture this and add the predicate 'false', such that the unfulfillable query rewriter kicks in?
      .filter("NOT anon_0 = r", "r:R")
      .expandAll("(n2)<-[r:S]-(n1)")
      .filter("n2:C")
      .expandAll("(n3)-[anon_0:R]-(n2)")
      .intersectionNodeByLabelsScan("n3", Seq("A", "B"))
      .build()
  }

  test(
    "Single type granted - Each traversed relationship should have the granted label - query already specifies that label"
  ) {
    val builder = basePlannerBuilder.enableSecurityAwarePlanner()
      .setGrantedRelTypes(Set("R"))
      .grantTraversingAllLabelsByDefault()
      .build()

    val plan = builder.plan("MATCH (n1)-[r:R]->(n2:C)-[]-(n3:A&B)--() RETURN n1, n2, n3").stripProduceResults

    plan shouldEqual builder.subPlanBuilder()
      .filter("NOT anon_1 = r", "NOT anon_1 = anon_0")
      .expandAll("(n3)-[anon_1:R]-()")
      // The predicate r:R is already satisfied.
      // Do we want to capture this and not add it when it is already guaranteed?
      .filter("NOT anon_0 = r", "r:R")
      .expandAll("(n2)<-[r:R]-(n1)")
      .filter("n2:C")
      .expandAll("(n3)-[anon_0:R]-(n2)")
      .intersectionNodeByLabelsScan("n3", Seq("A", "B"))
      .build()
  }

  test("Multiple labels granted - Each traversed node should have at least one of the granted labels") {
    val builder = basePlannerBuilder.enableSecurityAwarePlanner()
      .setGrantedLabels(Set("A", "C"))
      .grantTraversingAllRelTypesByDefault()
      .build()

    val plan = builder.plan("MATCH (n1)-[r]->(n2:C)-[]-(n3:A&B)--() RETURN n1, n2, n3").stripProduceResults

    plan shouldEqual builder.subPlanBuilder()
      .filter("n1:A|C", "NOT anon_0 = r", "NOT anon_1 = r")
      .expandAll("(n2)<-[r]-(n1)")
      .filter("anon_2:A|C", "NOT anon_1 = anon_0")
      .expandAll("(n3)-[anon_1]-(anon_2)")
      .filter("n2:C")
      .expandAll("(n3)-[anon_0]-(n2)")
      .intersectionNodeByLabelsScan("n3", Seq("A", "B"))
      .build()
  }

  test("Multiple types granted - Each traversed relationship should have one of the granted types") {
    val builder = basePlannerBuilder.enableSecurityAwarePlanner()
      .setGrantedRelTypes(Set("R", "S"))
      .grantTraversingAllLabelsByDefault()
      .build()

    val plan = builder.plan("MATCH (n1)-[r]->(n2:C)-[]-(n3:A&B)--() RETURN n1, n2, n3").stripProduceResults

    plan shouldEqual builder.subPlanBuilder()
      .filter("NOT anon_1 = r", "NOT anon_1 = anon_0")
      .expandAll("(n3)-[anon_1:R|S]-()")
      .filter("NOT anon_0 = r")
      .expandAll("(n2)<-[r:R|S]-(n1)")
      .filter("n2:C")
      .expandAll("(n3)-[anon_0:R|S]-(n2)")
      .intersectionNodeByLabelsScan("n3", Seq("A", "B"))
      .build()
  }

  test("Single label denied - Each traversed node should not have the denied label") {
    val builder = basePlannerBuilder.enableSecurityAwarePlanner()
      .grantTraversingAllLabelsByDefault()
      .grantTraversingAllRelTypesByDefault()
      .setDeniedLabels(Set("C"))
      .build()

    val plan = builder.plan("MATCH (n1)-[r]->(n2:A)-[]-(n3:A&B)--() RETURN n1, n2, n3").stripProduceResults

    plan shouldEqual builder.subPlanBuilder()
      .filter("NOT anon_1 = r", "NOT anon_1 = anon_0", "NOT anon_2:C")
      .expandAll("(n3)-[anon_1]-(anon_2)")
      .filter("NOT anon_0 = r", "NOT n1:C")
      .expandAll("(n2)<-[r]-(n1)")
      .filter("n2:A", "NOT n2:C")
      .expandAll("(n3)-[anon_0]-(n2)")
      .subtractionNodeByLabelsScan("n3", Seq("A", "B"), Seq("C"))
      .build()
  }

  test("Single type denied - Each traversed relationship should not have the denied type") {
    val builder = basePlannerBuilder.enableSecurityAwarePlanner()
      .grantTraversingAllLabelsByDefault()
      .grantTraversingAllRelTypesByDefault()
      .setDeniedRelTypes(Set("R"))
      .build()

    val plan = builder.plan("MATCH (n1)-[r]->(n2:A)-[]-(n3:A&B)--() RETURN n1, n2, n3").stripProduceResults

    plan shouldEqual builder.subPlanBuilder()
      .filter("NOT anon_1 = r", "NOT anon_1 = anon_0", "NOT anon_1:R")
      .expandAll("(n3)-[anon_1]-()")
      .filter("NOT anon_0 = r", "NOT r:R")
      .expandAll("(n2)<-[r]-(n1)")
      .filter("NOT anon_0:R", "n2:A")
      .expandAll("(n3)-[anon_0]-(n2)")
      .intersectionNodeByLabelsScan("n3", Seq("A", "B"))
      .build()
  }

  test("Multiple labels denied - Each traversed node should not have any of the denied labels") {
    val builder = basePlannerBuilder.enableSecurityAwarePlanner()
      .grantTraversingAllLabelsByDefault()
      .grantTraversingAllRelTypesByDefault()
      .setDeniedLabels(Set("C", "D"))
      .build()

    val plan = builder.plan("MATCH (n1)-[r]->(n2:A)-[]-(n3:A&B)--() RETURN n1, n2, n3").stripProduceResults

    plan shouldEqual builder.subPlanBuilder()
      .filter("NOT anon_1 = anon_0", "NOT anon_1 = r", "NOT anon_2:C", "NOT anon_2:D")
      .expandAll("(n3)-[anon_1]-(anon_2)")
      .filter("NOT anon_0 = r", "NOT n1:C", "NOT n1:D")
      .expandAll("(n2)<-[r]-(n1)")
      .filter("n2:A", "NOT n2:C", "NOT n2:D")
      .expandAll("(n3)-[anon_0]-(n2)")
      .subtractionNodeByLabelsScan("n3", Seq("A", "B"), Seq("D", "C"))
      .build()
  }

  test("Multiple types denied - Each traversed relationship should not have any of the denied types") {
    val builder = basePlannerBuilder.enableSecurityAwarePlanner()
      .grantTraversingAllLabelsByDefault()
      .grantTraversingAllRelTypesByDefault()
      .setDeniedRelTypes(Set("R", "S"))
      .build()

    val plan = builder.plan("MATCH (n1)-[r]->(n2:A)-[]-(n3:A&B)--() RETURN n1, n2, n3").stripProduceResults

    plan shouldEqual builder.subPlanBuilder()
      .filter("NOT anon_1 = r", "NOT anon_0 = r", andsReorderable("NOT r:R", "NOT r:S"))
      .expandAll("(n2)<-[r]-(n1)")
      .filter("NOT anon_1 = anon_0", andsReorderable("NOT anon_0:S", "NOT anon_0:R"), "n2:A")
      .expandAll("(n3)-[anon_0]-(n2)")
      .filter(andsReorderable("NOT anon_1:S", "NOT anon_1:R"))
      .expandAll("(n3)-[anon_1]-()")
      .intersectionNodeByLabelsScan("n3", Seq("A", "B"))
      .build()
  }

  test(
    "Multiple labels granted and multiple labels denied - Each traversed node should have at least one of the granted labels and none of the denied labels"
  ) {
    val builder = basePlannerBuilder.enableSecurityAwarePlanner()
      .setGrantedLabels(Set("A", "B"))
      .setDeniedLabels(Set("C", "D"))
      .grantTraversingAllRelTypesByDefault()
      .build()

    val plan = builder.plan("MATCH (n1)-[r]->(n2:A)-[]-(n3:A&B)--() RETURN n1, n2, n3").stripProduceResults

    plan shouldEqual builder.subPlanBuilder()
      .filter("anon_2:A|B", "NOT anon_1 = anon_0", "NOT anon_1 = r", "NOT anon_2:C", "NOT anon_2:D")
      .expandAll("(n3)-[anon_1]-(anon_2)")
      .filter("n1:A|B", "NOT anon_0 = r", "NOT n1:C", "NOT n1:D")
      .expandAll("(n2)<-[r]-(n1)")
      .filter("n2:A", "NOT n2:C", "NOT n2:D")
      .expandAll("(n3)-[anon_0]-(n2)")
      .subtractionNodeByLabelsScan("n3", Seq("B", "A"), Seq("D", "C"))
      .build()
  }

  test("Combination of labels and types granted and denied") {
    val builder = basePlannerBuilder.enableSecurityAwarePlanner()
      .setGrantedLabels(Set("A", "B"))
      .setDeniedLabels(Set("C", "D"))
      .setGrantedRelTypes(Set("R"))
      .setDeniedRelTypes(Set("S"))
      .build()

    val plan = builder.plan("MATCH (n1)-[r]->(n2:A)-[]-(n3:A&B)--() RETURN n1, n2, n3").stripProduceResults

    plan shouldEqual builder.subPlanBuilder()
      .filter("anon_2:A|B", "NOT anon_1 = r", "NOT anon_1 = anon_0", "NOT anon_1:S", "NOT anon_2:C", "NOT anon_2:D")
      .expandAll("(n3)-[anon_1:R]-(anon_2)")
      .filter("n1:A|B", "NOT anon_0 = r", "NOT r:S", "NOT n1:C", "NOT n1:D")
      .expandAll("(n2)<-[r:R]-(n1)")
      .filter("NOT anon_0:S", "n2:A", "NOT n2:C", "NOT n2:D")
      .expandAll("(n3)-[anon_0:R]-(n2)")
      .subtractionNodeByLabelsScan("n3", Seq("B", "A"), Seq("D", "C"))
      .build()
  }

  test(
    "Query with multiple horizons - Each traversed node should have at least one of the granted labels and none of the denied labels"
  ) {
    val builder = basePlannerBuilder.enableSecurityAwarePlanner()
      .setGrantedLabels(Set("A", "B"))
      .setDeniedLabels(Set("C", "D"))
      .grantTraversingAllRelTypesByDefault()
      .build()

    val plan = builder.plan(
      """
        |MATCH (n1:A) WITH n1 SKIP 0
        |MATCH (n1)--(n2) WITH n1, n2 SKIP 0
        |MATCH (n2)--()
        |RETURN *
        |""".stripMargin
    ).stripProduceResults

    plan shouldEqual builder.subPlanBuilder()
      .filter("anon_0:A|B", andsReorderable("NOT anon_0:C", "NOT anon_0:D"))
      .expandAll("(n2)-[]-(anon_0)")
      .filter("n2:A|B", andsReorderable("NOT n2:D", "NOT n2:C")) // not needed (previously bound node)
      .skip(0)
      .filter("n2:A|B", andsReorderable("NOT n2:D", "NOT n2:C"))
      .expandAll("(n1)-[]-(n2)")
      .filter("n1:A|B", andsReorderable("NOT n1:C", "NOT n1:D")) // not needed (previously bound node)
      .skip(0)
      .subtractionNodeByLabelsScan("n1", Seq("A"), Seq("C", "D"))
      .build()
  }

  test(
    "Query with EXISTS subquery - Each traversed node should have at least one of the granted labels and none of the denied labels"
  ) {
    val builder = basePlannerBuilder.enableSecurityAwarePlanner()
      .setGrantedLabels(Set("A", "B"))
      .setDeniedLabels(Set("C", "D"))
      .grantTraversingAllRelTypesByDefault()
      .build()

    val plan = builder.plan(
      """
        |MATCH (n1:A)
        |WHERE n1.prop = 22
        |  AND EXISTS { (n1)-->(:E) }
        |RETURN n1
        |""".stripMargin
    ).stripProduceResults

    plan shouldEqual builder.subPlanBuilder()
      .semiApply()
      .|.filter("anon_0:A|B", "anon_0:E", "NOT anon_0:C", "NOT anon_0:D")
      .|.expandAll("(n1)-[]->(anon_0)")
      .|.filter("n1:A|B", "NOT n1:C", "NOT n1:D") // not needed (already bound node)
      .|.argument("n1")
      .filter("n1.prop = 22")
      .subtractionNodeByLabelsScan("n1", Seq("A"), Seq("D", "C"))
      .build()
  }

  test(
    "Query with QPP - Each traversed node should have at least one of the granted labels and none of the denied labels"
  ) {
    val builder = basePlannerBuilder.enableSecurityAwarePlanner()
      .setGrantedLabels(Set("A", "B"))
      .setDeniedLabels(Set("C", "D"))
      .setGrantedRelTypes(Set("R"))
      .build()

    val plan = builder.plan(
      """
        |MATCH (n1:A)--()(()-->(inner:E)-->(innerEnd)){2,3}(outerEnd)
        |RETURN n1
        |""".stripMargin
    ).stripProduceResults

    plan shouldEqual builder.subPlanBuilder()
      .filter("NOT anon_0 IN anon_6 + anon_5", "n1:A", "NOT n1:C", "NOT n1:D")
      .expandAll("(anon_1)-[anon_0:R]-(n1)")
      .filter("anon_1:A|B", andsReorderable("NOT anon_1:D", "NOT anon_1:C"))
      .repeatTrail(TrailParameters(
        2,
        Limited(3),
        "outerEnd",
        "anon_1",
        "innerEnd",
        "anon_2",
        Set(),
        Set(("anon_3", "anon_6"), ("anon_4", "anon_5")),
        Set("anon_3", "anon_4"),
        Set(),
        Set(),
        true,
        ExpandAll,
        Set()
      ))
      .|.filter("anon_2:A|B", "NOT anon_4 = anon_3", "NOT anon_2:C", "NOT anon_2:D", "isRepeatTrailUnique(anon_3)")
      .|.expandAll("(inner)<-[anon_3:R]-(anon_2)")
      .|.filter("inner:A|B", "inner:E", "NOT inner:C", "NOT inner:D", "isRepeatTrailUnique(anon_4)")
      .|.expandAll("(innerEnd)<-[anon_4:R]-(inner)")
      .|.filter("innerEnd:A|B", "NOT innerEnd:C", "NOT innerEnd:D")
      .|.argument("innerEnd")
      .orderedDistinct(Seq("outerEnd"), "outerEnd AS outerEnd")
      .orderedUnion("outerEnd ASC")
      .|.subtractionNodeByLabelsScan("outerEnd", Seq("B"), Seq("D", "C"), IndexOrderAscending)
      .subtractionNodeByLabelsScan("outerEnd", Seq("A"), Seq("D", "C"), IndexOrderAscending)
      .build()
  }

  test(
    "Query with QPP - Where QPP inner node already has one of the granted labels"
  ) {
    val builder = basePlannerBuilder.enableSecurityAwarePlanner()
      .setGrantedLabels(Set("A", "B"))
      .setDeniedLabels(Set("C", "D"))
      .setGrantedRelTypes(Set("R"))
      .build()

    val plan = builder.plan(
      """
        |MATCH (n1:A)--()(()-->(inner:E&B)-->(innerEnd)){2,3}(outerEnd)
        |RETURN n1
        |""".stripMargin
    ).stripProduceResults

    plan shouldEqual builder.subPlanBuilder()
      .filter("NOT anon_0 IN anon_6 + anon_5", "n1:A", "NOT n1:C", "NOT n1:D")
      .expandAll("(anon_1)-[anon_0:R]-(n1)")
      .filter("anon_1:A|B", andsReorderable("NOT anon_1:D", "NOT anon_1:C"))
      .repeatTrail(TrailParameters(
        2,
        Limited(3),
        "outerEnd",
        "anon_1",
        "innerEnd",
        "anon_2",
        Set(),
        Set(("anon_3", "anon_6"), ("anon_4", "anon_5")),
        Set("anon_3", "anon_4"),
        Set(),
        Set(),
        true,
        ExpandAll,
        Set()
      ))
      .|.filter("anon_2:A|B", "NOT anon_4 = anon_3", "NOT anon_2:C", "NOT anon_2:D", "isRepeatTrailUnique(anon_3)")
      .|.expandAll("(inner)<-[anon_3:R]-(anon_2)")
      .|.filter(andsReorderable("inner:B", "inner:E"), "NOT inner:C", "NOT inner:D", "isRepeatTrailUnique(anon_4)")
      .|.expandAll("(innerEnd)<-[anon_4:R]-(inner)")
      .|.filter("innerEnd:A|B", "NOT innerEnd:C", "NOT innerEnd:D")
      .|.argument("innerEnd")
      .orderedDistinct(Seq("outerEnd"), "outerEnd AS outerEnd")
      .orderedUnion("outerEnd ASC")
      .|.subtractionNodeByLabelsScan("outerEnd", Seq("B"), Seq("C", "D"), IndexOrderAscending)
      .subtractionNodeByLabelsScan("outerEnd", Seq("A"), Seq("C", "D"), IndexOrderAscending)
      .build()
  }

  private def grantAB_denyC_grantDEpropGT2_denyFpropEQ1(pb: StatisticsBackedLogicalPlanningConfigurationBuilder) = pb
    .addProperty("prop")
    .grantTraversingAllRelTypesByDefault()
    // GRANT TRAVERSE ON GRAPH ... NODES A, B TO ...
    .setGrantedLabels(Set("A", "B"))
    // DENY TRAVERSE ON GRAPH ... NODES C TO ...
    .setDeniedLabels(Set("C"))
    // GRANT TRAVERSE ON GRAPH ... FOR (n:D|E) WHERE n.prop > 2 TO ...
    .addGrantedLabelPbac(Some("D"), "prop", ComparisonOperator.GREATER_THAN, Values.intValue(2))
    .addGrantedLabelPbac(Some("E"), "prop", ComparisonOperator.GREATER_THAN, Values.intValue(2))
    // DENY TRAVERSE ON GRAPH ... FOR (n:F) WHERE n.prop = 1 TO ...
    .addDeniedLabelPbac(Some("F"), "prop", ComparisonOperator.EQUAL, Values.intValue(1))
    // GRANT TRAVERSE ON GRAPH ... FOR ()-[r:R]-() WHERE r.prop <= 10
    .addGrantedRelTypePbac(Some("R"), "prop", ComparisonOperator.LESS_THAN_OR_EQUAL, Values.intValue(10))
    // DENY TRAVERSE ON GRAPH ... FOR ()-[r:R]-() WHERE r.prop < 0
    .addDeniedRelTypePbac(Some("R"), "prop", ComparisonOperator.LESS_THAN, Values.intValue(0))

  test(
    "Should not insert security predicates into the plan based on RBAC and PBAC rules when the feature flag is disabled"
  ) {
    val builder = grantAB_denyC_grantDEpropGT2_denyFpropEQ1(basePlannerBuilder).enableSecurityAwarePlanner(false)
      // Property 'prop' is readable for every node
      .setUserCanReadNodeProperties(Set("prop"))
      .build()

    val plan = builder.plan("MATCH (n) RETURN n").stripProduceResults

    plan shouldEqual builder.subPlanBuilder()
      .allNodeScan("n")
      .build()
  }

  test("Insert security predicates into the plan based on RBAC and PBAC rules") {
    val builder = grantAB_denyC_grantDEpropGT2_denyFpropEQ1(basePlannerBuilder.enableSecurityAwarePlanner())
      // Property 'prop' is readable for every node
      .setUserCanReadNodeProperties(Set("prop"))
      .build()

    val plan = builder.plan("MATCH (n) RETURN n").stripProduceResults
    // MATCH (n)
    // WHERE (n:A OR n:B OR (n:D AND n.prop > 2) OR (n:E AND n.prop > 2))
    //    AND NOT n:C
    //    AND NOT (n:F AND n.prop = 1)
    // RETURN n
    plan shouldEqual builder.subPlanBuilder()
      .filter("(((cacheN[n.prop] = 1) IS NULL OR NOT (cacheN[n.prop] = 1 AND n:F)))")
      .distinct("n AS n")
      .cacheProperties("cacheN[n.prop]")
      .union()
      .|.subtractionNodeByLabelsScan("n", Seq("B"), Seq("C"))
      .union()
      .|.subtractionNodeByLabelsScan("n", Seq("A"), Seq("C"))
      .union()
      .|.filter("cacheN[n.prop] > 2")
      .|.subtractionNodeByLabelsScan("n", Seq("E"), Seq("C"))
      .filter("cacheNFromStore[n.prop] > 2")
      .subtractionNodeByLabelsScan("n", Seq("D"), Seq("C"))
      .build()
  }

  test(
    "Insert security predicates into the plan based on RBAC and PBAC rules where the user does is not allowed to see the property of the PBAC rule"
  ) {
    val builder = grantAB_denyC_grantDEpropGT2_denyFpropEQ1(basePlannerBuilder.enableSecurityAwarePlanner())
      .build()

    val plan = builder.plan("MATCH (n) RETURN n").stripProduceResults
    // The requirement 'prop > 2' for both labels "D" and "E" is left out
    // The requirement for the denied PBAC rule "F" and 'prop = 1' is left out
    // --> The kernel level security checks are all enabled, so they take care of them
    //
    // MATCH (n)
    // WHERE (n:A OR n:B OR (n:D) OR (n:E))
    //    AND NOT n:C
    // RETURN n
    plan shouldEqual builder.subPlanBuilder()
      .filter("NOT n:C", "true")
      .unionNodeByLabelsScan("n", Seq("D", "E", "A", "B"))
      .build()
  }

  test(
    "Test cardinality estimation for simple query with added security predicates"
  ) {
    val builder = plannerBuilder()
      .setAllNodesCardinality(200)
      .setLabelCardinality("A", 100)
      .setLabelCardinality("B", 100)
      .addProperty("prop")
      // GRANT READ { prop } ON GRAPH ... FOR NODES * TO ...
      .setUserCanReadNodeProperties(Set("prop"))
      // GRANT TRAVERSE ON GRAPH ... FOR (n:A) WHERE n.prop < 2 TO ...
      .addGrantedLabelPbac(Some("A"), "prop", ComparisonOperator.LESS_THAN, Values.intValue(2))
      .withSetting(
        GraphDatabaseInternalSettings.security_aware_planner_ast_predicate_inserter_enabled,
        java.lang.Boolean.TRUE
      )
      .build()

    // The added label A and property prop by the security-aware planner should be correctly resolved.
    val planState = builder.planState("MATCH (n) RETURN n")
    // MATCH (n)
    // WHERE (n:A AND n.prop < 2)
    // RETURN n
    planState should haveSamePlanAndCardinalitiesAsBuilder(builder.planBuilder()
      .produceResults("n").withCardinality(100.0 * PlannerDefaults.DEFAULT_RANGE_SELECTIVITY.factor)
      .filter("n.prop < 2").withCardinality(100.0 * PlannerDefaults.DEFAULT_RANGE_SELECTIVITY.factor)
      .nodeByLabelScan("n", "A").withCardinality(100.0))
  }

  test(
    "Insert security predicates for nodes and relationships into the plan based on RBAC and PBAC rules"
  ) {
    val builder = grantAB_denyC_grantDEpropGT2_denyFpropEQ1(basePlannerBuilder.enableSecurityAwarePlanner())
      // Property 'prop' is readable for every node and relationship
      .setUserCanReadNodeProperties(Set("prop"))
      .setUserCanReadRelProperties(Set("prop"))
      .build()

    val plan = builder.plan("MATCH (n)-[r]->(m) RETURN n, r, m").stripProduceResults
    /*
    MATCH (n)-[r]->(m)
    WHERE
       // Granted for node n
       (n:A OR n:B OR (n:D AND n.prop > 2) OR (n:E AND n.prop > 2))
       // Denied RBAC for node n
       AND NOT n:C
       // Denied PBAC for node n
       AND ((n.prop = 1) IS NULL OR NOT (n:F AND n.prop = 1))
       // Granted for node m
       AND (m:A OR m:B OR (m:D AND m.prop > 2) OR (m:E AND m.prop > 2))
       // Denied RBAC for node m
       AND NOT m:C
       // Denied PBAC for node m
       AND ((m.prop = 1) IS NULL OR NOT (m:F AND m.prop = 1))
       // Granted for relationship r
       AND (r:R AND r.prop <= 10)
       // Denied PBAC for relationship r
       AND ((r.prop < 0) IS NULL OR NOT (r:R AND r.prop < 0))
    RETURN n, r, m
     */
    val `r.prop < 0` = lessThan(cachedRelPropFromStore("r", "prop"), literalInt(0))
    val `m.prop = 1` = equals(cachedNodePropFromStore("m", "prop"), literalInt(1))
    plan shouldEqual builder.subPlanBuilder()
      .filter(
        "cacheRFromStore[r.prop] <= 10",
        "NOT m:C",
        andsReorderable(
          ors(
            isNull(`m.prop = 1`),
            not(ands(`m.prop = 1`, hasLabelsOrTypes("m", "F")))
          ),
          ors(
            isNull(`r.prop < 0`),
            not(ands(hasLabelsOrTypes("r", "R"), `r.prop < 0`))
          )
        ),
        "m:D AND cacheNFromStore[m.prop] > 2 OR m:E AND cacheNFromStore[m.prop] > 2 OR m:A|B"
      )
      .expandAll("(n)-[r:R]->(m)")
      .filter("(cacheN[n.prop] = 1) IS NULL OR NOT (cacheN[n.prop] = 1 AND n:F)")
      .distinct("n AS n")
      .cacheProperties("cacheN[n.prop]")
      .union()
      .|.subtractionNodeByLabelsScan("n", Seq("B"), Seq("C"))
      .union()
      .|.subtractionNodeByLabelsScan("n", Seq("A"), Seq("C"))
      .union()
      .|.filter("cacheN[n.prop] > 2")
      .|.subtractionNodeByLabelsScan("n", Seq("E"), Seq("C"))
      .filter("cacheNFromStore[n.prop] > 2")
      .subtractionNodeByLabelsScan("n", Seq("D"), Seq("C"))
      .build()
  }

  test(
    "Should insert predicates for granted PBAC rules without label/type"
  ) {
    val builder = plannerBuilder()
      .setAllNodesCardinality(100)
      .setAllRelationshipsCardinality(150)
      .enableSecurityAwarePlanner()
      .addProperty("prop")
      .addProperty("prop2")
      .setUserCanReadNodeProperties(Set("prop"))
      .setUserCanReadRelProperties(Set("prop2"))
      // GRANT TRAVERSE ON GRAPH ... FOR (n) WHERE n.prop < 0
      .addGrantedLabelPbac(None, "prop", ComparisonOperator.LESS_THAN, Values.intValue(0))
      // GRANT TRAVERSE ON GRAPH ... FOR ()-[r]-() WHERE r.prop2 <= 10
      .addGrantedRelTypePbac(None, "prop2", ComparisonOperator.LESS_THAN_OR_EQUAL, Values.intValue(10))
      .build()

    val plan = builder.plan("MATCH (n)--() RETURN 1").stripProduceResults

    plan shouldEqual builder.subPlanBuilder()
      .projection("1 AS 1")
      .filter(andsReorderable("anon_0.prop2 <= 10", "anon_1.prop < 0"))
      .expandAll("(n)-[anon_0]-(anon_1)")
      .filter("n.prop < 0", "true")
      .allNodeScan("n")
      .build()
  }

  test(
    "Should insert predicates for denied PBAC rules without label/type"
  ) {
    val builder = plannerBuilder()
      .setAllNodesCardinality(100)
      .setAllRelationshipsCardinality(150)
      .enableSecurityAwarePlanner()
      .addProperty("prop")
      .addProperty("prop2")
      .setUserCanReadNodeProperties(Set("prop"))
      .setUserCanReadRelProperties(Set("prop2"))
      .grantTraversingAllLabelsByDefault()
      .grantTraversingAllRelTypesByDefault()
      // DENY TRAVERSE ON GRAPH ... FOR (n) WHERE n.prop > 4
      .addDeniedLabelPbac(None, "prop", ComparisonOperator.GREATER_THAN, Values.intValue(4))
      // DENY TRAVERSE ON GRAPH ... FOR ()-[r]-() WHERE r.prop2 = 5
      .addDeniedRelTypePbac(None, "prop2", ComparisonOperator.NOT_EQUAL, Values.intValue(5))
      .build()

    val plan = builder.plan("MATCH (n)--() RETURN 1").stripProduceResults

    val `anon_0.prop2 <> 5` = notEquals(cachedRelPropFromStore("anon_0", "prop2"), literalInt(5))
    val `anon_1.prop > 4` = greaterThan(cachedNodePropFromStore("anon_1", "prop"), literalInt(4))
    plan shouldEqual builder.subPlanBuilder()
      .projection("1 AS 1")
      .filter(andsReorderable(
        ors(isNull(`anon_0.prop2 <> 5`), not(ands(`anon_0.prop2 <> 5`, trueLiteral))),
        ors(isNull(`anon_1.prop > 4`), not(ands(trueLiteral, `anon_1.prop > 4`)))
      ))
      .expandAll("(n)-[anon_0]-(anon_1)")
      .filter("(cacheNFromStore[n.prop] > 4) IS NULL OR NOT (true AND cacheNFromStore[n.prop] > 4)")
      .allNodeScan("n")
      .build()
  }

  test(
    "Query with variable-length relationship - adding security predicates for all nodes withing the variable-length relationship is not yet supported"
  ) {
    val builder = basePlannerBuilder.enableSecurityAwarePlanner()
      .setGrantedLabels(Set("A", "C"))
      .grantTraversingAllRelTypesByDefault()
      .build()

    val plan = builder.plan("MATCH (n)--(vlrStart)-[r:R*]->(vlrEnd) RETURN 1").stripProduceResults

    plan shouldEqual builder.subPlanBuilder()
      .projection("1 AS 1")
      .filter("NOT anon_0 IN r")
      .nodeHashJoin("vlrStart")
      .|.filter("vlrStart:A|C")
      // All the nodes in the chain (except for both end nodes) are not guaranteed to have the label A or C.
      // For those, we still rely on the kernel security checks to enforce that.
      .|.expand(
        "(vlrEnd)<-[r:R*1..]-(vlrStart)",
        expandMode = ExpandAll,
        projectedDir = OUTGOING,
        nodePredicates = Seq(),
        relationshipPredicates = Seq(),
        pathMode = Trail
      )
      .|.unionNodeByLabelsScan("vlrEnd", Seq("A", "C"))
      .filter("vlrStart:A|C")
      .expandAll("(n)-[anon_0]-(vlrStart)")
      .unionNodeByLabelsScan("n", Seq("A", "C"))
      .build()
  }

  test(
    "Deny IS NULL and IS NOT NULL node propertyRules"
  ) {
    val builder = basePlannerBuilder.enableSecurityAwarePlanner()
      .addProperty("prop")
      .addProperty("prop2")
      .grantTraversingAllLabelsByDefault()
      .setUserCanReadNodeProperties(Set("prop", "prop2"))
      .addDeniedNodePropNullPbac(None, "prop", PropertyRule.NullOperator.IS_NULL)
      .addDeniedNodePropNullPbac(Some("A"), "prop2", PropertyRule.NullOperator.IS_NOT_NULL)
      .build()

    val plan = builder.plan("MATCH (n) RETURN 1").stripProduceResults

    plan shouldEqual builder.subPlanBuilder()
      .projection("1 AS 1")
      .filter("NOT (n.prop IS NULL AND true)", "NOT (n.prop2 IS NOT NULL AND n:A)")
      .allNodeScan("n")
      .build()
  }

  test(
    "Deny IS NULL and IS NOT NULL relationship propertyRules"
  ) {
    val builder = basePlannerBuilder.enableSecurityAwarePlanner()
      .addProperty("prop")
      .addProperty("prop2")
      .grantTraversingAllLabelsByDefault()
      .setUserCanReadRelProperties(Set("prop", "prop2"))
      .addDeniedRelPropNullPbac(None, "prop", PropertyRule.NullOperator.IS_NULL)
      .addDeniedRelPropNullPbac(Some("R"), "prop2", PropertyRule.NullOperator.IS_NOT_NULL)
      .build()

    val plan = builder.plan("MATCH (n)-[r]->() RETURN 1").stripProduceResults

    plan shouldEqual builder.subPlanBuilder()
      .projection("1 AS 1")
      .filter("NOT (r.prop IS NULL AND true)", "NOT (r.prop2 IS NOT NULL AND r:R)")
      .allRelationshipsScan("()-[r]->()")
      .build()
  }

  test(
    "PBAC rule with DateValue"
  ) {
    val builder = basePlannerBuilder.enableSecurityAwarePlanner()
      .registerTemporalFunctions()
      .addProperty("prop")
      .setUserCanReadNodeProperties(Set("prop"))
      .addGrantedLabelPbac(None, "prop", ComparisonOperator.LESS_THAN, DateValue.date(2026, 10, 16))
      .build()

    val plan = builder.plan("MATCH (n) RETURN 1").stripProduceResults

    plan shouldEqual builder.subPlanBuilder()
      .projection("1 AS 1")
      .filter("n.prop < RuntimeConstant(anon_0, date('2026-10-16'))", "true")
      .allNodeScan("n")
      .build()
  }
}
