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
import org.neo4j.configuration.GraphDatabaseInternalSettings.RemoteBatchPropertiesImplementation
import org.neo4j.cypher.internal.CypherVersion
import org.neo4j.cypher.internal.ast.semantics.SemanticFeature.VectorSearchWithComplexPattern
import org.neo4j.cypher.internal.compiler.CypherPlannerTestSuite
import org.neo4j.cypher.internal.compiler.planner.LogicalPlanConstructionTestSupport
import org.neo4j.cypher.internal.compiler.planner.LogicalPlanningIntegrationTestSupport
import org.neo4j.cypher.internal.compiler.planner.StatisticsBackedLogicalPlanningConfigurationBuilder
import org.neo4j.cypher.internal.expressions.Variable
import org.neo4j.cypher.internal.logical.plans.DoNotGetValue
import org.neo4j.cypher.internal.planner.spi.DatabaseMode
import org.neo4j.cypher.internal.util.AnonymousVariableNameGenerator

class SpdVectorSearchPlanningIntegrationTest extends CypherPlannerTestSuite
    with LogicalPlanningIntegrationTestSupport
    with LogicalPlanConstructionTestSupport {

  extension (str: String) {

    def at(pos: Int): String = {
      val name = AnonymousVariableNameGenerator.includeName(str, AnonymousVariableNameGenerator.anonymousVarName(pos))
      s"`$name`"
    }

    def unbacktick: String = str.stripPrefix("`").stripSuffix("`")

    def toVar: Variable = varFor(str)
  }

  protected val spdPlanner: StatisticsBackedLogicalPlanningConfigurationBuilder = plannerBuilder()
    .setDatabaseMode(DatabaseMode.SHARDED)
    .withSetting(
      GraphDatabaseInternalSettings.cypher_remote_batch_properties_implementation,
      RemoteBatchPropertiesImplementation.PLANNER
    )

  // Graph counts based on a subset of LDBC SF 1
  final protected val planBuilder = spdPlanner
    .addNodeVectorIndex("messageContent", Seq("Message"), "content")
    .addRelationshipVectorIndex("knowsDescr", Seq("KNOWS"), "description")
    .addNodeVectorIndex("messageOrInfoContent", Seq("Message", "Info"), "content")
    .addRelationshipVectorIndex("knowsOrThinksDescr", Seq("KNOWS", "THINKS"), "description")
    .setAllNodesCardinality(3181725)
    .setLabelCardinality("Message", 3055774)
    .setLabelCardinality("Info", 3055774)
    .setRelationshipCardinality("()-[:KNOWS]->()", 180623)
    .setRelationshipCardinality("()-[:THINKS]->()", 50000)

  test("should get the property value from node vector index when the property is used later in the horizon") {
    val planner = planBuilder.build()
    val query =
      """MATCH (m)
        |  SEARCH m IN (
        |    VECTOR INDEX messageContent
        |    FOR $embedding
        |    LIMIT 10
        |  )
        |RETURN m.content
        |""".stripMargin

    val plan = planner.plan(CypherVersion.Cypher25, query).stripProduceResults
    plan shouldEqual planner.subPlanBuilder()
      .projection("cacheN[m.content] AS `m.content`")
      .remoteBatchProperties("cacheNFromStore[m.content]")
      .nodeVectorIndexSearch(
        "m",
        Seq("Message"),
        Seq("content"),
        "messageContent",
        "$embedding",
        "10"
      )
      .build()
  }

  test(
    "should get the property value from relationship vector index when the property is used later in the horizon"
  ) {
    val planner = planBuilder.build()
    val query =
      """MATCH ()-[r]->()
        |  SEARCH r IN (
        |    VECTOR INDEX knowsDescr
        |    FOR $embedding
        |    LIMIT 10
        |  )
        |RETURN r.description
        |""".stripMargin

    val plan = planner.plan(CypherVersion.Cypher25, query).stripProduceResults
    plan shouldEqual
      planner.subPlanBuilder()
        .projection("cacheR[r.description] AS `r.description`")
        .remoteBatchProperties("cacheRFromStore[r.description]")
        .relationshipVectorIndexSearch(
          "()-[r]->()",
          Seq("KNOWS"),
          Seq("description"),
          "knowsDescr",
          "$embedding",
          "10"
        )
        .build()
  }

  test(
    "should NOT get the property value from relationship vector index when the property is NOT used later in the query"
  ) {
    val planner = planBuilder.build()
    val query =
      """MATCH ()-[r]->()
        |  SEARCH r IN (
        |    VECTOR INDEX knowsDescr
        |    FOR $embedding
        |    LIMIT 10
        |  )
        |RETURN r.prop
        |""".stripMargin

    val plan = planner.plan(CypherVersion.Cypher25, query).stripProduceResults
    plan shouldEqual
      planner.subPlanBuilder()
        .projection("cacheR[r.prop] AS `r.prop`")
        .remoteBatchProperties("cacheRFromStore[r.prop]")
        .relationshipVectorIndexSearch(
          "()-[r]->()",
          Seq("KNOWS"),
          Seq("description"),
          "knowsDescr",
          "$embedding",
          "10",
          getValueFromIndex = Map("description" -> DoNotGetValue)
        )
        .build()
  }

  test("should get the property value from node vector index when the property is used later in the same queryGraph") {
    val planner = planBuilder.build()
    val query =
      """MATCH (m) WHERE m.content CONTAINS "Malmo"
        |  SEARCH m IN (
        |    VECTOR INDEX messageContent
        |    FOR $embedding
        |    LIMIT 10
        |  )
        |RETURN m
        |""".stripMargin

    val plan = planner.plan(CypherVersion.Cypher25, query).stripProduceResults
    plan shouldEqual planner.subPlanBuilder()
      .remoteBatchPropertiesWithFilter("cacheNFromStore[m.content]")("m.content CONTAINS 'Malmo'")
      .nodeVectorIndexSearch(
        "m",
        Seq("Message"),
        Seq("content"),
        "messageContent",
        "$embedding",
        "10"
      )
      .build()
  }

  test(
    "should get the property value from node vector index when the property is used later after renaming the indexed variable"
  ) {
    val planner = planBuilder.build()
    val query =
      """MATCH (m)
        |  SEARCH m IN (
        |    VECTOR INDEX messageContent
        |    FOR $embedding
        |    LIMIT 10
        |  )
        |WITH m as x
        |WHERE x.content CONTAINS "Malmo"
        |RETURN x.size
        |""".stripMargin

    val plan = planner.plan(CypherVersion.Cypher25, query).stripProduceResults
    plan shouldEqual planner.subPlanBuilder()
      .projection("cacheN[x.size] AS `x.size`")
      .remoteBatchPropertiesWithFilter("cacheNFromStore[x.content]", "cacheNFromStore[x.size]")(
        "x.content CONTAINS 'Malmo'"
      )
      .projection("m AS x")
      .nodeVectorIndexSearch(
        "m",
        Seq("Message"),
        Seq("content"),
        "messageContent",
        "$embedding",
        "10"
      )
      .build()
  }

  test("should not get the property value from node vector index when the property is not used later in the query") {
    val planner = planBuilder.build()
    val query =
      """MATCH (m)
        |  SEARCH m IN (
        |    VECTOR INDEX messageContent
        |    FOR $embedding
        |    LIMIT 10
        |  )
        |RETURN m.length
        |""".stripMargin

    val plan = planner.plan(CypherVersion.Cypher25, query).stripProduceResults
    plan shouldEqual planner.subPlanBuilder()
      .projection("cacheN[m.length] AS `m.length`")
      .remoteBatchProperties("cacheNFromStore[m.length]")
      .nodeVectorIndexSearch(
        "m",
        Seq("Message"),
        Seq("content"),
        "messageContent",
        "$embedding",
        "10",
        getValueFromIndex = Map("content" -> DoNotGetValue)
      )
      .build()
  }

  test("should get both Labels from node vector index") {
    val planner = planBuilder.build()
    val query =
      """MATCH (m)
        |  SEARCH m IN (
        |    VECTOR INDEX messageOrInfoContent
        |    FOR $embedding
        |    LIMIT 10
        |  )
        |RETURN m.content
        |""".stripMargin

    val plan = planner.plan(CypherVersion.Cypher25, query).stripProduceResults
    plan shouldEqual planner.subPlanBuilder()
      .projection("cacheN[m.content] AS `m.content`")
      .remoteBatchProperties("cacheNFromStore[m.content]")
      .nodeVectorIndexSearch(
        "m",
        Seq("Message", "Info"),
        Seq("content"),
        "messageOrInfoContent",
        "$embedding",
        "10"
      )
      .build()
  }

  test(
    "should get both Types from  relationship vector index"
  ) {
    val planner = planBuilder.build()
    val query =
      """MATCH ()-[r]->()
        |  SEARCH r IN (
        |    VECTOR INDEX knowsOrThinksDescr
        |    FOR $embedding
        |    LIMIT 10
        |  )
        |RETURN r.description
        |""".stripMargin

    val plan = planner.plan(CypherVersion.Cypher25, query).stripProduceResults
    plan shouldEqual
      planner.subPlanBuilder()
        .projection("cacheR[r.description] AS `r.description`")
        .remoteBatchProperties("cacheRFromStore[r.description]")
        .relationshipVectorIndexSearch(
          "()-[r]->()",
          Seq("KNOWS", "THINKS"),
          Seq("description"),
          "knowsOrThinksDescr",
          "$embedding",
          "10"
        )
        .build()
  }

  test(
    "should not get the property value from node vector index when the property is used only in implicit predicates"
  ) {
    val planner = planBuilder.build()
    val query =
      """MATCH (m) WHERE m.content IS NOT NULL
        |  SEARCH m IN (
        |    VECTOR INDEX messageContent
        |    FOR $embedding
        |    LIMIT 10
        |  )
        |RETURN m
        |""".stripMargin

    val plan = planner.plan(CypherVersion.Cypher25, query).stripProduceResults
    plan shouldEqual planner.subPlanBuilder()
      .nodeVectorIndexSearch(
        "m",
        Seq("Message"),
        Seq("content"),
        "messageContent",
        "$embedding",
        "10",
        getValueFromIndex = Map("content" -> DoNotGetValue)
      )
      .build()

    planBuilder
      .withSetting(GraphDatabaseInternalSettings.use_match_filter_for_simple_patterns, Boolean.box(true))
      .build().plan(CypherVersion.Cypher25, query).stripProduceResults shouldEqual plan
  }

  test(
    "should NOT get the property value from relationship vector index when the property if it is only used in implicit predicates"
  ) {
    val planner = planBuilder.build()
    val query =
      """MATCH ()-[r]->() WHERE r.description IS NOT NULL OR r.description = "friend"
        |  SEARCH r IN (
        |    VECTOR INDEX knowsDescr
        |    FOR $embedding
        |    LIMIT 10
        |  )
        |RETURN r
        |""".stripMargin

    val plan = planner.plan(CypherVersion.Cypher25, query).stripProduceResults
    plan shouldEqual
      planner.subPlanBuilder()
        .relationshipVectorIndexSearch(
          "()-[r]->()",
          Seq("KNOWS"),
          Seq("description"),
          "knowsDescr",
          "$embedding",
          "10",
          getValueFromIndex = Map("description" -> DoNotGetValue)
        )
        .build()

    planBuilder
      .withSetting(GraphDatabaseInternalSettings.use_match_filter_for_simple_patterns, Boolean.box(true))
      .build().plan(CypherVersion.Cypher25, query).stripProduceResults shouldEqual plan
  }

  test("complex pattern should use collect_distinct_ids on a sharded property database") {
    val planner = planBuilder
      .addSemanticFeature(VectorSearchWithComplexPattern)
      .setRelationshipCardinality("(:Info)-[:KNOWS]->(:Message)", 180623)
      .setRelationshipCardinality("(:Info)-[:KNOWS]->()", 180623)
      .setRelationshipCardinality("()-[:KNOWS]->(:Message)", 180623)
      .enableDeduplicateNames(false)
      .build()

    val query =
      """MATCH (info:Info)-[:KNOWS]->(message:Message)
        |  SEARCH message IN (
        |    VECTOR INDEX messageContent
        |    FOR $embedding
        |    LIMIT 10
        |  )
        |RETURN info, message""".stripMargin

    val info0 = "inner_info".at(0)
    val message1 = "inner_message".at(1)
    val message2 = "message".at(2)
    val candidateIds3 = "candidateIds".at(3)
    val groups4 = "groups".at(4)
    val group5 = "group".at(5)
    val rows6 = "rows".at(6)
    val record7 = "record".at(7)

    val plan = planner.plan(CypherVersion.Cypher25, query).stripProduceResults
    plan shouldEqual planner.subPlanBuilder()
      .projection(s"$record7.$info0 AS info", s"$record7.$message1 AS message")
      .unwind(s"$group5.$rows6 AS $record7")
      .apply()
      .|.valueHashJoin(s"$group5.$message1 = $message2")
      .|.|.nodeVectorIndexSearch(
        node = message2.unbacktick,
        labelNames = Seq("Message"),
        properties = Seq("content"),
        indexName = "messageContent",
        vector = "$embedding",
        limit = "10",
        entityFilter = matchEntities(candidateIds3.unbacktick.toVar),
        argumentIds = Set(candidateIds3.unbacktick)
      )
      .|.unwind(s"$groups4 AS $group5")
      .|.argument(candidateIds3.unbacktick, groups4.unbacktick)
      .aggregation(
        Map.empty,
        Map(
          candidateIds3.unbacktick -> collectDistinctIds(id(message1.unbacktick.toVar)),
          groups4.unbacktick -> collect(mapOf(
            message1.unbacktick -> message1.unbacktick.toVar,
            rows6.unbacktick -> rows6.unbacktick.toVar
          ))
        )
      )
      .aggregation(
        Map(message1.unbacktick -> message1.unbacktick.toVar),
        Map(
          rows6.unbacktick -> collect(mapOf(
            info0.unbacktick -> info0.unbacktick.toVar,
            message1.unbacktick -> message1.unbacktick.toVar
          ))
        )
      )
      .filter(andsReorderableAst(hasLabels(info0.unbacktick, "Info"), hasLabels(message1.unbacktick, "Message")))
      .relationshipTypeScan(s"($info0)-[:KNOWS]->($message1)")
      .build()
  }

  test(
    "simple pattern with WHERE predicate should use match-filter and not get the property value from node vector index"
  ) {
    val planner = planBuilder
      .withSetting(GraphDatabaseInternalSettings.use_match_filter_for_simple_patterns, Boolean.box(true))
      .build()
    val query =
      """MATCH (m) WHERE m.content CONTAINS "Malmo"
        |  SEARCH m IN (
        |    VECTOR INDEX messageContent
        |    FOR $embedding
        |    LIMIT 10
        |  )
        |RETURN m
        |""".stripMargin

    val plan = planner.plan(CypherVersion.Cypher25, query).stripProduceResults
    plan shouldEqual planner.subPlanBuilder()
      .projection("record.inner_m AS m")
      .unwind("group.rows AS record")
      .apply()
      .|.valueHashJoin("group.inner_m = m")
      .|.|.nodeVectorIndexSearch(
        "m",
        Seq("Message"),
        Seq("content"),
        "messageContent",
        "$embedding",
        "10",
        argumentIds = Set("candidateIds"),
        getValueFromIndex = Map("content" -> DoNotGetValue),
        entityFilter = matchEntities(varFor("candidateIds"))
      )
      .|.unwind("groups AS group")
      .|.argument("candidateIds", "groups")
      .aggregation(
        Map.empty,
        Map(
          "candidateIds" -> collectDistinctIds(id(varFor("inner_m"))),
          "groups" -> collect(mapOf("inner_m" -> varFor("inner_m"), "rows" -> varFor("rows")))
        )
      )
      .aggregation(
        Map("inner_m" -> varFor("inner_m")),
        Map("rows" -> collect(mapOf("inner_m" -> varFor("inner_m"))))
      )
      .filter("inner_m.content CONTAINS 'Malmo'")
      .allNodeScan("inner_m")
      .build()
  }
}
