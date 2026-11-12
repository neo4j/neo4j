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
import org.neo4j.cypher.internal.CypherVersion
import org.neo4j.cypher.internal.ast.AstConstructionTestSupport
import org.neo4j.cypher.internal.compiler.CypherPlannerTestSuite
import org.neo4j.cypher.internal.compiler.helpers.QueryExpressionConstructionTestSupport
import org.neo4j.cypher.internal.compiler.planner.LogicalPlanningIntegrationTestSupport
import org.neo4j.cypher.internal.compiler.planner.StatisticsBackedLogicalPlanningConfigurationBuilder
import org.neo4j.cypher.internal.logical.plans.DynamicElement
import org.neo4j.cypher.internal.planner.spi.DatabaseMode
import org.neo4j.cypher.internal.util.test_helpers.GqlExceptionMatchers.gqlException
import org.neo4j.cypher.internal.util.test_helpers.GqlExceptionMatchers.gqlStatus
import org.neo4j.exceptions.IndexSearchException
import org.neo4j.gqlstatus.GqlStatusInfoCodes

class SearchMatchFilterPlanningIntegrationTest extends CypherPlannerTestSuite
    with LogicalPlanningIntegrationTestSupport with AstConstructionTestSupport
    with QueryExpressionConstructionTestSupport {

  override protected def plannerBuilder(): StatisticsBackedLogicalPlanningConfigurationBuilder =
    super.plannerBuilder()
      .setAllNodesCardinality(100)
      .setLabelCardinality("Movie", 40)
      .setLabelCardinality("Other", 40)
      .setLabelCardinality("Book", 20)
      .setRelationshipCardinality("()-[]->()", 100)
      .setRelationshipCardinality("()-[:DIRECTED]->()", 40)
      .setRelationshipCardinality("()-[:ACTED_IN]->()", 40)
      .addNodeVectorIndex("movieOrOther", Seq("Movie", "Other"), "embedding")
      .addNodeVectorIndex("movies", Seq("Movie"), "embedding")
      .addRelationshipVectorIndex("directedOrActedIn", Seq("DIRECTED", "ACTED_IN"), "embedding")
      .addNodeFulltextIndex("movieOrOtherPlots", Seq("Movie", "Other"), Seq("plot"))
      .addNodeFulltextIndex("movieTitlesOrPlots", Seq("Movie"), Seq("title", "plot"))
      .addRelationshipFulltextIndex("directedOrActedInNotes", Seq("DIRECTED", "ACTED_IN"), Seq("notes"))
      .addRelationshipFulltextIndex("directedScriptsOrNotes", Seq("DIRECTED"), Seq("script", "notes"))
      .withSetting(GraphDatabaseInternalSettings.use_match_filter_for_simple_patterns, Boolean.box(true))

  test("search first and filter n afterwards when match-filter is disabled") {
    val planner = plannerBuilder()
      .withSetting(GraphDatabaseInternalSettings.use_match_filter_for_simple_patterns, Boolean.box(false))
      .build()

    val query =
      """MATCH (n:Movie)
        |SEARCH n IN (
        |  VECTOR INDEX movieOrOther
        |  FOR $embedding
        |  LIMIT 2
        |)
        |RETURN n""".stripMargin

    planner.plan(CypherVersion.Cypher25, query) shouldEqual planner.planBuilder()
      .produceResults("n")
      .filter("n:Movie")
      .nodeVectorIndexSearch("n", Seq("Movie", "Other"), Seq("embedding"), "movieOrOther", "$embedding", "2")
      .build()
  }

  test("search first and filter r afterwards when match-filter is disabled") {
    val planner = plannerBuilder()
      .withSetting(GraphDatabaseInternalSettings.use_match_filter_for_simple_patterns, Boolean.box(false))
      .build()

    val query =
      """MATCH ()-[r:DIRECTED]->()
        |SEARCH r IN (
        |  VECTOR INDEX directedOrActedIn
        |  FOR $embedding
        |  LIMIT 2
        |)
        |RETURN r""".stripMargin

    planner.plan(CypherVersion.Cypher25, query) shouldEqual planner.planBuilder()
      .produceResults("r")
      .filter("r:DIRECTED")
      .relationshipVectorIndexSearch(
        "()-[r]->()",
        Seq("DIRECTED", "ACTED_IN"),
        Seq("embedding"),
        "directedOrActedIn",
        "$embedding",
        "2"
      )
      .build()
  }

  test("restrict n candidates before SEARCH when match-filter is enabled") {
    val planner = plannerBuilder().build()

    val query =
      """MATCH (n:Movie)
        |SEARCH n IN (
        |  VECTOR INDEX movieOrOther
        |  FOR $embedding
        |  LIMIT 2
        |)
        |RETURN n""".stripMargin

    planner.plan(CypherVersion.Cypher25, query) shouldEqual planner.planBuilder()
      .produceResults("n")
      .projection("record.inner_n AS n")
      .unwind("group.rows AS record")
      .apply()
      .|.valueHashJoin("group.inner_n = n")
      .|.|.nodeVectorIndexSearch(
        "n",
        Seq("Movie", "Other"),
        Seq("embedding"),
        "movieOrOther",
        "$embedding",
        "2",
        argumentIds = Set("candidateIds", "groups"),
        entityFilter = preparedEntityFilter(varFor("candidateIds"))
      )
      .|.unwind("groups AS group")
      .|.argument("candidateIds", "groups")
      .aggregation(
        Map.empty,
        Map(
          "candidateIds" -> compileEntityFilter(id(varFor("inner_n")), "movieOrOther"),
          "groups" -> collect(mapOf("inner_n" -> varFor("inner_n"), "rows" -> varFor("rows")))
        )
      )
      .aggregation(Map("inner_n" -> varFor("inner_n")), Map("rows" -> collect(mapOf("inner_n" -> varFor("inner_n")))))
      .nodeByLabelScan("inner_n", "Movie")
      .build()
  }

  test("restrict r candidates before SEARCH when match-filter is enabled") {
    val planner = plannerBuilder().build()

    val query =
      """MATCH ()-[r:DIRECTED]->()
        |SEARCH r IN (
        |  VECTOR INDEX directedOrActedIn
        |  FOR $embedding
        |  LIMIT 2
        |)
        |RETURN r""".stripMargin

    planner.plan(CypherVersion.Cypher25, query) shouldEqual planner.planBuilder()
      .produceResults("r")
      .projection("record.inner_r AS r")
      .unwind("group.rows AS record")
      .apply()
      .|.valueHashJoin("group.inner_r = r")
      .|.|.relationshipVectorIndexSearch(
        "()-[r]->()",
        Seq("DIRECTED", "ACTED_IN"),
        Seq("embedding"),
        "directedOrActedIn",
        "$embedding",
        "2",
        argumentIds = Set("candidateIds", "groups"),
        entityFilter = preparedEntityFilter(varFor("candidateIds"))
      )
      .|.unwind("groups AS group")
      .|.argument("candidateIds", "groups")
      .aggregation(
        Map.empty,
        Map(
          "candidateIds" -> compileEntityFilter(id(varFor("inner_r")), "directedOrActedIn"),
          "groups" -> collect(mapOf("inner_r" -> varFor("inner_r"), "rows" -> varFor("rows")))
        )
      )
      .aggregation(Map("inner_r" -> varFor("inner_r")), Map("rows" -> collect(mapOf("inner_r" -> varFor("inner_r")))))
      .relationshipTypeScan("()-[inner_r:DIRECTED]->()")
      .build()
  }

  Seq(
    ("n", "movieOrOther", "(n:$($labels))"),
    ("r", "directedOrActedIn", "()-[r:$($types)]->()")
  ).foreach { case (variable, index, pattern) =>
    test(s"restrict $variable candidates using dynamic labels or types before SEARCH") {
      val planner = plannerBuilder().build()

      val query =
        s"""MATCH $pattern
           |SEARCH $variable IN (
           |  VECTOR INDEX $index
           |  FOR $$embedding
           |  LIMIT 2
           |)
           |RETURN $variable""".stripMargin

      val plan = planner.plan(CypherVersion.Cypher25, query)
      val replay = planner.planBuilder()
        .produceResults(variable)
        .projection(s"record.inner_$variable AS $variable")
        .unwind("group.rows AS record")
        .apply()
        .|.valueHashJoin(s"group.inner_$variable = $variable")
      val search = if (variable == "n") {
        replay.|.|.nodeVectorIndexSearch(
          "n",
          Seq("Movie", "Other"),
          Seq("embedding"),
          "movieOrOther",
          "$embedding",
          "2",
          argumentIds = Set("candidateIds", "groups"),
          entityFilter = preparedEntityFilter(varFor("candidateIds"))
        )
      } else {
        replay.|.|.relationshipVectorIndexSearch(
          "()-[r]->()",
          Seq("DIRECTED", "ACTED_IN"),
          Seq("embedding"),
          "directedOrActedIn",
          "$embedding",
          "2",
          argumentIds = Set("candidateIds", "groups"),
          entityFilter = preparedEntityFilter(varFor("candidateIds"))
        )
      }
      val candidates = search
        .|.unwind("groups AS group")
        .|.argument("candidateIds", "groups")
        .aggregation(
          Map.empty,
          Map(
            "candidateIds" -> compileEntityFilter(id(varFor(s"inner_$variable")), index),
            "groups" -> collect(mapOf(s"inner_$variable" -> varFor(s"inner_$variable"), "rows" -> varFor("rows")))
          )
        )
        .aggregation(
          Map(s"inner_$variable" -> varFor(s"inner_$variable")),
          Map("rows" -> collect(mapOf(s"inner_$variable" -> varFor(s"inner_$variable"))))
        )
      val expected = if (variable == "n") {
        candidates.dynamicLabelNodeLookup("inner_n", "$labels", DynamicElement.All)
      } else {
        candidates.dynamicRelationshipTypeLookup("()-[inner_r]->()", "$($types)")
      }

      plan shouldEqual expected.build()
    }
  }

  test("restrict n candidates to nodes with an untyped relationship before SEARCH") {
    val planner = plannerBuilder().setRelationshipCardinality("(:Movie)-[]->()", 20).build()

    val query =
      """MATCH (n:Movie)-[]->()
        |SEARCH n IN (
        |  VECTOR INDEX movies
        |  FOR $embedding
        |  LIMIT 2
        |)
        |RETURN n""".stripMargin

    planner.plan(CypherVersion.Cypher25, query) shouldEqual planner.planBuilder()
      .produceResults("n")
      .projection("record.inner_n AS n")
      .unwind("group.rows AS record")
      .apply()
      .|.valueHashJoin("group.inner_n = n")
      .|.|.nodeVectorIndexSearch(
        "n",
        Seq("Movie"),
        Seq("embedding"),
        "movies",
        "$embedding",
        "2",
        argumentIds = Set("candidateIds", "groups"),
        entityFilter = preparedEntityFilter(varFor("candidateIds"))
      )
      .|.unwind("groups AS group")
      .|.argument("candidateIds", "groups")
      .aggregation(
        Map.empty,
        Map(
          "candidateIds" -> compileEntityFilter(id(varFor("inner_n")), "movies"),
          "groups" -> collect(mapOf("inner_n" -> varFor("inner_n"), "rows" -> varFor("rows")))
        )
      )
      .aggregation(Map("inner_n" -> varFor("inner_n")), Map("rows" -> collect(mapOf("inner_n" -> varFor("inner_n")))))
      .expandAll("(inner_n)-[]->()")
      .nodeByLabelScan("inner_n", "Movie")
      .build()
  }

  test("report a missing relationship vector index when checking MATCH predicates") {
    val planner = plannerBuilder().build()

    val query =
      """MATCH ()-[r:DIRECTED]->()
        |SEARCH r IN (
        |  VECTOR INDEX missing
        |  FOR $embedding
        |  LIMIT 2
        |)
        |RETURN r""".stripMargin

    the[IndexSearchException] thrownBy planner.plan(CypherVersion.Cypher25, query) should be(gqlException(
      "22N69: The index 'missing' does not exist.",
      gqlStatus(
        GqlStatusInfoCodes.STATUS_22N69,
        "error: data exception - index does not exist. The index 'missing' does not exist."
      )
    ))
  }

  test("search first when the existing proof solves every MATCH predicate") {
    val planner = plannerBuilder().build()

    val query =
      """MATCH (n:Movie)
        |WHERE n.embedding IS NOT NULL
        |SEARCH n IN (
        |  VECTOR INDEX movies
        |  FOR $embedding
        |  LIMIT 2
        |)
        |RETURN n""".stripMargin

    planner.plan(CypherVersion.Cypher25, query) shouldEqual planner.planBuilder()
      .produceResults("n")
      .nodeVectorIndexSearch("n", Seq("Movie"), Seq("embedding"), "movies", "$embedding", "2")
      .build()
  }

  test("restrict a pre-bound node even when the index implies every explicit predicate") {
    val planner = plannerBuilder().enableDeduplicateNames(false).build()

    val query =
      """MATCH (n:Movie)
        |WITH n
        |MATCH (n:Movie)
        |SEARCH n IN (
        |  VECTOR INDEX movies
        |  FOR $embedding
        |  LIMIT 2
        |)
        |RETURN n""".stripMargin

    val plan = planner.plan(CypherVersion.Cypher25, query)
    plan shouldEqual planner.planBuilder()
      .produceResults("n").apply()
      .|.unwind("`  group@3`.`  rows@4` AS _").|.apply()
      .|.|.valueHashJoin("`  group@3`.n = `  n@0`")
      .|.|.|.nodeVectorIndexSearch(
        "  n@0",
        Seq("Movie"),
        Seq("embedding"),
        "movies",
        "$embedding",
        "2",
        argumentIds = Set("  candidateIds@1", "  groups@2", "n"),
        entityFilter = preparedEntityFilter(varFor("  candidateIds@1"))
      )
      .|.|.unwind("`  groups@2` AS `  group@3`").|.|.argument("  candidateIds@1", "  groups@2", "n")
      .|.aggregation(
        Map.empty,
        Map(
          "  candidateIds@1" -> compileEntityFilter(id(varFor("n")), "movies"),
          "  groups@2" -> collect(mapOf("n" -> varFor("n"), "  rows@4" -> varFor("  rows@4")))
        )
      )
      .|.aggregation(Map("n" -> varFor("n")), Map("  rows@4" -> collect(mapOf())))
      .|.filter(assertIsNode("n"), "n:Movie").|.argument("n")
      .nodeByLabelScan("n", "Movie").build()
  }

  test("restrict a pre-bound relationship even when the index implies every explicit predicate") {
    val planner = plannerBuilder().enableDeduplicateNames(false).build()

    val query =
      """MATCH ()-[r:DIRECTED]->()
        |WITH r
        |MATCH ()-[r:DIRECTED]->()
        |SEARCH r IN (
        |  VECTOR INDEX directedOrActedIn
        |  FOR $embedding
        |  LIMIT 2
        |)
        |RETURN r""".stripMargin

    val plan = planner.plan(CypherVersion.Cypher25, query)
    plan shouldEqual planner.planBuilder()
      .produceResults("r").apply()
      .|.unwind("`  group@5`.`  rows@6` AS _").|.apply()
      .|.|.valueHashJoin("`  group@5`.r = `  r@2`")
      .|.|.|.relationshipVectorIndexSearch(
        "()-[`  r@2`]->()",
        Seq("DIRECTED", "ACTED_IN"),
        Seq("embedding"),
        "directedOrActedIn",
        "$embedding",
        "2",
        argumentIds = Set("  candidateIds@3", "  groups@4", "r", "  UNNAMED0", "  UNNAMED1"),
        entityFilter = preparedEntityFilter(varFor("  candidateIds@3"))
      )
      .|.|.unwind("`  groups@4` AS `  group@5`")
      .|.|.argument("  candidateIds@3", "  groups@4", "r", "  UNNAMED0", "  UNNAMED1")
      .|.aggregation(
        Map.empty,
        Map(
          "  candidateIds@3" -> compileEntityFilter(id(varFor("r")), "directedOrActedIn"),
          "  groups@4" -> collect(mapOf("r" -> varFor("r"), "  rows@6" -> varFor("  rows@6")))
        )
      )
      .|.aggregation(Map("r" -> varFor("r")), Map("  rows@6" -> collect(mapOf())))
      .|.projectEndpoints(
        "(`  inner_anon_2@0`)-[r:DIRECTED]->(`  inner_anon_3@1`)",
        startInScope = false,
        endInScope = false
      )
      .|.argument("r", "  UNNAMED0", "  UNNAMED1")
      .relationshipTypeScan("(`  UNNAMED0`)-[r:DIRECTED]->(`  UNNAMED1`)").build()
  }

  Seq("Movie|Other", "Movie|Other|Book", "%", "!(Book&!Book)").foreach { labels =>
    test(s"search first when the index implies the label expression $labels") {
      val planner = plannerBuilder().build()

      val query =
        s"""MATCH (n:$labels)
           |SEARCH n IN (
           |  VECTOR INDEX movieOrOther
           |  FOR $$embedding
           |  LIMIT 2
           |)
           |RETURN n""".stripMargin

      planner.plan(CypherVersion.Cypher25, query) shouldEqual planner.planBuilder()
        .produceResults("n")
        .nodeVectorIndexSearch("n", Seq("Movie", "Other"), Seq("embedding"), "movieOrOther", "$embedding", "2")
        .build()
    }
  }

  Seq("DIRECTED|ACTED_IN", "DIRECTED|ACTED_IN|OTHER", "!OTHER", "!(DIRECTED&ACTED_IN)", "%").foreach { types =>
    test(s"search first when the index implies the type expression $types") {
      val planner = plannerBuilder().build()

      val query =
        s"""MATCH ()-[r:$types]->()
           |SEARCH r IN (
           |  VECTOR INDEX directedOrActedIn
           |  FOR $$embedding
           |  LIMIT 2
           |)
           |RETURN r""".stripMargin

      planner.plan(CypherVersion.Cypher25, query) shouldEqual planner.planBuilder()
        .produceResults("r")
        .relationshipVectorIndexSearch(
          "()-[r]->()",
          Seq("DIRECTED", "ACTED_IN"),
          Seq("embedding"),
          "directedOrActedIn",
          "$embedding",
          "2"
        )
        .build()
    }
  }

  test("search fulltext first and filter n afterwards when match-filter is disabled") {
    val planner = plannerBuilder()
      .withSetting(GraphDatabaseInternalSettings.use_match_filter_for_simple_patterns, Boolean.box(false))
      .build()

    val query =
      """MATCH (n:Movie)
        |SEARCH n IN (
        |  FULLTEXT INDEX movieOrOtherPlots
        |  FOR 'genie'
        |  LIMIT 2
        |)
        |RETURN n""".stripMargin

    planner.plan(CypherVersion.Cypher25, query) shouldEqual planner.planBuilder()
      .produceResults("n")
      .filter("n:Movie")
      .nodeFulltextIndexSearch("n", Seq("Movie", "Other"), Seq("plot"), "movieOrOtherPlots", "'genie'", "2")
      .build()
  }

  test("restrict n candidates before fulltext SEARCH when match-filter is enabled") {
    val planner = plannerBuilder().build()

    val query =
      """MATCH (n:Movie)
        |SEARCH n IN (
        |  FULLTEXT INDEX movieOrOtherPlots
        |  FOR 'genie'
        |  LIMIT 2
        |)
        |RETURN n""".stripMargin

    planner.plan(CypherVersion.Cypher25, query) shouldEqual planner.planBuilder()
      .produceResults("n")
      .projection("record.inner_n AS n")
      .unwind("group.rows AS record")
      .apply()
      .|.valueHashJoin("group.inner_n = n")
      .|.|.nodeFulltextIndexSearch(
        "n",
        Seq("Movie", "Other"),
        Seq("plot"),
        "movieOrOtherPlots",
        "'genie'",
        "2",
        argumentIds = Set("candidateIds", "groups"),
        entityFilter = preparedEntityFilter(varFor("candidateIds"))
      )
      .|.unwind("groups AS group")
      .|.argument("candidateIds", "groups")
      .aggregation(
        Map.empty,
        Map(
          "candidateIds" -> compileEntityFilter(id(varFor("inner_n")), "movieOrOtherPlots"),
          "groups" -> collect(mapOf("inner_n" -> varFor("inner_n"), "rows" -> varFor("rows")))
        )
      )
      .aggregation(Map("inner_n" -> varFor("inner_n")), Map("rows" -> collect(mapOf("inner_n" -> varFor("inner_n")))))
      .nodeByLabelScan("inner_n", "Movie")
      .build()
  }

  test("restrict r candidates before fulltext SEARCH when match-filter is enabled") {
    val planner = plannerBuilder().build()

    val query =
      """MATCH ()-[r:DIRECTED]->()
        |SEARCH r IN (
        |  FULLTEXT INDEX directedOrActedInNotes
        |  FOR 'genie'
        |  LIMIT 2
        |)
        |RETURN r""".stripMargin

    planner.plan(CypherVersion.Cypher25, query) shouldEqual planner.planBuilder()
      .produceResults("r")
      .projection("record.inner_r AS r")
      .unwind("group.rows AS record")
      .apply()
      .|.valueHashJoin("group.inner_r = r")
      .|.|.relationshipFulltextIndexSearch(
        "()-[r]->()",
        Seq("DIRECTED", "ACTED_IN"),
        Seq("notes"),
        "directedOrActedInNotes",
        "'genie'",
        "2",
        argumentIds = Set("candidateIds", "groups"),
        entityFilter = preparedEntityFilter(varFor("candidateIds"))
      )
      .|.unwind("groups AS group")
      .|.argument("candidateIds", "groups")
      .aggregation(
        Map.empty,
        Map(
          "candidateIds" -> compileEntityFilter(id(varFor("inner_r")), "directedOrActedInNotes"),
          "groups" -> collect(mapOf("inner_r" -> varFor("inner_r"), "rows" -> varFor("rows")))
        )
      )
      .aggregation(Map("inner_r" -> varFor("inner_r")), Map("rows" -> collect(mapOf("inner_r" -> varFor("inner_r")))))
      .relationshipTypeScan("()-[inner_r:DIRECTED]->()")
      .build()
  }

  test("search fulltext first when the index implies the label expression") {
    val planner = plannerBuilder().build()

    val query =
      """MATCH (n:Movie|Other)
        |SEARCH n IN (
        |  FULLTEXT INDEX movieOrOtherPlots
        |  FOR 'genie'
        |  LIMIT 2
        |)
        |RETURN n""".stripMargin

    planner.plan(CypherVersion.Cypher25, query) shouldEqual planner.planBuilder()
      .produceResults("n")
      .nodeFulltextIndexSearch("n", Seq("Movie", "Other"), Seq("plot"), "movieOrOtherPlots", "'genie'", "2")
      .build()
  }

  test("search fulltext first when a single-property index implies IS NOT NULL") {
    val planner = plannerBuilder().build()

    val query =
      """MATCH (n:Movie|Other)
        |WHERE n.plot IS NOT NULL
        |SEARCH n IN (
        |  FULLTEXT INDEX movieOrOtherPlots
        |  FOR 'genie'
        |  LIMIT 2
        |)
        |RETURN n""".stripMargin

    planner.plan(CypherVersion.Cypher25, query) shouldEqual planner.planBuilder()
      .produceResults("n")
      .nodeFulltextIndexSearch("n", Seq("Movie", "Other"), Seq("plot"), "movieOrOtherPlots", "'genie'", "2")
      .build()
  }

  test("restrict n candidates before fulltext SEARCH when a multi-property index cannot imply IS NOT NULL") {
    val planner = plannerBuilder().build()

    val query =
      """MATCH (n:Movie)
        |WHERE n.plot IS NOT NULL
        |SEARCH n IN (
        |  FULLTEXT INDEX movieTitlesOrPlots
        |  FOR 'genie'
        |  LIMIT 2
        |)
        |RETURN n""".stripMargin

    planner.plan(CypherVersion.Cypher25, query) shouldEqual planner.planBuilder()
      .produceResults("n")
      .projection("record.inner_n AS n")
      .unwind("group.rows AS record")
      .apply()
      .|.valueHashJoin("group.inner_n = n")
      .|.|.nodeFulltextIndexSearch(
        "n",
        Seq("Movie"),
        Seq("title", "plot"),
        "movieTitlesOrPlots",
        "'genie'",
        "2",
        argumentIds = Set("candidateIds", "groups"),
        entityFilter = preparedEntityFilter(varFor("candidateIds"))
      )
      .|.unwind("groups AS group")
      .|.argument("candidateIds", "groups")
      .aggregation(
        Map.empty,
        Map(
          "candidateIds" -> compileEntityFilter(id(varFor("inner_n")), "movieTitlesOrPlots"),
          "groups" -> collect(mapOf("inner_n" -> varFor("inner_n"), "rows" -> varFor("rows")))
        )
      )
      .aggregation(Map("inner_n" -> varFor("inner_n")), Map("rows" -> collect(mapOf("inner_n" -> varFor("inner_n")))))
      .filter("inner_n.plot IS NOT NULL")
      .nodeByLabelScan("inner_n", "Movie")
      .build()
  }

  test("search fulltext first when a multi-property node index implies a disjunctive IS NOT NULL") {
    val planner = plannerBuilder().build()

    val query =
      """MATCH (n:Movie)
        |WHERE n.title IS NOT NULL OR n.plot IS NOT NULL
        |SEARCH n IN (
        |  FULLTEXT INDEX movieTitlesOrPlots
        |  FOR 'genie'
        |  LIMIT 2
        |)
        |RETURN n""".stripMargin

    planner.plan(CypherVersion.Cypher25, query) shouldEqual planner.planBuilder()
      .produceResults("n")
      .nodeFulltextIndexSearch("n", Seq("Movie"), Seq("title", "plot"), "movieTitlesOrPlots", "'genie'", "2")
      .build()
  }

  test("search fulltext first when a multi-property relationship index implies a disjunctive IS NOT NULL") {
    val planner = plannerBuilder().build()

    val query =
      """MATCH ()-[r:DIRECTED]->()
        |WHERE r.script IS NOT NULL OR r.notes IS NOT NULL
        |SEARCH r IN (
        |  FULLTEXT INDEX directedScriptsOrNotes
        |  FOR 'genie'
        |  LIMIT 2
        |)
        |RETURN r""".stripMargin

    planner.plan(CypherVersion.Cypher25, query) shouldEqual planner.planBuilder()
      .produceResults("r")
      .relationshipFulltextIndexSearch(
        "()-[r]->()",
        Seq("DIRECTED"),
        Seq("script", "notes"),
        "directedScriptsOrNotes",
        "'genie'",
        "2"
      )
      .build()
  }

  test(
    "restrict r candidates before fulltext SEARCH when a multi-property relationship index cannot imply IS NOT NULL"
  ) {
    val planner = plannerBuilder().build()

    val query =
      """MATCH ()-[r:DIRECTED]->()
        |WHERE r.script IS NOT NULL
        |SEARCH r IN (
        |  FULLTEXT INDEX directedScriptsOrNotes
        |  FOR 'genie'
        |  LIMIT 2
        |)
        |RETURN r""".stripMargin

    planner.plan(CypherVersion.Cypher25, query) shouldEqual planner.planBuilder()
      .produceResults("r")
      .projection("record.inner_r AS r")
      .unwind("group.rows AS record")
      .apply()
      .|.valueHashJoin("group.inner_r = r")
      .|.|.relationshipFulltextIndexSearch(
        "()-[r]->()",
        Seq("DIRECTED"),
        Seq("script", "notes"),
        "directedScriptsOrNotes",
        "'genie'",
        "2",
        argumentIds = Set("candidateIds", "groups"),
        entityFilter = preparedEntityFilter(varFor("candidateIds"))
      )
      .|.unwind("groups AS group")
      .|.argument("candidateIds", "groups")
      .aggregation(
        Map.empty,
        Map(
          "candidateIds" -> compileEntityFilter(id(varFor("inner_r")), "directedScriptsOrNotes"),
          "groups" -> collect(mapOf("inner_r" -> varFor("inner_r"), "rows" -> varFor("rows")))
        )
      )
      .aggregation(Map("inner_r" -> varFor("inner_r")), Map("rows" -> collect(mapOf("inner_r" -> varFor("inner_r")))))
      .filter("inner_r.script IS NOT NULL")
      .relationshipTypeScan("()-[inner_r:DIRECTED]->()")
      .build()
  }

  test("search fulltext first and filter n afterwards on a sharded property database") {
    val planner = plannerBuilder()
      .setDatabaseMode(DatabaseMode.SHARDED)
      .build()

    val query =
      """MATCH (n:Movie)
        |SEARCH n IN (
        |  FULLTEXT INDEX movieOrOtherPlots
        |  FOR 'genie'
        |  LIMIT 2
        |)
        |RETURN n""".stripMargin

    planner.plan(CypherVersion.Cypher25, query) shouldEqual planner.planBuilder()
      .produceResults("n")
      .filter("n:Movie")
      .nodeFulltextIndexSearch("n", Seq("Movie", "Other"), Seq("plot"), "movieOrOtherPlots", "'genie'", "2")
      .build()
  }

  test("search fulltext first and filter r afterwards on a sharded property database") {
    val planner = plannerBuilder()
      .setDatabaseMode(DatabaseMode.SHARDED)
      .build()

    val query =
      """MATCH ()-[r:DIRECTED]->()
        |SEARCH r IN (
        |  FULLTEXT INDEX directedOrActedInNotes
        |  FOR 'genie'
        |  LIMIT 2
        |)
        |RETURN r""".stripMargin

    planner.plan(CypherVersion.Cypher25, query) shouldEqual planner.planBuilder()
      .produceResults("r")
      .filter("r:DIRECTED")
      .relationshipFulltextIndexSearch(
        "()-[r]->()",
        Seq("DIRECTED", "ACTED_IN"),
        Seq("notes"),
        "directedOrActedInNotes",
        "'genie'",
        "2"
      )
      .build()
  }

  test("report a missing node fulltext index when checking MATCH predicates") {
    val planner = plannerBuilder().build()

    val query =
      """MATCH (n:Movie)
        |SEARCH n IN (
        |  FULLTEXT INDEX missing
        |  FOR 'genie'
        |  LIMIT 2
        |)
        |RETURN n""".stripMargin

    the[IndexSearchException] thrownBy planner.plan(CypherVersion.Cypher25, query) should be(gqlException(
      "22N69: The index 'missing' does not exist.",
      gqlStatus(
        GqlStatusInfoCodes.STATUS_22N69,
        "error: data exception - index does not exist. The index 'missing' does not exist."
      )
    ))
  }
}
