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

import org.neo4j.cypher.internal.CypherVersion
import org.neo4j.cypher.internal.ast.AstConstructionTestSupport.VariableStringInterpolator
import org.neo4j.cypher.internal.ast.semantics.SemanticFeature
import org.neo4j.cypher.internal.compiler.CypherPlannerTestSuite
import org.neo4j.cypher.internal.compiler.ExecutionModel
import org.neo4j.cypher.internal.compiler.planner.LogicalPlanConstructionTestSupport
import org.neo4j.cypher.internal.compiler.planner.LogicalPlanningAttributesTestSupport
import org.neo4j.cypher.internal.compiler.planner.LogicalPlanningIntegrationTestSupport
import org.neo4j.cypher.internal.compiler.planner.StatisticsBackedLogicalPlanningConfigurationBuilder
import org.neo4j.cypher.internal.expressions.Variable
import org.neo4j.cypher.internal.logical.builder.AbstractLogicalPlanBuilder.TrailParameters
import org.neo4j.cypher.internal.logical.plans.DoNotGetValue
import org.neo4j.cypher.internal.logical.plans.Expand.ExpandAll
import org.neo4j.cypher.internal.logical.plans.IndexOrderNone
import org.neo4j.cypher.internal.logical.plans.NodeByLabelScan
import org.neo4j.cypher.internal.logical.plans.NodeFulltextIndexSearch
import org.neo4j.cypher.internal.logical.plans.Selection
import org.neo4j.cypher.internal.util.AnonymousVariableNameGenerator
import org.neo4j.cypher.internal.util.UpperBound
import org.neo4j.exceptions.IndexSearchException
import org.neo4j.exceptions.InvalidArgumentException

class FulltextSearchPlanningIntegrationTest
    extends FulltextSearchPlanningIntegrationTestBase

class FulltextWithComplexPatternPlanningIntegrationTest
    extends FulltextWithComplexPatternPlanningIntegrationTestBase

abstract class FulltextWithComplexPatternPlanningIntegrationTestBase
    extends FulltextSearchPlanningIntegrationTestBase {

  override protected def plannerBuilder(): StatisticsBackedLogicalPlanningConfigurationBuilder =
    super.plannerBuilder()
      .addSemanticFeature(SemanticFeature.VectorSearchWithComplexPattern)

  // used to break cost ties in cartesian products
  private val smallBatchedExecutionModel = ExecutionModel.BatchedSingleThreaded(2, 4)

  extension (str: String) {

    def at(pos: Int): String = {
      val name = AnonymousVariableNameGenerator.includeName(str, AnonymousVariableNameGenerator.anonymousVarName(pos))
      s"`$name`"
    }

    def unbacktick: String = str.stripPrefix("`").stripSuffix("`")

    def toVar: Variable = varFor(str)
  }

  test("plan node fulltext index search with pattern containing multiple variable declarations") {
    val planner = plannerBuilder().build()

    val query =
      """MATCH (movie:Movie)<-[rel:DIRECTED]-(director:Person)
        |  SEARCH movie IN (
        |    FULLTEXT INDEX moviePlots
        |    FOR 'magic genie'
        |    LIMIT 10
        |  )
        |RETURN movie.plot as plot, director.name as name""".stripMargin

    val plan = planner.plan(CypherVersion.Cypher25, query).stripProduceResults
    plan shouldEqual planner.subPlanBuilder()
      .projection("movie.plot AS plot", "director.name AS name")
      .projection("record.inner_director AS director", "record.inner_movie AS movie", "record.inner_rel AS rel")
      .unwind("group.rows AS record")
      .apply()
      .|.valueHashJoin("group.inner_movie = movie")
      .|.|.nodeFulltextIndexSearch(
        node = "movie",
        labelNames = Seq("Movie"),
        properties = moviePlotsProperties,
        indexName = "moviePlots",
        queryString = "'magic genie'",
        limit = "10",
        entityFilter = preparedEntityFilter("candidateIds".toVar),
        argumentIds = Set("candidateIds", "groups")
      )
      .|.unwind("groups AS group")
      .|.argument("candidateIds", "groups")
      .aggregation(
        Map.empty,
        Map(
          "candidateIds" -> compileEntityFilter(id("inner_movie".toVar), "moviePlots"),
          "groups" -> collect(mapOf("inner_movie" -> "inner_movie".toVar, "rows" -> "rows".toVar))
        )
      )
      .aggregation(
        Map("inner_movie" -> "inner_movie".toVar),
        Map(
          "rows" -> collect(mapOf(
            "inner_director" -> "inner_director".toVar,
            "inner_movie" -> "inner_movie".toVar,
            "inner_rel" -> "inner_rel".toVar
          ))
        )
      )
      .filter("inner_movie:Movie")
      .expandAll("(inner_director)-[inner_rel:DIRECTED]->(inner_movie)")
      .nodeByLabelScan("inner_director", "Person")
      .build()
  }

  test("plan node fulltext index search with pattern containing multiple relationships") {
    val planner = plannerBuilder().build()

    val query =
      """MATCH (a)-[r]->(b)-[p]->(movie:Movie)-[q]->(c)
        |  SEARCH movie IN (
        |    FULLTEXT INDEX moviePlots
        |    FOR 'magic genie'
        |    LIMIT 10
        |  )
        |RETURN movie.plot as plot""".stripMargin

    val plan = planner.plan(CypherVersion.Cypher25, query).stripProduceResults
    plan shouldEqual planner.subPlanBuilder()
      .projection("movie.plot AS plot")
      .projection(
        "record.inner_r AS r",
        "record.inner_b AS b",
        "record.inner_p AS p",
        "record.inner_q AS q",
        "record.inner_a AS a",
        "record.inner_c AS c",
        "record.inner_movie AS movie"
      )
      .unwind("group.rows AS record")
      .apply()
      .|.valueHashJoin("group.inner_movie = movie")
      .|.|.nodeFulltextIndexSearch(
        node = "movie",
        labelNames = Seq("Movie"),
        properties = moviePlotsProperties,
        indexName = "moviePlots",
        queryString = "'magic genie'",
        limit = "10",
        entityFilter = preparedEntityFilter("candidateIds".toVar),
        argumentIds = Set("candidateIds", "groups")
      )
      .|.unwind("groups AS group")
      .|.argument("candidateIds", "groups")
      .aggregation(
        Map.empty,
        Map(
          "candidateIds" -> compileEntityFilter(id("inner_movie".toVar), "moviePlots"),
          "groups" -> collect(mapOf("inner_movie" -> "inner_movie".toVar, "rows" -> "rows".toVar))
        )
      )
      .aggregation(
        Map("inner_movie" -> "inner_movie".toVar),
        Map(
          "rows" -> collect(mapOf(
            "inner_a" -> "inner_a".toVar,
            "inner_b" -> "inner_b".toVar,
            "inner_c" -> "inner_c".toVar,
            "inner_movie" -> "inner_movie".toVar,
            "inner_p" -> "inner_p".toVar,
            "inner_q" -> "inner_q".toVar,
            "inner_r" -> "inner_r".toVar
          ))
        )
      )
      .filter("NOT inner_q = inner_r", "NOT inner_p = inner_r")
      .expandAll("(inner_b)<-[inner_r]-(inner_a)")
      .filter("NOT inner_q = inner_p")
      .expandAll("(inner_movie)<-[inner_p]-(inner_b)")
      .expandAll("(inner_movie)-[inner_q]->(inner_c)")
      .nodeByLabelScan("inner_movie", "Movie")
      .build()
  }

  test("plan node fulltext index search with comma-separated pattern, single component") {
    val planner = plannerBuilder().build()

    val query =
      """MATCH (a)-[p:CONTRIBUTED]->(movie:Movie)-[q]->(b), (movie)<-[r:ACTS_IN]-(c)
        |  SEARCH movie IN (
        |    FULLTEXT INDEX moviePlots
        |    FOR 'magic genie'
        |    LIMIT 10
        |  )
        |RETURN movie.plot as plot""".stripMargin

    val plan = planner.plan(CypherVersion.Cypher25, query).stripProduceResults
    plan shouldEqual planner.subPlanBuilder()
      .projection("movie.plot AS plot")
      .projection(
        "record.inner_r AS r",
        "record.inner_b AS b",
        "record.inner_p AS p",
        "record.inner_q AS q",
        "record.inner_a AS a",
        "record.inner_c AS c",
        "record.inner_movie AS movie"
      )
      .unwind("group.rows AS record")
      .apply()
      .|.valueHashJoin("group.inner_movie = movie")
      .|.|.nodeFulltextIndexSearch(
        node = "movie",
        labelNames = Seq("Movie"),
        properties = moviePlotsProperties,
        indexName = "moviePlots",
        queryString = "'magic genie'",
        limit = "10",
        entityFilter = preparedEntityFilter("candidateIds".toVar),
        argumentIds = Set("candidateIds", "groups")
      )
      .|.unwind("groups AS group")
      .|.argument("candidateIds", "groups")
      .aggregation(
        Map.empty,
        Map(
          "candidateIds" -> compileEntityFilter(id("inner_movie".toVar), "moviePlots"),
          "groups" -> collect(mapOf("inner_movie" -> "inner_movie".toVar, "rows" -> "rows".toVar))
        )
      )
      .aggregation(
        Map("inner_movie" -> "inner_movie".toVar),
        Map(
          "rows" -> collect(mapOf(
            "inner_a" -> "inner_a".toVar,
            "inner_b" -> "inner_b".toVar,
            "inner_c" -> "inner_c".toVar,
            "inner_movie" -> "inner_movie".toVar,
            "inner_p" -> "inner_p".toVar,
            "inner_q" -> "inner_q".toVar,
            "inner_r" -> "inner_r".toVar
          ))
        )
      )
      .filter("NOT inner_q = inner_r")
      .expandAll("(inner_movie)<-[inner_r:ACTS_IN]-(inner_c)")
      .filter("NOT inner_q = inner_p")
      .expandAll("(inner_movie)-[inner_q]->(inner_b)")
      .filter("inner_movie:Movie")
      .relationshipTypeScan("(inner_a)-[inner_p:CONTRIBUTED]->(inner_movie)")
      .build()
  }

  test("plan node fulltext index search with comma-separated pattern, multiple components") {
    val planner = plannerBuilder().build()

    val query =
      """MATCH (a)-[p:CONTRIBUTED]->(movie:Movie)-[q]->(b), (otherMovie)<-[r:ACTS_IN]-(c)
        |  SEARCH movie IN (
        |    FULLTEXT INDEX moviePlots
        |    FOR 'magic genie'
        |    LIMIT 10
        |  )
        |WHERE movie.year = otherMovie.year
        |RETURN movie.plot as plot""".stripMargin

    val plan = planner.plan(CypherVersion.Cypher25, query).stripProduceResults
    plan shouldEqual planner.subPlanBuilder()
      .projection("movie.plot AS plot")
      .projection(
        "record.inner_r AS r",
        "record.inner_b AS b",
        "record.inner_p AS p",
        "record.inner_q AS q",
        "record.inner_a AS a",
        "record.inner_otherMovie AS otherMovie",
        "record.inner_c AS c",
        "record.inner_movie AS movie"
      )
      .unwind("group.rows AS record")
      .apply()
      .|.valueHashJoin("group.inner_movie = movie")
      .|.|.nodeFulltextIndexSearch(
        node = "movie",
        labelNames = Seq("Movie"),
        properties = moviePlotsProperties,
        indexName = "moviePlots",
        queryString = "'magic genie'",
        limit = "10",
        entityFilter = preparedEntityFilter("candidateIds".toVar),
        argumentIds = Set("candidateIds", "groups")
      )
      .|.unwind("groups AS group")
      .|.argument("candidateIds", "groups")
      .aggregation(
        Map.empty,
        Map(
          "candidateIds" -> compileEntityFilter(id("inner_movie".toVar), "moviePlots"),
          "groups" -> collect(mapOf("inner_movie" -> "inner_movie".toVar, "rows" -> "rows".toVar))
        )
      )
      .aggregation(
        Map("inner_movie" -> "inner_movie".toVar),
        Map(
          "rows" -> collect(mapOf(
            "inner_a" -> "inner_a".toVar,
            "inner_b" -> "inner_b".toVar,
            "inner_c" -> "inner_c".toVar,
            "inner_movie" -> "inner_movie".toVar,
            "inner_otherMovie" -> "inner_otherMovie".toVar,
            "inner_p" -> "inner_p".toVar,
            "inner_q" -> "inner_q".toVar,
            "inner_r" -> "inner_r".toVar
          ))
        )
      )
      .filter("inner_movie.year = inner_otherMovie.year", "NOT inner_q = inner_r")
      .cartesianProduct()
      .|.relationshipTypeScan("(inner_c)-[inner_r:ACTS_IN]->(inner_otherMovie)")
      .filter("NOT inner_q = inner_p")
      .expandAll("(inner_movie)-[inner_q]->(inner_b)")
      .filter("inner_movie:Movie")
      .relationshipTypeScan("(inner_a)-[inner_p:CONTRIBUTED]->(inner_movie)")
      .build()
  }

  test("plan node fulltext index search with QPP") {
    val planner = plannerBuilder().build()

    val query =
      """MATCH (movie:Movie) ((x:Movie)<-[p:DIRECTED]-(dir)-[q:DIRECTED]->(y:Movie)){1, 4} (otherMovie)
        |  SEARCH movie IN (
        |    FULLTEXT INDEX moviePlots
        |    FOR 'magic genie'
        |    LIMIT 10
        |  )
        |WHERE movie.year = otherMovie.year
        |RETURN movie.plot as plot""".stripMargin

    val plan = planner.plan(CypherVersion.Cypher25, query).stripProduceResults
    val trailParameters = TrailParameters(
      min = 1,
      max = UpperBound.Limited(4),
      start = "inner_otherMovie",
      end = "inner_movie",
      innerStart = "y",
      innerEnd = "x",
      groupNodes = Set(("x", "inner_x"), ("dir", "inner_dir"), ("y", "inner_y")),
      groupRelationships = Set(("p", "inner_p"), ("q", "inner_q")),
      innerRelationships = Set("p", "q"),
      previouslyBoundRelationships = Set(),
      previouslyBoundRelationshipGroups = Set(),
      reverseGroupVariableProjections = true,
      expansionMode = ExpandAll,
      accumulators = Set()
    )
    plan shouldEqual planner.subPlanBuilder()
      .projection("movie.plot AS plot")
      .projection(
        "record.inner_p AS p",
        "record.inner_q AS q",
        "record.inner_y AS y",
        "record.inner_x AS x",
        "record.inner_movie AS movie",
        "record.inner_otherMovie AS otherMovie",
        "record.inner_dir AS dir"
      )
      .unwind("group.rows AS record")
      .apply()
      .|.valueHashJoin("group.inner_movie = movie")
      .|.|.nodeFulltextIndexSearch(
        node = "movie",
        labelNames = Seq("Movie"),
        properties = moviePlotsProperties,
        indexName = "moviePlots",
        queryString = "'magic genie'",
        limit = "10",
        entityFilter = preparedEntityFilter("candidateIds".toVar),
        argumentIds = Set("candidateIds", "groups")
      )
      .|.unwind("groups AS group")
      .|.argument("candidateIds", "groups")
      .aggregation(
        Map.empty,
        Map(
          "candidateIds" -> compileEntityFilter(id("inner_movie".toVar), "moviePlots"),
          "groups" -> collect(mapOf("inner_movie" -> "inner_movie".toVar, "rows" -> "rows".toVar))
        )
      )
      .aggregation(
        Map("inner_movie" -> "inner_movie".toVar),
        Map(
          "rows" -> collect(mapOf(
            "inner_dir" -> "inner_dir".toVar,
            "inner_movie" -> "inner_movie".toVar,
            "inner_otherMovie" -> "inner_otherMovie".toVar,
            "inner_p" -> "inner_p".toVar,
            "inner_q" -> "inner_q".toVar,
            "inner_x" -> "inner_x".toVar,
            "inner_y" -> "inner_y".toVar
          ))
        )
      )
      .filter("inner_movie.year = inner_otherMovie.year", "inner_movie:Movie")
      .repeatTrail(trailParameters)
      .|.filter("NOT q = p", isRepeatTrailUnique("p"), "x:Movie")
      .|.expandAll("(dir)-[p:DIRECTED]->(x)")
      .|.filter(isRepeatTrailUnique("q"))
      .|.expandAll("(y)<-[q:DIRECTED]-(dir)")
      .|.filter("y:Movie")
      .|.argument("y")
      .nodeByLabelScan("inner_otherMovie", "Movie")
      .build()
  }

  test("plan node fulltext index search with var-length relationship") {
    val planner = plannerBuilder().build()

    val query =
      """MATCH (movie:Movie)-[r*2..4]->(endNode)
        |  SEARCH movie IN (
        |    FULLTEXT INDEX moviePlots
        |    FOR 'magic genie'
        |    LIMIT 10
        |  )
        |RETURN movie.plot as plot""".stripMargin

    val plan = planner.plan(CypherVersion.Cypher25, query).stripProduceResults
    plan shouldEqual planner.subPlanBuilder()
      .projection("movie.plot AS plot")
      .projection("record.inner_endNode AS endNode", "record.inner_movie AS movie", "record.inner_r AS r")
      .unwind("group.rows AS record")
      .apply()
      .|.valueHashJoin("group.inner_movie = movie")
      .|.|.nodeFulltextIndexSearch(
        node = "movie",
        labelNames = Seq("Movie"),
        properties = moviePlotsProperties,
        indexName = "moviePlots",
        queryString = "'magic genie'",
        limit = "10",
        entityFilter = preparedEntityFilter("candidateIds".toVar),
        argumentIds = Set("candidateIds", "groups")
      )
      .|.unwind("groups AS group")
      .|.argument("candidateIds", "groups")
      .aggregation(
        Map.empty,
        Map(
          "candidateIds" -> compileEntityFilter(id("inner_movie".toVar), "moviePlots"),
          "groups" -> collect(mapOf("inner_movie" -> "inner_movie".toVar, "rows" -> "rows".toVar))
        )
      )
      .aggregation(
        Map("inner_movie" -> "inner_movie".toVar),
        Map(
          "rows" -> collect(mapOf(
            "inner_endNode" -> "inner_endNode".toVar,
            "inner_movie" -> "inner_movie".toVar,
            "inner_r" -> "inner_r".toVar
          ))
        )
      )
      .expand("(inner_movie)-[inner_r*2..4]->(inner_endNode)")
      .nodeByLabelScan("inner_movie", "Movie")
      .build()
  }

  test("plan node fulltext index search with query string depending on a symbol from the same pattern") {
    val planner = plannerBuilder()
      .enableDeduplicateNames(false)
      .build()

    val query =
      """MATCH (movie:Movie)<-[rel:DIRECTED]-(director:Person)
        |  SEARCH movie IN (
        |    FULLTEXT INDEX moviePlots
        |    FOR director.name
        |    LIMIT 10
        |  )
        |RETURN movie.plot as plot, director.name as name""".stripMargin

    val plan = planner.plan(CypherVersion.Cypher25, query).stripProduceResults
    val director0 = "inner_director".at(0)
    val movie1 = "inner_movie".at(1)
    val rel2 = "inner_rel".at(2)
    val movie3 = "movie".at(3)
    val candidateIds4 = "candidateIds".at(4)
    val groups5 = "groups".at(5)
    val group6 = "group".at(6)
    val rows7 = "rows".at(7)
    val record8 = "record".at(8)

    plan shouldEqual planner.subPlanBuilder()
      .projection("movie.plot AS plot", "director.name AS name")
      .projection(s"$record8.$director0 AS director", s"$record8.$movie1 AS movie", s"$record8.$rel2 AS rel")
      .unwind(s"$group6.$rows7 AS $record8")
      .apply()
      .|.valueHashJoin(s"$group6.$movie1 = $movie3")
      .|.|.nodeFulltextIndexSearch(
        node = movie3.unbacktick,
        labelNames = Seq("Movie"),
        properties = moviePlotsProperties,
        indexName = "moviePlots",
        queryString = prop(director0.unbacktick, "name"),
        limit = "10",
        entityFilter = preparedEntityFilter(candidateIds4.unbacktick.toVar),
        argumentIds = Set(director0.unbacktick, candidateIds4.unbacktick, groups5.unbacktick)
      )
      .|.unwind(s"$groups5 AS $group6")
      .|.argument(director0.unbacktick, candidateIds4.unbacktick, groups5.unbacktick)
      .aggregation(
        Map(director0.unbacktick -> director0.unbacktick.toVar),
        Map(
          candidateIds4.unbacktick -> compileEntityFilter(id(movie1.unbacktick.toVar), "moviePlots"),
          groups5.unbacktick -> collect(mapOf(
            movie1.unbacktick -> movie1.unbacktick.toVar,
            rows7.unbacktick -> rows7.unbacktick.toVar
          ))
        )
      )
      .aggregation(
        Map(director0.unbacktick -> director0.unbacktick.toVar, movie1.unbacktick -> movie1.unbacktick.toVar),
        Map(
          rows7.unbacktick -> collect(mapOf(
            director0.unbacktick -> director0.unbacktick.toVar,
            movie1.unbacktick -> movie1.unbacktick.toVar,
            rel2.unbacktick -> rel2.unbacktick.toVar
          ))
        )
      )
      .filter(s"$movie1:Movie")
      .expandAll(s"($director0)-[$rel2:DIRECTED]->($movie1)")
      .nodeByLabelScan(director0, "Person")
      .build()
  }

  test(
    "plan node fulltext index search with query string depending on a symbol from the same pattern, longer pattern"
  ) {
    val planner = plannerBuilder()
      .enableDeduplicateNames(false)
      .build()

    val query =
      """MATCH (movie:Movie)<-[otherRel]-(otherMovie)<-[rel:DIRECTED]-(director:Person)
        |  SEARCH movie IN (
        |    FULLTEXT INDEX moviePlots
        |    FOR director.name
        |    LIMIT 10
        |  )
        |RETURN movie.plot as plot, director.name as name""".stripMargin

    val director0 = "inner_director".at(0)
    val movie1 = "inner_movie".at(1)
    val otherMovie2 = "inner_otherMovie".at(2)
    val otherRel3 = "inner_otherRel".at(3)
    val rel4 = "inner_rel".at(4)
    val movie5 = "movie".at(5)
    val candidateIds6 = "candidateIds".at(6)
    val groups7 = "groups".at(7)
    val group8 = "group".at(8)
    val rows9 = "rows".at(9)
    val record10 = "record".at(10)

    val plan = planner.plan(CypherVersion.Cypher25, query).stripProduceResults
    plan shouldEqual planner.subPlanBuilder()
      .projection("movie.plot AS plot", "director.name AS name")
      .projection(
        s"$record10.$director0 AS director",
        s"$record10.$otherMovie2 AS otherMovie",
        s"$record10.$otherRel3 AS otherRel",
        s"$record10.$rel4 AS rel",
        s"$record10.$movie1 AS movie"
      )
      .unwind(s"$group8.$rows9 AS $record10")
      .apply()
      .|.valueHashJoin(s"$group8.$movie1 = $movie5")
      .|.|.nodeFulltextIndexSearch(
        node = movie5.unbacktick,
        labelNames = Seq("Movie"),
        properties = moviePlotsProperties,
        indexName = "moviePlots",
        queryString = prop(director0.unbacktick, "name"),
        limit = "10",
        entityFilter = preparedEntityFilter(candidateIds6.unbacktick.toVar),
        argumentIds = Set(director0.unbacktick, candidateIds6.unbacktick, groups7.unbacktick)
      )
      .|.unwind(s"$groups7 AS $group8")
      .|.argument(director0.unbacktick, candidateIds6.unbacktick, groups7.unbacktick)
      .aggregation(
        Map(director0.unbacktick -> director0.unbacktick.toVar),
        Map(
          candidateIds6.unbacktick -> compileEntityFilter(id(movie1.unbacktick.toVar), "moviePlots"),
          groups7.unbacktick -> collect(mapOf(
            movie1.unbacktick -> movie1.unbacktick.toVar,
            rows9.unbacktick -> rows9.unbacktick.toVar
          ))
        )
      )
      .aggregation(
        Map(movie1.unbacktick -> movie1.unbacktick.toVar, director0.unbacktick -> director0.unbacktick.toVar),
        Map(
          rows9.unbacktick -> collect(mapOf(
            director0.unbacktick -> director0.unbacktick.toVar,
            movie1.unbacktick -> movie1.unbacktick.toVar,
            otherMovie2.unbacktick -> otherMovie2.unbacktick.toVar,
            otherRel3.unbacktick -> otherRel3.unbacktick.toVar,
            rel4.unbacktick -> rel4.unbacktick.toVar
          ))
        )
      )
      .filter(s"NOT $rel4 = $otherRel3", s"$movie1:Movie")
      .expandAll(s"($otherMovie2)-[$otherRel3]->($movie1)")
      .expandAll(s"($director0)-[$rel4:DIRECTED]->($otherMovie2)")
      .nodeByLabelScan(director0, "Person")
      .build()
  }

  test("plan node fulltext index search with a pattern with multiple components") {
    val planner = plannerBuilder()
      .setExecutionModel(smallBatchedExecutionModel)
      .build()

    val query =
      """MATCH (n), (movie:Movie), (m:Person)
        |  SEARCH movie IN (
        |    FULLTEXT INDEX moviePlots
        |    FOR 'magic genie'
        |    LIMIT 10
        |  )
        |RETURN movie.plot as plot""".stripMargin

    val plan = planner.plan(CypherVersion.Cypher25, query).stripProduceResults
    plan shouldEqual planner.subPlanBuilder()
      .projection("movie.plot AS plot")
      .projection("record.inner_m AS m", "record.inner_movie AS movie", "record.inner_n AS n")
      .unwind("group.rows AS record")
      .apply()
      .|.valueHashJoin("group.inner_movie = movie")
      .|.|.nodeFulltextIndexSearch(
        node = "movie",
        labelNames = Seq("Movie"),
        properties = moviePlotsProperties,
        indexName = "moviePlots",
        queryString = "'magic genie'",
        limit = "10",
        entityFilter = preparedEntityFilter("candidateIds".toVar),
        argumentIds = Set("candidateIds", "groups")
      )
      .|.unwind("groups AS group")
      .|.argument("candidateIds", "groups")
      .aggregation(
        Map.empty,
        Map(
          "candidateIds" -> compileEntityFilter(id("inner_movie".toVar), "moviePlots"),
          "groups" -> collect(mapOf("inner_movie" -> "inner_movie".toVar, "rows" -> "rows".toVar))
        )
      )
      .aggregation(
        Map("inner_movie" -> "inner_movie".toVar),
        Map(
          "rows" -> collect(mapOf(
            "inner_m" -> "inner_m".toVar,
            "inner_movie" -> "inner_movie".toVar,
            "inner_n" -> "inner_n".toVar
          ))
        )
      )
      .cartesianProduct()
      .|.cartesianProduct()
      .|.|.nodeByLabelScan("inner_movie", "Movie")
      .|.allNodeScan("inner_n")
      .nodeByLabelScan("inner_m", "Person")
      .build()
  }

  test("plan node fulltext index search with a pattern with multiple components, query string from another component") {
    val planner = plannerBuilder()
      .enableDeduplicateNames(false)
      .setExecutionModel(smallBatchedExecutionModel)
      .build()

    val query =
      """MATCH (n), (movie:Movie), (m:Person)
        |  SEARCH movie IN (
        |    FULLTEXT INDEX moviePlots
        |    FOR n.prop
        |    LIMIT 10
        |  )
        |RETURN movie.plot as plot""".stripMargin

    val m0 = "inner_m".at(0)
    val movie1 = "inner_movie".at(1)
    val n2 = "inner_n".at(2)
    val movie3 = "movie".at(3)
    val candidateIds4 = "candidateIds".at(4)
    val groups5 = "groups".at(5)
    val group6 = "group".at(6)
    val rows7 = "rows".at(7)
    val record8 = "record".at(8)

    val plan = planner.plan(CypherVersion.Cypher25, query).stripProduceResults
    plan shouldEqual planner.subPlanBuilder()
      .projection("movie.plot AS plot")
      .projection(s"$record8.$m0 AS m", s"$record8.$movie1 AS movie", s"$record8.$n2 AS n")
      .unwind(s"$group6.$rows7 AS $record8")
      .apply()
      .|.valueHashJoin(s"$group6.$movie1 = $movie3")
      .|.|.nodeFulltextIndexSearch(
        node = movie3.unbacktick,
        labelNames = Seq("Movie"),
        properties = moviePlotsProperties,
        indexName = "moviePlots",
        queryString = prop(n2.unbacktick, "prop"),
        limit = "10",
        entityFilter = preparedEntityFilter(candidateIds4.unbacktick.toVar),
        argumentIds = Set(n2.unbacktick, candidateIds4.unbacktick, groups5.unbacktick)
      )
      .|.unwind(s"$groups5 AS $group6")
      .|.argument(n2.unbacktick, candidateIds4.unbacktick, groups5.unbacktick)
      .aggregation(
        Map(n2.unbacktick -> n2.unbacktick.toVar),
        Map(
          candidateIds4.unbacktick -> compileEntityFilter(id(movie1.unbacktick.toVar), "moviePlots"),
          groups5.unbacktick -> collect(mapOf(
            movie1.unbacktick -> movie1.unbacktick.toVar,
            rows7.unbacktick -> rows7.unbacktick.toVar
          ))
        )
      )
      .aggregation(
        Map(n2.unbacktick -> n2.unbacktick.toVar, movie1.unbacktick -> movie1.unbacktick.toVar),
        Map(
          rows7.unbacktick -> collect(mapOf(
            m0.unbacktick -> m0.unbacktick.toVar,
            movie1.unbacktick -> movie1.unbacktick.toVar,
            n2.unbacktick -> n2.unbacktick.toVar
          ))
        )
      )
      .cartesianProduct()
      .|.cartesianProduct()
      .|.|.nodeByLabelScan(movie1, "Movie")
      .|.allNodeScan(n2)
      .nodeByLabelScan(m0, "Person")
      .build()
  }

  test("single-hop pattern") {
    val planner = plannerBuilder()
      .enableDeduplicateNames(false)
      .build()

    val query =
      """MATCH (director:Person)-[:DIRECTED]->(movie:Movie)
        |  WHERE director.born > 1950
        |  SEARCH movie IN (
        |    FULLTEXT INDEX moviePlots
        |    FOR 'magic genie'
        |    LIMIT 10
        |  )
        |RETURN director.name AS name, movie.title AS title""".stripMargin

    val director0 = "inner_director".at(0)
    val movie1 = "inner_movie".at(1)
    val movie2 = "movie".at(2)
    val candidateIds3 = "candidateIds".at(3)
    val groups4 = "groups".at(4)
    val group5 = "group".at(5)
    val rows6 = "rows".at(6)
    val record7 = "record".at(7)

    val plan = planner.plan(CypherVersion.Cypher25, query).stripProduceResults
    plan shouldEqual planner.subPlanBuilder()
      .projection("director.name AS name", "movie.title AS title")
      .projection(s"$record7.$director0 AS director", s"$record7.$movie1 AS movie")
      .unwind(s"$group5.$rows6 AS $record7")
      .apply()
      .|.valueHashJoin(s"$group5.$movie1 = $movie2")
      .|.|.nodeFulltextIndexSearch(
        node = movie2.unbacktick,
        labelNames = Seq("Movie"),
        properties = moviePlotsProperties,
        indexName = "moviePlots",
        queryString = "'magic genie'",
        limit = "10",
        entityFilter = preparedEntityFilter(candidateIds3.unbacktick.toVar),
        argumentIds = Set(candidateIds3.unbacktick, groups4.unbacktick)
      )
      .|.unwind(s"$groups4 AS $group5")
      .|.argument(candidateIds3.unbacktick, groups4.unbacktick)
      .aggregation(
        Map.empty,
        Map(
          candidateIds3.unbacktick -> compileEntityFilter(id(movie1.unbacktick.toVar), "moviePlots"),
          groups4.unbacktick -> collect(mapOf(
            movie1.unbacktick -> movie1.unbacktick.toVar,
            rows6.unbacktick -> rows6.unbacktick.toVar
          ))
        )
      )
      .aggregation(
        Map(movie1.unbacktick -> movie1.unbacktick.toVar),
        Map(
          rows6.unbacktick -> collect(mapOf(
            director0.unbacktick -> director0.unbacktick.toVar,
            movie1.unbacktick -> movie1.unbacktick.toVar
          ))
        )
      )
      .filter(s"$movie1:Movie")
      .expandAll(s"($director0)-[:DIRECTED]->($movie1)")
      .filter(s"$director0.born > 1950")
      .nodeByLabelScan(director0, "Person")
      .build()
  }

  test("OPTIONAL MATCH with a complex pattern") {
    val planner = plannerBuilder()
      .enableDeduplicateNames(false)
      .build()

    val query =
      """OPTIONAL MATCH (director:Person)-[:DIRECTED]->(movie:Movie)
        |  SEARCH movie IN (
        |    FULLTEXT INDEX moviePlots
        |    FOR 'magic genie'
        |    LIMIT 10
        |  )
        |RETURN director.name AS name, movie.title AS title""".stripMargin

    val director0 = "inner_director".at(0)
    val movie1 = "inner_movie".at(1)
    val movie2 = "movie".at(2)
    val candidateIds3 = "candidateIds".at(3)
    val groups4 = "groups".at(4)
    val group5 = "group".at(5)
    val rows6 = "rows".at(6)
    val record7 = "record".at(7)

    val plan = planner.plan(CypherVersion.Cypher25, query).stripProduceResults
    plan shouldEqual planner.subPlanBuilder()
      .projection("director.name AS name", "movie.title AS title")
      .optional()
      .projection(s"$record7.$director0 AS director", s"$record7.$movie1 AS movie")
      .unwind(s"$group5.$rows6 AS $record7")
      .apply()
      .|.valueHashJoin(s"$group5.$movie1 = $movie2")
      .|.|.nodeFulltextIndexSearch(
        node = movie2.unbacktick,
        labelNames = Seq("Movie"),
        properties = moviePlotsProperties,
        indexName = "moviePlots",
        queryString = "'magic genie'",
        limit = "10",
        entityFilter = preparedEntityFilter(candidateIds3.unbacktick.toVar),
        argumentIds = Set(candidateIds3.unbacktick, groups4.unbacktick)
      )
      .|.unwind(s"$groups4 AS $group5")
      .|.argument(candidateIds3.unbacktick, groups4.unbacktick)
      .aggregation(
        Map.empty,
        Map(
          candidateIds3.unbacktick -> compileEntityFilter(id(movie1.unbacktick.toVar), "moviePlots"),
          groups4.unbacktick -> collect(mapOf(
            movie1.unbacktick -> movie1.unbacktick.toVar,
            rows6.unbacktick -> rows6.unbacktick.toVar
          ))
        )
      )
      .aggregation(
        Map(movie1.unbacktick -> movie1.unbacktick.toVar),
        Map(rows6.unbacktick -> collect(mapOf(
          director0.unbacktick -> director0.unbacktick.toVar,
          movie1.unbacktick -> movie1.unbacktick.toVar
        )))
      )
      .filter(s"$movie1:Movie")
      .expandAll(s"($director0)-[:DIRECTED]->($movie1)")
      .nodeByLabelScan(director0, "Person")
      .build()
  }

  test("score variable is bound by the search leaf and carried through the replay") {
    val planner = plannerBuilder()
      .enableDeduplicateNames(false)
      .build()

    val query =
      """MATCH (director:Person)-[:DIRECTED]->(movie:Movie)
        |  SEARCH movie IN (
        |    FULLTEXT INDEX moviePlots
        |    FOR 'magic genie'
        |    LIMIT 10
        |  ) SCORE AS score
        |RETURN director.name AS name, movie.title AS title, score""".stripMargin

    val director0 = "inner_director".at(0)
    val movie1 = "inner_movie".at(1)
    val movie2 = "movie".at(2)
    val candidateIds3 = "candidateIds".at(3)
    val groups4 = "groups".at(4)
    val group5 = "group".at(5)
    val rows6 = "rows".at(6)
    val record7 = "record".at(7)

    val plan = planner.plan(CypherVersion.Cypher25, query).stripProduceResults
    plan shouldEqual planner.subPlanBuilder()
      .projection("director.name AS name", "movie.title AS title")
      .projection(s"$record7.$director0 AS director", s"$record7.$movie1 AS movie")
      .unwind(s"$group5.$rows6 AS $record7")
      .apply()
      .|.valueHashJoin(s"$group5.$movie1 = $movie2")
      .|.|.nodeFulltextIndexSearch(
        node = movie2.unbacktick,
        labelNames = Seq("Movie"),
        properties = moviePlotsProperties,
        indexName = "moviePlots",
        queryString = "'magic genie'",
        limit = "10",
        score = "score",
        entityFilter = preparedEntityFilter(candidateIds3.unbacktick.toVar),
        argumentIds = Set(candidateIds3.unbacktick, groups4.unbacktick)
      )
      .|.unwind(s"$groups4 AS $group5")
      .|.argument(candidateIds3.unbacktick, groups4.unbacktick)
      .aggregation(
        Map.empty,
        Map(
          candidateIds3.unbacktick -> compileEntityFilter(id(movie1.unbacktick.toVar), "moviePlots"),
          groups4.unbacktick -> collect(mapOf(
            movie1.unbacktick -> movie1.unbacktick.toVar,
            rows6.unbacktick -> rows6.unbacktick.toVar
          ))
        )
      )
      .aggregation(
        Map(movie1.unbacktick -> movie1.unbacktick.toVar),
        Map(rows6.unbacktick -> collect(mapOf(
          director0.unbacktick -> director0.unbacktick.toVar,
          movie1.unbacktick -> movie1.unbacktick.toVar
        )))
      )
      .filter(s"$movie1:Movie")
      .expandAll(s"($director0)-[:DIRECTED]->($movie1)")
      .nodeByLabelScan(director0, "Person")
      .build()
  }

  test("predicate combining score and a pattern variable is applied as a post-filter") {
    val planner = plannerBuilder()
      .enableDeduplicateNames(false)
      .build()

    val query =
      """MATCH (director:Person)-[rel:DIRECTED]->(movie:Movie)
        |  SEARCH movie IN (
        |    FULLTEXT INDEX moviePlots
        |    FOR 'magic genie'
        |    LIMIT 10
        |  ) SCORE AS score
        |WHERE score > rel.weight
        |RETURN director.name AS name, movie.title AS title""".stripMargin

    val director0 = "inner_director".at(0)
    val movie1 = "inner_movie".at(1)
    val rel2 = "inner_rel".at(2)
    val movie3 = "movie".at(3)
    val candidateIds4 = "candidateIds".at(4)
    val groups5 = "groups".at(5)
    val group6 = "group".at(6)
    val rows7 = "rows".at(7)
    val record8 = "record".at(8)

    val plan = planner.plan(CypherVersion.Cypher25, query).stripProduceResults
    plan shouldEqual planner.subPlanBuilder()
      .projection("director.name AS name", "movie.title AS title")
      .filter("rel.weight < score")
      .projection(s"$record8.$director0 AS director", s"$record8.$movie1 AS movie", s"$record8.$rel2 AS rel")
      .unwind(s"$group6.$rows7 AS $record8")
      .apply()
      .|.valueHashJoin(s"$group6.$movie1 = $movie3")
      .|.|.nodeFulltextIndexSearch(
        node = movie3.unbacktick,
        labelNames = Seq("Movie"),
        properties = moviePlotsProperties,
        indexName = "moviePlots",
        queryString = "'magic genie'",
        limit = "10",
        score = "score",
        entityFilter = preparedEntityFilter(candidateIds4.unbacktick.toVar),
        argumentIds = Set(candidateIds4.unbacktick, groups5.unbacktick)
      )
      .|.unwind(s"$groups5 AS $group6")
      .|.argument(candidateIds4.unbacktick, groups5.unbacktick)
      .aggregation(
        Map.empty,
        Map(
          candidateIds4.unbacktick -> compileEntityFilter(id(movie1.unbacktick.toVar), "moviePlots"),
          groups5.unbacktick -> collect(mapOf(
            movie1.unbacktick -> movie1.unbacktick.toVar,
            rows7.unbacktick -> rows7.unbacktick.toVar
          ))
        )
      )
      .aggregation(
        Map(movie1.unbacktick -> movie1.unbacktick.toVar),
        Map(rows7.unbacktick -> collect(mapOf(
          director0.unbacktick -> director0.unbacktick.toVar,
          movie1.unbacktick -> movie1.unbacktick.toVar,
          rel2.unbacktick -> rel2.unbacktick.toVar
        )))
      )
      .filter(s"$movie1:Movie")
      .expandAll(s"($director0)-[$rel2:DIRECTED]->($movie1)")
      .nodeByLabelScan(director0, "Person")
      .build()
  }

  test("relationship search with a complex pattern") {
    val planner = plannerBuilder()
      .enableDeduplicateNames(false)
      .build()

    val query =
      """MATCH (actor:Person)-[r:ACTS_IN]->(movie:Movie)
        |  WHERE actor.born > 1950
        |  SEARCH r IN (
        |    FULLTEXT INDEX actsInScript
        |    FOR 'magic genie'
        |    LIMIT 10
        |  )
        |RETURN actor.name AS name, movie.title AS title""".stripMargin

    val actor0 = "inner_actor".at(0)
    val movie1 = "inner_movie".at(1)
    val r2 = "inner_r".at(2)
    val r3 = "r".at(3)
    val candidateIds4 = "candidateIds".at(4)
    val groups5 = "groups".at(5)
    val group6 = "group".at(6)
    val rows7 = "rows".at(7)
    val record8 = "record".at(8)

    val plan = planner.plan(CypherVersion.Cypher25, query).stripProduceResults
    plan shouldEqual planner.subPlanBuilder()
      .projection("actor.name AS name", "movie.title AS title")
      .projection(s"$record8.$actor0 AS actor", s"$record8.$movie1 AS movie", s"$record8.$r2 AS r")
      .unwind(s"$group6.$rows7 AS $record8")
      .apply()
      .|.valueHashJoin(s"$group6.$r2 = $r3")
      .|.|.relationshipFulltextIndexSearch(
        pattern = s"()-[$r3]->()",
        typeNames = Seq("ACTS_IN"),
        properties = actsInScriptProperties,
        indexName = "actsInScript",
        queryString = "'magic genie'",
        limit = "10",
        entityFilter = preparedEntityFilter(candidateIds4.unbacktick.toVar),
        argumentIds = Set(candidateIds4.unbacktick, groups5.unbacktick)
      )
      .|.unwind(s"$groups5 AS $group6")
      .|.argument(candidateIds4.unbacktick, groups5.unbacktick)
      .aggregation(
        Map.empty,
        Map(
          candidateIds4.unbacktick -> compileEntityFilter(id(r2.unbacktick.toVar), "actsInScript"),
          groups5.unbacktick -> collect(mapOf(
            r2.unbacktick -> r2.unbacktick.toVar,
            rows7.unbacktick -> rows7.unbacktick.toVar
          ))
        )
      )
      .aggregation(
        Map(r2.unbacktick -> r2.unbacktick.toVar),
        Map(rows7.unbacktick -> collect(mapOf(
          actor0.unbacktick -> actor0.unbacktick.toVar,
          movie1.unbacktick -> movie1.unbacktick.toVar,
          r2.unbacktick -> r2.unbacktick.toVar
        )))
      )
      .filter(s"$movie1:Movie")
      .expandAll(s"($actor0)-[$r2:ACTS_IN]->($movie1)")
      .filter(s"$actor0.born > 1950")
      .nodeByLabelScan(actor0, "Person")
      .build()
  }

  test("undirected relationship search with a complex pattern") {
    val planner = plannerBuilder()
      .enableDeduplicateNames(false)
      .setRelationshipCardinality("(:Movie)-[:ACTS_IN]->(:Person)", 50)
      .setRelationshipCardinality("()-[:ACTS_IN]->(:Person)", 50)
      .setRelationshipCardinality("(:Movie)-[:ACTS_IN]->()", 50)
      .build()

    val query =
      """MATCH (actor:Person)-[r:ACTS_IN]-(movie:Movie)
        |  SEARCH r IN (
        |    FULLTEXT INDEX actsInScript
        |    FOR 'magic genie'
        |    LIMIT 10
        |  ) SCORE AS score
        |RETURN actor.name AS name, movie.title AS title""".stripMargin

    val actor0 = "inner_actor".at(0)
    val movie1 = "inner_movie".at(1)
    val r2 = "inner_r".at(2)
    val r3 = "r".at(3)
    val candidateIds4 = "candidateIds".at(4)
    val groups5 = "groups".at(5)
    val group6 = "group".at(6)
    val rows7 = "rows".at(7)
    val record8 = "record".at(8)

    val plan = planner.plan(CypherVersion.Cypher25, query).stripProduceResults
    plan shouldEqual planner.subPlanBuilder()
      .projection("actor.name AS name", "movie.title AS title")
      .projection(s"$record8.$actor0 AS actor", s"$record8.$movie1 AS movie", s"$record8.$r2 AS r")
      .unwind(s"$group6.$rows7 AS $record8")
      .apply()
      .|.valueHashJoin(s"$group6.$r2 = $r3")
      .|.|.distinct(s"$r3 AS $r3", "score AS score")
      .|.|.relationshipFulltextIndexSearch(
        pattern = s"()-[$r3]-()",
        typeNames = Seq("ACTS_IN"),
        properties = actsInScriptProperties,
        indexName = "actsInScript",
        queryString = "'magic genie'",
        limit = "10",
        entityFilter = preparedEntityFilter(candidateIds4.unbacktick.toVar),
        score = "score",
        argumentIds = Set(candidateIds4.unbacktick, groups5.unbacktick)
      )
      .|.unwind(s"$groups5 AS $group6")
      .|.argument(candidateIds4.unbacktick, groups5.unbacktick)
      .aggregation(
        Map.empty,
        Map(
          candidateIds4.unbacktick -> compileEntityFilter(id(r2.unbacktick.toVar), "actsInScript"),
          groups5.unbacktick -> collect(mapOf(
            r2.unbacktick -> r2.unbacktick.toVar,
            rows7.unbacktick -> rows7.unbacktick.toVar
          ))
        )
      )
      .aggregation(
        Map(r2.unbacktick -> r2.unbacktick.toVar),
        Map(rows7.unbacktick -> collect(mapOf(
          actor0.unbacktick -> actor0.unbacktick.toVar,
          movie1.unbacktick -> movie1.unbacktick.toVar,
          r2.unbacktick -> r2.unbacktick.toVar
        )))
      )
      .filter(s"$movie1:Movie")
      .expandAll(s"($actor0)-[$r2:ACTS_IN]-($movie1)")
      .nodeByLabelScan(actor0, "Person")
      .build()
  }

  test("complex pattern referencing a previously bound pattern variable") {
    val planner = plannerBuilder()
      .enableDeduplicateNames(false)
      .setRelationshipCardinality("(:Actor)-[:ACTS_IN]->()", 50)
      .setRelationshipCardinality("(:Actor)-[:ACTS_IN]->(:Movie)", 50)
      .build()

    val query =
      """MATCH (actor:Actor)
        |MATCH (movie:Movie)<-[:ACTS_IN]-(actor)
        |  SEARCH movie IN (
        |    FULLTEXT INDEX moviePlots
        |    FOR 'magic genie'
        |    LIMIT 10
        |  )
        |RETURN actor.name AS name, movie.title AS title""".stripMargin

    val movie0 = "inner_movie".at(0)
    val movie1 = "movie".at(1)
    val candidateIds2 = "candidateIds".at(2)
    val groups3 = "groups".at(3)
    val group4 = "group".at(4)
    val rows5 = "rows".at(5)
    val record6 = "record".at(6)

    val plan = planner.plan(CypherVersion.Cypher25, query).stripProduceResults
    plan shouldEqual planner.subPlanBuilder()
      .projection("cacheN[actor.name] AS name", "movie.title AS title")
      .projection(s"$record6.$movie0 AS movie")
      .apply()
      .|.unwind(s"$group4.$rows5 AS $record6")
      .|.apply()
      .|.|.valueHashJoin(s"$group4.$movie0 = $movie1")
      .|.|.|.nodeFulltextIndexSearch(
        node = movie1.unbacktick,
        labelNames = Seq("Movie"),
        properties = moviePlotsProperties,
        indexName = "moviePlots",
        queryString = "'magic genie'",
        limit = "10",
        entityFilter = preparedEntityFilter(candidateIds2.unbacktick.toVar),
        argumentIds = Set(candidateIds2.unbacktick, groups3.unbacktick, "actor")
      )
      .|.|.unwind(s"$groups3 AS $group4")
      .|.|.argument(candidateIds2.unbacktick, groups3.unbacktick, "actor")
      .|.cacheProperties("cacheNFromStore[actor.name]")
      .|.aggregation(
        Map.empty,
        Map(
          candidateIds2.unbacktick -> compileEntityFilter(id(movie0.unbacktick.toVar), "moviePlots"),
          groups3.unbacktick -> collect(mapOf(
            movie0.unbacktick -> movie0.unbacktick.toVar,
            rows5.unbacktick -> rows5.unbacktick.toVar
          ))
        )
      )
      .|.aggregation(
        Map(movie0.unbacktick -> movie0.unbacktick.toVar),
        Map(rows5.unbacktick -> collect(mapOf(movie0.unbacktick -> movie0.unbacktick.toVar)))
      )
      .|.filter(s"$movie0:Movie")
      .|.expandAll(s"(actor)-[:ACTS_IN]->($movie0)")
      .|.argument("actor")
      .nodeByLabelScan("actor", "Actor")
      .build()
  }

  test("SKIP and WITH ANALYZER are kept on the search leaf") {
    val planner = plannerBuilder()
      .enableDeduplicateNames(false)
      .build()

    val query =
      """MATCH (director:Person)-[:DIRECTED]->(movie:Movie)
        |  SEARCH movie IN (
        |    FULLTEXT INDEX moviePlots
        |    FOR 'magic genie' WITH ANALYZER 'english'
        |    SKIP 5
        |    LIMIT 10
        |  )
        |RETURN director.name AS name, movie.title AS title""".stripMargin

    val director0 = "inner_director".at(0)
    val movie1 = "inner_movie".at(1)
    val movie2 = "movie".at(2)
    val candidateIds3 = "candidateIds".at(3)
    val groups4 = "groups".at(4)
    val group5 = "group".at(5)
    val rows6 = "rows".at(6)
    val record7 = "record".at(7)

    val plan = planner.plan(CypherVersion.Cypher25, query).stripProduceResults
    plan shouldEqual planner.subPlanBuilder()
      .projection("director.name AS name", "movie.title AS title")
      .projection(s"$record7.$director0 AS director", s"$record7.$movie1 AS movie")
      .unwind(s"$group5.$rows6 AS $record7")
      .apply()
      .|.valueHashJoin(s"$group5.$movie1 = $movie2")
      .|.|.nodeFulltextIndexSearch(
        node = movie2.unbacktick,
        labelNames = Seq("Movie"),
        properties = moviePlotsProperties,
        indexName = "moviePlots",
        queryString = "'magic genie'",
        limit = "10",
        analyzer = Some("'english'"),
        skip = Some("5"),
        entityFilter = preparedEntityFilter(candidateIds3.unbacktick.toVar),
        argumentIds = Set(candidateIds3.unbacktick, groups4.unbacktick)
      )
      .|.unwind(s"$groups4 AS $group5")
      .|.argument(candidateIds3.unbacktick, groups4.unbacktick)
      .aggregation(
        Map.empty,
        Map(
          candidateIds3.unbacktick -> compileEntityFilter(id(movie1.unbacktick.toVar), "moviePlots"),
          groups4.unbacktick -> collect(mapOf(
            movie1.unbacktick -> movie1.unbacktick.toVar,
            rows6.unbacktick -> rows6.unbacktick.toVar
          ))
        )
      )
      .aggregation(
        Map(movie1.unbacktick -> movie1.unbacktick.toVar),
        Map(
          rows6.unbacktick -> collect(mapOf(
            director0.unbacktick -> director0.unbacktick.toVar,
            movie1.unbacktick -> movie1.unbacktick.toVar
          ))
        )
      )
      .filter(s"$movie1:Movie")
      .expandAll(s"($director0)-[:DIRECTED]->($movie1)")
      .nodeByLabelScan(director0, "Person")
      .build()
  }

  test("query string supplied as a parameter") {
    val planner = plannerBuilder()
      .enableDeduplicateNames(false)
      .build()

    val query =
      """MATCH (director:Person)-[:DIRECTED]->(movie:Movie)
        |  SEARCH movie IN (
        |    FULLTEXT INDEX moviePlots
        |    FOR $queryString
        |    LIMIT 10
        |  )
        |RETURN movie.title AS title""".stripMargin

    val director0 = "inner_director".at(0)
    val movie1 = "inner_movie".at(1)
    val movie2 = "movie".at(2)
    val candidateIds3 = "candidateIds".at(3)
    val groups4 = "groups".at(4)
    val group5 = "group".at(5)
    val rows6 = "rows".at(6)
    val record7 = "record".at(7)

    val plan = planner.plan(CypherVersion.Cypher25, query).stripProduceResults
    plan shouldEqual planner.subPlanBuilder()
      .projection("movie.title AS title")
      .projection(s"$record7.$director0 AS director", s"$record7.$movie1 AS movie")
      .unwind(s"$group5.$rows6 AS $record7")
      .apply()
      .|.valueHashJoin(s"$group5.$movie1 = $movie2")
      .|.|.nodeFulltextIndexSearch(
        node = movie2.unbacktick,
        labelNames = Seq("Movie"),
        properties = moviePlotsProperties,
        indexName = "moviePlots",
        queryString = "$queryString",
        limit = "10",
        entityFilter = preparedEntityFilter(candidateIds3.unbacktick.toVar),
        argumentIds = Set(candidateIds3.unbacktick, groups4.unbacktick)
      )
      .|.unwind(s"$groups4 AS $group5")
      .|.argument(candidateIds3.unbacktick, groups4.unbacktick)
      .aggregation(
        Map.empty,
        Map(
          candidateIds3.unbacktick -> compileEntityFilter(id(movie1.unbacktick.toVar), "moviePlots"),
          groups4.unbacktick -> collect(mapOf(
            movie1.unbacktick -> movie1.unbacktick.toVar,
            rows6.unbacktick -> rows6.unbacktick.toVar
          ))
        )
      )
      .aggregation(
        Map(movie1.unbacktick -> movie1.unbacktick.toVar),
        Map(
          rows6.unbacktick -> collect(mapOf(
            director0.unbacktick -> director0.unbacktick.toVar,
            movie1.unbacktick -> movie1.unbacktick.toVar
          ))
        )
      )
      .filter(s"$movie1:Movie")
      .expandAll(s"($director0)-[:DIRECTED]->($movie1)")
      .nodeByLabelScan(director0, "Person")
      .build()
  }

  test("relationship search with SKIP and WITH ANALYZER") {
    val planner = plannerBuilder()
      .enableDeduplicateNames(false)
      .build()

    val query =
      """MATCH (actor:Person)-[r:ACTS_IN]->(movie:Movie)
        |  WHERE actor.born > 1950
        |  SEARCH r IN (
        |    FULLTEXT INDEX actsInScript
        |    FOR 'magic genie' WITH ANALYZER 'english'
        |    SKIP 5
        |    LIMIT 10
        |  )
        |RETURN actor.name AS name, movie.title AS title""".stripMargin

    val actor0 = "inner_actor".at(0)
    val movie1 = "inner_movie".at(1)
    val r2 = "inner_r".at(2)
    val r3 = "r".at(3)
    val candidateIds4 = "candidateIds".at(4)
    val groups5 = "groups".at(5)
    val group6 = "group".at(6)
    val rows7 = "rows".at(7)
    val record8 = "record".at(8)

    val plan = planner.plan(CypherVersion.Cypher25, query).stripProduceResults
    plan shouldEqual planner.subPlanBuilder()
      .projection("actor.name AS name", "movie.title AS title")
      .projection(s"$record8.$actor0 AS actor", s"$record8.$movie1 AS movie", s"$record8.$r2 AS r")
      .unwind(s"$group6.$rows7 AS $record8")
      .apply()
      .|.valueHashJoin(s"$group6.$r2 = $r3")
      .|.|.relationshipFulltextIndexSearch(
        pattern = s"()-[$r3]->()",
        typeNames = Seq("ACTS_IN"),
        properties = actsInScriptProperties,
        indexName = "actsInScript",
        queryString = "'magic genie'",
        limit = "10",
        analyzer = Some("'english'"),
        skip = Some("5"),
        entityFilter = preparedEntityFilter(candidateIds4.unbacktick.toVar),
        argumentIds = Set(candidateIds4.unbacktick, groups5.unbacktick)
      )
      .|.unwind(s"$groups5 AS $group6")
      .|.argument(candidateIds4.unbacktick, groups5.unbacktick)
      .aggregation(
        Map.empty,
        Map(
          candidateIds4.unbacktick -> compileEntityFilter(id(r2.unbacktick.toVar), "actsInScript"),
          groups5.unbacktick -> collect(mapOf(
            r2.unbacktick -> r2.unbacktick.toVar,
            rows7.unbacktick -> rows7.unbacktick.toVar
          ))
        )
      )
      .aggregation(
        Map(r2.unbacktick -> r2.unbacktick.toVar),
        Map(rows7.unbacktick -> collect(mapOf(
          actor0.unbacktick -> actor0.unbacktick.toVar,
          movie1.unbacktick -> movie1.unbacktick.toVar,
          r2.unbacktick -> r2.unbacktick.toVar
        )))
      )
      .filter(s"$movie1:Movie")
      .expandAll(s"($actor0)-[$r2:ACTS_IN]->($movie1)")
      .filter(s"$actor0.born > 1950")
      .nodeByLabelScan(actor0, "Person")
      .build()
  }
}

abstract class FulltextSearchPlanningIntegrationTestBase extends CypherPlannerTestSuite
    with LogicalPlanningIntegrationTestSupport
    with LogicalPlanConstructionTestSupport
    with LogicalPlanningAttributesTestSupport {

  protected def movieLabelCardinality: Double = 80.0

  override protected def plannerBuilder(): StatisticsBackedLogicalPlanningConfigurationBuilder =
    super.plannerBuilder()
      .setAllNodesCardinality(120)
      .setLabelCardinality("Movie", movieLabelCardinality)
      .setLabelCardinality("Actor", 40)
      .setLabelCardinality("Person", 10)
      .setLabelCardinality("Director", 5)
      .setRelationshipCardinality("()-[]->()", 100)
      .setRelationshipCardinality("()-[:ACTS_IN]->()", 50)
      .setRelationshipCardinality("(:Person)-[:ACTS_IN]->(:Movie)", 50)
      .setRelationshipCardinality("(:Person)-[:ACTS_IN]->()", 50)
      .setRelationshipCardinality("()-[:ACTS_IN]->(:Movie)", 50)
      .setRelationshipCardinality("()-[:CONTRIBUTED]->()", 8)
      .setRelationshipCardinality("()-[:CONTRIBUTED]->(:Movie)", 7)
      .setRelationshipCardinality("(:Movie)-[]->()", 20)
      .setRelationshipCardinality("()-[:DIRECTED]->()", 20)
      .setRelationshipCardinality("(:Person)-[:DIRECTED]->()", 20)
      .setRelationshipCardinality("()-[:DIRECTED]->(:Movie)", 20)
      .setRelationshipCardinality("(:Person)-[:DIRECTED]->(:Movie)", 20)
      .addNodeFulltextIndex("moviePlots", Seq("Movie"), Seq("title", "plot"))
      .addNodeFulltextIndex("movieOrDirectorInfo", Seq("Movie", "Director"), Seq("info"))
      .addNodeIndex("Movie", List("title"), 1.0, 1.0 / 120.0, isUnique = true)
      .addRelationshipFulltextIndex("actsInScript", Seq("ACTS_IN"), Seq("script", "notes"))
      .addRelationshipFulltextIndex("contributed", Seq("CONTRIBUTED"), Seq("summary"))
      .addRelationshipFulltextIndex("actsOrContributedInScript", Seq("ACTS_IN", "CONTRIBUTED"), Seq("script"))

  protected val moviePlotsProperties: Seq[String] = Seq("title", "plot")
  protected val actsInScriptProperties: Seq[String] = Seq("script", "notes")
  protected val actsOrContributedInScriptProperties: Seq[String] = Seq("script")

  test(
    "plan node fulltext index search with a literal query string"
  ) {
    val planner = plannerBuilder().build()

    val query =
      """MATCH (movie:Movie)
        |  SEARCH movie IN (
        |    FULLTEXT INDEX moviePlots
        |    FOR 'magic genie'
        |    LIMIT 10
        |  )
        |RETURN movie.plot""".stripMargin

    val plan = planner.plan(CypherVersion.Cypher25, query)

    plan shouldEqual
      planner.planBuilder()
        .produceResults("`movie.plot`")
        .projection("movie.plot AS `movie.plot`")
        .nodeFulltextIndexSearch(
          node = "movie",
          labelNames = Seq("Movie"),
          properties = moviePlotsProperties,
          indexName = "moviePlots",
          queryString = "'magic genie'",
          limit = "10",
          argumentIds = Set(),
          getValueFromIndex = _ => DoNotGetValue
        )
        .build()
  }

  test("plan node fulltext index search with a parameter query string") {
    val planner = plannerBuilder().build()

    val query =
      """MATCH (movie:Movie)
        |  SEARCH movie IN (
        |    FULLTEXT INDEX moviePlots
        |    FOR $query
        |    LIMIT 10
        |  )
        |RETURN movie.plot""".stripMargin

    val plan = planner.plan(CypherVersion.Cypher25, query)

    plan shouldEqual
      planner.planBuilder()
        .produceResults("`movie.plot`")
        .projection("movie.plot AS `movie.plot`")
        .nodeFulltextIndexSearch(
          node = "movie",
          labelNames = Seq("Movie"),
          properties = moviePlotsProperties,
          indexName = "moviePlots",
          queryString = "$query",
          limit = "10",
          argumentIds = Set()
        )
        .build()
  }

  test("plan node fulltext index search with a query string referencing a previously bound variable") {
    val planner = plannerBuilder()
      .setLabelCardinality("Person", 120)
      .build()

    val query =
      """MATCH (person:Person)
        |MATCH (movie:Movie)
        |  SEARCH movie IN (
        |    FULLTEXT INDEX moviePlots
        |    FOR person.bio
        |    LIMIT 10
        |  )
        |RETURN movie, person""".stripMargin

    val plan = planner.plan(CypherVersion.Cypher25, query)

    plan shouldEqual
      planner.planBuilder()
        .produceResults("movie", "person")
        .apply()
        .|.nodeFulltextIndexSearch(
          node = "movie",
          labelNames = Seq("Movie"),
          properties = moviePlotsProperties,
          indexName = "moviePlots",
          queryString = "person.bio",
          limit = "10",
          argumentIds = Set("person")
        )
        .nodeByLabelScan("person", "Person")
        .build()
  }

  test("plan node fulltext index search with SKIP") {
    val planner = plannerBuilder().build()

    val query =
      """MATCH (movie:Movie)
        |  SEARCH movie IN (
        |    FULLTEXT INDEX moviePlots
        |    FOR 'magic genie'
        |    SKIP 5
        |    LIMIT 10
        |  )
        |RETURN movie.plot""".stripMargin

    val plan = planner.plan(CypherVersion.Cypher25, query)

    plan shouldEqual
      planner.planBuilder()
        .produceResults("`movie.plot`")
        .projection("movie.plot AS `movie.plot`")
        .nodeFulltextIndexSearch(
          node = "movie",
          labelNames = Seq("Movie"),
          properties = moviePlotsProperties,
          indexName = "moviePlots",
          queryString = "'magic genie'",
          limit = "10",
          skip = Some("5"),
          argumentIds = Set()
        )
        .build()
  }

  test("plan node fulltext index search with WITH ANALYZER") {
    val planner = plannerBuilder().build()

    val query =
      """MATCH (movie:Movie)
        |  SEARCH movie IN (
        |    FULLTEXT INDEX moviePlots
        |    FOR 'magic genie' WITH ANALYZER 'english'
        |    LIMIT 10
        |  )
        |RETURN movie.plot""".stripMargin

    val plan = planner.plan(CypherVersion.Cypher25, query)

    plan shouldEqual
      planner.planBuilder()
        .produceResults("`movie.plot`")
        .projection("movie.plot AS `movie.plot`")
        .nodeFulltextIndexSearch(
          node = "movie",
          labelNames = Seq("Movie"),
          properties = moviePlotsProperties,
          indexName = "moviePlots",
          queryString = "'magic genie'",
          limit = "10",
          analyzer = Some("'english'"),
          argumentIds = Set()
        )
        .build()
  }

  test("plan node fulltext index search projecting the score variable") {
    val planner = plannerBuilder().build()

    val query =
      """MATCH (movie:Movie)
        |  SEARCH movie IN (
        |    FULLTEXT INDEX moviePlots
        |    FOR 'magic genie'
        |    LIMIT 10
        |  ) SCORE AS relevance
        |RETURN movie, relevance""".stripMargin

    val plan = planner.plan(CypherVersion.Cypher25, query)

    plan shouldEqual
      planner.planBuilder()
        .produceResults("movie", "relevance")
        .nodeFulltextIndexSearch(
          node = "movie",
          labelNames = Seq("Movie"),
          properties = moviePlotsProperties,
          indexName = "moviePlots",
          queryString = "'magic genie'",
          limit = "10",
          score = "relevance",
          argumentIds = Set()
        )
        .build()
  }

  test("plan directed relationship fulltext index search") {
    val planner = plannerBuilder().build()

    val query =
      """MATCH ()-[r]->()
        |  SEARCH r IN (
        |    FULLTEXT INDEX actsInScript
        |    FOR 'thrilling chase'
        |    LIMIT 10
        |  )
        |RETURN r.script""".stripMargin

    val plan = planner.plan(CypherVersion.Cypher25, query)

    plan shouldEqual
      planner.planBuilder()
        .produceResults("`r.script`")
        .projection("r.script AS `r.script`")
        .relationshipFulltextIndexSearch(
          pattern = "()-[r]->()",
          typeNames = Seq("ACTS_IN"),
          properties = actsInScriptProperties,
          indexName = "actsInScript",
          queryString = "'thrilling chase'",
          limit = "10",
          getValueFromIndex = _ => DoNotGetValue
        )
        .build()
  }

  test("plan undirected relationship fulltext index search") {
    val planner = plannerBuilder().build()

    val query =
      """MATCH ()-[c]-()
        |  SEARCH c IN (
        |    FULLTEXT INDEX contributed
        |    FOR 'screenplay notes'
        |    LIMIT 10
        |  )
        |RETURN c.summary""".stripMargin

    val plan = planner.plan(CypherVersion.Cypher25, query)

    plan shouldEqual
      planner.planBuilder()
        .produceResults("`c.summary`")
        .projection("c.summary AS `c.summary`")
        .relationshipFulltextIndexSearch(
          pattern = "()-[c]-()",
          typeNames = Seq("CONTRIBUTED"),
          properties = Seq("summary"),
          indexName = "contributed",
          queryString = "'screenplay notes'",
          limit = "10"
        )
        .build()
  }

  test("plan relationship fulltext index search using a multi-type index") {
    val planner = plannerBuilder().build()

    val query =
      """MATCH ()-[r]->()
        |  SEARCH r IN (
        |    FULLTEXT INDEX actsOrContributedInScript
        |    FOR 'thrilling chase'
        |    LIMIT 10
        |  )
        |RETURN r.script""".stripMargin

    val plan = planner.plan(CypherVersion.Cypher25, query)

    plan shouldEqual
      planner.planBuilder()
        .produceResults("`r.script`")
        .projection("r.script AS `r.script`")
        .relationshipFulltextIndexSearch(
          pattern = "()-[r]->()",
          typeNames = Seq("ACTS_IN", "CONTRIBUTED"),
          properties = actsOrContributedInScriptProperties,
          indexName = "actsOrContributedInScript",
          queryString = "'thrilling chase'",
          limit = "10"
        )
        .build()
  }

  test("residual predicates land in a Filter while the single-label predicate is implicitly solved by the leaf") {
    val planner = plannerBuilder().build()

    val query =
      """MATCH (movie:Movie) WHERE movie.title = 'Inception'
        |  SEARCH movie IN (
        |    FULLTEXT INDEX moviePlots
        |    FOR 'magic genie'
        |    LIMIT 10
        |  )
        |RETURN movie.plot""".stripMargin

    val plan = planner.plan(CypherVersion.Cypher25, query)

    plan shouldEqual
      planner.planBuilder()
        .produceResults("`movie.plot`")
        .projection("movie.plot AS `movie.plot`")
        .filter("movie.title = 'Inception'")
        .nodeFulltextIndexSearch(
          node = "movie",
          labelNames = Seq("Movie"),
          properties = moviePlotsProperties,
          indexName = "moviePlots",
          queryString = "'magic genie'",
          limit = "10",
          argumentIds = Set()
        )
        .build()
  }

  test("plan node fulltext index search using a multi-label index and filter on the specified label") {
    val planner = plannerBuilder().build()

    val query =
      """MATCH (movie:Movie) WHERE movie.info IS NOT NULL
        |  SEARCH movie IN (
        |    FULLTEXT INDEX movieOrDirectorInfo
        |    FOR 'magic genie'
        |    LIMIT 10
        |  )
        |RETURN movie.info""".stripMargin

    val plan = planner.plan(CypherVersion.Cypher25, query)

    plan shouldEqual
      planner.planBuilder()
        .produceResults("`movie.info`")
        .projection("movie.info AS `movie.info`")
        .filter("movie:Movie") // by contrast, info IS NOT NULL is implicitly solved as it's the index's only property
        .nodeFulltextIndexSearch(
          node = "movie",
          labelNames = Seq("Movie", "Director"),
          properties = Seq("info"),
          indexName = "movieOrDirectorInfo",
          queryString = "'magic genie'",
          limit = "10",
          argumentIds = Set()
        )
        .build()
  }

  test("multi-property node index leaves IS NOT NULL on an indexed property to a Filter") {
    val planner = plannerBuilder().build()

    val query =
      """MATCH (movie:Movie) WHERE movie.title IS NOT NULL
        |  SEARCH movie IN (
        |    FULLTEXT INDEX moviePlots
        |    FOR 'magic genie'
        |    LIMIT 10
        |  )
        |RETURN movie.title""".stripMargin

    val plan = planner.plan(CypherVersion.Cypher25, query)

    plan shouldEqual
      planner.planBuilder()
        .produceResults("`movie.title`")
        .projection("cacheN[movie.title] AS `movie.title`")
        // The match could have come from plot alone, so title IS NOT NULL is not implied by the index.
        .filter("cacheNFromStore[movie.title] IS NOT NULL")
        .nodeFulltextIndexSearch(
          node = "movie",
          labelNames = Seq("Movie"),
          properties = moviePlotsProperties,
          indexName = "moviePlots",
          queryString = "'magic genie'",
          limit = "10",
          argumentIds = Set()
        )
        .build()
  }

  test("single-property relationship index implicitly solves IS NOT NULL on the indexed property") {
    val planner = plannerBuilder().build()

    val query =
      """MATCH ()-[c:CONTRIBUTED]->() WHERE c.summary IS NOT NULL
        |  SEARCH c IN (
        |    FULLTEXT INDEX contributed
        |    FOR 'screenplay notes'
        |    LIMIT 10
        |  )
        |RETURN c.summary""".stripMargin

    val plan = planner.plan(CypherVersion.Cypher25, query)

    plan shouldEqual
      planner.planBuilder()
        .produceResults("`c.summary`")
        .projection("c.summary AS `c.summary`")
        .relationshipFulltextIndexSearch(
          pattern = "()-[c:CONTRIBUTED]->()",
          typeNames = Seq("CONTRIBUTED"),
          properties = Seq("summary"),
          indexName = "contributed",
          queryString = "'screenplay notes'",
          limit = "10"
        )
        .build()
  }

  test("multi-property relationship index leaves IS NOT NULL on an indexed property to a Filter") {
    val planner = plannerBuilder().build()

    val query =
      """MATCH ()-[r:ACTS_IN]->() WHERE r.script IS NOT NULL
        |  SEARCH r IN (
        |    FULLTEXT INDEX actsInScript
        |    FOR 'thrilling chase'
        |    LIMIT 10
        |  )
        |RETURN r.script""".stripMargin

    val plan = planner.plan(CypherVersion.Cypher25, query)

    plan shouldEqual
      planner.planBuilder()
        .produceResults("`r.script`")
        .projection("cacheR[r.script] AS `r.script`")
        // The match could have come from notes alone, so script IS NOT NULL is not implied by the index.
        .filter("cacheRFromStore[r.script] IS NOT NULL")
        .relationshipFulltextIndexSearch(
          pattern = "()-[r:ACTS_IN]->()",
          typeNames = Seq("ACTS_IN"),
          properties = actsInScriptProperties,
          indexName = "actsInScript",
          queryString = "'thrilling chase'",
          limit = "10"
        )
        .build()
  }

  test("plan relationship fulltext index search using a multi-type index and filter on the specified type") {
    val planner = plannerBuilder().build()

    val query =
      """MATCH ()-[r:ACTS_IN]->() WHERE r.script IS NOT NULL
        |  SEARCH r IN (
        |    FULLTEXT INDEX actsOrContributedInScript
        |    FOR 'thrilling chase'
        |    LIMIT 10
        |  )
        |RETURN r.script""".stripMargin

    val plan = planner.plan(CypherVersion.Cypher25, query)

    plan shouldEqual
      planner.planBuilder()
        .produceResults("`r.script`")
        .projection("r.script AS `r.script`")
        .filter("r:ACTS_IN") // by contrast, script IS NOT NULL is implicitly solved as it's the index's only property
        .relationshipFulltextIndexSearch(
          pattern = "()-[r]->()",
          typeNames = Seq("ACTS_IN", "CONTRIBUTED"),
          properties = actsOrContributedInScriptProperties,
          indexName = "actsOrContributedInScript",
          queryString = "'thrilling chase'",
          limit = "10"
        )
        .build()
  }

  test("a type predicate allowing every type the multi-type index covers needs no Filter") {
    val planner = plannerBuilder().build()

    val query =
      """MATCH ()-[r]->() WHERE r:ACTS_IN OR r:CONTRIBUTED
        |  SEARCH r IN (
        |    FULLTEXT INDEX actsOrContributedInScript
        |    FOR 'thrilling chase'
        |    LIMIT 10
        |  )
        |RETURN r.script""".stripMargin

    val plan = planner.plan(CypherVersion.Cypher25, query)

    plan shouldEqual
      planner.planBuilder()
        .produceResults("`r.script`")
        .projection("r.script AS `r.script`")
        .relationshipFulltextIndexSearch(
          pattern = "()-[r]->()",
          typeNames = Seq("ACTS_IN", "CONTRIBUTED"),
          properties = actsOrContributedInScriptProperties,
          indexName = "actsOrContributedInScript",
          queryString = "'thrilling chase'",
          limit = "10"
        )
        .build()
  }

  test("plan relationship fulltext index search using a multi-property index and read both properties from the store") {
    val planner = plannerBuilder().build()

    val query =
      """MATCH ()-[r]->()
        |  SEARCH r IN (
        |    FULLTEXT INDEX actsInScript
        |    FOR 'thrilling chase'
        |    LIMIT 10
        |  )
        |RETURN r.script, r.notes""".stripMargin

    val plan = planner.plan(CypherVersion.Cypher25, query)

    plan shouldEqual
      planner.planBuilder()
        .produceResults("`r.script`", "`r.notes`")
        .projection("cacheR[r.script] AS `r.script`", "cacheR[r.notes] AS `r.notes`")
        .cacheProperties("cacheRFromStore[r.script]", "cacheRFromStore[r.notes]")
        .relationshipFulltextIndexSearch(
          pattern = "()-[r]->()",
          typeNames = Seq("ACTS_IN"),
          properties = actsInScriptProperties,
          indexName = "actsInScript",
          queryString = "'thrilling chase'",
          limit = "10"
        )
        .build()
  }

  test("should fail with an index-not-found error when the fulltext index does not exist") {
    val planner = plannerBuilder().build()

    val query =
      """MATCH (movie:Movie)
        |  SEARCH movie IN (
        |    FULLTEXT INDEX doesNotExist
        |    FOR 'magic genie'
        |    LIMIT 10
        |  )
        |RETURN movie""".stripMargin

    val caughtException = intercept[IndexSearchException] {
      planner.plan(CypherVersion.Cypher25, query)
    }
    caughtException.gqlStatus() should be("22N69")
  }

  test("should fail with a wrong-index-type error when the name refers to a vector index") {
    val planner =
      plannerBuilder()
        .addNodeVectorIndex("movieEmbeddings", Seq("Movie"), "embedding")
        .build()

    val query =
      """MATCH (movie:Movie)
        |  SEARCH movie IN (
        |    FULLTEXT INDEX movieEmbeddings
        |    FOR 'magic genie'
        |    LIMIT 10
        |  )
        |RETURN movie""".stripMargin

    val caughtException = intercept[InvalidArgumentException] {
      planner.plan(CypherVersion.Cypher25, query)
    }
    caughtException.gqlStatus() should be("22NCG")
  }

  test("should fail with a wrong-binding-variable-type error when a relationship is searched against a node index") {
    val planner = plannerBuilder().build()

    val query =
      """MATCH ()-[r:ACTS_IN]->()
        |  SEARCH r IN (
        |    FULLTEXT INDEX moviePlots
        |    FOR 'magic genie'
        |    LIMIT 10
        |  )
        |RETURN r""".stripMargin

    val caughtException = intercept[IndexSearchException] {
      planner.plan(CypherVersion.Cypher25, query)
    }
    caughtException.gqlStatus() should be("22G03")
    caughtException.legacyMessage() should be(
      "22N01: Expected the value `r` to be of type NODE, but was of type RELATIONSHIP."
    )
  }

  test("should fail with an index-in-populating-state error when the fulltext index is populating") {
    val planner =
      plannerBuilder()
        .addNodeFulltextIndex("populatingMoviePlots", Seq("Movie"), Seq("title", "plot"))
        .addPopulatingIndex("populatingMoviePlots")
        .build()

    val query =
      """MATCH (movie:Movie)
        |  SEARCH movie IN (
        |    FULLTEXT INDEX populatingMoviePlots
        |    FOR 'magic genie'
        |    LIMIT 10
        |  )
        |RETURN movie""".stripMargin

    val caughtException = intercept[IndexSearchException] {
      planner.plan(CypherVersion.Cypher25, query)
    }
    caughtException.gqlStatus() should be("51N63")
    caughtException.legacyMessage() should be(
      "51N63: Index `populatingMoviePlots` is not ready yet. Wait until it finishes populating and retry the transaction."
    )
  }

  test("the fulltext leaf is the only leaf candidate for the search component while other query parts plan normally") {
    val planner = plannerBuilder().build()

    val query =
      """MATCH (movie:Movie)
        |  SEARCH movie IN (
        |    FULLTEXT INDEX moviePlots
        |    FOR 'magic genie'
        |    LIMIT 10
        |  )
        |MATCH (person:Person)
        |RETURN movie, person""".stripMargin

    val (plan, costComparisonCandidates) = planner.planAndRecordCostComparisonCandidates(CypherVersion.Cypher25, query)

    plan shouldEqual planner.planBuilder()
      .produceResults("movie", "person")
      .apply()
      .|.nodeByLabelScan("person", "Person", IndexOrderNone, "movie")
      .nodeFulltextIndexSearch(
        node = "movie",
        labelNames = Seq("Movie"),
        properties = Seq("title", "plot"),
        indexName = "moviePlots",
        queryString = "'magic genie'",
        limit = "10",
        analyzer = None,
        skip = None,
        argumentIds = Set(),
        getValueFromIndex = Map("title" -> DoNotGetValue, "plot" -> DoNotGetValue)
      )
      .build()

    // The fulltext leaf is the only candidate for the search component, while the other query parts plan normally.
    costComparisonCandidates.foreach { candidate =>
      candidate.availableSymbols match {
        case s if s == Set(v"movie")  => candidate shouldBe a[NodeFulltextIndexSearch]
        case s if s == Set(v"person") => candidate shouldBe a[NodeByLabelScan]
        case _                        =>
      }
    }
  }

  test("plan node fulltext index search with a previously bound node variable") {
    val planner = plannerBuilder()
      .enableDeduplicateNames(false)
      .build()

    val query =
      """MATCH (movie:Movie)
        |WITH movie
        |SKIP 0
        |MATCH (movie)
        |  SEARCH movie IN (
        |    FULLTEXT INDEX moviePlots
        |    FOR 'magic genie'
        |    LIMIT 10
        |  )
        |RETURN movie.plot""".stripMargin

    val planState = planner.planState(CypherVersion.Cypher25, query)

    planState.logicalPlan shouldEqual
      planner.planBuilder()
        .produceResults("`movie.plot`")
        .projection("movie.plot AS `movie.plot`")
        .filter(equals(v"  movie@0", v"movie"), assertIsNode("movie"))
        .apply()
        .|.nodeFulltextIndexSearch(
          node = "  movie@0",
          labelNames = Seq("Movie"),
          properties = moviePlotsProperties,
          indexName = "moviePlots",
          queryString = "'magic genie'",
          limit = "10",
          argumentIds = Set("movie")
        )
        .skip(0)
        .nodeByLabelScan("movie", "Movie")
        .build()

    val selections = planState.logicalPlan.folder.findAllByClass[Selection]
    selections should not be empty
    selections.foreach { s =>
      withClue(s"labelAndRelTypeInfos should be defined for Selection with id ${s.id}:") {
        planState.planningAttributes.labelAndRelTypeInfos.get(s.id).get.labelInfo.get(v"movie") should contain(
          Set(labelName("Movie"))
        )
      }
    }
  }

  test("plan relationship fulltext index search with a previously bound relationship and a hidden type selection") {
    val planner = plannerBuilder()
      .enableDeduplicateNames(false)
      .build()

    val query =
      """MATCH ()-[r:ACTS_IN]->()
        |WITH r
        |MATCH ()-[r:ACTS_IN]->()
        |  SEARCH r IN (
        |    FULLTEXT INDEX actsOrContributedInScript
        |    FOR 'thrilling chase'
        |    LIMIT 10
        |  )
        |RETURN r.script""".stripMargin

    val plan = planner.plan(CypherVersion.Cypher25, query)

    plan shouldEqual
      planner.planBuilder()
        .produceResults("`r.script`")
        .projection("r.script AS `r.script`")
        .filter("`  r@0` = r", "r:ACTS_IN")
        .apply()
        .|.relationshipFulltextIndexSearch(
          pattern = "()-[`  r@0`]->()",
          typeNames = Seq("ACTS_IN", "CONTRIBUTED"),
          properties = actsOrContributedInScriptProperties,
          indexName = "actsOrContributedInScript",
          queryString = "'thrilling chase'",
          limit = "10",
          argumentIds = Set("  UNNAMED0", "  UNNAMED1", "r")
        )
        .relationshipTypeScan("(`  UNNAMED0`)-[r:ACTS_IN]->(`  UNNAMED1`)")
        .build()
  }

  test("plan relationship fulltext index search with a previously bound relationship and no hidden type selection") {
    val planner = plannerBuilder()
      .enableDeduplicateNames(false)
      .build()

    val query =
      """MATCH ()-[r:ACTS_IN]->()
        |WITH r
        |MATCH ()-[r:ACTS_IN]->()
        |  SEARCH r IN (
        |    FULLTEXT INDEX actsInScript
        |    FOR 'thrilling chase'
        |    LIMIT 10
        |  )
        |RETURN r.script""".stripMargin

    val plan = planner.plan(CypherVersion.Cypher25, query)

    plan shouldEqual
      planner.planBuilder()
        .produceResults("`r.script`")
        .projection("r.script AS `r.script`")
        .filter("`  r@0` = r")
        .apply()
        .|.relationshipFulltextIndexSearch(
          pattern = "()-[`  r@0`]->()",
          typeNames = Seq("ACTS_IN"),
          properties = actsInScriptProperties,
          indexName = "actsInScript",
          queryString = "'thrilling chase'",
          limit = "10",
          argumentIds = Set("  UNNAMED0", "  UNNAMED1", "r")
        )
        .relationshipTypeScan("(`  UNNAMED0`)-[r:ACTS_IN]->(`  UNNAMED1`)")
        .build()
  }

  test("plan fulltext index search with OPTIONAL MATCH and DISTINCT score") {
    val planner = plannerBuilder().build()

    val query =
      """OPTIONAL MATCH (movie:Movie)
        |SEARCH movie IN (
        |  FULLTEXT INDEX moviePlots
        |  FOR $embedding
        |  LIMIT 10
        |) SCORE AS s
        |RETURN DISTINCT s""".stripMargin

    val plan = planner.plan(CypherVersion.Cypher25, query).stripProduceResults
    plan shouldEqual planner.subPlanBuilder()
      .distinct("s AS s")
      .optional()
      .nodeFulltextIndexSearch(
        node = "movie",
        labelNames = Seq("Movie"),
        properties = Seq("title", "plot"),
        indexName = "moviePlots",
        queryString = "$embedding",
        limit = "10",
        score = "s"
      )
      .build()
  }
}
