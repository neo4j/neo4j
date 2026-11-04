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
import org.neo4j.cypher.internal.ast.semantics.SemanticFeature.VectorSearchWithComplexPattern
import org.neo4j.cypher.internal.compiler.CypherPlannerTestSuite
import org.neo4j.cypher.internal.compiler.planner.AttributeComparisonStrategy
import org.neo4j.cypher.internal.compiler.planner.LogicalPlanConstructionTestSupport
import org.neo4j.cypher.internal.compiler.planner.LogicalPlanningAttributesTestSupport
import org.neo4j.cypher.internal.compiler.planner.LogicalPlanningIntegrationTestSupport
import org.neo4j.cypher.internal.compiler.planner.StatisticsBackedLogicalPlanningConfiguration
import org.neo4j.cypher.internal.compiler.planner.StatisticsBackedLogicalPlanningConfigurationBuilder
import org.neo4j.cypher.internal.expressions.Expression
import org.neo4j.cypher.internal.expressions.SemanticDirection.OUTGOING
import org.neo4j.cypher.internal.expressions.Variable
import org.neo4j.cypher.internal.ir.EagernessReason.Conflict
import org.neo4j.cypher.internal.ir.EagernessReason.ReadCreateConflict
import org.neo4j.cypher.internal.ir.EagernessReason.ReadDeleteConflict
import org.neo4j.cypher.internal.ir.EagernessReason.TypeReadSetConflict
import org.neo4j.cypher.internal.logical.builder.AbstractLogicalPlanBuilder.TrailParameters
import org.neo4j.cypher.internal.logical.builder.AbstractLogicalPlanBuilder.andsReorderable
import org.neo4j.cypher.internal.logical.builder.AbstractLogicalPlanBuilder.createNodeFull
import org.neo4j.cypher.internal.logical.builder.AbstractLogicalPlanBuilder.createRelationship
import org.neo4j.cypher.internal.logical.plans.AllQueryExpression
import org.neo4j.cypher.internal.logical.plans.DoNotGetValue
import org.neo4j.cypher.internal.logical.plans.ExistenceQueryExpression
import org.neo4j.cypher.internal.logical.plans.Expand.ExpandAll
import org.neo4j.cypher.internal.logical.plans.GetValue
import org.neo4j.cypher.internal.logical.plans.IndexOrderAscending
import org.neo4j.cypher.internal.logical.plans.IndexOrderNone
import org.neo4j.cypher.internal.logical.plans.NonExistenceQueryExpression
import org.neo4j.cypher.internal.logical.plans.QueryExpression
import org.neo4j.cypher.internal.logical.plans.Selection
import org.neo4j.cypher.internal.logical.plans.ordering.DefaultProvidedOrderFactory
import org.neo4j.cypher.internal.util.AnonymousVariableNameGenerator
import org.neo4j.cypher.internal.util.Selectivity
import org.neo4j.cypher.internal.util.UpperBound
import org.neo4j.cypher.internal.util.attribution.Id
import org.neo4j.cypher.internal.util.collection.immutable.ListSet
import org.neo4j.cypher.internal.util.symbols.CTAny
import org.neo4j.exceptions.IndexSearchException

class VectorSearchPlanningIntegrationTest
    extends VectorSearchPlanningIntegrationTestBase

class VectorSearchWithComplexPatternPlanningIntegrationTest
    extends VectorSearchWithComplexPatternPlanningIntegrationTestBase

abstract class VectorSearchPlanningIntegrationTestBase extends CypherPlannerTestSuite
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
      // node indexes
      .addNodeVectorIndex("moviePlots", Seq("Movie"), "plot", Seq("imdbRating", "releaseYear"))
      .addNodeVectorIndex("movieOrDirectorInfo", Seq("Movie", "Director"), "info")
      .addNodeIndex("Movie", List("title"), 1.0, 1.0 / 120.0, isUnique = true)
      // relationship indexes
      .addRelationshipVectorIndex("actsInScript", Seq("ACTS_IN"), "script", Seq("workingDays"))
      .addRelationshipVectorIndex("contributed", Seq("CONTRIBUTED"), "embedding")
      .addRelationshipVectorIndex("actsOrContributedInScript", Seq("ACTS_IN", "CONTRIBUTED"), "script")

  protected val moviePlotsProperties: Seq[String] = Seq("plot", "imdbRating", "releaseYear")
  protected val actsInScriptProperties: Seq[String] = Seq("script", "workingDays")

  test("plan node vector index search") {
    val planner = plannerBuilder().build()

    val query =
      """MATCH (movie:Movie) WHERE movie.plot IS NOT NULL
        |  SEARCH movie IN (
        |    VECTOR INDEX moviePlots
        |    FOR $embedding
        |    LIMIT 10
        |  )
        |RETURN movie.plot""".stripMargin

    val plan = planner.plan(CypherVersion.Cypher25, query)

    plan shouldEqual
      planner.planBuilder()
        .produceResults("`movie.plot`")
        .projection("movie.plot AS `movie.plot`")
        .nodeVectorIndexSearch(
          node = "movie",
          labelNames = Seq("Movie"),
          properties = moviePlotsProperties,
          indexName = "moviePlots",
          vector = "$embedding",
          limit = "10",
          argumentIds = Set()
        )
        .build()

    plannerBuilder()
      .withSetting(GraphDatabaseInternalSettings.use_match_filter_for_simple_patterns, Boolean.box(true))
      .build().plan(CypherVersion.Cypher25, query) shouldEqual plan
  }

  test("node vector index search must not claim an additional (filter) property value from the index") {
    val planner = plannerBuilder().build()

    val query =
      """MATCH (movie:Movie)
        |  SEARCH movie IN (
        |    VECTOR INDEX moviePlots
        |    FOR $embedding
        |    LIMIT 10
        |  )
        |RETURN movie.imdbRating""".stripMargin

    val plan = planner.plan(CypherVersion.Cypher25, query)

    plan shouldEqual
      planner.planBuilder()
        .produceResults("`movie.imdbRating`")
        .projection("movie.imdbRating AS `movie.imdbRating`")
        .nodeVectorIndexSearch(
          node = "movie",
          labelNames = Seq("Movie"),
          properties = moviePlotsProperties,
          indexName = "moviePlots",
          vector = "$embedding",
          limit = "10",
          argumentIds = Set(),
          getValueFromIndex = _ => DoNotGetValue
        )
        .build()
  }

  test("should plan vector index operator with all labels in the correct order") {
    val planner =
      plannerBuilder()
        // This hopefully mixes up the order of label ids
        .setLabelCardinality("C", 5)
        .setLabelCardinality("D", 5)
        .setLabelCardinality("E", 5)
        .setLabelCardinality("F", 5)
        .setLabelCardinality("G", 5)
        .setLabelCardinality("H", 5)
        .setLabelCardinality("I", 5)
        .setLabelCardinality("J", 5)
        .setLabelCardinality("A", 5)
        .setLabelCardinality("B", 5)
        .addNodeVectorIndex("lotsOfLabels", Seq("A", "B", "C", "D", "E", "F", "G", "H", "I", "J"), "prop")
        .build()

    val query =
      """MATCH (n)
        |  SEARCH n IN (
        |    VECTOR INDEX lotsOfLabels
        |    FOR $embedding
        |    LIMIT 10
        |  )
        |RETURN n.prop""".stripMargin

    planner.plan(CypherVersion.Cypher25, query) should equal(
      planner.planBuilder()
        .produceResults("`n.prop`")
        .projection("n.prop AS `n.prop`")
        .nodeVectorIndexSearch(
          node = "n",
          labelNames = Seq("A", "B", "C", "D", "E", "F", "G", "H", "I", "J"),
          properties = Seq("prop"),
          indexName = "lotsOfLabels",
          vector = "$embedding",
          limit = "10"
        )
        .build()
    )
  }

  test(
    "A plan using a node vector index search with multiple labels should provide all Labels and filter on the one specified."
  ) {
    val planner = plannerBuilder().build()

    val query =
      """MATCH (movie:Movie) WHERE movie.info IS NOT NULL
        |  SEARCH movie IN (
        |    VECTOR INDEX movieOrDirectorInfo
        |    FOR $embedding
        |    LIMIT 10
        |  )
        |RETURN movie.info""".stripMargin

    val plan = planner.plan(CypherVersion.Cypher25, query)

    plan shouldEqual
      planner.planBuilder()
        .produceResults("`movie.info`")
        .projection("movie.info AS `movie.info`")
        .filter(
          "movie:Movie"
        ) // This filter is important since we cannot infer that the index returns a node with the Movie Label.
        .nodeVectorIndexSearch(
          node = "movie",
          Seq("Movie", "Director"),
          Seq("info"),
          "movieOrDirectorInfo",
          vector = "$embedding",
          limit = "10",
          argumentIds = Set()
        )
        .build()
  }

  test("plan node vector index search as part of a longer path pattern") {
    val planner = plannerBuilder().build()

    val query =
      """MATCH (movie:Movie)-->()
        |  SEARCH movie IN (
        |    VECTOR INDEX moviePlots
        |    FOR $embedding
        |    LIMIT 10
        |  )
        |RETURN movie""".stripMargin

    val plan = planner.plan(CypherVersion.Cypher25, query)

    plan shouldEqual
      planner.planBuilder()
        .produceResults("movie")
        .expandAll("(movie)-[]->()")
        .nodeVectorIndexSearch(
          node = "movie",
          labelNames = Seq("Movie"),
          properties = moviePlotsProperties,
          indexName = "moviePlots",
          vector = "$embedding",
          limit = "10"
        )
        .build()
  }

  test("plan node vector index search taking the embedding as an argument") {
    val planner = plannerBuilder().build()

    val query =
      """WITH [1,2,3,4,5] AS embedding
        |MATCH (movie:Movie)
        |  SEARCH movie IN (
        |    VECTOR INDEX moviePlots
        |    FOR embedding
        |    LIMIT 10
        |  )
        |RETURN movie""".stripMargin

    val plan = planner.plan(CypherVersion.Cypher25, query)

    plan shouldEqual
      planner.planBuilder()
        .produceResults("movie")
        .apply()
        .|.nodeVectorIndexSearch(
          node = "movie",
          labelNames = Seq("Movie"),
          properties = moviePlotsProperties,
          indexName = "moviePlots",
          vector = "embedding",
          limit = "10",
          argumentIds = Set("embedding")
        )
        .projection("[1, 2, 3, 4, 5] AS embedding")
        .argument()
        .build()
  }

  test("plan node vector index search where the embedding contains a collect sub-query") {
    val planner = plannerBuilder().build()

    val query =
      """MATCH (movie:Movie)
        |  SEARCH movie IN (
        |    VECTOR INDEX moviePlots
        |    FOR COLLECT { MATCH (m:Movie) RETURN m.releaseYear ORDER BY m.releaseYear }
        |    LIMIT 10
        |  )
        |RETURN movie""".stripMargin

    val plan = planner.plan(CypherVersion.Cypher25, query)

    plan shouldEqual
      planner.planBuilder()
        .produceResults("movie")
        .apply()
        .|.nodeVectorIndexSearch(
          node = "movie",
          labelNames = Seq("Movie"),
          properties = moviePlotsProperties,
          indexName = "moviePlots",
          vector = "anon_0",
          limit = "10",
          argumentIds = Set("anon_0")
        )
        .rollUpApply("anon_0", "m.releaseYear")
        .|.sort("`m.releaseYear` ASC")
        .|.projection("m.releaseYear AS `m.releaseYear`")
        .|.nodeByLabelScan("m", "Movie")
        .argument()
        .build()
  }

  test("plan node vector index search, taking limit as an argument") {
    val planner = plannerBuilder().build()

    val query =
      """MATCH (movie:Movie)
        |  SEARCH movie IN (
        |    VECTOR INDEX moviePlots
        |    FOR $embedding
        |    LIMIT $limit
        |  )
        |RETURN movie""".stripMargin

    val plan = planner.plan(CypherVersion.Cypher25, query)

    plan shouldEqual
      planner.planBuilder()
        .produceResults("movie")
        .nodeVectorIndexSearch(
          node = "movie",
          labelNames = Seq("Movie"),
          properties = moviePlotsProperties,
          indexName = "moviePlots",
          vector = "$embedding",
          limit = "$limit"
        )
        .build()
  }

  test("plan node vector index search projecting the score variable") {
    val planner = plannerBuilder().build()

    val query =
      """MATCH (movie:Movie)
        |  SEARCH movie IN (
        |    VECTOR INDEX moviePlots
        |    FOR $embedding
        |    LIMIT 10
        |  ) SCORE as similarity
        |RETURN movie, similarity""".stripMargin

    val plan = planner.plan(CypherVersion.Cypher25, query)

    plan shouldEqual
      planner.planBuilder()
        .produceResults("movie", "similarity")
        .nodeVectorIndexSearch(
          node = "movie",
          labelNames = Seq("Movie"),
          properties = moviePlotsProperties,
          indexName = "moviePlots",
          vector = "$embedding",
          limit = "10",
          score = "similarity",
          argumentIds = Set()
        )
        .build()
  }

  test("should plan score filter in a query with multiple MATCH clauses") {
    val planner = plannerBuilder().build()

    val query =
      """MATCH (movie:Movie)
        |  SEARCH movie IN (
        |    VECTOR INDEX moviePlots
        |    FOR $embedding
        |    LIMIT 10
        |  ) SCORE AS similarity
        |WHERE similarity > 0.8
        |MATCH (node)
        |RETURN movie.plot, similarity, node""".stripMargin

    val plan = planner.plan(CypherVersion.Cypher25, query)
    plan shouldEqual planner.planBuilder()
      .produceResults("`movie.plot`", "similarity", "node")
      .projection("cacheN[movie.plot] AS `movie.plot`")
      .apply()
      .|.allNodeScan("node", "movie", "similarity")
      .cacheProperties("cacheNFromStore[movie.plot]")
      .filter("similarity > 0.8")
      .nodeVectorIndexSearch(
        node = "movie",
        labelNames = Seq("Movie"),
        properties = Seq("plot", "imdbRating", "releaseYear"),
        indexName = "moviePlots",
        vector = "$embedding",
        limit = "10",
        score = "similarity",
        argumentIds = Set()
      )
      .build()
  }

  // TODO: see Example SQ2 in CIP-224
  //  See PLAN-3087
  ignore("plan node vector index search, where the embedding refers to the binding variable") {
    val planner = plannerBuilder()
      .enableDeduplicateNames(false)
      .build()

    val query =
      """MATCH (movie)
        |  SEARCH movie IN (
        |    VECTOR INDEX moviePlots
        |    FOR movie.titleEmbedding
        |    LIMIT 10
        |  )
        |  WHERE movie.title IN $titles
        |RETURN movie""".stripMargin

    val plan = planner.plan(CypherVersion.Cypher25, query)
    plan shouldEqual
      planner.planBuilder()
        .produceResults("movie")
        .filter("`  movie@0` = movie")
        .apply()
        .|.nodeVectorIndexSearch(
          node = "  movie@0",
          labelNames = Seq("Movie"),
          properties = moviePlotsProperties,
          indexName = "moviePlots",
          vector = "movie.titleEmbedding",
          limit = "10",
          argumentIds = Set("movie")
        )
        .filter("movie.title IN $titles")
        .allNodeScan("movie")
        .build()
  }

  test("should not get the property value from the index when it is not needed afterwards") {
    val planner = plannerBuilder().build()
    // Vector index moviePlots is on (label: "Movie", property: "plot")
    // The property "plot" is not needed in the rest of the query
    val query =
      """MATCH (movie:Movie) WHERE movie.p1 IS NOT NULL
        |  SEARCH movie IN (
        |    VECTOR INDEX moviePlots
        |    FOR $embedding
        |    LIMIT 10
        |  )
        |RETURN movie.p1""".stripMargin

    val plan = planner.plan(CypherVersion.Cypher25, query)

    plan shouldEqual
      planner.planBuilder()
        .produceResults("`movie.p1`")
        .projection("cacheN[movie.p1] AS `movie.p1`")
        .filter("cacheNFromStore[movie.p1] IS NOT NULL")
        .nodeVectorIndexSearch(
          node = "movie",
          labelNames = Seq("Movie"),
          properties = moviePlotsProperties,
          indexName = "moviePlots",
          vector = "$embedding",
          limit = "10"
        )
        .build()
  }

  test("should remove implicit disjunctions") {
    val planner = plannerBuilder().build()

    val query =
      """MATCH (movie:Movie) WHERE movie.plot IS NOT NULL OR movie.plot2 = 'someValue'
        |  SEARCH movie IN (
        |    VECTOR INDEX moviePlots
        |    FOR $embedding
        |    LIMIT 10
        |  )
        |RETURN movie.plot""".stripMargin

    val plan = planner.plan(CypherVersion.Cypher25, query)

    plan shouldEqual
      planner.planBuilder()
        .produceResults("`movie.plot`")
        .projection("movie.plot AS `movie.plot`")
        // movie.plot IS NOT NULL is solved by vector search implicitly so we don't need to check movie.plot2 = 'someValue'
        .nodeVectorIndexSearch(
          node = "movie",
          labelNames = Seq("Movie"),
          properties = moviePlotsProperties,
          indexName = "moviePlots",
          vector = "$embedding",
          limit = "10",
          argumentIds = Set()
        )
        .build()

    plannerBuilder()
      .withSetting(GraphDatabaseInternalSettings.use_match_filter_for_simple_patterns, Boolean.box(true))
      .build().plan(CypherVersion.Cypher25, query) shouldEqual plan
  }

  test(
    "plan node vector index search using a relationship variable as binding variable should give GQL error 22G03 with cause 22N01"
  ) {
    val planner = plannerBuilder().build()

    val query =
      """MATCH ()-[r:ACTS_IN]->()
        |  SEARCH r IN (
        |    VECTOR INDEX moviePlots
        |    FOR $embedding
        |    LIMIT 10
        |  )
        |RETURN r""".stripMargin

    val caughtException = intercept[IndexSearchException] {
      planner.plan(CypherVersion.Cypher25, query)
    }
    caughtException.gqlStatus() should be("22G03")
    caughtException.statusDescription() should be("error: data exception - invalid value type")
    caughtException.legacyMessage() should be(
      "22N01: Expected the value `r` to be of type NODE, but was of type RELATIONSHIP."
    )

    val caughtExceptionCause = caughtException.cause()
    caughtExceptionCause.isEmpty should be(false)
    caughtExceptionCause.get.gqlStatus() should be("22N01")
    caughtExceptionCause.get.statusDescription() should be(
      "error: data exception - invalid type. Expected the value `r` to be of type NODE, but was of type RELATIONSHIP."
    )
    caughtExceptionCause.get.cause().isEmpty should be(true)
  }

  test(
    "plan relationship vector index search using a node variable as binding variable should give GQL error 22G03 with cause 22N01"
  ) {
    val planner = plannerBuilder().build()

    val query =
      """MATCH (r:Movie)
        |  SEARCH r IN (
        |    VECTOR INDEX actsInScript
        |    FOR $embedding
        |    LIMIT 10
        |  )
        |RETURN r""".stripMargin

    val caughtException = intercept[IndexSearchException] {
      planner.plan(CypherVersion.Cypher25, query)
    }
    caughtException.gqlStatus() should be("22G03")
    caughtException.statusDescription() should be("error: data exception - invalid value type")
    caughtException.legacyMessage() should be(
      "22N01: Expected the value `r` to be of type RELATIONSHIP, but was of type NODE."
    )

    val caughtExceptionCause = caughtException.cause()
    caughtExceptionCause.isEmpty should be(false)
    caughtExceptionCause.get.gqlStatus() should be("22N01")
    caughtExceptionCause.get.statusDescription() should be(
      "error: data exception - invalid type. Expected the value `r` to be of type RELATIONSHIP, but was of type NODE."
    )
    caughtExceptionCause.get.cause().isEmpty should be(true)
  }

  test(
    "plan node vector index search using a node variable (hidden from the planner) passed as a relationship variable should give GQL error 22G03 with cause 22N01"
  ) {
    val planner = plannerBuilder().build()

    val query =
      """MATCH (n)-[r]->()
        |WITH coalesce(n, r) as x
        |MATCH ()-[x]->()
        | SEARCH x IN (
        |    VECTOR INDEX moviePlots
        |    FOR $embedding
        |    LIMIT 10
        |  )
        |RETURN x.prop""".stripMargin

    val caughtException = intercept[IndexSearchException] {
      planner.plan(CypherVersion.Cypher25, query)
    }
    caughtException.gqlStatus() should be("22G03")
    caughtException.statusDescription() should be("error: data exception - invalid value type")
    caughtException.legacyMessage() should be(
      "22N01: Expected the value `x` to be of type NODE, but was of type RELATIONSHIP."
    )

    val caughtExceptionCause = caughtException.cause()
    caughtExceptionCause.isEmpty should be(false)
    caughtExceptionCause.get.gqlStatus() should be("22N01")
    caughtExceptionCause.get.statusDescription() should be(
      "error: data exception - invalid type. Expected the value `x` to be of type NODE, but was of type RELATIONSHIP."
    )
    caughtExceptionCause.get.cause().isEmpty should be(true)
  }

  test("should fail with an index-in-populating-state error when the vector index is populating") {
    val planner =
      plannerBuilder()
        .addNodeVectorIndex("populatingMovieEmbeddings", Seq("Movie"), "embedding")
        .addPopulatingIndex("populatingMovieEmbeddings")
        .build()

    val query =
      """MATCH (movie:Movie)
        |  SEARCH movie IN (
        |    VECTOR INDEX populatingMovieEmbeddings
        |    FOR $embedding
        |    LIMIT 10
        |  )
        |RETURN movie""".stripMargin

    val caughtException = intercept[IndexSearchException] {
      planner.plan(CypherVersion.Cypher25, query)
    }
    caughtException.gqlStatus() should be("51N63")
    caughtException.legacyMessage() should be(
      "51N63: Index `populatingMovieEmbeddings` is not ready yet. Wait until it finishes populating and retry the transaction."
    )
  }

  test("relationship vector index search must not claim the returned property value from the index") {
    val planner = plannerBuilder().build()

    val query =
      """MATCH ()-[r]->()
        |  SEARCH r IN (
        |    VECTOR INDEX actsInScript
        |    FOR $embedding
        |    LIMIT 10
        |  )
        |RETURN r.script""".stripMargin

    val plan = planner.plan(CypherVersion.Cypher25, query)

    plan shouldEqual
      planner.planBuilder()
        .produceResults("`r.script`")
        .projection("r.script AS `r.script`")
        .relationshipVectorIndexSearch(
          pattern = "()-[r]->()",
          typeNames = Seq("ACTS_IN"),
          properties = Seq("script", "workingDays"),
          indexName = "actsInScript",
          vector = "$embedding",
          limit = "10",
          argumentIds = Set(),
          getValueFromIndex = _ => DoNotGetValue
        )
        .build()
  }

  test("relationship vector index search must not claim an additional (filter) property value from the index") {
    val planner = plannerBuilder().build()

    val query =
      """MATCH ()-[r]->()
        |  SEARCH r IN (
        |    VECTOR INDEX actsInScript
        |    FOR $embedding
        |    LIMIT 10
        |  )
        |RETURN r.workingDays""".stripMargin

    val plan = planner.plan(CypherVersion.Cypher25, query)

    plan shouldEqual
      planner.planBuilder()
        .produceResults("`r.workingDays`")
        .projection("r.workingDays AS `r.workingDays`")
        .relationshipVectorIndexSearch(
          pattern = "()-[r]->()",
          typeNames = Seq("ACTS_IN"),
          properties = Seq("script", "workingDays"),
          indexName = "actsInScript",
          vector = "$embedding",
          limit = "10",
          argumentIds = Set(),
          getValueFromIndex = _ => DoNotGetValue
        )
        .build()
  }

  test("plan relationship vector index search") {
    val planner = plannerBuilder().build()

    val query =
      """MATCH ()-[r]->()
        |  SEARCH r IN (
        |    VECTOR INDEX actsInScript
        |    FOR $embedding
        |    LIMIT 10
        |  )
        |RETURN r.plot""".stripMargin

    val plan = planner.plan(CypherVersion.Cypher25, query)

    plan shouldEqual
      planner.planBuilder()
        .produceResults("`r.plot`")
        .projection("r.plot AS `r.plot`")
        .relationshipVectorIndexSearch(
          pattern = "()-[r]->()",
          typeNames = Seq("ACTS_IN"),
          properties = Seq("script", "workingDays"),
          indexName = "actsInScript",
          vector = "$embedding",
          limit = "10",
          getValueFromIndex = Map("script" -> DoNotGetValue, "workingDays" -> DoNotGetValue)
        )
        .build()
  }

  test("plan relationship vector index search should show all indexed Types") {
    val planner = plannerBuilder().build()

    val query =
      """MATCH ()-[r]->()
        |  SEARCH r IN (
        |    VECTOR INDEX actsOrContributedInScript
        |    FOR $embedding
        |    LIMIT 10
        |  )
        |RETURN r.plot""".stripMargin

    val plan = planner.plan(CypherVersion.Cypher25, query)

    plan shouldEqual
      planner.planBuilder()
        .produceResults("`r.plot`")
        .projection("r.plot AS `r.plot`")
        .relationshipVectorIndexSearch(
          pattern = "()-[r]->()",
          typeNames = Seq("ACTS_IN", "CONTRIBUTED"),
          properties = Seq("script"),
          indexName = "actsOrContributedInScript",
          vector = "$embedding",
          limit = "10",
          getValueFromIndex = Map("script" -> DoNotGetValue)
        )
        .build()
  }

  test("plan relationship vector index search and get and cache property value from index") {
    val planner = plannerBuilder().build()

    val query =
      """MATCH ()-[r]->()
        |  SEARCH r IN (
        |    VECTOR INDEX actsInScript
        |    FOR $embedding
        |    LIMIT 10
        |  )
        |RETURN r""".stripMargin

    val plan = planner.plan(CypherVersion.Cypher25, query)

    plan shouldEqual
      planner.planBuilder()
        .produceResults("r")
        .relationshipVectorIndexSearch(
          pattern = "()-[r]->()",
          typeNames = Seq("ACTS_IN"),
          properties = Seq("script", "workingDays"),
          indexName = "actsInScript",
          vector = "$embedding",
          limit = "10",
          argumentIds = Set()
        )
        .build()
  }

  test("plan undirected relationship vector index search and get and cache property value from index") {
    val planner = plannerBuilder().build()

    val query =
      """MATCH ()-[r]-()
        |  SEARCH r IN (
        |    VECTOR INDEX actsInScript
        |    FOR $embedding
        |    LIMIT 10
        |  )
        |RETURN r""".stripMargin

    val plan = planner.plan(CypherVersion.Cypher25, query)

    plan shouldEqual
      planner.planBuilder()
        .produceResults("r")
        .relationshipVectorIndexSearch(
          "()-[r]-()",
          typeNames = Seq("ACTS_IN"),
          properties = Seq("script", "workingDays"),
          indexName = "actsInScript",
          vector = "$embedding",
          limit = "10",
          argumentIds = Set()
        )
        .build()
  }

  test("plan incoming directed relationship vector index search") {
    val planner = plannerBuilder().build()

    val query =
      """MATCH ()<-[r]-()
        |  SEARCH r IN (
        |    VECTOR INDEX actsInScript
        |    FOR $embedding
        |    LIMIT 10
        |  )
        |RETURN r.plot""".stripMargin

    val plan = planner.plan(CypherVersion.Cypher25, query)

    plan shouldEqual
      planner.planBuilder()
        .produceResults("`r.plot`")
        .projection("r.plot AS `r.plot`")
        .relationshipVectorIndexSearch(
          pattern = "()<-[r]-()",
          typeNames = Seq("ACTS_IN"),
          properties = Seq("script", "workingDays"),
          indexName = "actsInScript",
          vector = "$embedding",
          limit = "10",
          getValueFromIndex = Map("script" -> DoNotGetValue, "workingDays" -> DoNotGetValue)
        )
        .build()
  }

  test("plan undirected relationship vector index search") {
    val planner = plannerBuilder().build()

    val query =
      """MATCH ()-[r]-()
        |  SEARCH r IN (
        |    VECTOR INDEX actsInScript
        |    FOR $embedding
        |    LIMIT 10
        |  )
        |RETURN r.plot""".stripMargin

    val plan = planner.plan(CypherVersion.Cypher25, query)

    plan shouldEqual
      planner.planBuilder()
        .produceResults("`r.plot`")
        .projection("r.plot AS `r.plot`")
        .relationshipVectorIndexSearch(
          pattern = "()-[r]-()",
          typeNames = Seq("ACTS_IN"),
          properties = Seq("script", "workingDays"),
          indexName = "actsInScript",
          vector = "$embedding",
          limit = "10",
          getValueFromIndex = Map("script" -> DoNotGetValue, "workingDays" -> DoNotGetValue)
        )
        .build()
  }

  test("identify implicitly solved predicates when planning relationship vector index search") {
    val planner = plannerBuilder().build()

    val query =
      """MATCH ()-[r:ACTS_IN]-()
        |  WHERE r.script IS NOT NULL
        |  SEARCH r IN (
        |    VECTOR INDEX actsInScript
        |    FOR $embedding
        |    LIMIT 10
        |  )
        |RETURN r.plot""".stripMargin

    val plan = planner.plan(CypherVersion.Cypher25, query)

    plan shouldEqual
      planner.planBuilder()
        .produceResults("`r.plot`")
        .projection("r.plot AS `r.plot`")
        .relationshipVectorIndexSearch(
          pattern = "()-[r]-()",
          typeNames = Seq("ACTS_IN"),
          properties = Seq("script", "workingDays"),
          indexName = "actsInScript",
          vector = "$embedding",
          limit = "10",
          getValueFromIndex = Map("script" -> DoNotGetValue, "workingDays" -> DoNotGetValue)
        )
        .build()
  }

  test(
    "identify implicit type predicates within conjunctions and ensure plan filters on the non-implicit predicates"
  ) {
    val planner = plannerBuilder().build()

    // Since a relationship can only have one type, the filter on r:CONTRIBUTED should ensure that this query produces no results.
    // The filter on r:ACTS_IN is implicit in the vector index search and need not be planned (even if it is in the WHERE clause).
    val query =
      """MATCH ()-[r]-()
        |  WHERE r:ACTS_IN AND r:CONTRIBUTED
        |  SEARCH r IN (
        |    VECTOR INDEX actsInScript
        |    FOR $embedding
        |    LIMIT 10
        |  )
        |RETURN r.plot""".stripMargin

    val plan = planner.plan(CypherVersion.Cypher25, query)

    plan shouldEqual
      planner.planBuilder()
        .produceResults("`r.plot`")
        .projection("r.plot AS `r.plot`")
        .filter(hasTypes("r", "CONTRIBUTED"))
        .relationshipVectorIndexSearch(
          "()-[r]-()",
          Seq("ACTS_IN"),
          actsInScriptProperties,
          "actsInScript",
          "$embedding",
          "10"
        )
        .build()
  }

  test(
    "identify that there are no implicit type predicates within conjunctions on multi type vector indexes and ensure plan filters on the non-implicit predicates"
  ) {
    val planner = plannerBuilder().build()

    // Since a relationship can only have one type, the filter on r:CONTRIBUTED should ensure that this query produces no results.
    // The filter on r:ACTS_IN is NOT implicit in the vector index search and need to be planned.
    val query =
      """MATCH ()-[r]-()
        |  WHERE r:ACTS_IN AND r:CONTRIBUTED
        |  SEARCH r IN (
        |    VECTOR INDEX actsOrContributedInScript
        |    FOR $embedding
        |    LIMIT 10
        |  )
        |RETURN r.plot""".stripMargin

    val plan = planner.plan(CypherVersion.Cypher25, query)

    plan shouldEqual
      planner.planBuilder()
        .produceResults("`r.plot`")
        .projection("r.plot AS `r.plot`")
        .filter(andsReorderable("r:ACTS_IN", "r:CONTRIBUTED"))
        .relationshipVectorIndexSearch(
          pattern = "()-[r]-()",
          typeNames = Seq("ACTS_IN", "CONTRIBUTED"),
          properties = Seq("script"),
          indexName = "actsOrContributedInScript",
          vector = "$embedding",
          limit = "10"
        )
        .build()
  }

  test("plan relationship vector index on RHS of apply - using WITH r SKIP 0") {
    val planner = plannerBuilder().build()

    val query =
      """MATCH (:Movie {title: "Matrix"})<-[r:CONTRIBUTED]-()
        |WITH r SKIP 0
        |MATCH ()-[c]->()
        |  SEARCH c IN (
        |    VECTOR INDEX contributed
        |    FOR r.embedding
        |    LIMIT 5
        |  )
        |RETURN c.description AS contributionDesc""".stripMargin

    val plan = planner.plan(CypherVersion.Cypher25, query)

    plan shouldEqual
      planner.planBuilder()
        .produceResults("contributionDesc")
        .projection("c.description AS contributionDesc")
        .apply()
        .|.relationshipVectorIndexSearch(
          pattern = "()-[c]->()",
          typeNames = Seq("CONTRIBUTED"),
          properties = Seq("embedding"),
          indexName = "contributed",
          vector = "r.embedding",
          limit = "5",
          argumentIds = Set("r")
        )
        .skip(0)
        .expandAll("(anon_0)<-[r:CONTRIBUTED]-()")
        .nodeIndexOperator("anon_0:Movie(title = 'Matrix')", unique = true)
        .build()
  }

  // TODO see PLAN-2843
  test("plan relationship vector index on RHS of apply") {
    val planner = plannerBuilder().build()

    val query =
      """MATCH (:Movie {title: "Matrix"})<-[r:CONTRIBUTED]-()
        |MATCH ()-[c]->()
        |  SEARCH c IN (
        |    VECTOR INDEX contributed
        |    FOR r.embedding
        |    LIMIT 5
        |  )
        |RETURN c.description AS contributionDesc""".stripMargin

    val plan = planner.plan(CypherVersion.Cypher25, query)

    plan shouldEqual
      planner.planBuilder()
        .produceResults("contributionDesc")
        .projection("c.description AS contributionDesc")
        .apply()
        .|.relationshipVectorIndexSearch(
          pattern = "()-[c]->()",
          typeNames = Seq("CONTRIBUTED"),
          properties = Seq("embedding"),
          indexName = "contributed",
          vector = "r.embedding",
          limit = "5",
          argumentIds = Set("anon_0", "anon_1", "r")
        )
        .expandAll("(anon_0)<-[r:CONTRIBUTED]-(anon_1)")
        .nodeIndexOperator("anon_0:Movie(title = 'Matrix')", unique = true)
        .build()
  }

  test("plan relationship vector index search with predicates on relationship") {
    val planner = plannerBuilder().build()

    val query =
      """MATCH ()-[r]->() WHERE r.prop > 50 and r.prop2 CONTAINS "running"
        |  SEARCH r IN (
        |    VECTOR INDEX actsInScript
        |    FOR $embedding
        |    LIMIT 10
        |  )
        |RETURN r.plot""".stripMargin

    val plan = planner.plan(CypherVersion.Cypher25, query)

    plan shouldEqual
      planner.planBuilder()
        .produceResults("`r.plot`")
        .projection("r.plot AS `r.plot`")
        .filter("r.prop2 CONTAINS 'running'", "r.prop > 50")
        .relationshipVectorIndexSearch(
          pattern = "()-[r]->()",
          typeNames = Seq("ACTS_IN"),
          properties = Seq("script", "workingDays"),
          indexName = "actsInScript",
          vector = "$embedding",
          limit = "10",
          getValueFromIndex = Map("script" -> DoNotGetValue, "workingDays" -> DoNotGetValue)
        )
        .build()
  }

  test("plan vector index using another variable in the embedding") {
    // Currently cartesian products do not allow vector search to be planned later
    val planner = plannerBuilder()
      .setLabelCardinality("Person", 120)
      .build()

    val query =
      """MATCH (person:Person)
        |MATCH (movie:Movie)
        |  SEARCH movie IN (
        |    VECTOR INDEX moviePlots
        |    FOR person.embedding
        |    LIMIT 10
        |  )
        |RETURN movie, person""".stripMargin

    val plan = planner.plan(CypherVersion.Cypher25, query)

    plan shouldEqual
      planner.planBuilder()
        .produceResults("movie", "person")
        .apply()
        .|.nodeVectorIndexSearch(
          node = "movie",
          labelNames = Seq("Movie"),
          properties = moviePlotsProperties,
          indexName = "moviePlots",
          vector = "person.embedding",
          limit = "10",
          argumentIds = Set("person")
        )
        .nodeByLabelScan("person", "Person")
        .build()
  }

  test("should support using a returned score in subsequent predicates") {
    val planner = plannerBuilder().build()

    val query =
      """MATCH (movie:Movie) WHERE movie.plot IS NOT NULL
        |  SEARCH movie IN (
        |    VECTOR INDEX moviePlots
        |    FOR $embedding
        |    LIMIT 10
        |  ) SCORE AS similarity
        |WITH movie, similarity
        |WHERE similarity > 0.8
        |RETURN movie.plot, similarity""".stripMargin

    val plan = planner.plan(CypherVersion.Cypher25, query)

    plan shouldEqual
      planner.planBuilder()
        .produceResults("`movie.plot`", "similarity")
        .projection("movie.plot AS `movie.plot`")
        .filter("similarity > 0.8")
        .nodeVectorIndexSearch(
          node = "movie",
          labelNames = Seq("Movie"),
          properties = moviePlotsProperties,
          indexName = "moviePlots",
          vector = "$embedding",
          limit = "10",
          score = "similarity"
        )
        .build()

    plannerBuilder()
      .withSetting(GraphDatabaseInternalSettings.use_match_filter_for_simple_patterns, Boolean.box(true))
      .build().plan(CypherVersion.Cypher25, query) shouldEqual plan
  }

  test("should not use the countStore to count when using vector search") {
    val planner = plannerBuilder().build()

    val query =
      """MATCH (movie:Movie)
        |  SEARCH movie IN (
        |    VECTOR INDEX moviePlots
        |    FOR $embedding
        |    LIMIT 10
        |  ) SCORE AS similarity
        |RETURN count(*), similarity""".stripMargin

    val plan = planner.plan(CypherVersion.Cypher25, query)

    plan shouldEqual
      planner.planBuilder()
        .produceResults("`count(*)`", "similarity")
        .aggregation(Seq("similarity AS similarity"), Seq("count(*) AS `count(*)`"))
        .nodeVectorIndexSearch(
          node = "movie",
          labelNames = Seq("Movie"),
          properties = moviePlotsProperties,
          indexName = "moviePlots",
          vector = "$embedding",
          limit = "10",
          score = "similarity",
          argumentIds = Set()
        )
        .build()
  }

  test("should use getDegree when using vector search") {
    val planner = plannerBuilder().build()

    val query =
      """MATCH (movie:Movie)
        |  WHERE NOT (movie)-[]->()
        |  SEARCH movie IN (
        |    VECTOR INDEX moviePlots
        |    FOR $embedding
        |    LIMIT 10
        |  )
        |RETURN movie""".stripMargin

    val plan = planner.plan(CypherVersion.Cypher25, query)

    plan shouldEqual
      planner.planBuilder()
        .produceResults("movie")
        .filter(not(hasDegreeGreater("movie", OUTGOING, literalInt(0))))
        .nodeVectorIndexSearch(
          node = "movie",
          labelNames = Seq("Movie"),
          properties = moviePlotsProperties,
          indexName = "moviePlots",
          vector = "$embedding",
          limit = "10",
          argumentIds = Set()
        )
        .build()
  }

  test("rewrite Apply to NodeHashJoin if query result equals previously bound - node vector index search") {
    val planner = plannerBuilder().build()

    val query =
      """
        |MATCH (d:Person {name: "Pakula, Alan"})-[:DIRECTED]->(movie:Movie)
        |MATCH (movie:Movie)
        | SEARCH movie IN (
        |   VECTOR INDEX moviePlots
        |   FOR $embedding
        |   LIMIT 5
        | )
        |RETURN movie.title AS title
        |""".stripMargin

    val plan = planner.plan(CypherVersion.Cypher25, query)

    plan shouldEqual
      planner.planBuilder()
        .produceResults("title")
        .projection("movie.title AS title")
        .filter(assertIsNode("movie"))
        .nodeHashJoin("movie")
        .|.nodeVectorIndexSearch(
          node = "movie",
          labelNames = Seq("Movie"),
          properties = moviePlotsProperties,
          indexName = "moviePlots",
          vector = "$embedding",
          limit = "5"
        )
        .filter("movie:Movie")
        .expandAll("(d)-[:DIRECTED]->(movie)")
        .filter("d.name = 'Pakula, Alan'")
        .nodeByLabelScan("d", "Person")
        .build()
  }

  test("do not rewrite Apply to NodeHashJoin when the search variable is used above the Selection") {
    val planner = plannerBuilder().build()

    // `other` is a fresh search node the user equates to the bound `movie`, and it is also read in the
    // RETURN. Folding the equijoin into a NodeHashJoin would rename `other` away and leave the projection
    // referencing a variable no operator produces, so the rewrite must decline and keep the search behind
    // a CartesianProduct.
    val query =
      """
        |MATCH (d:Person {name: "Pakula, Alan"})-[:DIRECTED]->(movie:Movie)
        |MATCH (other:Movie)
        | SEARCH other IN (
        |   VECTOR INDEX moviePlots
        |   FOR $embedding
        |   LIMIT 5
        | )
        |WHERE other = movie AND other.releaseYear > d.birthYear
        |RETURN other.title AS title
        |""".stripMargin

    val plan = planner.plan(CypherVersion.Cypher25, query)

    plan shouldEqual
      planner.planBuilder()
        .produceResults("title")
        .projection("other.title AS title")
        .filter("other = movie", "other.releaseYear > cacheN[d.birthYear]")
        .cartesianProduct()
        .|.filter("movie:Movie")
        .|.expandAll("(d)-[:DIRECTED]->(movie)")
        .|.cacheProperties("cacheNFromStore[d.birthYear]")
        .|.filter("d.name = 'Pakula, Alan'")
        .|.nodeByLabelScan("d", "Person")
        .nodeVectorIndexSearch(
          node = "other",
          labelNames = Seq("Movie"),
          properties = moviePlotsProperties,
          indexName = "moviePlots",
          vector = "$embedding",
          limit = "5",
          getValueFromIndex = _ => DoNotGetValue
        )
        .build()
  }

  test("rewrite Apply to NodeHashJoin and rename a residual predicate referencing the search variable") {
    val planner = plannerBuilder().build()

    // Same user equijoin, but `other` is not used above the Selection (the RETURN uses `movie`). The
    // rewrite fires, and the residual predicate `other.releaseYear > d.birthYear` must be renamed to refer
    // to `movie`, which the join now produces.
    val query =
      """
        |MATCH (d:Person {name: "Pakula, Alan"})-[:DIRECTED]->(movie:Movie)
        |MATCH (other:Movie)
        | SEARCH other IN (
        |   VECTOR INDEX moviePlots
        |   FOR $embedding
        |   LIMIT 5
        | )
        |WHERE other = movie AND other.releaseYear > d.birthYear
        |RETURN movie.title AS title
        |""".stripMargin

    val plan = planner.plan(CypherVersion.Cypher25, query)

    plan shouldEqual
      planner.planBuilder()
        .produceResults("title")
        .projection("movie.title AS title")
        .filter("cacheN[movie.releaseYear] > cacheN[d.birthYear]")
        .nodeHashJoin("movie")
        .|.nodeVectorIndexSearch(
          node = "movie",
          labelNames = Seq("Movie"),
          properties = moviePlotsProperties,
          indexName = "moviePlots",
          vector = "$embedding",
          limit = "5",
          getValueFromIndex = _ => DoNotGetValue
        )
        .cacheProperties("cacheNFromStore[movie.releaseYear]")
        .filter("movie:Movie")
        .expandAll("(d)-[:DIRECTED]->(movie)")
        .cacheProperties("cacheNFromStore[d.birthYear]")
        .filter("d.name = 'Pakula, Alan'")
        .nodeByLabelScan("d", "Person")
        .build()
  }

  test("rewrite Apply to CartesianProduct when the search variable is equated to two bound nodes") {
    val planner = plannerBuilder().build()

    val query =
      """
        |MATCH (d:Person {name: "Pakula, Alan"})-[:DIRECTED]->(movie:Movie)
        |MATCH (remake:Movie)<-[:DIRECTED]-(d)
        |MATCH (other:Movie)
        | SEARCH other IN (
        |   VECTOR INDEX moviePlots
        |   FOR $embedding
        |   LIMIT 5
        | )
        |WHERE other = movie AND other = remake
        |RETURN movie.title AS title
        |""".stripMargin

    val plan = planner.plan(CypherVersion.Cypher25, query)

    plan shouldEqual
      planner.planBuilder()
        .produceResults("title")
        .projection("movie.title AS title")
        .filter("other = movie", "other = remake")
        .cartesianProduct()
        .|.filter("movie:Movie")
        .|.expandAll("(d)-[:DIRECTED]->(movie)")
        .|.filter("remake:Movie")
        .|.expandAll("(d)-[:DIRECTED]->(remake)")
        .|.filter("d.name = 'Pakula, Alan'")
        .|.nodeByLabelScan("d", "Person")
        .nodeVectorIndexSearch(
          node = "other",
          labelNames = Seq("Movie"),
          properties = moviePlotsProperties,
          indexName = "moviePlots",
          vector = "$embedding",
          limit = "5",
          getValueFromIndex = _ => DoNotGetValue
        )
        .build()
  }

  test("do not rewrite Apply if query vector dependency on args - node vector index search") {
    val planner = plannerBuilder().build()

    val query =
      """
        |MATCH (d:Person {name: "Pakula, Alan"})-[:DIRECTED]->(movie:Movie)
        |MATCH (movie:Movie)
        | SEARCH movie IN (
        |   VECTOR INDEX moviePlots
        |   FOR d.embedding
        |   LIMIT 5
        | )
        |RETURN movie.title AS title
        |""".stripMargin

    val plan = planner.plan(CypherVersion.Cypher25, query)

    plan shouldEqual
      planner.planBuilder()
        .produceResults("title")
        .projection("movie.title AS title")
        .filter("movie = movie", assertIsNode("movie"))
        .apply()
        .|.nodeVectorIndexSearch(
          node = "movie",
          labelNames = Seq("Movie"),
          properties = moviePlotsProperties,
          indexName = "moviePlots",
          vector = cachedNodeProp("d", "embedding"),
          limit = "5",
          argumentIds = Set("d", "movie", "anon_0")
        )
        .filter("movie:Movie")
        .expandAll("(d)-[anon_0:DIRECTED]->(movie)")
        .cacheProperties("cacheNFromStore[d.embedding]")
        .filter("d.name = 'Pakula, Alan'")
        .nodeByLabelScan("d", "Person")
        .build()
  }

  test("do not rewrite Apply if SEARCH-WHERE depends on args - node vector index search") {
    val planner = plannerBuilder().build()

    val query =
      """
        |MATCH (d:Person {name: "Pakula, Alan"})-[:DIRECTED]->(movie:Movie)
        |MATCH (movie:Movie)
        | SEARCH movie IN (
        |   VECTOR INDEX moviePlots
        |   FOR $vector
        |   WHERE d.birthYear + 20 <= movie.releaseYear <= d.birthYear + 40
        |   LIMIT 5
        | )
        |RETURN movie.title AS title
        |""".stripMargin

    val plan = planner.plan(CypherVersion.Cypher25, query)

    plan shouldEqual
      planner.planBuilder()
        .produceResults("title")
        .projection("movie.title AS title")
        .filter("movie = movie", assertIsNode("movie"))
        .apply()
        .|.nodeVectorIndexSearch(
          node = "movie",
          labelNames = Seq("Movie"),
          properties = moviePlotsProperties,
          indexName = "moviePlots",
          vector = "$vector",
          limit = "5",
          argumentIds = Set("d", "movie", "anon_0"),
          propertyFilter =
            Some(
              composite(
                AllQueryExpression,
                between(
                  gte(add(cachedNodeProp("d", "birthYear"), literalInt(20))),
                  lte(add(cachedNodeProp("d", "birthYear"), literalInt(40)))
                )
              )
            )
        )
        .filter("movie:Movie")
        .expandAll("(d)-[anon_0:DIRECTED]->(movie)")
        .cacheProperties("cacheNFromStore[d.birthYear]")
        .filter("d.name = 'Pakula, Alan'")
        .nodeByLabelScan("d", "Person")
        .build()
  }

  // The index supplies a.title order, allowing the planner to omit Sort. Apply preserves that order by
  // completing the search for each lhs row before moving to the next. Rewriting it to CartesianProduct
  // puts the search on the left and loses the index order. Keeping the index on the left would not suffice:
  // pipelined CartesianProduct processes its right input in morsels and can interleave lhs rows when the
  // right input spans multiple morsels.
  test("keep Apply when its lhs provides the order that removed a Sort") {
    val planner = plannerBuilder().build()

    val query =
      """MATCH (a:Movie) WHERE a.title IS NOT NULL
        |MATCH (m:Movie) WHERE m.plot IS NOT NULL
        |  SEARCH m IN (
        |    VECTOR INDEX moviePlots
        |    FOR $embedding
        |    LIMIT 10
        |  )
        |RETURN a.title, m.plot ORDER BY a.title""".stripMargin

    val planState = planner.planState(CypherVersion.Cypher25, query)

    val po_title = DefaultProvidedOrderFactory.asc(prop("a", "title"))
    val po_titleFromLeft = po_title.fromLeft(DefaultProvidedOrderFactory, None)
    val expected = planner.planBuilder()
      .produceResults("`a.title`", "`m.plot`")
      .projection("cacheN[a.title] AS `a.title`", "m.plot AS `m.plot`")
      .apply().withProvidedOrder(po_titleFromLeft)
      .|.nodeVectorIndexSearch(
        node = "m",
        labelNames = Seq("Movie"),
        properties = moviePlotsProperties,
        indexName = "moviePlots",
        vector = "$embedding",
        limit = "10",
        argumentIds = Set("a")
      )
      .nodeIndexOperator(
        "a:Movie(title)",
        indexOrder = IndexOrderAscending,
        getValue = _ => GetValue
      ).withProvidedOrder(po_title)

    planState should haveSamePlanAndProvidedOrdersAsBuilder(
      expected,
      AttributeComparisonStrategy.ComparingProvidedAttributesOnly
    )
  }

  test("rewrite Apply to CartesianProduct when the search variable is equated to a CALL { UNION } result") {
    val planner = plannerBuilder().build()

    val query =
      """CALL {
        |  MATCH (a:Movie) RETURN a
        |  UNION
        |  MATCH (a:Director) RETURN a
        |}
        |MATCH (m:Movie)
        |  SEARCH m IN (
        |    VECTOR INDEX moviePlots
        |    FOR $embedding
        |    LIMIT 5
        |  )
        |WHERE m = a
        |RETURN m.title AS title""".stripMargin

    val plan = planner.plan(CypherVersion.Cypher25, query)

    plan shouldEqual
      planner.planBuilder()
        .produceResults("title")
        .projection("cacheN[m.title] AS title")
        .filter("m = a")
        .cartesianProduct()
        .|.distinct("a AS a")
        .|.union()
        .|.|.projection("a AS a")
        .|.|.nodeByLabelScan("a", "Director")
        .|.projection("a AS a")
        .|.nodeByLabelScan("a", "Movie")
        .cacheProperties("cacheNFromStore[m.title]")
        .nodeVectorIndexSearch(
          node = "m",
          labelNames = Seq("Movie"),
          properties = moviePlotsProperties,
          indexName = "moviePlots",
          vector = "$embedding",
          limit = "5"
        )
        .build()
  }

  test("rewrite Apply to CartesianProduct when a CALL { UNION } result is equated to the search variable") {
    val planner = plannerBuilder().build()

    val query =
      """CALL {
        |  MATCH (a:Movie) RETURN a
        |  UNION
        |  MATCH (a:Director) RETURN a
        |}
        |MATCH (m:Movie)
        |  SEARCH m IN (
        |    VECTOR INDEX moviePlots
        |    FOR $embedding
        |    LIMIT 5
        |  )
        |WHERE a = m
        |RETURN m.title AS title""".stripMargin

    val plan = planner.plan(CypherVersion.Cypher25, query)

    plan shouldEqual
      planner.planBuilder()
        .produceResults("title")
        .projection("cacheN[m.title] AS title")
        .filter("a = m")
        .cartesianProduct()
        .|.distinct("a AS a")
        .|.union()
        .|.|.projection("a AS a")
        .|.|.nodeByLabelScan("a", "Director")
        .|.projection("a AS a")
        .|.nodeByLabelScan("a", "Movie")
        .cacheProperties("cacheNFromStore[m.title]")
        .nodeVectorIndexSearch(
          node = "m",
          labelNames = Seq("Movie"),
          properties = moviePlotsProperties,
          indexName = "moviePlots",
          vector = "$embedding",
          limit = "5"
        )
        .build()
  }

  test("keep Apply when the query vector depends on a CALL { UNION } result") {
    val planner = plannerBuilder().build()

    val query =
      """CALL {
        |  MATCH (a:Movie) RETURN a
        |  UNION
        |  MATCH (a:Director) RETURN a
        |}
        |MATCH (m:Movie)
        |  SEARCH m IN (
        |    VECTOR INDEX moviePlots
        |    FOR a.embedding
        |    LIMIT 5
        |  )
        |WHERE m = a
        |RETURN m.title AS title""".stripMargin

    val plan = planner.plan(CypherVersion.Cypher25, query)

    plan shouldEqual
      planner.planBuilder()
        .produceResults("title")
        .projection("m.title AS title")
        .filter("m = a")
        .apply()
        .|.nodeVectorIndexSearch(
          node = "m",
          labelNames = Seq("Movie"),
          properties = moviePlotsProperties,
          indexName = "moviePlots",
          vector = "a.embedding",
          limit = "5",
          argumentIds = Set("a")
        )
        .distinct("a AS a")
        .union()
        .|.projection("a AS a")
        .|.nodeByLabelScan("a", "Director")
        .projection("a AS a")
        .nodeByLabelScan("a", "Movie")
        .build()
  }

  test("rewrite Apply to CartesianProduct when the search variable is pre-bound by a CALL { UNION } subquery") {
    val planner = plannerBuilder().build()

    val query =
      """CALL {
        |  MATCH (a:Movie) RETURN a
        |  UNION
        |  MATCH (a:Director) RETURN a
        |}
        |MATCH (a:Movie)
        |  SEARCH a IN (
        |    VECTOR INDEX moviePlots
        |    FOR $embedding
        |    LIMIT 5
        |  )
        |RETURN a.title AS title""".stripMargin

    val plan = planner.plan(CypherVersion.Cypher25, query)

    plan shouldEqual
      planner.planBuilder()
        .produceResults("title")
        .projection("a.title AS title")
        .filter("a = a", assertIsNode("a"))
        .cartesianProduct()
        .|.distinct("a AS a")
        .|.union()
        .|.|.projection("a AS a")
        .|.|.nodeByLabelScan("a", "Director")
        .|.projection("a AS a")
        .|.nodeByLabelScan("a", "Movie")
        .nodeVectorIndexSearch(
          node = "a",
          labelNames = Seq("Movie"),
          properties = moviePlotsProperties,
          indexName = "moviePlots",
          vector = "$embedding",
          limit = "5"
        )
        .build()
  }

  test("rewrite Apply to NodeHashJoin in each branch of a UNION") {
    val planner = plannerBuilder().build()

    val query =
      """MATCH (d:Person)-[:DIRECTED]->(movie:Movie)
        |MATCH (movie:Movie)
        |  SEARCH movie IN (
        |    VECTOR INDEX moviePlots
        |    FOR $embedding
        |    LIMIT 5
        |  )
        |RETURN movie.title AS title
        |UNION
        |MATCH (d:Person)-[:DIRECTED]->(movie:Movie)
        |MATCH (movie:Movie)
        |  SEARCH movie IN (
        |    VECTOR INDEX moviePlots
        |    FOR $embedding
        |    LIMIT 5
        |  )
        |RETURN movie.title AS title""".stripMargin

    val plan = planner.plan(CypherVersion.Cypher25, query)

    plan shouldEqual
      planner.planBuilder()
        .produceResults("title")
        .distinct("title AS title")
        .union()
        .|.projection("title AS title")
        .|.projection("cacheN[movie.title] AS title")
        .|.filter(assertIsNode("movie"))
        .|.nodeHashJoin("movie")
        .|.|.cacheProperties("cacheNFromStore[movie.title]")
        .|.|.nodeVectorIndexSearch(
          node = "movie",
          labelNames = Seq("Movie"),
          properties = moviePlotsProperties,
          indexName = "moviePlots",
          vector = "$embedding",
          limit = "5"
        )
        .|.filter("movie:Movie")
        .|.expandAll("(d)-[:DIRECTED]->(movie)")
        .|.nodeByLabelScan("d", "Person")
        .projection("title AS title")
        .projection("cacheN[movie.title] AS title")
        .filter(assertIsNode("movie"))
        .nodeHashJoin("movie")
        .|.cacheProperties("cacheNFromStore[movie.title]")
        .|.nodeVectorIndexSearch(
          node = "movie",
          labelNames = Seq("Movie"),
          properties = moviePlotsProperties,
          indexName = "moviePlots",
          vector = "$embedding",
          limit = "5"
        )
        .filter("movie:Movie")
        .expandAll("(d)-[:DIRECTED]->(movie)")
        .nodeByLabelScan("d", "Person")
        .build()
  }

  test("plan multiple node vector index searches in different horizons") {
    val planner = plannerBuilder().build()

    val query =
      """MATCH (movie1:Movie) WHERE movie1.plot IS NOT NULL
        |  SEARCH movie1 IN (
        |    VECTOR INDEX moviePlots
        |    FOR $vector1
        |    LIMIT 10
        |  )
        |MATCH (movie2:Movie) WHERE movie2.plot IS NOT NULL
        |  SEARCH movie2 IN (
        |    VECTOR INDEX moviePlots
        |    FOR $vector2
        |    LIMIT 10
        |  )
        |RETURN movie1.plot, movie2.plot""".stripMargin

    val plan = planner.plan(CypherVersion.Cypher25, query)

    plan shouldEqual
      planner.planBuilder()
        .produceResults("`movie1.plot`", "`movie2.plot`")
        .projection("cacheN[movie1.plot] AS `movie1.plot`", "cacheN[movie2.plot] AS `movie2.plot`")
        .cartesianProduct()
        .|.cacheProperties("cacheNFromStore[movie1.plot]")
        .|.nodeVectorIndexSearch(
          node = "movie1",
          labelNames = Seq("Movie"),
          properties = moviePlotsProperties,
          indexName = "moviePlots",
          vector = "$vector1",
          limit = "10",
          getValueFromIndex = _ => DoNotGetValue
        )
        .cacheProperties("cacheNFromStore[movie2.plot]")
        .nodeVectorIndexSearch(
          node = "movie2",
          labelNames = Seq("Movie"),
          properties = moviePlotsProperties,
          indexName = "moviePlots",
          vector = "$vector2",
          limit = "10",
          getValueFromIndex = _ => DoNotGetValue
        )
        .build()

    plannerBuilder()
      .withSetting(GraphDatabaseInternalSettings.use_match_filter_for_simple_patterns, Boolean.box(true))
      .build().plan(CypherVersion.Cypher25, query) shouldEqual plan
  }

  test("plan a MATCH-SEARCH with another MATCH with no overlapping entities") {
    val planner = plannerBuilder().build()

    val query =
      """MATCH (person:Person)
        |MATCH (movie:Movie)
        |  SEARCH movie IN (
        |    VECTOR INDEX moviePlots
        |    FOR $embedding
        |    LIMIT 10
        |  )
        |RETURN person.name, movie.plot""".stripMargin

    val plan = planner.plan(CypherVersion.Cypher25, query)

    plan shouldEqual
      planner.planBuilder()
        .produceResults("`person.name`", "`movie.plot`")
        .projection("cacheN[person.name] AS `person.name`", "cacheN[movie.plot] AS `movie.plot`")
        .cartesianProduct()
        .|.cacheProperties("cacheNFromStore[person.name]")
        .|.nodeByLabelScan("person", "Person")
        .cacheProperties("cacheNFromStore[movie.plot]")
        .nodeVectorIndexSearch(
          node = "movie",
          labelNames = Seq("Movie"),
          properties = moviePlotsProperties,
          indexName = "moviePlots",
          vector = "$embedding",
          limit = "10",
          getValueFromIndex = _ => DoNotGetValue
        )
        .build()
  }

  test("plan multiple node vector index searches where the first match supplies the embedding for the second") {
    val planner = plannerBuilder().build()

    val query =
      """MATCH (movie:Movie) WHERE movie.plot IS NOT NULL
        |  SEARCH movie IN (
        |    VECTOR INDEX moviePlots
        |    FOR $embedding
        |    LIMIT 10
        |  )
        |MATCH (movie2:Movie) WHERE movie2.plot IS NOT NULL
        |  SEARCH movie2 IN (
        |    VECTOR INDEX moviePlots
        |    FOR movie.embedding
        |    LIMIT 10
        |  )
        |RETURN movie.plot, movie2.plot""".stripMargin

    val plan = planner.plan(CypherVersion.Cypher25, query)

    plan shouldEqual
      planner.planBuilder()
        .produceResults("`movie.plot`", "`movie2.plot`")
        .projection("cacheN[movie.plot] AS `movie.plot`", "movie2.plot AS `movie2.plot`")
        .apply()
        .|.nodeVectorIndexSearch(
          node = "movie2",
          labelNames = Seq("Movie"),
          properties = moviePlotsProperties,
          indexName = "moviePlots",
          vector = "movie.embedding",
          limit = "10",
          argumentIds = Set("movie")
        )
        .cacheProperties("cacheNFromStore[movie.plot]")
        .nodeVectorIndexSearch(
          node = "movie",
          labelNames = Seq("Movie"),
          properties = moviePlotsProperties,
          indexName = "moviePlots",
          vector = "$embedding",
          limit = "10",
          argumentIds = Set()
        )
        .build()

    plannerBuilder()
      .withSetting(GraphDatabaseInternalSettings.use_match_filter_for_simple_patterns, Boolean.box(true))
      .build().plan(CypherVersion.Cypher25, query) shouldEqual plan
  }

  test("plan relationship vector index search with previously bound relationship") {
    val planner = plannerBuilder()
      .enableDeduplicateNames(false)
      .build()

    val query =
      """
        |MATCH (d:Person {name: "Beatty, Warren"})-[a:ACTS_IN]->(movie:Movie)
        |MATCH ()-[a:ACTS_IN]->()
        |  SEARCH a IN (
        |    VECTOR INDEX actsInScript
        |    FOR $embedding
        |    LIMIT 10
        |  ) SCORE AS similarity
        |RETURN a.p AS p, similarity
        |""".stripMargin

    val plan = planner.plan(CypherVersion.Cypher25, query)

    plan shouldEqual
      planner.planBuilder()
        .produceResults("p", "similarity")
        .projection("a.p AS p")
        .filter("`  a@0` = a")
        .cartesianProduct()
        .|.filter("movie:Movie")
        .|.expandAll("(d)-[a:ACTS_IN]->(movie)")
        .|.filter("d.name = 'Beatty, Warren'")
        .|.nodeByLabelScan("d", "Person")
        .relationshipVectorIndexSearch(
          pattern = "()-[`  a@0`]->()",
          typeNames = Seq("ACTS_IN"),
          properties = Seq("script", "workingDays"),
          indexName = "actsInScript",
          vector = "$embedding",
          limit = "10",
          score = "similarity",
          getValueFromIndex = Map("script" -> DoNotGetValue, "workingDays" -> DoNotGetValue)
        )
        .build()
  }

  test("plan undirected relationship vector index search with previously bound relationship") {
    val planner = plannerBuilder().enableDeduplicateNames(false).build()

    val query =
      """MATCH ()-[a:ACTS_IN]-()
        |MATCH ()-[a]-()
        |  SEARCH a IN (VECTOR INDEX actsInScript FOR $embedding LIMIT 10)
        |RETURN a.p AS p""".stripMargin

    planner.plan(CypherVersion.Cypher25, query) shouldEqual
      planner.planBuilder()
        .produceResults("p")
        .projection("a.p AS p")
        .filter("`  a@0` = a")
        .cartesianProduct()
        .|.relationshipTypeScan("()-[a:ACTS_IN]-()")
        .relationshipVectorIndexSearch(
          pattern = "()-[`  a@0`]-()",
          typeNames = Seq("ACTS_IN"),
          properties = actsInScriptProperties,
          indexName = "actsInScript",
          vector = "$embedding",
          limit = "10"
        )
        .build()
  }

  test("plan relationship vector index search with previously bound relationship inside a CALL subquery") {
    val planner = plannerBuilder().enableDeduplicateNames(false).build()

    val query =
      """MATCH ()-[a:ACTS_IN]->()
        |CALL (a) {
        |  MATCH ()-[a]->()
        |    SEARCH a IN (VECTOR INDEX actsInScript FOR $embedding LIMIT 10)
        |  RETURN a.p AS p
        |}
        |RETURN p""".stripMargin

    planner.plan(CypherVersion.Cypher25, query) shouldEqual
      planner.planBuilder()
        .produceResults("p")
        .projection("a.p AS p")
        .filter("`  a@0` = a")
        .cartesianProduct()
        .|.relationshipTypeScan("()-[a:ACTS_IN]->()")
        .relationshipVectorIndexSearch(
          pattern = "()-[`  a@0`]->()",
          typeNames = Seq("ACTS_IN"),
          properties = actsInScriptProperties,
          indexName = "actsInScript",
          vector = "$embedding",
          limit = "10"
        )
        .build()
  }

  test("plan relationship vector index search with relationship previously bound by OPTIONAL MATCH") {
    val planner = plannerBuilder().enableDeduplicateNames(false).build()

    val query =
      """OPTIONAL MATCH ()-[a:ACTS_IN]->()
        |MATCH ()-[a]->()
        |  SEARCH a IN (VECTOR INDEX actsInScript FOR $embedding LIMIT 10)
        |RETURN a.p AS p""".stripMargin

    planner.plan(CypherVersion.Cypher25, query) shouldEqual
      planner.planBuilder()
        .produceResults("p")
        .projection("a.p AS p")
        .filter("`  a@0` = a")
        .cartesianProduct()
        .|.optional()
        .|.relationshipTypeScan("()-[a:ACTS_IN]->()")
        .relationshipVectorIndexSearch(
          pattern = "()-[`  a@0`]->()",
          typeNames = Seq("ACTS_IN"),
          properties = actsInScriptProperties,
          indexName = "actsInScript",
          vector = "$embedding",
          limit = "10"
        )
        .build()
  }

  // The search is the leftmost leaf after the rewrite, so the SET of an indexed property needs no Eager.
  test("plan relationship vector index search with previously bound relationship followed by SET of indexed property") {
    val planner = plannerBuilder().enableDeduplicateNames(false).build()

    val query =
      """MATCH ()-[a:ACTS_IN]->()
        |MATCH ()-[a]->()
        |  SEARCH a IN (VECTOR INDEX actsInScript FOR $embedding LIMIT 10)
        |SET a.script = $other""".stripMargin

    planner.plan(CypherVersion.Cypher25, query) shouldEqual
      planner.planBuilder()
        .produceResults()
        .emptyResult()
        .setRelationshipProperty("a", "script", "$other")
        .filter("`  a@0` = a")
        .cartesianProduct()
        .|.relationshipTypeScan("()-[a:ACTS_IN]->()")
        .relationshipVectorIndexSearch(
          pattern = "()-[`  a@0`]->()",
          typeNames = Seq("ACTS_IN"),
          properties = actsInScriptProperties,
          indexName = "actsInScript",
          vector = "$embedding",
          limit = "10"
        )
        .build()
  }

  test("plan relationship vector index search with previously bound relationship followed by DELETE") {
    val planner = plannerBuilder().enableDeduplicateNames(false).build()

    val query =
      """MATCH ()-[a:ACTS_IN]->()
        |MATCH ()-[a]->()
        |  SEARCH a IN (VECTOR INDEX actsInScript FOR $embedding LIMIT 10)
        |DELETE a""".stripMargin

    planner.plan(CypherVersion.Cypher25, query) shouldEqual
      planner.planBuilder()
        .produceResults()
        .emptyResult()
        .deleteRelationship("a")
        .eager(ListSet(
          ReadDeleteConflict("a").withConflict(Conflict(Id(2), Id(4))),
          ReadDeleteConflict("  a@0").withConflict(Conflict(Id(2), Id(4))),
          ReadDeleteConflict("a").withConflict(Conflict(Id(2), Id(6)))
        ))
        .filter("`  a@0` = a")
        .cartesianProduct()
        .|.relationshipTypeScan("()-[a:ACTS_IN]->()")
        .relationshipVectorIndexSearch(
          pattern = "()-[`  a@0`]->()",
          typeNames = Seq("ACTS_IN"),
          properties = actsInScriptProperties,
          indexName = "actsInScript",
          vector = "$embedding",
          limit = "10"
        )
        .build()
  }

  test("plan relationship vector index search with previously bound relationship followed by CREATE of that type") {
    val planner = plannerBuilder().enableDeduplicateNames(false).build()

    val query =
      """MATCH (x)-[a:ACTS_IN]->(y)
        |MATCH ()-[a]->()
        |  SEARCH a IN (VECTOR INDEX actsInScript FOR $embedding LIMIT 10)
        |CREATE (x)-[:ACTS_IN]->(y)""".stripMargin

    planner.plan(CypherVersion.Cypher25, query) shouldEqual
      planner.planBuilder()
        .produceResults()
        .emptyResult()
        .create(createRelationship("  UNNAMED0", "x", "ACTS_IN", "y", OUTGOING))
        .eager(ListSet(TypeReadSetConflict(relTypeName("ACTS_IN")).withConflict(Conflict(Id(2), Id(6)))))
        .filter("`  a@0` = a")
        .cartesianProduct()
        .|.relationshipTypeScan("(x)-[a:ACTS_IN]->(y)")
        .relationshipVectorIndexSearch(
          pattern = "()-[`  a@0`]->()",
          typeNames = Seq("ACTS_IN"),
          properties = actsInScriptProperties,
          indexName = "actsInScript",
          vector = "$embedding",
          limit = "10"
        )
        .build()
  }

  test("keep Apply for relationship vector index search with previously bound relationship after a CREATE") {
    val planner = plannerBuilder().enableDeduplicateNames(false).build()

    val query =
      """CREATE ()-[:ACTS_IN]->()
        |WITH *
        |MATCH ()-[a:ACTS_IN]->()
        |MATCH ()-[a]->()
        |  SEARCH a IN (VECTOR INDEX actsInScript FOR $embedding LIMIT 10)
        |RETURN a.p AS p""".stripMargin

    planner.plan(CypherVersion.Cypher25, query) shouldEqual
      planner.planBuilder()
        .produceResults("p")
        .projection("a.p AS p")
        .filter("`  a@0` = a")
        .apply()
        .|.relationshipVectorIndexSearch(
          pattern = "()-[`  a@0`]->()",
          typeNames = Seq("ACTS_IN"),
          properties = actsInScriptProperties,
          indexName = "actsInScript",
          vector = "$embedding",
          limit = "10",
          argumentIds = Set("  UNNAMED0", "  UNNAMED1", "  UNNAMED2", "  UNNAMED3", "  UNNAMED4", "a")
        )
        .apply()
        .|.relationshipTypeScan(
          "(`  UNNAMED3`)-[a:ACTS_IN]->(`  UNNAMED4`)",
          IndexOrderNone,
          "  UNNAMED0",
          "  UNNAMED2",
          "  UNNAMED1"
        )
        .eager(ListSet(
          ReadCreateConflict.withConflict(Conflict(Id(8), Id(4))),
          ReadCreateConflict.withConflict(Conflict(Id(8), Id(6))),
          TypeReadSetConflict(relTypeName("ACTS_IN")).withConflict(Conflict(Id(8), Id(6)))
        ))
        .create(
          createNodeFull("  UNNAMED0"),
          createNodeFull("  UNNAMED2"),
          createRelationship("  UNNAMED1", "  UNNAMED0", "ACTS_IN", "  UNNAMED2", OUTGOING)
        )
        .argument()
        .build()
  }

  test("plan relationship vector index search with another MATCH with no overlapping entities") {
    val planner = plannerBuilder().build()

    val query =
      """MATCH (person:Person)
        |MATCH ()-[r:ACTS_IN]->()
        |  SEARCH r IN (
        |    VECTOR INDEX actsInScript
        |    FOR $embedding
        |    LIMIT 10
        |  )
        |RETURN person.name, r.script""".stripMargin

    val plan = planner.plan(CypherVersion.Cypher25, query)

    plan shouldEqual
      planner.planBuilder()
        .produceResults("`person.name`", "`r.script`")
        .projection("cacheN[person.name] AS `person.name`", "cacheR[r.script] AS `r.script`")
        .cartesianProduct()
        .|.cacheProperties("cacheNFromStore[person.name]")
        .|.nodeByLabelScan("person", "Person")
        .cacheProperties("cacheRFromStore[r.script]")
        .relationshipVectorIndexSearch(
          pattern = "()-[r]->()",
          typeNames = Seq("ACTS_IN"),
          properties = actsInScriptProperties,
          indexName = "actsInScript",
          vector = "$embedding",
          limit = "10",
          getValueFromIndex = Map("script" -> DoNotGetValue, "workingDays" -> DoNotGetValue)
        )
        .build()
  }

  test("should check for type when planning RelationshipVectorIndexSearch") {
    val planner = plannerBuilder().build()
    // Since a relationship can only have one type, the filter on r:CONTRIBUTED expects r to have type contributed.
    // The filter on r:ACTS_IN is implicit in the vector index search.
    // This should result in an empty result set, and the generated plan should reflect that by planning the filter.
    val query =
      """MATCH ()-[r:CONTRIBUTED]->()
        |  SEARCH r IN (
        |    VECTOR INDEX actsInScript
        |    FOR $embedding
        |    LIMIT 10
        |  )
        |RETURN r.plot""".stripMargin

    val plan = planner.plan(CypherVersion.Cypher25, query)

    val expectedPlan =
      planner.planBuilder()
        .produceResults("`r.plot`")
        .projection("r.plot AS `r.plot`")
        .filter(hasTypes("r", "CONTRIBUTED"))
        .relationshipVectorIndexSearch(
          "()-[r]->()",
          Seq("ACTS_IN"),
          actsInScriptProperties,
          "actsInScript",
          "$embedding",
          "10"
        )
        .build()

    plan shouldEqual expectedPlan
  }

  test(
    "should ignore unsolved relationship type in a disjunction if RelationshipVectorIndexSearch implies the other type"
  ) {
    val planner = plannerBuilder().build()

    val query =
      """MATCH ()-[r:CONTRIBUTED|ACTS_IN]->()
        |  SEARCH r IN (
        |    VECTOR INDEX actsInScript
        |    FOR $embedding
        |    LIMIT 10
        |  )
        |RETURN r.plot""".stripMargin

    val plan = planner.plan(CypherVersion.Cypher25, query)

    plan shouldEqual
      planner.planBuilder()
        .produceResults("`r.plot`")
        .projection("r.plot AS `r.plot`")
        .relationshipVectorIndexSearch(
          "()-[r]->()",
          Seq("ACTS_IN"),
          actsInScriptProperties,
          "actsInScript",
          "$embedding",
          "10"
        )
        .build()
  }

  private val valuesToCompare = Seq(
    ("8", literalInt(8)),
    ("$parameter", parameter("parameter", CTAny))
  )

  private val comparisons: Seq[(String, QueryExpression[Expression])] = valuesToCompare.flatMap {
    case (cypher, expression) =>
      Seq(
        (s"IN [ $cypher ]", single(expression)),
        (s"= $cypher", single(expression)),
        (s"< $cypher", rangeExpression(lt(expression))),
        (s"<= $cypher", rangeExpression(lte(expression))),
        (s"> $cypher", rangeExpression(gt(expression))),
        (s">= $cypher", rangeExpression(gte(expression)))
      )
  } ++ Seq(
    ("IS NOT NULL", ExistenceQueryExpression),
    ("IS NULL", NonExistenceQueryExpression)
  )

  test("plan node vector search with inlined predicate") {
    val planner =
      plannerBuilder()
        .build()

    for ((comparison, comparisonExpression) <- comparisons) {
      withClue(comparison) {
        val query =
          s"""MATCH (movie:Movie)
             |  SEARCH movie IN (
             |    VECTOR INDEX moviePlots
             |    FOR $$embedding
             |    WHERE movie.imdbRating $comparison
             |    LIMIT 5
             |  )
             |RETURN movie""".stripMargin

        planner.plan(CypherVersion.Cypher25, query) should equal(
          planner.planBuilder()
            .produceResults("movie")
            .nodeVectorIndexSearch(
              node = "movie",
              labelNames = Seq("Movie"),
              properties = moviePlotsProperties,
              indexName = "moviePlots",
              vector = "$embedding",
              limit = "5",
              propertyFilter = Some(composite(comparisonExpression, AllQueryExpression))
            )
            .build()
        )
      }
    }
  }

  test("plan node vector search with inlined between predicate") {
    val planner =
      plannerBuilder()
        .build()

    val query =
      s"""MATCH (movie:Movie)
         |  SEARCH movie IN (
         |    VECTOR INDEX moviePlots
         |    FOR $$embedding
         |    WHERE movie.imdbRating < $$upperBound AND movie.imdbRating >= $$lowerBound AND movie.releaseYear = 1989
         |    LIMIT 5
         |  )
         |RETURN movie""".stripMargin

    planner.plan(CypherVersion.Cypher25, query) should equal(
      planner.planBuilder()
        .produceResults("movie")
        .nodeVectorIndexSearch(
          node = "movie",
          labelNames = Seq("Movie"),
          properties = moviePlotsProperties,
          indexName = "moviePlots",
          vector = "$embedding",
          limit = "5",
          propertyFilter = Some(composite(
            between(
              gte(parameter("lowerBound", CTAny)),
              lt(parameter("upperBound", CTAny))
            ),
            single(literalInt(1989))
          ))
        )
        .build()
    )
  }

  test("planning node vector search with inlined predicate should fail gracefully if the property is not indexed") {
    val planner =
      plannerBuilder()
        .build()

    for ((comparison, _) <- comparisons) {
      withClue(comparison) {
        val query =
          s"""MATCH (movie:Movie)
             |  SEARCH movie IN (
             |    VECTOR INDEX moviePlots
             |    FOR $$embedding
             |    WHERE movie.imdbVotes $comparison
             |    LIMIT 5
             |  )
             |RETURN movie""".stripMargin

        val exception =
          the[IndexSearchException] thrownBy {
            planner.plan(CypherVersion.Cypher25, query)
          }

        exception should not equal null
        exception.getMessage should equal(
          "22ND3: The property `imdbVotes` is not an additional property for vector search with filters on the vector index `moviePlots`."
        )
      }
    }
  }

  test("plan relationship vector search with inlined predicate") {
    val planner =
      plannerBuilder()
        .build()

    for ((comparison, comparisonExpression) <- comparisons) {
      withClue(comparison) {
        for (direction <- Seq(("-", "->"), ("<-", "-"), ("-", "-"))) {
          val query =
            s"""MATCH ()${direction._1}[r:ACTS_IN]${direction._2}()
               |  SEARCH r IN (
               |    VECTOR INDEX actsInScript
               |    FOR $$embedding
               |    WHERE r.workingDays $comparison
               |    LIMIT 5
               |  )
               |RETURN r""".stripMargin

          withClue(s"Testing direction: ${direction._1}[r:CONTRIBUTED]${direction._2}") {
            val properties = Seq("script", "workingDays")
            planner.plan(CypherVersion.Cypher25, query) should equal(
              planner.planBuilder()
                .produceResults("r")
                .relationshipVectorIndexSearch(
                  pattern = s"()${direction._1}[r]${direction._2}()",
                  typeNames = Seq("ACTS_IN"),
                  properties = properties,
                  indexName = "actsInScript",
                  vector = "$embedding",
                  limit = "5",
                  propertyFilter = Some(comparisonExpression)
                )
                .build()
            )
          }
        }
      }
    }
  }

  test("don't solve predicates already inlined in SEARCH") {
    val planner = plannerBuilder().build()
    val query = """MATCH (movie:Movie)
                  |WHERE
                  |  movie.releaseYear > 2000 AND
                  |  movie.releaseYear < 2010 AND
                  |  movie.imdbRating > 8
                  |SEARCH movie IN (
                  |  VECTOR INDEX moviePlots
                  |  FOR $embedding
                  |  WHERE
                  |    movie.releaseYear < 2010 AND
                  |    movie.imdbRating > 8
                  |  LIMIT 10
                  |)
                  |RETURN movie.plot""".stripMargin
    val plan = planner.plan(CypherVersion.Cypher25, query).stripProduceResults
    plan shouldEqual planner.subPlanBuilder()
      .projection("movie.plot AS `movie.plot`")
      .filter("movie.releaseYear > 2000")
      .nodeVectorIndexSearch(
        node = "movie",
        labelNames = Seq("Movie"),
        properties = Seq("plot", "imdbRating", "releaseYear"),
        indexName = "moviePlots",
        vector = "$embedding",
        limit = "10",
        propertyFilter = Some(
          composite(
            rangeExpression(gt(literalInt(8))),
            rangeExpression(lt(literalInt(2010)))
          )
        )
      )
      .build()
  }

  test("plan node vector search with COLLECT subquery in property filter") {
    val planner = plannerBuilder().build()

    val query =
      """MATCH (movie:Movie)
        |  SEARCH movie IN (
        |    VECTOR INDEX moviePlots
        |    FOR $embedding
        |    WHERE movie.releaseYear IN COLLECT { MATCH (m:Movie) RETURN m.releaseYear }
        |    LIMIT 5
        |  )
        |RETURN movie""".stripMargin

    planner.plan(CypherVersion.Cypher25, query) shouldEqual
      planner.planBuilder()
        .produceResults("movie")
        .apply()
        .|.nodeVectorIndexSearch(
          node = "movie",
          labelNames = Seq("Movie"),
          properties = moviePlotsProperties,
          indexName = "moviePlots",
          vector = "$embedding",
          limit = "5",
          propertyFilter = Some(composite(AllQueryExpression, many(varFor("anon_0")))),
          argumentIds = Set("anon_0")
        )
        .rollUpApply("anon_0", "m.releaseYear")
        .|.projection("m.releaseYear AS `m.releaseYear`")
        .|.nodeByLabelScan("m", "Movie")
        .argument()
        .build()
  }

  test("plan undirected relationship vector search with COLLECT subqueries in both entity and property filters") {
    val planner = plannerBuilder().build()

    val query =
      """MATCH ()-[r:ACTS_IN]-()
        |  SEARCH r IN (
        |    VECTOR INDEX actsInScript
        |    FOR $embedding
        |    WHERE id(r) IN COLLECT { MATCH ()-[r1:ACTS_IN]->() RETURN id(r1) }
        |      AND r.workingDays IN COLLECT { MATCH ()-[r2:ACTS_IN]->() RETURN r2.workingDays }
        |    LIMIT 5
        |  )
        |RETURN r""".stripMargin

    planner.plan(CypherVersion.Cypher25, query) shouldEqual
      planner.planBuilder()
        .produceResults("r")
        .apply()
        .|.relationshipVectorIndexSearch(
          pattern = "()-[r]-()",
          typeNames = Seq("ACTS_IN"),
          properties = actsInScriptProperties,
          indexName = "actsInScript",
          vector = "$embedding",
          limit = "5",
          entityFilter = matchEntities(varFor("anon_0")),
          propertyFilter = Some(many(varFor("anon_1"))),
          argumentIds = Set("anon_0", "anon_1")
        )
        .rollUpApply("anon_1", "r2.workingDays")
        .|.projection("r2.workingDays AS `r2.workingDays`")
        .|.relationshipTypeScan("()-[r2:ACTS_IN]->()")
        .rollUpApply("anon_0", "id(r1)")
        .|.projection("id(r1) AS `id(r1)`")
        .|.relationshipTypeScan("()-[r1:ACTS_IN]->()")
        .argument()
        .build()
  }

  test("should apply selectivities of inlined SEARCH predicates to vector search cardinality") {
    val planner = plannerBuilder().build()

    case class TestPredicate(
      queryText: String,
      queryTextWithCaching: String,
      searchQuery: QueryExpression[Expression],
      selectivity: Selectivity
    )

    val imdbRatingEquals8 = TestPredicate(
      "movie.imdbRating = 8",
      "movie.imdbRating = 8",
      single(literalInt(8)),
      PlannerDefaults.DEFAULT_EQUALITY_SELECTIVITY * PlannerDefaults.DEFAULT_PROPERTY_SELECTIVITY
    )

    val releaseYearLessThan2010 = TestPredicate(
      "movie.releaseYear < 2010",
      "movie.releaseYear < 2010",
      rangeExpression(lt(literalInt(2010))),
      PlannerDefaults.DEFAULT_RANGE_SELECTIVITY
    )

    for {
      imdbRatingPred <- Seq(None, Some(imdbRatingEquals8))
      releaseYearPred <- Seq(None, Some(releaseYearLessThan2010))
      if imdbRatingPred.isDefined || releaseYearPred.isDefined
      inlinePredicates <- Seq(true, false)
    } withClue(
      s"\nimdbRatingPred: $imdbRatingPred\nreleaseYearPred: $releaseYearPred\ninlinePredicates: $inlinePredicates\n"
    ) {

      val queryExpression: String = Seq(imdbRatingPred, releaseYearPred).flatten.map(_.queryText).mkString(" AND ")
      val planExpressions: Seq[String] = Seq(imdbRatingPred, releaseYearPred).flatten.map(_.queryTextWithCaching)

      val whereClause = "WHERE " + queryExpression

      val searchFilter = composite(
        imdbRatingPred.map(_.searchQuery).getOrElse(AllQueryExpression),
        releaseYearPred.map(_.searchQuery).getOrElse(AllQueryExpression)
      )

      val limit = 10
      val query =
        s"""MATCH (movie:Movie)
           |${if (inlinePredicates) "" else whereClause}
           |SEARCH movie IN (
           |  VECTOR INDEX moviePlots
           |  FOR $$embedding
           |  ${if (inlinePredicates) whereClause else ""}
           |  LIMIT $limit
           |)
           |RETURN movie.plot AS result""".stripMargin

      val expectedCardinality =
        limit *
          Seq(imdbRatingPred, releaseYearPred)
            .flatten
            .map(_.selectivity.factor)
            .product

      def expectedPlanBuilder(forPlanner: StatisticsBackedLogicalPlanningConfiguration) = forPlanner.subPlanBuilder()
        .produceResults("result").withCardinality(expectedCardinality)
        .projection("movie.plot AS result").withCardinality(expectedCardinality)
        .planIf(!inlinePredicates)(_.filter(planExpressions: _*).withCardinality(expectedCardinality))
        .nodeVectorIndexSearch(
          node = "movie",
          labelNames = Seq("Movie"),
          properties = Seq("plot", "imdbRating", "releaseYear"),
          indexName = "moviePlots",
          vector = "$embedding",
          limit = "10",
          propertyFilter = Option.when(inlinePredicates)(searchFilter)
        ).withCardinality(if (inlinePredicates) expectedCardinality else limit)

      val actualPlanState = planner.planState(CypherVersion.Cypher25, query)

      withClue(s"query:\n$query\nexpectedCardinality: $expectedCardinality\n") {
        actualPlanState should haveSamePlanAndCardinalitiesAsBuilder(expectedPlanBuilder(planner))
        if (inlinePredicates) {
          val enabledPlanner = plannerBuilder()
            .withSetting(GraphDatabaseInternalSettings.use_match_filter_for_simple_patterns, Boolean.box(true))
            .build()
          enabledPlanner.planState(CypherVersion.Cypher25, query) should
            haveSamePlanAndCardinalitiesAsBuilder(expectedPlanBuilder(enabledPlanner))
        }
      }
    }
  }

  test("plan relationship vector index search with a previously bound relationship and a hidden type selection") {
    val planner = plannerBuilder()
      .enableDeduplicateNames(false)
      .build()

    val query =
      """MATCH ()-[r:CONTRIBUTED]->()
        |WITH r
        |MATCH ()-[r:CONTRIBUTED]->()
        |  SEARCH r IN (
        |    VECTOR INDEX actsInScript
        |    FOR $embedding
        |    LIMIT 10
        |  )
        |RETURN r.plot""".stripMargin

    val planState = planner.planState(CypherVersion.Cypher25, query)

    planState.logicalPlan shouldEqual
      planner.planBuilder()
        .produceResults("`r.plot`")
        .projection("r.plot AS `r.plot`")
        .filter("`  r@0` = r", "r:CONTRIBUTED")
        .cartesianProduct()
        .|.relationshipTypeScan("()-[r:CONTRIBUTED]->()")
        .relationshipVectorIndexSearch(
          pattern = "()-[`  r@0`]->()",
          typeNames = Seq("ACTS_IN"),
          properties = actsInScriptProperties,
          indexName = "actsInScript",
          vector = "$embedding",
          limit = "10",
          getValueFromIndex = Map("script" -> DoNotGetValue, "workingDays" -> DoNotGetValue)
        )
        .build()

    val selections = planState.logicalPlan.folder.findAllByClass[Selection]
    selections should not be empty
    selections.foreach { s =>
      withClue(s"labelAndRelTypeInfos should be defined for Selection with id ${s.id}:") {
        planState.planningAttributes.labelAndRelTypeInfos.isDefinedAt(s.id) shouldBe true
      }
    }
  }

  test(
    "should not get the property value from the index when it is not needed afterwards with simple-pattern match-filter enabled"
  ) {
    val planner = plannerBuilder()
      .withSetting(GraphDatabaseInternalSettings.use_match_filter_for_simple_patterns, Boolean.box(true))
      .build()
    val query =
      """MATCH (movie:Movie)
        |  SEARCH movie IN (
        |    VECTOR INDEX moviePlots
        |    FOR $embedding
        |    LIMIT 10
        |  )
        |RETURN movie.p1""".stripMargin

    val plan = planner.plan(CypherVersion.Cypher25, query)

    plan shouldEqual
      planner.planBuilder()
        .produceResults("`movie.p1`")
        .projection("movie.p1 AS `movie.p1`")
        .nodeVectorIndexSearch(
          node = "movie",
          labelNames = Seq("Movie"),
          properties = moviePlotsProperties,
          indexName = "moviePlots",
          vector = "$embedding",
          limit = "10"
        )
        .build()
  }

  test("should plan score filter in a query with multiple MATCH clauses with simple-pattern match-filter enabled") {
    val planner = plannerBuilder()
      .withSetting(GraphDatabaseInternalSettings.use_match_filter_for_simple_patterns, Boolean.box(true))
      .build()

    val query =
      """MATCH (movie:Movie)
        |  SEARCH movie IN (
        |    VECTOR INDEX moviePlots
        |    FOR $embedding
        |    LIMIT 10
        |  ) SCORE AS similarity
        |WHERE similarity > 0.8
        |MATCH (node)
        |RETURN movie.plot, similarity, node""".stripMargin

    val plan = planner.plan(CypherVersion.Cypher25, query)
    plan shouldEqual planner.planBuilder()
      .produceResults("`movie.plot`", "similarity", "node")
      .projection("cacheN[movie.plot] AS `movie.plot`")
      .apply()
      .|.allNodeScan("node", "movie", "similarity")
      .cacheProperties("cacheNFromStore[movie.plot]")
      .filter("similarity > 0.8")
      .nodeVectorIndexSearch(
        node = "movie",
        labelNames = Seq("Movie"),
        properties = Seq("plot", "imdbRating", "releaseYear"),
        indexName = "moviePlots",
        vector = "$embedding",
        limit = "10",
        score = "similarity"
      )
      .build()
  }

  test(
    "should keep predicates depending on both score and node after SEARCH with simple-pattern match-filter enabled"
  ) {
    val planner = plannerBuilder()
      .withSetting(GraphDatabaseInternalSettings.use_match_filter_for_simple_patterns, Boolean.box(true))
      .build()

    val query =
      """MATCH (movie:Movie)
        |  SEARCH movie IN (
        |    VECTOR INDEX moviePlots
        |    FOR $embedding
        |    LIMIT 10
        |  ) SCORE AS similarity
        |WHERE similarity > movie.p1
        |RETURN movie, similarity""".stripMargin

    planner.plan(CypherVersion.Cypher25, query) shouldEqual planner.planBuilder()
      .produceResults("movie", "similarity")
      .filter("movie.p1 < similarity")
      .nodeVectorIndexSearch(
        node = "movie",
        labelNames = Seq("Movie"),
        properties = moviePlotsProperties,
        indexName = "moviePlots",
        vector = "$embedding",
        limit = "10",
        score = "similarity"
      )
      .build()
  }

  test("should restrict MATCH candidates when a separate score predicate is present") {
    val planner = plannerBuilder()
      .withSetting(GraphDatabaseInternalSettings.use_match_filter_for_simple_patterns, Boolean.box(true))
      .build()

    val query =
      """MATCH (movie:Movie)
        |  SEARCH movie IN (
        |    VECTOR INDEX moviePlots
        |    FOR $embedding
        |    LIMIT 10
        |  ) SCORE AS similarity
        |WHERE movie.p1 > 0 AND similarity > 0.8
        |RETURN movie, similarity""".stripMargin

    planner.plan(CypherVersion.Cypher25, query) shouldEqual planner.planBuilder()
      .produceResults("movie", "similarity")
      .filter("similarity > 0.8")
      .projection("record.inner_movie AS movie")
      .unwind("group.rows AS record")
      .apply()
      .|.valueHashJoin("group.inner_movie = movie")
      .|.|.nodeVectorIndexSearch(
        node = "movie",
        labelNames = Seq("Movie"),
        properties = moviePlotsProperties,
        indexName = "moviePlots",
        vector = "$embedding",
        limit = "10",
        score = "similarity",
        entityFilter = preparedEntityFilter(varFor("candidateIds")),
        argumentIds = Set("candidateIds", "groups")
      )
      .|.unwind("groups AS group")
      .|.argument("candidateIds", "groups")
      .aggregation(
        Map.empty,
        Map(
          "candidateIds" -> compileEntityFilter(id(varFor("inner_movie")), "moviePlots"),
          "groups" -> collect(mapOf("inner_movie" -> varFor("inner_movie"), "rows" -> varFor("rows")))
        )
      )
      .aggregation(
        Map("inner_movie" -> varFor("inner_movie")),
        Map("rows" -> collect(mapOf("inner_movie" -> varFor("inner_movie"))))
      )
      .filter("inner_movie.p1 > 0")
      .nodeByLabelScan("inner_movie", "Movie")
      .build()
  }

  test(
    "plan relationship vector index search with predicates on relationship with simple-pattern match-filter enabled"
  ) {
    val planner = plannerBuilder()
      .withSetting(GraphDatabaseInternalSettings.use_match_filter_for_simple_patterns, Boolean.box(true))
      .build()

    val query =
      """MATCH ()-[r]->() WHERE r.prop > 50 and r.prop2 CONTAINS "running"
        |  SEARCH r IN (
        |    VECTOR INDEX actsInScript
        |    FOR $embedding
        |    LIMIT 10
        |  )
        |RETURN r.plot""".stripMargin

    val plan = planner.plan(CypherVersion.Cypher25, query)

    plan shouldEqual
      planner.planBuilder()
        .produceResults("`r.plot`")
        .projection("r.plot AS `r.plot`")
        .projection("record.inner_r AS r")
        .unwind("group.rows AS record")
        .apply()
        .|.valueHashJoin("group.inner_r = r")
        .|.|.relationshipVectorIndexSearch(
          pattern = "()-[r]->()",
          typeNames = Seq("ACTS_IN"),
          properties = Seq("script", "workingDays"),
          indexName = "actsInScript",
          vector = "$embedding",
          limit = "10",
          entityFilter = preparedEntityFilter(varFor("candidateIds")),
          argumentIds = Set("candidateIds", "groups"),
          getValueFromIndex = Map("script" -> DoNotGetValue, "workingDays" -> DoNotGetValue)
        )
        .|.unwind("groups AS group")
        .|.argument("candidateIds", "groups")
        .aggregation(
          Map.empty,
          Map(
            "candidateIds" -> compileEntityFilter(id(varFor("inner_r")), "actsInScript"),
            "groups" -> collect(mapOf("inner_r" -> varFor("inner_r"), "rows" -> varFor("rows")))
          )
        )
        .aggregation(
          Map("inner_r" -> varFor("inner_r")),
          Map("rows" -> collect(mapOf("inner_r" -> varFor("inner_r"))))
        )
        .filter("inner_r.prop2 CONTAINS 'running'", "inner_r.prop > 50")
        .allRelationshipsScan("()-[inner_r]->()")
        .build()
  }

  test("should use getDegree when using vector search with simple-pattern match-filter enabled") {
    val planner = plannerBuilder()
      .withSetting(GraphDatabaseInternalSettings.use_match_filter_for_simple_patterns, Boolean.box(true))
      .build()

    val query =
      """MATCH (movie:Movie)
        |  WHERE NOT (movie)-[]->()
        |  SEARCH movie IN (
        |    VECTOR INDEX moviePlots
        |    FOR $embedding
        |    LIMIT 10
        |  )
        |RETURN movie""".stripMargin

    val plan = planner.plan(CypherVersion.Cypher25, query)

    plan shouldEqual
      planner.planBuilder()
        .produceResults("movie")
        .projection("record.inner_movie AS movie")
        .unwind("group.rows AS record")
        .apply()
        .|.valueHashJoin("group.inner_movie = movie")
        .|.|.nodeVectorIndexSearch(
          node = "movie",
          labelNames = Seq("Movie"),
          properties = moviePlotsProperties,
          indexName = "moviePlots",
          vector = "$embedding",
          limit = "10",
          entityFilter = preparedEntityFilter(varFor("candidateIds")),
          argumentIds = Set("candidateIds", "groups")
        )
        .|.unwind("groups AS group")
        .|.argument("candidateIds", "groups")
        .aggregation(
          Map.empty,
          Map(
            "candidateIds" -> compileEntityFilter(id(varFor("inner_movie")), "moviePlots"),
            "groups" -> collect(mapOf("inner_movie" -> varFor("inner_movie"), "rows" -> varFor("rows")))
          )
        )
        .aggregation(
          Map("inner_movie" -> varFor("inner_movie")),
          Map("rows" -> collect(mapOf("inner_movie" -> varFor("inner_movie"))))
        )
        .filter(not(hasDegreeGreater("inner_movie", OUTGOING, literalInt(0))))
        .nodeByLabelScan("inner_movie", "Movie")
        .build()
  }

  test(
    "should solve clause-level predicates in the inner pattern and keep inlined predicates in the index with simple-pattern match-filter enabled"
  ) {
    val planner = plannerBuilder()
      .withSetting(GraphDatabaseInternalSettings.use_match_filter_for_simple_patterns, Boolean.box(true))
      .build()
    val query = """MATCH (movie:Movie)
                  |WHERE
                  |  movie.releaseYear > 2000 AND
                  |  movie.releaseYear < 2010 AND
                  |  movie.imdbRating > 8
                  |SEARCH movie IN (
                  |  VECTOR INDEX moviePlots
                  |  FOR $embedding
                  |  WHERE
                  |    movie.releaseYear < 2010 AND
                  |    movie.imdbRating > 8
                  |  LIMIT 10
                  |)
                  |RETURN movie.plot""".stripMargin
    val plan = planner.plan(CypherVersion.Cypher25, query).stripProduceResults
    plan shouldEqual planner.subPlanBuilder()
      .projection("movie.plot AS `movie.plot`")
      .projection("record.inner_movie AS movie")
      .unwind("group.rows AS record")
      .apply()
      .|.valueHashJoin("group.inner_movie = movie")
      .|.|.nodeVectorIndexSearch(
        node = "movie",
        labelNames = Seq("Movie"),
        properties = Seq("plot", "imdbRating", "releaseYear"),
        indexName = "moviePlots",
        vector = "$embedding",
        limit = "10",
        entityFilter = preparedEntityFilter(varFor("candidateIds")),
        argumentIds = Set("candidateIds", "groups"),
        propertyFilter = Some(
          composite(
            rangeExpression(gt(literalInt(8))),
            rangeExpression(lt(literalInt(2010)))
          )
        )
      )
      .|.unwind("groups AS group")
      .|.argument("candidateIds", "groups")
      .aggregation(
        Map.empty,
        Map(
          "candidateIds" -> compileEntityFilter(id(varFor("inner_movie")), "moviePlots"),
          "groups" -> collect(mapOf("inner_movie" -> varFor("inner_movie"), "rows" -> varFor("rows")))
        )
      )
      .aggregation(
        Map("inner_movie" -> varFor("inner_movie")),
        Map("rows" -> collect(mapOf("inner_movie" -> varFor("inner_movie"))))
      )
      .filter("inner_movie.releaseYear > 2000", "inner_movie.releaseYear < 2010", "inner_movie.imdbRating > 8")
      .nodeByLabelScan("inner_movie", "Movie")
      .build()
  }
}

abstract class VectorSearchWithComplexPatternPlanningIntegrationTestBase
    extends VectorSearchPlanningIntegrationTestBase {

  override protected def plannerBuilder(): StatisticsBackedLogicalPlanningConfigurationBuilder =
    super.plannerBuilder()
      .addSemanticFeature(VectorSearchWithComplexPattern)

  extension (str: String) {

    def at(pos: Int): String = {
      val name = AnonymousVariableNameGenerator.includeName(str, AnonymousVariableNameGenerator.anonymousVarName(pos))
      s"`$name`"
    }

    def unbacktick: String = str.stripPrefix("`").stripSuffix("`")

    def toVar: Variable = varFor(str)
  }

  private def anonVarName(pos: Int): String = {
    s"`${AnonymousVariableNameGenerator.anonymousVarName(pos)}`"
  }

  test("single-hop pattern") {
    val planner = plannerBuilder()
      .enableDeduplicateNames(false)
      .build()

    val query =
      """MATCH (director:Person)-[:DIRECTED]->(movie:Movie)
        |  WHERE director.born > 1950
        |  SEARCH movie IN (
        |    VECTOR INDEX moviePlots
        |    FOR $embedding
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
      .|.|.nodeVectorIndexSearch(
        node = movie2.unbacktick,
        labelNames = Seq("Movie"),
        properties = moviePlotsProperties,
        indexName = "moviePlots",
        vector = "$embedding",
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

  test("every retained variable is buffered and restored, including relationships") {
    val planner = plannerBuilder()
      .enableDeduplicateNames(false)
      .build()

    val query =
      """MATCH (director:Person)-[rel:DIRECTED]->(movie:Movie)
        |  SEARCH movie IN (
        |    VECTOR INDEX moviePlots
        |    FOR $embedding
        |    LIMIT 10
        |  )
        |RETURN director, rel, movie""".stripMargin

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
      .projection(s"$record8.$director0 AS director", s"$record8.$movie1 AS movie", s"$record8.$rel2 AS rel")
      .unwind(s"$group6.$rows7 AS $record8")
      .apply()
      .|.valueHashJoin(s"$group6.$movie1 = $movie3")
      .|.|.nodeVectorIndexSearch(
        node = movie3.unbacktick,
        labelNames = Seq("Movie"),
        properties = moviePlotsProperties,
        indexName = "moviePlots",
        vector = "$embedding",
        limit = "10",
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

  test("variables that are not retained are not buffered, but multiplicity is preserved") {
    val planner = plannerBuilder()
      .enableDeduplicateNames(false)
      .build()

    val query =
      """MATCH (director:Person)-[:DIRECTED]->(movie:Movie)
        |  SEARCH movie IN (
        |    VECTOR INDEX moviePlots
        |    FOR $embedding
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
      .|.|.nodeVectorIndexSearch(
        node = movie2.unbacktick,
        labelNames = Seq("Movie"),
        properties = moviePlotsProperties,
        indexName = "moviePlots",
        vector = "$embedding",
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

  test("multi-hop pattern with two retained variables") {
    val planner = plannerBuilder()
      .enableDeduplicateNames(false)
      .build()

    val query =
      """MATCH (actor:Person)-[:ACTS_IN]->(movie:Movie)<-[:DIRECTED]-(director:Person)
        |  SEARCH movie IN (
        |    VECTOR INDEX moviePlots
        |    FOR $embedding
        |    LIMIT 10
        |  )
        |RETURN actor.name AS actor, director.name AS director, movie.title AS title""".stripMargin

    val actor0 = "actor".at(0)
    val director1 = "director".at(1)
    val actor2 = "actor".at(2)
    val director3 = "director".at(3)
    val innerActor4 = "inner_actor".at(4)
    val innerDirector5 = "inner_director".at(5)
    val innerMovie6 = "inner_movie".at(6)
    val movie7 = "movie".at(7)
    val candidateIds8 = "candidateIds".at(8)
    val groups9 = "groups".at(9)
    val group10 = "group".at(10)
    val rows11 = "rows".at(11)
    val record12 = "record".at(12)

    val plan = planner.plan(CypherVersion.Cypher25, query).stripProduceResults
    plan shouldEqual planner.subPlanBuilder()
      .projection(s"$actor0.name AS $actor2", s"$director1.name AS $director3", "movie.title AS title")
      .projection(
        s"$record12.$innerActor4 AS $actor0",
        s"$record12.$innerDirector5 AS $director1",
        s"$record12.$innerMovie6 AS movie"
      )
      .unwind(s"$group10.$rows11 AS $record12")
      .apply()
      .|.valueHashJoin(s"$group10.$innerMovie6 = $movie7")
      .|.|.nodeVectorIndexSearch(
        node = movie7.unbacktick,
        labelNames = Seq("Movie"),
        properties = moviePlotsProperties,
        indexName = "moviePlots",
        vector = "$embedding",
        limit = "10",
        entityFilter = preparedEntityFilter(candidateIds8.unbacktick.toVar),
        argumentIds = Set(candidateIds8.unbacktick, groups9.unbacktick)
      )
      .|.unwind(s"$groups9 AS $group10")
      .|.argument(candidateIds8.unbacktick, groups9.unbacktick)
      .aggregation(
        Map.empty,
        Map(
          candidateIds8.unbacktick -> compileEntityFilter(id(innerMovie6.unbacktick.toVar), "moviePlots"),
          groups9.unbacktick -> collect(mapOf(
            innerMovie6.unbacktick -> innerMovie6.unbacktick.toVar,
            rows11.unbacktick -> rows11.unbacktick.toVar
          ))
        )
      )
      .aggregation(
        Map(innerMovie6.unbacktick -> innerMovie6.unbacktick.toVar),
        Map(
          rows11.unbacktick -> collect(mapOf(
            innerActor4.unbacktick -> innerActor4.unbacktick.toVar,
            innerDirector5.unbacktick -> innerDirector5.unbacktick.toVar,
            innerMovie6.unbacktick -> innerMovie6.unbacktick.toVar
          ))
        )
      )
      .filter(s"$innerActor4:Person")
      .expandAll(s"($innerMovie6)<-[:ACTS_IN]-($innerActor4)")
      .filter(s"$innerMovie6:Movie")
      .expandAll(s"($innerDirector5)-[:DIRECTED]->($innerMovie6)")
      .nodeByLabelScan(innerDirector5, "Person")
      .build()
  }

  test("in-index property filter from SEARCH WHERE is combined with the entity filter") {
    val planner = plannerBuilder()
      .enableDeduplicateNames(false)
      .build()

    val query =
      """MATCH (director:Person)-[:DIRECTED]->(movie:Movie)
        |  SEARCH movie IN (
        |    VECTOR INDEX moviePlots
        |    FOR $embedding
        |    WHERE movie.imdbRating > 8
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
      .|.|.nodeVectorIndexSearch(
        node = movie2.unbacktick,
        labelNames = Seq("Movie"),
        properties = moviePlotsProperties,
        indexName = "moviePlots",
        vector = "$embedding",
        limit = "10",
        entityFilter = preparedEntityFilter(candidateIds3.unbacktick.toVar),
        propertyFilter = Some(composite(rangeExpression(gt(literalInt(8))), AllQueryExpression)),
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

  test("explicit entity filter from SEARCH WHERE is intersected with the implicit match-filter") {
    val planner = plannerBuilder()
      .enableDeduplicateNames(false)
      .build()

    val query =
      """MATCH (director:Person)-[:DIRECTED]->(movie:Movie)
        |  SEARCH movie IN (
        |    VECTOR INDEX moviePlots
        |    FOR $embedding
        |    WHERE movie IN $candidates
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
      .|.|.nodeVectorIndexSearch(
        node = movie2.unbacktick,
        labelNames = Seq("Movie"),
        properties = moviePlotsProperties,
        indexName = "moviePlots",
        vector = "$embedding",
        limit = "10",
        entityFilter = intersection(parameter("candidates", CTAny), candidateIds3.unbacktick.toVar),
        propertyFilter = Some(composite(AllQueryExpression, AllQueryExpression)),
        argumentIds = Set(candidateIds3.unbacktick, groups4.unbacktick)
      )
      .|.unwind(s"$groups4 AS $group5")
      .|.argument(candidateIds3.unbacktick, groups4.unbacktick)
      .aggregation(
        Map.empty,
        Map(
          candidateIds3.unbacktick -> collectDistinctIds(id(movie1.unbacktick.toVar)),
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

  test("explicit COLLECT entity filter from SEARCH WHERE is intersected with the implicit match-filter") {
    val planner = plannerBuilder()
      .enableDeduplicateNames(false)
      .build()

    val query =
      """MATCH (p:Person)-[:ACTS_IN]->(movie:Movie)
        |  SEARCH movie IN (
        |    VECTOR INDEX moviePlots
        |    FOR $embedding
        |    WHERE id(movie) IN COLLECT { MATCH (p)-[:DIRECTED]->(m:Movie) RETURN id(m) }
        |    LIMIT 10
        |  )
        |RETURN movie""".stripMargin

    val unnamed0 = anonVarName(0)
    val movie0 = "inner_movie".at(0)
    val p1 = "inner_p".at(1)
    val movie2 = "movie".at(2)
    val candidateIds3 = "candidateIds".at(3)
    val groups4 = "groups".at(4)
    val group5 = "group".at(5)
    val rows6 = "rows".at(6)
    val record7 = "record".at(7)

    val plan = planner.plan(CypherVersion.Cypher25, query).stripProduceResults
    plan shouldEqual planner.subPlanBuilder()
      .projection(s"$record7.$movie0 AS movie", s"$record7.$p1 AS p")
      .unwind(s"$group5.$rows6 AS $record7")
      .apply()
      .|.valueHashJoin(s"$group5.$movie0 = $movie2")
      .|.|.apply()
      .|.|.|.nodeVectorIndexSearch(
        node = movie2.unbacktick,
        labelNames = Seq("Movie"),
        properties = moviePlotsProperties,
        indexName = "moviePlots",
        vector = "$embedding",
        limit = "10",
        entityFilter = intersection(unnamed0.unbacktick.toVar, candidateIds3.unbacktick.toVar),
        propertyFilter = Some(composite(AllQueryExpression, AllQueryExpression)),
        argumentIds = Set(p1.unbacktick, candidateIds3.unbacktick, groups4.unbacktick, unnamed0.unbacktick)
      )
      .|.|.rollUpApply(unnamed0.unbacktick, "id(m)")
      .|.|.|.projection("id(m) AS `id(m)`")
      .|.|.|.filter("m:Movie")
      .|.|.|.expandAll(s"($p1)-[:DIRECTED]->(m)")
      .|.|.|.argument(p1.unbacktick)
      .|.|.argument(p1.unbacktick, candidateIds3.unbacktick, groups4.unbacktick)
      .|.unwind(s"$groups4 AS $group5")
      .|.argument(p1.unbacktick, candidateIds3.unbacktick, groups4.unbacktick)
      .aggregation(
        Map(p1.unbacktick -> p1.unbacktick.toVar),
        Map(
          candidateIds3.unbacktick -> collectDistinctIds(id(movie0.unbacktick.toVar)),
          groups4.unbacktick -> collect(mapOf(
            movie0.unbacktick -> movie0.unbacktick.toVar,
            rows6.unbacktick -> rows6.unbacktick.toVar
          ))
        )
      )
      .aggregation(
        Map(p1.unbacktick -> p1.unbacktick.toVar, movie0.unbacktick -> movie0.unbacktick.toVar),
        Map(
          rows6.unbacktick -> collect(mapOf(
            movie0.unbacktick -> movie0.unbacktick.toVar,
            p1.unbacktick -> p1.unbacktick.toVar
          ))
        )
      )
      .filter(s"$movie0:Movie")
      .expandAll(s"($p1)-[:ACTS_IN]->($movie0)")
      .nodeByLabelScan(p1, "Person")
      .build()
  }

  test("pattern WHERE predicate on an indexed property is solved in the pattern") {
    val planner = plannerBuilder()
      .enableDeduplicateNames(false)
      .build()

    val query =
      """MATCH (director:Person)-[:DIRECTED]->(movie:Movie)
        |  WHERE movie.releaseYear = 1989
        |  SEARCH movie IN (
        |    VECTOR INDEX moviePlots
        |    FOR $embedding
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
      .|.|.nodeVectorIndexSearch(
        node = movie2.unbacktick,
        labelNames = Seq("Movie"),
        properties = moviePlotsProperties,
        indexName = "moviePlots",
        vector = "$embedding",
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
      .filter(s"$movie1.releaseYear = 1989", s"$movie1:Movie")
      .expandAll(s"($director0)-[:DIRECTED]->($movie1)")
      .nodeByLabelScan(director0, "Person")
      .build()
  }

  test("disconnected components are connected via CartesianProduct below the aggregations") {
    val planner = plannerBuilder()
      .enableDeduplicateNames(false)
      .build()

    val query =
      """MATCH (person:Person), (director:Person)-[:DIRECTED]->(movie:Movie)
        |  SEARCH movie IN (
        |    VECTOR INDEX moviePlots
        |    FOR $embedding
        |    LIMIT 10
        |  )
        |RETURN person.name AS person, director.name AS director, movie.title AS title""".stripMargin

    val person0 = "person".at(0)
    val director1 = "director".at(1)
    val person2 = "person".at(2)
    val director3 = "director".at(3)
    val innerDirector4 = "inner_director".at(4)
    val innerPerson5 = "inner_person".at(5)
    val innerMovie6 = "inner_movie".at(6)
    val movie7 = "movie".at(7)
    val candidateIds8 = "candidateIds".at(8)
    val groups9 = "groups".at(9)
    val group10 = "group".at(10)
    val rows11 = "rows".at(11)
    val record12 = "record".at(12)

    val plan = planner.plan(CypherVersion.Cypher25, query).stripProduceResults
    plan shouldEqual planner.subPlanBuilder()
      .projection(s"$person0.name AS $person2", s"$director1.name AS $director3", "movie.title AS title")
      .projection(
        s"$record12.$innerDirector4 AS $director1",
        s"$record12.$innerPerson5 AS $person0",
        s"$record12.$innerMovie6 AS movie"
      )
      .unwind(s"$group10.$rows11 AS $record12")
      .apply()
      .|.valueHashJoin(s"$group10.$innerMovie6 = $movie7")
      .|.|.nodeVectorIndexSearch(
        node = movie7.unbacktick,
        labelNames = Seq("Movie"),
        properties = moviePlotsProperties,
        indexName = "moviePlots",
        vector = "$embedding",
        limit = "10",
        entityFilter = preparedEntityFilter(candidateIds8.unbacktick.toVar),
        argumentIds = Set(candidateIds8.unbacktick, groups9.unbacktick)
      )
      .|.unwind(s"$groups9 AS $group10")
      .|.argument(candidateIds8.unbacktick, groups9.unbacktick)
      .aggregation(
        Map.empty,
        Map(
          candidateIds8.unbacktick -> compileEntityFilter(id(innerMovie6.unbacktick.toVar), "moviePlots"),
          groups9.unbacktick -> collect(mapOf(
            innerMovie6.unbacktick -> innerMovie6.unbacktick.toVar,
            rows11.unbacktick -> rows11.unbacktick.toVar
          ))
        )
      )
      .aggregation(
        Map(innerMovie6.unbacktick -> innerMovie6.unbacktick.toVar),
        Map(
          rows11.unbacktick -> collect(mapOf(
            innerDirector4.unbacktick -> innerDirector4.unbacktick.toVar,
            innerMovie6.unbacktick -> innerMovie6.unbacktick.toVar,
            innerPerson5.unbacktick -> innerPerson5.unbacktick.toVar
          ))
        )
      )
      .cartesianProduct()
      .|.filter(s"$innerMovie6:Movie")
      .|.expandAll(s"($innerDirector4)-[:DIRECTED]->($innerMovie6)")
      .|.nodeByLabelScan(innerDirector4, "Person")
      .nodeByLabelScan(innerPerson5, "Person")
      .build()
  }

  test("var-length relationship pattern") {
    val planner = plannerBuilder()
      .enableDeduplicateNames(false)
      .build()

    val query =
      """MATCH (movie:Movie)-[r*2..4]->(endNode)
        |  SEARCH movie IN (
        |    VECTOR INDEX moviePlots
        |    FOR $embedding
        |    LIMIT 10
        |  )
        |RETURN movie.plot AS plot""".stripMargin

    val endNode0 = "inner_endNode".at(0)
    val movie1 = "inner_movie".at(1)
    val r2 = "inner_r".at(2)
    val movie3 = "movie".at(3)
    val candidateIds4 = "candidateIds".at(4)
    val groups5 = "groups".at(5)
    val group6 = "group".at(6)
    val rows7 = "rows".at(7)
    val record8 = "record".at(8)

    val plan = planner.plan(CypherVersion.Cypher25, query).stripProduceResults
    plan shouldEqual planner.subPlanBuilder()
      .projection("movie.plot AS plot")
      .projection(
        s"$record8.$endNode0 AS endNode",
        s"$record8.$movie1 AS movie",
        s"$record8.$r2 AS r"
      )
      .unwind(s"$group6.$rows7 AS $record8")
      .apply()
      .|.valueHashJoin(s"$group6.$movie1 = $movie3")
      .|.|.nodeVectorIndexSearch(
        node = movie3.unbacktick,
        labelNames = Seq("Movie"),
        properties = moviePlotsProperties,
        indexName = "moviePlots",
        vector = "$embedding",
        limit = "10",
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
        Map(
          rows7.unbacktick -> collect(mapOf(
            endNode0.unbacktick -> endNode0.unbacktick.toVar,
            movie1.unbacktick -> movie1.unbacktick.toVar,
            r2.unbacktick -> r2.unbacktick.toVar
          ))
        )
      )
      .expand(s"($movie1)-[$r2*2..4]->($endNode0)")
      .nodeByLabelScan(movie1, "Movie")
      .build()
  }

  test("QPP with a singleton search variable") {
    val planner = plannerBuilder()
      .enableDeduplicateNames(false)
      .build()

    val query =
      """MATCH (movie:Movie) ((x:Movie)<-[p:DIRECTED]-(dir)-[q:DIRECTED]->(y:Movie)){1, 4} (otherMovie)
        |  SEARCH movie IN (
        |    VECTOR INDEX moviePlots
        |    FOR $embedding
        |    LIMIT 10
        |  )
        |WHERE movie.year = otherMovie.year
        |RETURN movie.plot AS plot""".stripMargin

    val x0 = "x".at(0)
    val p1 = "p".at(1)
    val dir2 = "dir".at(2)
    val q3 = "q".at(3)
    val y4 = "y".at(4)
    val pGroup5 = "p".at(5)
    val xGroup6 = "x".at(6)
    val dirGroup7 = "dir".at(7)
    val qGroup8 = "q".at(8)
    val yGroup9 = "y".at(9)

    val dirGroupInner = "inner_dir".at(10)
    val pGroupInner = "inner_p".at(11)
    val qGroupInner = "inner_q".at(12)
    val xGroupInner = "inner_x".at(13)
    val yGroupInner = "inner_y".at(14)
    val movie15 = "inner_movie".at(15)
    val otherMovie16 = "inner_otherMovie".at(16)
    val movie17 = "movie".at(17)
    val candidateIds18 = "candidateIds".at(18)
    val groups19 = "groups".at(19)
    val group20 = "group".at(20)
    val rows21 = "rows".at(21)
    val record22 = "record".at(22)

    val plan = planner.plan(CypherVersion.Cypher25, query).stripProduceResults
    val trailParameters = TrailParameters(
      min = 1,
      max = UpperBound.Limited(4),
      start = otherMovie16.unbacktick,
      end = movie15.unbacktick,
      innerStart = y4.unbacktick,
      innerEnd = x0.unbacktick,
      groupNodes = Set(
        x0.unbacktick -> xGroupInner.unbacktick,
        dir2.unbacktick -> dirGroupInner.unbacktick,
        y4.unbacktick -> yGroupInner.unbacktick
      ),
      groupRelationships = Set(
        p1.unbacktick -> pGroupInner.unbacktick,
        q3.unbacktick -> qGroupInner.unbacktick
      ),
      innerRelationships = Set(p1.unbacktick, q3.unbacktick),
      previouslyBoundRelationships = Set(),
      previouslyBoundRelationshipGroups = Set(),
      reverseGroupVariableProjections = true,
      expansionMode = ExpandAll,
      accumulators = Set()
    )
    plan shouldEqual planner.subPlanBuilder()
      .projection("movie.plot AS plot")
      .projection(
        s"$record22.$dirGroupInner AS $dirGroup7",
        s"$record22.$xGroupInner AS $xGroup6",
        s"$record22.$pGroupInner AS $pGroup5",
        s"$record22.$otherMovie16 AS otherMovie",
        s"$record22.$qGroupInner AS $qGroup8",
        s"$record22.$yGroupInner AS $yGroup9",
        s"$record22.$movie15 AS movie"
      )
      .unwind(s"$group20.$rows21 AS $record22")
      .apply()
      .|.valueHashJoin(s"$group20.$movie15 = $movie17")
      .|.|.nodeVectorIndexSearch(
        node = movie17.unbacktick,
        labelNames = Seq("Movie"),
        properties = moviePlotsProperties,
        indexName = "moviePlots",
        vector = "$embedding",
        limit = "10",
        entityFilter = preparedEntityFilter(candidateIds18.unbacktick.toVar),
        argumentIds = Set(candidateIds18.unbacktick, groups19.unbacktick)
      )
      .|.unwind(s"$groups19 AS $group20")
      .|.argument(candidateIds18.unbacktick, groups19.unbacktick)
      .aggregation(
        Map.empty,
        Map(
          candidateIds18.unbacktick -> compileEntityFilter(id(movie15.unbacktick.toVar), "moviePlots"),
          groups19.unbacktick -> collect(mapOf(
            movie15.unbacktick -> movie15.unbacktick.toVar,
            rows21.unbacktick -> rows21.unbacktick.toVar
          ))
        )
      )
      .aggregation(
        Map(movie15.unbacktick -> movie15.unbacktick.toVar),
        Map(rows21.unbacktick -> collect(mapOf(
          dirGroupInner.unbacktick -> dirGroupInner.unbacktick.toVar,
          movie15.unbacktick -> movie15.unbacktick.toVar,
          otherMovie16.unbacktick -> otherMovie16.unbacktick.toVar,
          pGroupInner.unbacktick -> pGroupInner.unbacktick.toVar,
          qGroupInner.unbacktick -> qGroupInner.unbacktick.toVar,
          xGroupInner.unbacktick -> xGroupInner.unbacktick.toVar,
          yGroupInner.unbacktick -> yGroupInner.unbacktick.toVar
        )))
      )
      .filter(s"$movie15.year = $otherMovie16.year", s"$movie15:Movie")
      .repeatTrail(trailParameters)
      .|.filter(s"NOT $q3 = $p1", isRepeatTrailUnique(p1.unbacktick), s"$x0:Movie")
      .|.expandAll(s"($dir2)-[$p1:DIRECTED]->($x0)")
      .|.filter(isRepeatTrailUnique(q3.unbacktick))
      .|.expandAll(s"($y4)<-[$q3:DIRECTED]-($dir2)")
      .|.filter(s"$y4:Movie")
      .|.argument(y4.unbacktick)
      .nodeByLabelScan(otherMovie16, "Movie")
      .build()
  }

  test("OPTIONAL MATCH with a complex pattern") {
    val planner = plannerBuilder()
      .enableDeduplicateNames(false)
      .build()

    val query =
      """OPTIONAL MATCH (director:Person)-[:DIRECTED]->(movie:Movie)
        |  SEARCH movie IN (
        |    VECTOR INDEX moviePlots
        |    FOR $embedding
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
      .|.|.nodeVectorIndexSearch(
        node = movie2.unbacktick,
        labelNames = Seq("Movie"),
        properties = moviePlotsProperties,
        indexName = "moviePlots",
        vector = "$embedding",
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

  test("embedding depending on a pattern symbol groups the search by that symbol") {
    val planner = plannerBuilder()
      .enableDeduplicateNames(false)
      .build()

    // A correlated query vector groups candidates by its dependencies, applying LIMIT per distinct vector.
    val query =
      """MATCH (director:Person)-[:DIRECTED]->(movie:Movie)
        |  SEARCH movie IN (
        |    VECTOR INDEX moviePlots
        |    FOR director.embedding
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
      .|.|.nodeVectorIndexSearch(
        node = movie2.unbacktick,
        labelNames = Seq("Movie"),
        properties = moviePlotsProperties,
        indexName = "moviePlots",
        vector = prop(director0.unbacktick, "embedding"),
        limit = "10",
        entityFilter = preparedEntityFilter(candidateIds3.unbacktick.toVar),
        argumentIds = Set(director0.unbacktick, candidateIds3.unbacktick, groups4.unbacktick)
      )
      .|.unwind(s"$groups4 AS $group5")
      .|.argument(director0.unbacktick, candidateIds3.unbacktick, groups4.unbacktick)
      .aggregation(
        Map(director0.unbacktick -> director0.unbacktick.toVar),
        Map(
          candidateIds3.unbacktick -> compileEntityFilter(id(movie1.unbacktick.toVar), "moviePlots"),
          groups4.unbacktick -> collect(mapOf(
            movie1.unbacktick -> movie1.unbacktick.toVar,
            rows6.unbacktick -> rows6.unbacktick.toVar
          ))
        )
      )
      .aggregation(
        Map(director0.unbacktick -> director0.unbacktick.toVar, movie1.unbacktick -> movie1.unbacktick.toVar),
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

  test("in-index property filter depending on a pattern symbol groups the search by that symbol") {
    val planner = plannerBuilder()
      .enableDeduplicateNames(false)
      .build()

    // A correlated in-index predicate groups candidates by its dependencies, running one search per distinct value.
    val query =
      """MATCH (director:Person)-[:DIRECTED]->(movie:Movie)
        |  SEARCH movie IN (
        |    VECTOR INDEX moviePlots
        |    FOR $embedding
        |    WHERE movie.releaseYear < director.birthYear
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
      .|.|.nodeVectorIndexSearch(
        node = movie2.unbacktick,
        labelNames = Seq("Movie"),
        properties = moviePlotsProperties,
        indexName = "moviePlots",
        vector = "$embedding",
        limit = "10",
        entityFilter = preparedEntityFilter(candidateIds3.unbacktick.toVar),
        propertyFilter =
          Some(composite(AllQueryExpression, rangeExpression(lt(prop(director0.unbacktick, "birthYear"))))),
        argumentIds = Set(director0.unbacktick, candidateIds3.unbacktick, groups4.unbacktick)
      )
      .|.unwind(s"$groups4 AS $group5")
      .|.argument(director0.unbacktick, candidateIds3.unbacktick, groups4.unbacktick)
      .aggregation(
        Map(director0.unbacktick -> director0.unbacktick.toVar),
        Map(
          candidateIds3.unbacktick -> compileEntityFilter(id(movie1.unbacktick.toVar), "moviePlots"),
          groups4.unbacktick -> collect(mapOf(
            movie1.unbacktick -> movie1.unbacktick.toVar,
            rows6.unbacktick -> rows6.unbacktick.toVar
          ))
        )
      )
      .aggregation(
        Map(director0.unbacktick -> director0.unbacktick.toVar, movie1.unbacktick -> movie1.unbacktick.toVar),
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
        |    VECTOR INDEX moviePlots
        |    FOR $embedding
        |    LIMIT 10
        |  ) SCORE AS similarity
        |RETURN director.name AS name, movie.title AS title, similarity""".stripMargin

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
      .|.|.nodeVectorIndexSearch(
        node = movie2.unbacktick,
        labelNames = Seq("Movie"),
        properties = moviePlotsProperties,
        indexName = "moviePlots",
        vector = "$embedding",
        limit = "10",
        score = "similarity",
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
        |    VECTOR INDEX moviePlots
        |    FOR $embedding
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
      .|.|.nodeVectorIndexSearch(
        node = movie3.unbacktick,
        labelNames = Seq("Movie"),
        properties = moviePlotsProperties,
        indexName = "moviePlots",
        vector = "$embedding",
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
        |    VECTOR INDEX actsInScript
        |    FOR $embedding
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
      .|.|.relationshipVectorIndexSearch(
        pattern = s"()-[$r3]->()",
        typeNames = Seq("ACTS_IN"),
        properties = actsInScriptProperties,
        indexName = "actsInScript",
        vector = "$embedding",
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

  test("relationship search combining entity filter and in-index property filter") {
    val planner = plannerBuilder()
      .enableDeduplicateNames(false)
      .build()

    val query =
      """MATCH (actor:Person)-[r:ACTS_IN]->(movie:Movie)
        |  SEARCH r IN (
        |    VECTOR INDEX actsInScript
        |    FOR $embedding
        |    WHERE r.workingDays > 5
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
      .|.|.relationshipVectorIndexSearch(
        pattern = s"()-[$r3]->()",
        typeNames = Seq("ACTS_IN"),
        properties = actsInScriptProperties,
        indexName = "actsInScript",
        vector = "$embedding",
        limit = "10",
        entityFilter = preparedEntityFilter(candidateIds4.unbacktick.toVar),
        propertyFilter = Some(rangeExpression(gt(literalInt(5)))),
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
        |    VECTOR INDEX actsInScript
        |    FOR $embedding
        |    LIMIT 10
        |  ) SCORE AS similarity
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
      .|.|.distinct(s"$r3 AS $r3", "similarity AS similarity")
      .|.|.relationshipVectorIndexSearch(
        pattern = s"()-[$r3]-()",
        typeNames = Seq("ACTS_IN"),
        properties = actsInScriptProperties,
        indexName = "actsInScript",
        vector = "$embedding",
        limit = "10",
        entityFilter = preparedEntityFilter(candidateIds4.unbacktick.toVar),
        score = "similarity",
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
        |    VECTOR INDEX moviePlots
        |    FOR $embedding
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
      .|.|.|.nodeVectorIndexSearch(
        node = movie1.unbacktick,
        labelNames = Seq("Movie"),
        properties = moviePlotsProperties,
        indexName = "moviePlots",
        vector = "$embedding",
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

  test("plan vector index search with OPTIONAL MATCH and DISTINCT score") {
    val planner = plannerBuilder().build()

    val query =
      """OPTIONAL MATCH (movie:Movie)
        |SEARCH movie IN (
        |  VECTOR INDEX moviePlots
        |  FOR $embedding
        |  LIMIT 10
        |) SCORE AS s
        |RETURN DISTINCT s""".stripMargin

    val plan = planner.plan(CypherVersion.Cypher25, query).stripProduceResults
    plan shouldEqual planner.subPlanBuilder()
      .distinct("s AS s")
      .optional()
      .nodeVectorIndexSearch(
        node = "movie",
        labelNames = Seq("Movie"),
        properties = Seq("plot", "imdbRating", "releaseYear"),
        indexName = "moviePlots",
        vector = "$embedding",
        limit = "10",
        score = "s"
      )
      .build()
  }

  test("should plan a named path with an anonymous endpoint through MATCH-filter") {
    val planner = plannerBuilder().enableDeduplicateNames(false).build()
    val query =
      """MATCH p = ()-[r:ACTS_IN]->(m:Movie)
        |SEARCH r IN (VECTOR INDEX actsInScript FOR $e LIMIT 2)
        |RETURN p""".stripMargin

    val anonNode0 = anonVarName(0)
    val anonNode = "inner_anon_0".at(0)
    val m1 = "inner_m".at(1)
    val r2 = "inner_r".at(2)
    val r3 = "r".at(3)
    val candidateIds4 = "candidateIds".at(4)
    val groups5 = "groups".at(5)
    val group6 = "group".at(6)
    val rows7 = "rows".at(7)
    val record8 = "record".at(8)

    val plan = planner.plan(CypherVersion.Cypher25, query).stripProduceResults
    plan shouldEqual planner.subPlanBuilder()
      .projection(Map("p" -> PathExpressionBuilder.node(anonNode0.unbacktick).outTo("r", "m").build()))
      .projection(s"$record8.$anonNode AS $anonNode0", s"$record8.$m1 AS m", s"$record8.$r2 AS r")
      .unwind(s"$group6.$rows7 AS $record8")
      .apply()
      .|.valueHashJoin(s"$group6.$r2 = $r3")
      .|.|.relationshipVectorIndexSearch(
        pattern = s"()-[$r3]->()",
        typeNames = Seq("ACTS_IN"),
        properties = actsInScriptProperties,
        indexName = "actsInScript",
        vector = "$e",
        limit = "2",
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
          anonNode.unbacktick -> anonNode.unbacktick.toVar,
          m1.unbacktick -> m1.unbacktick.toVar,
          r2.unbacktick -> r2.unbacktick.toVar
        )))
      )
      .filter(s"$m1:Movie")
      .relationshipTypeScan(s"($anonNode)-[$r2:ACTS_IN]->($m1)")
      .build()
  }

  test("should plan a named path with an anonymous relationship through MATCH-filter") {
    val planner = plannerBuilder().enableDeduplicateNames(false).build()
    val query =
      """MATCH p = (m:Movie)<-[:DIRECTED]-(d)
        |SEARCH m IN (VECTOR INDEX moviePlots FOR $e LIMIT 2)
        |RETURN p""".stripMargin

    val anonRel0 = anonVarName(0)
    val anonRel = "inner_anon_0".at(0)
    val d1 = "inner_d".at(1)
    val m2 = "inner_m".at(2)
    val m3 = "m".at(3)
    val candidateIds4 = "candidateIds".at(4)
    val groups5 = "groups".at(5)
    val group6 = "group".at(6)
    val rows7 = "rows".at(7)
    val record8 = "record".at(8)

    val plan = planner.plan(CypherVersion.Cypher25, query).stripProduceResults
    plan shouldEqual planner.subPlanBuilder()
      .projection(Map("p" -> PathExpressionBuilder.node("m").inTo(anonRel0.unbacktick, "d").build()))
      .projection(s"$record8.$anonRel AS $anonRel0", s"$record8.$d1 AS d", s"$record8.$m2 AS m")
      .unwind(s"$group6.$rows7 AS $record8")
      .apply()
      .|.valueHashJoin(s"$group6.$m2 = $m3")
      .|.|.nodeVectorIndexSearch(
        node = m3.unbacktick,
        labelNames = Seq("Movie"),
        properties = moviePlotsProperties,
        indexName = "moviePlots",
        vector = "$e",
        limit = "2",
        entityFilter = preparedEntityFilter(candidateIds4.unbacktick.toVar),
        argumentIds = Set(candidateIds4.unbacktick, groups5.unbacktick)
      )
      .|.unwind(s"$groups5 AS $group6")
      .|.argument(candidateIds4.unbacktick, groups5.unbacktick)
      .aggregation(
        Map.empty,
        Map(
          candidateIds4.unbacktick -> compileEntityFilter(id(m2.unbacktick.toVar), "moviePlots"),
          groups5.unbacktick -> collect(mapOf(
            m2.unbacktick -> m2.unbacktick.toVar,
            rows7.unbacktick -> rows7.unbacktick.toVar
          ))
        )
      )
      .aggregation(
        Map(m2.unbacktick -> m2.unbacktick.toVar),
        Map(rows7.unbacktick -> collect(mapOf(
          anonRel.unbacktick -> anonRel.unbacktick.toVar,
          d1.unbacktick -> d1.unbacktick.toVar,
          m2.unbacktick -> m2.unbacktick.toVar
        )))
      )
      .filter(s"$m2:Movie")
      .relationshipTypeScan(s"($d1)-[$anonRel:DIRECTED]->($m2)")
      .build()
  }

  test("relationship uniqueness predicates should not cause MATCH-filter to buffer unused anonymous relationships") {
    val planner = plannerBuilder().enableDeduplicateNames(false).build()
    val query =
      """MATCH p = (m:Movie)<--()<--()
        |SEARCH m IN (VECTOR INDEX moviePlots FOR $e LIMIT 2)
        |RETURN m""".stripMargin

    val anonRel0 = "inner_anon_0".at(0)
    val anonNode1 = "inner_anon_1".at(1)
    val anonRel2 = "inner_anon_2".at(2)
    val m3 = "inner_m".at(3)
    val m4 = "m".at(4)
    val candidateIds5 = "candidateIds".at(5)
    val groups6 = "groups".at(6)
    val group7 = "group".at(7)
    val rows8 = "rows".at(8)
    val record9 = "record".at(9)

    val plan = planner.plan(CypherVersion.Cypher25, query).stripProduceResults
    plan shouldEqual planner.subPlanBuilder()
      .projection(s"$record9.$m3 AS m")
      .unwind(s"$group7.$rows8 AS $record9")
      .apply()
      .|.valueHashJoin(s"$group7.$m3 = $m4")
      .|.|.nodeVectorIndexSearch(
        node = m4.unbacktick,
        labelNames = Seq("Movie"),
        properties = moviePlotsProperties,
        indexName = "moviePlots",
        vector = "$e",
        limit = "2",
        entityFilter = preparedEntityFilter(candidateIds5.unbacktick.toVar),
        argumentIds = Set(candidateIds5.unbacktick, groups6.unbacktick)
      )
      .|.unwind(s"$groups6 AS $group7")
      .|.argument(candidateIds5.unbacktick, groups6.unbacktick)
      .aggregation(
        Map.empty,
        Map(
          candidateIds5.unbacktick -> compileEntityFilter(id(m3.unbacktick.toVar), "moviePlots"),
          groups6.unbacktick -> collect(mapOf(
            m3.unbacktick -> m3.unbacktick.toVar,
            rows8.unbacktick -> rows8.unbacktick.toVar
          ))
        )
      )
      .aggregation(
        Map(m3.unbacktick -> m3.unbacktick.toVar),
        Map(rows8.unbacktick -> collect(mapOf(
          m3.unbacktick -> m3.unbacktick.toVar
        )))
      )
      .filter(s"NOT $anonRel2 = $anonRel0")
      .expandAll(s"($anonNode1)<-[$anonRel2]-()")
      .expandAll(s"($m3)<-[$anonRel0]-($anonNode1)")
      .nodeByLabelScan(m3, "Movie")
      .build()
  }

  test("should plan a SEARCH predicate using a named path with an anonymous relationship") {
    val planner = plannerBuilder().enableDeduplicateNames(false).build()
    val query =
      """MATCH p = (m:Movie)<-[:DIRECTED]-(d)
        |SEARCH m IN (
        |  VECTOR INDEX moviePlots
        |  FOR $e
        |  WHERE m.releaseYear > length(p)
        |  LIMIT 2
        |)
        |RETURN m""".stripMargin

    val anonRel0 = anonVarName(0)
    val anonRel = "inner_anon_0".at(0)
    val d1 = "inner_d".at(1)
    val m2 = "inner_m".at(2)
    val m3 = "m".at(3)
    val candidateIds4 = "candidateIds".at(4)
    val groups5 = "groups".at(5)
    val group6 = "group".at(6)
    val rows7 = "rows".at(7)
    val record8 = "record".at(8)

    val plan = planner.plan(CypherVersion.Cypher25, query).stripProduceResults
    plan shouldEqual planner.subPlanBuilder()
      .projection(s"$record8.$anonRel AS $anonRel0", s"$record8.$d1 AS d", s"$record8.$m2 AS m")
      .unwind(s"$group6.$rows7 AS $record8")
      .apply()
      .|.valueHashJoin(s"$group6.$m2 = $m3")
      .|.|.nodeVectorIndexSearch(
        node = m3.unbacktick,
        labelNames = Seq("Movie"),
        properties = moviePlotsProperties,
        indexName = "moviePlots",
        vector = "$e",
        limit = "2",
        entityFilter = preparedEntityFilter(candidateIds4.unbacktick.toVar),
        argumentIds = Set(anonRel.unbacktick, d1.unbacktick, candidateIds4.unbacktick, groups5.unbacktick),
        propertyFilter = Some(composite(
          AllQueryExpression,
          rangeExpression(gt(length(
            PathExpressionBuilder.node(m3.unbacktick).inTo(anonRel.unbacktick, d1.unbacktick).build()
          )))
        ))
      )
      .|.unwind(s"$groups5 AS $group6")
      .|.argument(anonRel.unbacktick, d1.unbacktick, candidateIds4.unbacktick, groups5.unbacktick)
      .aggregation(
        Map(anonRel.unbacktick -> anonRel.unbacktick.toVar, d1.unbacktick -> d1.unbacktick.toVar),
        Map(
          candidateIds4.unbacktick -> compileEntityFilter(id(m2.unbacktick.toVar), "moviePlots"),
          groups5.unbacktick -> collect(mapOf(
            m2.unbacktick -> m2.unbacktick.toVar,
            rows7.unbacktick -> rows7.unbacktick.toVar
          ))
        )
      )
      .aggregation(
        Map(
          anonRel.unbacktick -> anonRel.unbacktick.toVar,
          d1.unbacktick -> d1.unbacktick.toVar,
          m2.unbacktick -> m2.unbacktick.toVar
        ),
        Map(rows7.unbacktick -> collect(mapOf(
          anonRel.unbacktick -> anonRel.unbacktick.toVar,
          d1.unbacktick -> d1.unbacktick.toVar,
          m2.unbacktick -> m2.unbacktick.toVar
        )))
      )
      .filter(s"$m2:Movie")
      .relationshipTypeScan(s"($d1)-[$anonRel:DIRECTED]->($m2)")
      .build()
  }

  test("should plan a post-filter combining score and a named path with an anonymous relationship") {
    val planner = plannerBuilder().enableDeduplicateNames(false).build()
    val query =
      """MATCH p = (m:Movie)<-[:DIRECTED]-(d)
        |SEARCH m IN (VECTOR INDEX moviePlots FOR $e LIMIT 2) SCORE AS score
        |WHERE score > length(p)
        |RETURN m""".stripMargin

    val anonRel0 = anonVarName(0)
    val anonRel = "inner_anon_0".at(0)
    val d1 = "inner_d".at(1)
    val m2 = "inner_m".at(2)
    val m3 = "m".at(3)
    val candidateIds4 = "candidateIds".at(4)
    val groups5 = "groups".at(5)
    val group6 = "group".at(6)
    val rows7 = "rows".at(7)
    val record8 = "record".at(8)

    val plan = planner.plan(CypherVersion.Cypher25, query).stripProduceResults
    plan shouldEqual planner.subPlanBuilder()
      .filter(greaterThan(
        varFor("score"),
        length(
          PathExpressionBuilder.node("m").inTo(anonRel0.unbacktick, "d").build()
        )
      ))
      .projection(s"$record8.$anonRel AS $anonRel0", s"$record8.$d1 AS d", s"$record8.$m2 AS m")
      .unwind(s"$group6.$rows7 AS $record8")
      .apply()
      .|.valueHashJoin(s"$group6.$m2 = $m3")
      .|.|.nodeVectorIndexSearch(
        node = m3.unbacktick,
        labelNames = Seq("Movie"),
        properties = moviePlotsProperties,
        indexName = "moviePlots",
        vector = "$e",
        limit = "2",
        score = "score",
        entityFilter = preparedEntityFilter(candidateIds4.unbacktick.toVar),
        argumentIds = Set(candidateIds4.unbacktick, groups5.unbacktick)
      )
      .|.unwind(s"$groups5 AS $group6")
      .|.argument(candidateIds4.unbacktick, groups5.unbacktick)
      .aggregation(
        Map.empty,
        Map(
          candidateIds4.unbacktick -> compileEntityFilter(id(m2.unbacktick.toVar), "moviePlots"),
          groups5.unbacktick -> collect(mapOf(
            m2.unbacktick -> m2.unbacktick.toVar,
            rows7.unbacktick -> rows7.unbacktick.toVar
          ))
        )
      )
      .aggregation(
        Map(m2.unbacktick -> m2.unbacktick.toVar),
        Map(rows7.unbacktick -> collect(mapOf(
          anonRel.unbacktick -> anonRel.unbacktick.toVar,
          d1.unbacktick -> d1.unbacktick.toVar,
          m2.unbacktick -> m2.unbacktick.toVar
        )))
      )
      .filter(s"$m2:Movie")
      .relationshipTypeScan(s"($d1)-[$anonRel:DIRECTED]->($m2)")
      .build()
  }

  test("keep Apply when the searched relationship is bound on the lhs across a long pattern") {
    val planner = plannerBuilder().build()

    val query =
      """MATCH (a)-[r]->(b)<-[act:ACTS_IN]-(c)-[q]->(d)
        |MATCH ()-[act]-()
        |  SEARCH act IN (
        |    VECTOR INDEX actsInScript
        |    FOR $embedding
        |    LIMIT 10
        |  ) SCORE AS score
        |RETURN DISTINCT act
        |LIMIT 10""".stripMargin

    val plan = planner.plan(CypherVersion.Cypher25, query).stripProduceResults

    plan shouldEqual planner.subPlanBuilder()
      .limit(10)
      .orderedDistinct(Seq("act"), "act AS act")
      .filter("act = act")
      .apply()
      .|.relationshipVectorIndexSearch(
        pattern = "()-[act]-()",
        typeNames = Seq("ACTS_IN"),
        properties = actsInScriptProperties,
        indexName = "actsInScript",
        vector = "$embedding",
        limit = "10",
        score = "score",
        argumentIds = Set("d", "r", "b", "act", "q", "a", "c"),
        getValueFromIndex = Map("script" -> DoNotGetValue, "workingDays" -> DoNotGetValue)
      )
      .filter("NOT q = r", "NOT act = r")
      .expandAll("(b)<-[r]-(a)")
      .filter("NOT q = act")
      .expandAll("(c)-[q]->(d)")
      .relationshipTypeScan("(c)-[act:ACTS_IN]->(b)", IndexOrderAscending)
      .build()
  }

  test("keep Apply when a long search pattern depends on the lhs across NEXT") {
    val planner = plannerBuilder().build()

    val query =
      """MATCH (i)
        |RETURN i
        |NEXT
        |MATCH (i)-[p]->(b)<-[act:ACTS_IN]-(c)-[q]->(d)
        |  SEARCH act IN (
        |    VECTOR INDEX actsInScript
        |    FOR $embedding
        |    LIMIT 10
        |  ) SCORE AS score
        |RETURN DISTINCT act
        |LIMIT 10""".stripMargin

    val plan = planner.plan(CypherVersion.Cypher25, query).stripProduceResults

    plan shouldEqual planner.subPlanBuilder()
      .limit(10)
      .distinct("act AS act")
      .projection(
        "record.inner_d AS d",
        "record.inner_b AS b",
        "record.inner_act AS act",
        "record.inner_p AS p",
        "record.inner_q AS q",
        "record.inner_c AS c"
      )
      .apply()
      .|.unwind("group.rows AS record")
      .|.apply()
      .|.|.valueHashJoin("group.inner_act = act")
      .|.|.|.relationshipVectorIndexSearch(
        pattern = "()-[act]->()",
        typeNames = Seq("ACTS_IN"),
        properties = actsInScriptProperties,
        indexName = "actsInScript",
        vector = "$embedding",
        limit = "10",
        score = "score",
        argumentIds = Set("candidateIds", "groups", "i"),
        getValueFromIndex = Map("script" -> DoNotGetValue, "workingDays" -> DoNotGetValue),
        entityFilter = preparedEntityFilter("candidateIds".toVar)
      )
      .|.|.unwind("groups AS group")
      .|.|.argument("candidateIds", "groups", "i")
      .|.aggregation(
        Map.empty,
        Map(
          "candidateIds" -> compileEntityFilter(id("inner_act".toVar), "actsInScript"),
          "groups" -> collect(mapOf(
            "inner_act" -> "inner_act".toVar,
            "rows" -> "rows".toVar
          ))
        )
      )
      .|.aggregation(
        Map("inner_act" -> "inner_act".toVar),
        Map("rows" -> collect(mapOf(
          "inner_act" -> "inner_act".toVar,
          "inner_b" -> "inner_b".toVar,
          "inner_c" -> "inner_c".toVar,
          "inner_d" -> "inner_d".toVar,
          "inner_p" -> "inner_p".toVar,
          "inner_q" -> "inner_q".toVar
        )))
      )
      .|.filter("NOT inner_q = inner_act", "NOT inner_q = inner_p")
      .|.expandAll("(inner_c)-[inner_q]->(inner_d)")
      .|.filter("NOT inner_act = inner_p")
      .|.expandAll("(inner_b)<-[inner_act:ACTS_IN]-(inner_c)")
      .|.expandAll("(i)-[inner_p]->(inner_b)")
      .|.argument("i")
      .allNodeScan("i")
      .build()
  }
}
