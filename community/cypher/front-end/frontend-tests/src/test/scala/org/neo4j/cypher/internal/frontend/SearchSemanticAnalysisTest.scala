/*
 * Copyright (c) "Neo4j"
 * Neo4j Sweden AB [https://neo4j.com]
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.neo4j.cypher.internal.frontend

import org.neo4j.cypher.internal.CypherVersion
import org.neo4j.cypher.internal.ast.AstConstructionTestSupport.p
import org.neo4j.cypher.internal.ast.semantics.SemanticError
import org.neo4j.cypher.internal.ast.semantics.SemanticFeature
import org.neo4j.cypher.internal.ast.semantics.SemanticFeature.VectorSearchWithComplexPattern
import org.neo4j.cypher.internal.frontend.SemanticAnalysisTestSuite.Pipeline
import org.neo4j.cypher.internal.frontend.phases.parserTransformers.AstRewriting
import org.neo4j.cypher.internal.frontend.phases.parserTransformers.PreparatoryRewriting
import org.neo4j.cypher.internal.frontend.phases.parserTransformers.SemanticAnalysis
import org.neo4j.cypher.internal.frontend.phases.parserTransformers.SemanticTypeCheck
import org.neo4j.cypher.internal.frontend.phases.parserTransformers.scoping.ScopeSurveyor
import org.neo4j.cypher.internal.frontend.phases.rewriting.cnf.rewriteEqualityToInPredicate
import org.neo4j.cypher.internal.notification.IdentifierShadowsVariableNotification
import org.neo4j.cypher.internal.util.InputPosition
import org.neo4j.cypher.internal.util.test_helpers.CypherFunSuite
import org.neo4j.gqlstatus.ErrorGqlStatusObjectImplementation
import org.neo4j.gqlstatus.GqlHelper
import org.neo4j.gqlstatus.GqlParams
import org.neo4j.gqlstatus.GqlStatusInfoCodes

class SearchSemanticAnalysisTest extends CypherFunSuite with NameBasedSemanticAnalysisTestSuite {

  private val pipelineWithAstRewriting: Pipeline =
    PreparatoryRewriting andThen
      SemanticAnalysis(warn = Some(true)) andThen
      AstRewriting() andThen
      rewriteEqualityToInPredicate andThen
      SemanticAnalysis(warn = Some(false)) andThen
      ScopeSurveyor andThen
      SemanticTypeCheck

  private def semanticFeatures(complexPatternAllowed: Boolean): Seq[SemanticFeature] = {
    Option.when(complexPatternAllowed)(VectorSearchWithComplexPattern).toSeq
  }

  private def runSearchWithRewriter(complexPatternAllowed: Boolean): AnalysisAssertions = {
    run(
      defaultQuery,
      defaultPositions,
      pipelineWithAstRewriting,
      semanticFeatures = semanticFeatures(complexPatternAllowed),
      disabledVersions = Set(CypherVersion.Cypher5)
    )
  }

  private def runSearch(complexPatternAllowed: Boolean): AnalysisAssertions =
    runWith(
      disabledCypherVersions = Set(CypherVersion.Cypher5),
      semanticFeatures(complexPatternAllowed): _*
    )

  for {
    (maybeOptional, optionalLength) <- Seq(("", 0), ("OPTIONAL ", 9))
    complexPatternAllowed <- Seq(true, false)
  } {

    // Tests for variable reference

    test(
      s"""${maybeOptional}MATCH (movie: Movie)
         |  SEARCH movie IN (
         |    VECTOR INDEX moviePlots
         |    FOR [1, 2, 3]
         |    LIMIT 5
         |  )
         |RETURN movie.title AS title
         |// complexPatternAllowed = $complexPatternAllowed
         |""".stripMargin
    ) {
      runSearch(complexPatternAllowed).hasNoErrors
    }

    test(
      s"""${maybeOptional}MATCH ()-->(x)
         |  SEARCH x IN (
         |    VECTOR INDEX moviePlots
         |    FOR [1, 2, 3]
         |    LIMIT 5
         |  )
         |RETURN x
         |// complexPatternAllowed = $complexPatternAllowed
         |""".stripMargin
    ) {
      runSearch(complexPatternAllowed).hasNoErrors
    }

    test(
      s"""${maybeOptional}MATCH ()-[r:REL]->()
         |  SEARCH r IN (
         |    VECTOR INDEX moviePlots
         |    FOR [1, 2, 3]
         |    LIMIT 5
         |  )
         |RETURN r
         |// complexPatternAllowed = $complexPatternAllowed
         |""".stripMargin
    ) {
      runSearch(complexPatternAllowed).hasNoErrors
    }

    test(
      s"""${maybeOptional}MATCH (movie: Movie)
         |  SEARCH m IN (
         |    VECTOR INDEX moviePlots
         |    FOR [1, 2, 3]
         |    LIMIT 5
         |  )
         |RETURN movie.title AS title
         |// complexPatternAllowed = $complexPatternAllowed
         |""".stripMargin
    ) {
      runSearch(complexPatternAllowed).hasErrors(
        SemanticError(
          GqlHelper.getGql42001_42N62("m", 30 + optionalLength, 2, 10),
          "Variable `m` not defined",
          p(30 + optionalLength, 2, 10)
        ),
        SemanticError(
          GqlHelper.getGql42001_42I69("m", 30 + optionalLength, 2, 10),
          "The variable `m` in SEARCH must reference a variable from the same MATCH statement.",
          p(30 + optionalLength, 2, 10)
        )
      )
    }

    test(
      s"""${maybeOptional}MATCH (movie: Movie)
         |  SEARCH null IN (
         |    VECTOR INDEX moviePlots
         |    FOR [1, 2, 3]
         |    LIMIT 5
         |  )
         |RETURN movie.title AS title
         |// complexPatternAllowed = $complexPatternAllowed
         |""".stripMargin
    ) {
      runSearch(complexPatternAllowed).hasErrors(
        SemanticError(
          GqlHelper.getGql42001_42N62("null", 30 + optionalLength, 2, 10),
          "Variable `null` not defined",
          p(30 + optionalLength, 2, 10)
        ),
        SemanticError(
          GqlHelper.getGql42001_42I69("null", 30 + optionalLength, 2, 10),
          "The variable `null` in SEARCH must reference a variable from the same MATCH statement.",
          p(30 + optionalLength, 2, 10)
        )
      )
    }

    test(
      s"""${maybeOptional}MATCH (movie:Movie)
         |MATCH (m:Movie {title:'Matrix, The'})
         |  SEARCH movie IN (
         |    VECTOR INDEX moviePlots
         |    FOR [1, 2, 3]
         |    LIMIT 5
         |  )
         |RETURN movie.title AS title
         |// complexPatternAllowed = $complexPatternAllowed
         |""".stripMargin
    ) {
      runSearch(complexPatternAllowed).hasErrors(
        SemanticError(
          GqlHelper.getGql42001_42I69("movie", 67 + optionalLength, 3, 10),
          "The variable `movie` in SEARCH must reference a variable from the same MATCH statement.",
          p(67 + optionalLength, 3, 10)
        )
      )
    }

    test(
      s"""${maybeOptional}MATCH (movie)
         |MATCH (movie)
         |  SEARCH movie IN (
         |    VECTOR INDEX moviePlots
         |    FOR [1, 2, 3]
         |    LIMIT 5
         |  )
         |RETURN movie.title AS title
         |// complexPatternAllowed = $complexPatternAllowed
         |""".stripMargin
    ) {
      runSearch(complexPatternAllowed).hasNoErrors
    }

    // Tests for index name

    test(
      s"""${maybeOptional}MATCH (movie: Movie)
         |  SEARCH movie IN (
         |    VECTOR INDEX null
         |    FOR [1, 2, 3]
         |    LIMIT 5
         |  )
         |RETURN movie.title AS title
         |// complexPatternAllowed = $complexPatternAllowed
         |""".stripMargin
    ) {
      runSearch(complexPatternAllowed).hasNoErrors
    }

    test(
      s"""WITH "myPlotString" AS moviePlots
         |${maybeOptional}MATCH (movie: Movie)
         |  SEARCH movie IN (
         |    VECTOR INDEX moviePlots
         |    FOR [1, 2, 3]
         |    LIMIT 5
         |  )
         |RETURN movie.title AS title
         |// complexPatternAllowed = $complexPatternAllowed
         |""".stripMargin
    ) {
      runSearch(complexPatternAllowed).hasNoErrors
    }

    test(
      s"""${maybeOptional}MATCH (movie: Movie)
         |  SEARCH movie IN (
         |    VECTOR INDEX movie
         |    FOR [1, 2, 3]
         |    LIMIT 5
         |  )
         |RETURN movie.title AS title
         |// complexPatternAllowed = $complexPatternAllowed
         |""".stripMargin
    ) {
      runSearch(complexPatternAllowed).hasNoErrors
    }

    test(
      s"""${maybeOptional}MATCH (movie: Movie)
         |  SEARCH movie IN (
         |    VECTOR INDEX score
         |    FOR [1, 2, 3]
         |    LIMIT 5
         |  ) SCORE AS score
         |RETURN movie.title AS title, score
         |// complexPatternAllowed = $complexPatternAllowed
         |""".stripMargin
    ) {
      runSearch(complexPatternAllowed).hasNoErrors
    }

    test(
      s"""${maybeOptional}MATCH (movie: Movie)
         |  SEARCH movie IN (
         |    VECTOR INDEX $$index
         |    FOR [1, 2, 3]
         |    LIMIT 5
         |  )
         |RETURN movie.title AS title
         |// complexPatternAllowed = $complexPatternAllowed
         |""".stripMargin
    ) {
      runSearch(complexPatternAllowed).hasErrors(
        SemanticError(
          GqlHelper.getGql42001_42I04(
            "Parameter",
            "VECTOR INDEX",
            58 + optionalLength,
            3,
            18
          ),
          "Parameter cannot be used in a VECTOR INDEX clause.",
          InputPosition(58 + optionalLength, 3, 18)
        )
      )
    }

    // Tests for search query

    val validSearchQueries = Seq(
      "$vector",
      "m.embedding",
      "[0.7, 0.5]",
      "[1, 0.7, 5]",
      "vector([1, 2, 3], 3, INTEGER32)",
      "null",
      "[1, 2, null]", // This is allowed in semantic checking, but will fail at runtime
      "[1.3, null, 2.7]" // This is allowed in semantic checking, but will fail at runtime
    )

    for {
      sq <- validSearchQueries
    } yield {
      test(
        s"""${maybeOptional}MATCH (m: Movie {name: "Matrix, The"})
           |MATCH (movie: Movie)
           |  SEARCH movie IN (
           |    VECTOR INDEX moviePlots
           |    FOR $sq
           |    LIMIT 5
           |  )
           |RETURN movie.title AS title
           |// complexPatternAllowed = $complexPatternAllowed
           |""".stripMargin
      ) {
        runSearch(complexPatternAllowed).hasNoErrors
      }
    }

    val invalidSearchQueries = Seq(
      (42, "Integer", "INTEGER", Some(2)),
      ("'[1, 2, 3]'", "String", "STRING", Some(11)),
      ("['1', '2', '3']", "List<String>", "LIST<STRING>", None)
    )

    for {
      (sq, typeString, cypherTypeString, length) <- invalidSearchQueries
    } yield {
      test(
        s"""${maybeOptional}MATCH (movie: Movie)
           |  SEARCH movie IN (
           |    VECTOR INDEX moviePlots
           |    FOR $sq
           |    LIMIT 5
           |  )
           |RETURN movie.title AS title
           |// complexPatternAllowed = $complexPatternAllowed
           |""".stripMargin
      ) {
        runSearch(complexPatternAllowed).hasErrors(
          SemanticError(
            GqlHelper.getGql42001_22NB1(
              java.util.List.of("VECTOR", "LIST<INTEGER | FLOAT>"),
              cypherTypeString,
              77 + optionalLength,
              4,
              9
            ),
            s"Type mismatch: expected Vector, List<Float>, List<Integer> or List<Number> but was $typeString",
            if (length.isDefined) InputPosition.withLength(77 + optionalLength, 4, 9, length.get)
            else p(77 + optionalLength, 4, 9)
          )
        )
      }
    }

    test(
      s"""${maybeOptional}MATCH (m: Movie {title:'Matrix, The'})
         |  SEARCH m IN (
         |    VECTOR INDEX moviePlots
         |    FOR m.embedding
         |    LIMIT 5
         |  )
         |RETURN m.title AS title
         |// complexPatternAllowed = $complexPatternAllowed
         |""".stripMargin
    ) {
      runSearch(complexPatternAllowed).hasErrors(
        SemanticError(
          GqlHelper.getGql42001_42I75("m.embedding", "m", 92 + optionalLength, 4, 10),
          s"Non-predicate expressions in the search clause may not depend on the search clause binding variable.",
          InputPosition(92 + optionalLength, 4, 10)
        )
      )
    }

    test(
      s"""${maybeOptional}MATCH (movie: Movie)
         |  SEARCH movie IN (
         |    VECTOR INDEX moviePlots
         |    FOR movie.embedding
         |    LIMIT 5
         |  )
         |RETURN movie.title AS title
         |// complexPatternAllowed = $complexPatternAllowed
         |""".stripMargin
    ) {
      runSearch(complexPatternAllowed).hasErrors(
        SemanticError(
          GqlHelper.getGql42001_42I75("movie.embedding", "movie", 82 + optionalLength, 4, 14),
          s"Non-predicate expressions in the search clause may not depend on the search clause binding variable.",
          InputPosition(82 + optionalLength, 4, 14)
        )
      )
    }

    // Tests for LIMIT

    test(
      s"""${maybeOptional}MATCH (movie: Movie)
         |  SEARCH movie IN (
         |    VECTOR INDEX moviePlots
         |    FOR [1, 2, 3]
         |    LIMIT 0
         |  )
         |RETURN movie.title AS title
         |// complexPatternAllowed = $complexPatternAllowed
         |""".stripMargin
    ) {
      runSearch(complexPatternAllowed).hasNoErrors
    }

    val invalidLimits: Seq[Any] = Seq(
      -1,
      "NULL",
      2147483648L
    )

    for {
      limit <- invalidLimits
    } yield {
      test(
        s"""${maybeOptional}MATCH (movie: Movie)
           |  SEARCH movie IN (
           |    VECTOR INDEX moviePlots
           |    FOR [1, 2, 3]
           |    LIMIT $limit
           |  )
           |RETURN movie.title AS title
           |// complexPatternAllowed = $complexPatternAllowed
           |""".stripMargin
      ) {
        runSearch(complexPatternAllowed).hasErrors(
          SemanticError(
            ErrorGqlStatusObjectImplementation
              .from(GqlStatusInfoCodes.STATUS_42001)
              .atPosition(97 + optionalLength, 5, 11)
              .withCause(ErrorGqlStatusObjectImplementation
                .from(GqlStatusInfoCodes.STATUS_42N31)
                .withParam(GqlParams.StringParam.component, "LIMIT")
                .withParam(GqlParams.StringParam.valueType, "INTEGER NOT NULL")
                .withParam(GqlParams.NumberParam.lower, 0)
                .withParam(GqlParams.NumberParam.upper, 2147483647L)
                .withParam(GqlParams.StringParam.value, limit.toString)
                .atPosition(97 + optionalLength, 5, 11).build())
              .build(),
            s"Invalid input. '$limit' is not a valid value. Must be a non-negative integer smaller than or equal to 2147483647.",
            InputPosition.withLength(97 + optionalLength, 5, 11, limit.toString.length)
          )
        )
      }
    }

    // Tests for score

    test(
      s"""${maybeOptional}MATCH (movie:Movie)
         |  SEARCH movie IN (
         |    VECTOR INDEX moviePlots
         |    FOR [1, 2, 3]
         |    LIMIT 5
         |  ) SCORE AS score
         |RETURN movie.title AS title, score
         |// complexPatternAllowed = $complexPatternAllowed
         |""".stripMargin
    ) {
      runSearch(complexPatternAllowed).hasNoErrors
    }

    test(
      s"""WITH 0.5 AS score
         |${maybeOptional}MATCH (movie:Movie)
         |  SEARCH movie IN (
         |    VECTOR INDEX moviePlots
         |    FOR [1, 2, 3]
         |    LIMIT 5
         |  ) SCORE AS score
         |RETURN movie.title AS title, score
         |// complexPatternAllowed = $complexPatternAllowed
         |""".stripMargin
    ) {
      runSearch(complexPatternAllowed).hasErrors(
        SemanticError(
          GqlHelper.getGql42001_42N59("score", 129 + optionalLength, 7, 14),
          "Variable `score` already declared",
          p(129 + optionalLength, 7, 14)
        )
      )
    }

    test(
      s"""${maybeOptional}MATCH (x:Movie)
         |  SEARCH x IN (
         |    VECTOR INDEX moviePlots
         |    FOR [1, 2, 3]
         |    LIMIT 5
         |  ) SCORE AS x
         |RETURN *
         |// complexPatternAllowed = $complexPatternAllowed
         |""".stripMargin
    ) {
      runSearch(complexPatternAllowed).hasErrors(
        SemanticError(
          GqlHelper.getGql42001_42N59("x", 103 + optionalLength, 6, 14),
          "Variable `x` already declared",
          p(103 + optionalLength, 6, 14)
        )
      )
    }

    test(
      s"""${maybeOptional}MATCH (movie:Movie)
         |  SEARCH movie IN (
         |    VECTOR INDEX moviePlots
         |    FOR [1, 2, 3]
         |    LIMIT 5
         |  ) SCORE AS null
         |RETURN *
         |// complexPatternAllowed = $complexPatternAllowed
         |""".stripMargin
    ) {
      runSearch(complexPatternAllowed).hasNoErrors
    }

    test(
      s"""${maybeOptional}MATCH (movie:Movie)
         |  SEARCH movie IN (
         |    VECTOR INDEX moviePlots
         |    FOR [1, 2, 3]
         |    LIMIT 5
         |  ) SCORE AS score
         |  WHERE score > 0.8
         |RETURN movie.title AS title, score
         |// complexPatternAllowed = $complexPatternAllowed
         |""".stripMargin
    ) {
      runSearch(complexPatternAllowed).hasNoErrors
    }

    test(
      s"""${maybeOptional}MATCH (movie:Movie)
         |  WHERE score > 0.8
         |  SEARCH movie IN (
         |    VECTOR INDEX moviePlots
         |    FOR [1, 2, 3]
         |    LIMIT 5
         |  ) SCORE AS score
         |RETURN movie.title AS title, score
         |// complexPatternAllowed = $complexPatternAllowed
         |""".stripMargin
    ) {
      runSearch(complexPatternAllowed).hasNoErrors
    }

    // Tests for single-stage filtering - Rule 0 from CIP-240

    test(
      s"""${maybeOptional}MATCH (movie: Movie)
         |  SEARCH movie IN (
         |    VECTOR INDEX moviePlots
         |    FOR [1, 2, 3]
         |    WHERE true
         |    LIMIT 5
         |  )
         |RETURN movie.title AS title
         |// complexPatternAllowed = $complexPatternAllowed
         |""".stripMargin
    ) {
      runSearch(complexPatternAllowed).hasErrors(
        SemanticError(
          GqlHelper.getGql42001_42I73("true", 97 + optionalLength, 5, 11),
          "The vector search filter predicate 'true' must consist of one or more property predicates joined by AND, and the combined property predicates for each property must specify either an exact value (e.g. x.prop = 1), a half-bounded range (e.g. x.prop >= 1), or a bounded range (e.g. x.prop > 1 AND x.prop < 100). Note that this is not an exhaustive list of valid predicates, see documentation for all rules.",
          p(97 + optionalLength, 5, 11).withInputLength(4)
        )
      )
    }

    test(
      s"""${maybeOptional}MATCH (movie: Movie)
         |  SEARCH movie IN (
         |    VECTOR INDEX moviePlots
         |    FOR [1, 2, 3]
         |    WHERE id(movie) IN $$first AND id(movie) IN $$second
         |    LIMIT 5
         |  )
         |RETURN movie.title AS title
         |// complexPatternAllowed = $complexPatternAllowed
         |""".stripMargin
    ) {
      runSearch(complexPatternAllowed).hasErrors(
        SemanticError(
          GqlHelper.getGql42001_42I81("$second", 134 + optionalLength, 5, 48),
          "The match-filter predicate '$second' cannot be combined with another match-filter predicate in the same search clause.",
          p(134 + optionalLength, 5, 48)
        )
      )
    }

    test(
      s"""${maybeOptional}MATCH (movie: Movie)
         |  SEARCH movie IN (
         |    VECTOR INDEX moviePlots
         |    FOR [1, 2, 3]
         |    WHERE 2008 < movie.year
         |    LIMIT 5
         |  )
         |RETURN movie.title AS title
         |// complexPatternAllowed = $complexPatternAllowed
         |""".stripMargin
    ) {
      runSearch(complexPatternAllowed).hasNoErrors
    }

    test(
      s"""${maybeOptional}MATCH (movie: Movie)
         |  SEARCH movie IN (
         |    VECTOR INDEX moviePlots
         |    FOR [1, 2, 3]
         |    WHERE movie.imdbRating > 8 OR movie.year > 2010
         |    LIMIT 5
         |  )
         |RETURN movie.title AS title
         |// complexPatternAllowed = $complexPatternAllowed
         |""".stripMargin
    ) {
      runSearch(complexPatternAllowed).hasErrors(
        SemanticError(
          GqlHelper.getGql42001_42I73("movie.imdbRating > 8 OR movie.year > 2010", 118 + optionalLength, 5, 32),
          "The vector search filter predicate 'movie.imdbRating > 8 OR movie.year > 2010' must consist of one or more property predicates joined by AND, and the combined property predicates for each property must specify either an exact value (e.g. x.prop = 1), a half-bounded range (e.g. x.prop >= 1), or a bounded range (e.g. x.prop > 1 AND x.prop < 100). Note that this is not an exhaustive list of valid predicates, see documentation for all rules.",
          p(118 + optionalLength, 5, 32)
        )
      )
    }

    test(
      s"""${maybeOptional}MATCH (movie: Movie)
         |  SEARCH movie IN (
         |    VECTOR INDEX moviePlots
         |    FOR [1, 2, 3]
         |    WHERE NOT movie.imdbRating = 8
         |    LIMIT 5
         |  )
         |RETURN movie.title AS title
         |// complexPatternAllowed = $complexPatternAllowed
         |""".stripMargin
    ) {
      runSearch(complexPatternAllowed).hasErrors(
        SemanticError(
          GqlHelper.getGql42001_42I73("NOT movie.imdbRating = 8", 97 + optionalLength, 5, 11),
          "The vector search filter predicate 'NOT movie.imdbRating = 8' must consist of one or more property predicates joined by AND, and the combined property predicates for each property must specify either an exact value (e.g. x.prop = 1), a half-bounded range (e.g. x.prop >= 1), or a bounded range (e.g. x.prop > 1 AND x.prop < 100). Note that this is not an exhaustive list of valid predicates, see documentation for all rules.",
          p(97 + optionalLength, 5, 11)
        )
      )
    }

    test(
      s"""${maybeOptional}MATCH (movie: Movie)
         |  SEARCH movie IN (
         |    VECTOR INDEX moviePlots
         |    FOR [1, 2, 3]
         |    WHERE movie.imdbRating = 8 AND true
         |    LIMIT 5
         |  )
         |RETURN movie.title AS title
         |// complexPatternAllowed = $complexPatternAllowed
         |""".stripMargin
    ) {
      runSearch(complexPatternAllowed).hasErrors(
        SemanticError(
          GqlHelper.getGql42001_42I73("true", 122 + optionalLength, 5, 36),
          "The vector search filter predicate 'true' must consist of one or more property predicates joined by AND, and the combined property predicates for each property must specify either an exact value (e.g. x.prop = 1), a half-bounded range (e.g. x.prop >= 1), or a bounded range (e.g. x.prop > 1 AND x.prop < 100). Note that this is not an exhaustive list of valid predicates, see documentation for all rules.",
          p(122 + optionalLength, 5, 36).withInputLength(4)
        )
      )
    }

    // Tests for single-stage filtering - Rule 1 from CIP-240

    test(
      s"""MATCH (m:Movie {title:'Matrix, The'})
         |${maybeOptional}MATCH (movie: Movie)
         |  SEARCH movie IN (
         |    VECTOR INDEX moviePlots
         |    FOR m.embedding
         |    WHERE m.year > 2000
         |    LIMIT 5
         |  )
         |RETURN movie.title AS title
         |// complexPatternAllowed = $complexPatternAllowed
         |""".stripMargin
    ) {
      runSearch(complexPatternAllowed).hasErrors(
        SemanticError(
          GqlHelper.getGql42001_42I74("m", "movie", 137 + optionalLength, 6, 11),
          "The variable `m` in a vector search filter property predicate must be the same as the search clause binding variable `movie`.",
          p(137 + optionalLength, 6, 11)
        )
      )
    }

    test(
      s"""MATCH (m:Movie {title:'Matrix, The'})
         |${maybeOptional}MATCH (movie: Movie)
         |  SEARCH movie IN (
         |    VECTOR INDEX moviePlots
         |    FOR m.embedding
         |    WHERE movie.year > 2000 AND m.imdbRating >= 8
         |    LIMIT 5
         |  )
         |RETURN movie.title AS title
         |// complexPatternAllowed = $complexPatternAllowed
         |""".stripMargin
    ) {
      runSearch(complexPatternAllowed).hasErrors(
        SemanticError(
          GqlHelper.getGql42001_42I74("m", "movie", 159 + optionalLength, 6, 33),
          "The variable `m` in a vector search filter property predicate must be the same as the search clause binding variable `movie`.",
          p(159 + optionalLength, 6, 33)
        )
      )
    }

    test(
      s"""${maybeOptional}MATCH (movie:Movie)
         |  SEARCH movie IN (
         |    VECTOR INDEX moviePlots
         |    FOR [1, 2, 3]
         |    WHERE x.year > 2000
         |    LIMIT 5
         |  )
         |RETURN movie.title AS title
         |// complexPatternAllowed = $complexPatternAllowed
         |""".stripMargin
    ) {
      runSearch(complexPatternAllowed).hasErrors(
        SemanticError(
          GqlHelper.getGql42001_42N62("x", 96 + optionalLength, 5, 11),
          "Variable `x` not defined",
          p(96 + optionalLength, 5, 11)
        )
      )
    }

    test(
      s"""MATCH (m:Movie {title:'Matrix, The'})
         |${maybeOptional}MATCH (movie: Movie)
         |  SEARCH movie IN (
         |    VECTOR INDEX moviePlots
         |    FOR m.embedding
         |    WHERE movie.year IN 2000
         |    LIMIT 5
         |  )
         |RETURN movie.title AS title
         |// complexPatternAllowed = $complexPatternAllowed
         |""".stripMargin
    ) {
      runSearch(complexPatternAllowed).hasErrors(
        SemanticError(
          GqlHelper.getGql42001_22NB1(
            java.util.List.of("LIST"),
            "INTEGER",
            151 + optionalLength,
            6,
            25
          ),
          "Type mismatch: expected List<T> but was Integer",
          InputPosition.withLength(151 + optionalLength, 6, 25, 4)
        )
      )
    }

    test(
      s"""MATCH (m:Movie {title:'Matrix, The'})
         |${maybeOptional}MATCH (movie: Movie)
         |  SEARCH movie IN (
         |    VECTOR INDEX moviePlots
         |    FOR m.embedding
         |    WHERE movie.year IN [2000, 2001]
         |    LIMIT 5
         |  )
         |RETURN movie.title AS title
         |// complexPatternAllowed = $complexPatternAllowed
         |""".stripMargin
    ) {
      runSearch(complexPatternAllowed).hasNoErrors
    }

    // Tests for single-stage filtering - Rule 2 from CIP-240

    /*
     * As we do not have access to the index in semantic checking,
     * it can only be checked at runtime whether the property is part of the index. =>
     * Assuming an index moviePlots FOR (m:Movie) ON m.embedding WITH [m.year, m.imdbRating],
     * this test will pass semantic checking but fail at runtime.
     */
    test(
      s"""MATCH (m:Movie {title:'Matrix, The'})
         |${maybeOptional}MATCH (movie: Movie)
         |  SEARCH movie IN (
         |    VECTOR INDEX moviePlots
         |    FOR m.embedding
         |    WHERE movie.imdbVotes > 1000
         |    LIMIT 5
         |  )
         |RETURN movie.title AS title
         |// complexPatternAllowed = $complexPatternAllowed
         |""".stripMargin
    ) {
      runSearchWithRewriter(complexPatternAllowed).hasNoErrors
    }

    // Tests for single-stage filtering - Rule 3 from CIP-240

    test(
      s"""MATCH (m:Movie {title:'Matrix, The'})
         |${maybeOptional}MATCH (movie:Movie)
         |  SEARCH movie IN (
         |    VECTOR INDEX moviePlots
         |    FOR m.embedding
         |    WHERE movie.imdbRating > 8.2 AND movie.year > 2005
         |    LIMIT 5
         |  ) SCORE AS score
         |RETURN movie.title AS title, movie.imdbRating AS rating, movie.year AS year, score
         |// complexPatternAllowed = $complexPatternAllowed
         |""".stripMargin
    ) {
      runSearchWithRewriter(complexPatternAllowed).hasNoErrors
    }

    test(
      s"""MATCH (m:Movie {title:'Matrix, The'})
         |${maybeOptional}MATCH (movie:Movie)
         |  SEARCH movie IN (
         |    VECTOR INDEX moviePlots
         |    FOR m.embedding
         |    WHERE movie.imdbRating > 8.2 AND movie.imdbRating <= 8.8
         |    LIMIT 5
         |  ) SCORE AS score
         |RETURN movie.title AS title, movie.imdbRating AS rating, movie.year AS year, score
         |// complexPatternAllowed = $complexPatternAllowed
         |""".stripMargin
    ) {
      runSearchWithRewriter(complexPatternAllowed).hasNoErrors
    }

    test(
      s"""MATCH (m:Movie {title:'Matrix, The'})
         |${maybeOptional}MATCH (movie:Movie)
         |  SEARCH movie IN (
         |    VECTOR INDEX moviePlots
         |    FOR m.embedding
         |    WHERE movie.imdbRating >= 6.5  AND movie.year = 2010 AND movie.imdbRating < 7.5
         |    LIMIT 5
         |  ) SCORE AS score
         |RETURN movie.title AS title, movie.imdbRating AS rating, movie.year AS year, score
         |// complexPatternAllowed = $complexPatternAllowed
         |""".stripMargin
    ) {
      runSearchWithRewriter(complexPatternAllowed).hasNoErrors
    }

    /*
     * This is a case where the AND predicates are dependent and not possible to combine into a single range.
     * This should be allowed but will return no results at runtime
     */
    test(
      s"""MATCH (m:Movie {title:'Matrix, The'})
         |${maybeOptional}MATCH (movie:Movie)
         |  SEARCH movie IN (
         |    VECTOR INDEX moviePlots
         |    FOR m.embedding
         |    WHERE movie.imdbRating < 6.5 AND movie.imdbRating > 7.5
         |    LIMIT 5
         |  ) SCORE AS score
         |RETURN movie.title AS title, movie.imdbRating AS rating, movie.year AS year, score
         |// complexPatternAllowed = $complexPatternAllowed
         |""".stripMargin
    ) {
      runSearchWithRewriter(complexPatternAllowed).hasNoErrors
    }

    for (comparator <- Seq(">", ">=", "=")) {
      // Throw on combining > and (=, > or >=) on the same property
      test(
        s"""MATCH (m:Movie {title:'Matrix, The'})
           |${maybeOptional}MATCH (movie:Movie)
           |  SEARCH movie IN (
           |    VECTOR INDEX moviePlots
           |    FOR m.embedding
           |    WHERE movie.p > 8.2 AND movie.p $comparator 8.8 // <- This is the problematic pair
           |      AND movie.q < 'a' AND movie.q > 'b'
           |      AND movie.r = 7.5
           |    LIMIT 5
           |  ) SCORE AS score
           |RETURN movie.title AS title, movie.imdbRating AS rating, movie.year AS year, score
           |// complexPatternAllowed = $complexPatternAllowed
           |""".stripMargin
      ) {
        runSearch(complexPatternAllowed).hasErrors(
          SemanticError(
            GqlHelper.getGql42001_42I73(
              s"movie.p > 8.2 AND movie.p $comparator 8.8 AND movie.q < \"a\" AND movie.q > \"b\" AND movie.r = 7.5",
              250 + optionalLength + comparator.length,
              8,
              7
            ),
            s"The vector search filter predicate 'movie.p > 8.2 AND movie.p $comparator 8.8 AND movie.q < \"a\" AND movie.q > \"b\" AND movie.r = 7.5' must consist of one or more property predicates joined by AND, and the combined property predicates for each property must specify either an exact value (e.g. x.prop = 1), a half-bounded range (e.g. x.prop >= 1), or a bounded range (e.g. x.prop > 1 AND x.prop < 100). Note that this is not an exhaustive list of valid predicates, see documentation for all rules.",
            p(250 + optionalLength + comparator.length, 8, 7)
          )
        )
      }
    }

    // Do not throw if either of the comparisons in the problematic pair is removed
    for (comparator <- Seq(">", ">=", "<", "<=", "=")) {
      test(
        s"""MATCH (m:Movie {title:'Matrix, The'})
           |${maybeOptional}MATCH (movie:Movie)
           |  SEARCH movie IN (
           |    VECTOR INDEX moviePlots
           |    FOR m.embedding
           |    WHERE movie.p $comparator 8.2
           |      AND movie.q < 'a' AND movie.q > 'b'
           |      AND movie.r = 7.5
           |    LIMIT 5
           |  ) SCORE AS score
           |RETURN movie.title AS title, movie.imdbRating AS rating, movie.year AS year, score
           |// complexPatternAllowed = $complexPatternAllowed
           |""".stripMargin
      ) {
        runSearch(complexPatternAllowed).hasNoErrors
      }
    }

    // Test for single-stage filtering - Rule 4 - Rule 6 from CIP-240

    val validValues = Seq(
      "42",
      "3.14",
      "true",
      "'abc'",
      "date('2025-11-21')",
      "datetime({year:2020, month:12, day:10, hour: 6, minute: 41, second: 23, timezone: 'America/Los Angeles'})",
      "time('10:10:10+01:00')",
      "localdatetime('2018-03-30T10:10:10')",
      "time({hour: 6, minute: 41, second: 23, timezone:'+01:00'})",
      "duration('PT2H20M')",
      "null",
      "1000 * 2 - 1",
      "$value", // this value could be invalid but don't know until runtime
      "m.prop" // this value could be invalid but don't know until runtime
    )

    val invalidValues = Seq(
      ("vector([1, 2, 3], 3, INTEGER)", "Vector"),
      ("['abc']", "List<String>"),
      ("[1.0, -1.0]", "List<Float>"),
      ("point({x:3, y:0})", "Point")
    )

    val operators = Seq(
      "<",
      "<=",
      ">",
      ">=",
      "="
    )

    for {
      value <- validValues
      operator <- operators
    } yield {
      test(
        s"""MATCH (m:Movie {title:'Matrix, The'})
           |${maybeOptional}MATCH (movie: Movie)
           |  SEARCH movie IN (
           |    VECTOR INDEX moviePlots
           |    FOR m.embedding
           |    WHERE movie.prop $operator $value
           |    LIMIT 5
           |  )
           |RETURN movie.title AS title
           |// complexPatternAllowed = $complexPatternAllowed
           |""".stripMargin
      ) {
        runSearchWithRewriter(complexPatternAllowed).hasNoErrors
      }
    }

    for {
      (value, actualType) <- invalidValues
      operator <- operators
    } yield {
      test(
        s"""MATCH (m:Movie {title:'Matrix, The'})
           |${maybeOptional}MATCH (movie: Movie)
           |  SEARCH movie IN (
           |    VECTOR INDEX moviePlots
           |    FOR m.embedding
           |    WHERE movie.prop $operator $value
           |    LIMIT 5
           |  )
           |RETURN movie.title AS title
           |// complexPatternAllowed = $complexPatternAllowed
           |""".stripMargin
      ) {
        runSearchWithRewriter(complexPatternAllowed).hasErrors(
          SemanticError(
            GqlHelper.getGql42001_22NB1(
              java.util.List.of(
                "BOOLEAN",
                "FLOAT",
                "INTEGER",
                "STRING",
                "DURATION",
                "DATE",
                "ZONED TIME",
                "LOCAL TIME",
                "LOCAL DATETIME",
                "ZONED DATETIME"
              ),
              actualType.toUpperCase,
              149 + optionalLength + operator.length,
              6,
              23 + operator.length
            ),
            s"Type mismatch: expected Boolean, Float, Integer, String, Duration, Date, Time, LocalTime, LocalDateTime or DateTime but was $actualType",
            InputPosition(149 + optionalLength + operator.length, 6, 23 + operator.length)
          )
        )
      }
    }

    test(
      s"""${maybeOptional}MATCH (movie: Movie)
         |  SEARCH movie IN (
         |    VECTOR INDEX moviePlots
         |    FOR [1, 2, 3]
         |    WHERE movie.imdbRating >= movie.prop
         |    LIMIT 5
         |  )
         |RETURN movie.title AS title
         |// complexPatternAllowed = $complexPatternAllowed
         |""".stripMargin
    ) {
      runSearchWithRewriter(complexPatternAllowed).hasErrors(
        SemanticError(
          GqlHelper.getGql42001_42I75("movie.prop", "movie", 122 + optionalLength, 5, 36),
          s"Non-predicate expressions in the search clause may not depend on the search clause binding variable.",
          InputPosition(122 + optionalLength, 5, 36)
        )
      )
    }

    test(
      s"""${maybeOptional}MATCH (movie: Movie)
         |  SEARCH movie IN (
         |    VECTOR INDEX moviePlots
         |    FOR [1, 2, 3]
         |    WHERE movie.imdbRating >= COUNT { MATCH (movie)-->() }
         |    LIMIT 5
         |  )
         |RETURN movie.title AS title
         |// complexPatternAllowed = $complexPatternAllowed
         |""".stripMargin
    ) {
      runSearchWithRewriter(complexPatternAllowed).assert { result =>
        result.errors.exists(error =>
          error.position == InputPosition(117 + optionalLength, 5, 31) &&
            error.msg == "Non-predicate expressions in the search clause may not depend on the search clause binding variable."
        ) shouldBe true
      }
    }

    for (
      comparison <- Seq(
        "<> 8",
        """STARTS WITH "A""""
      )
    ) {
      // Test for single-stage filtering - Rule 7 from CIP-240
      test(
        s"""${maybeOptional}MATCH (movie: Movie)
           |  SEARCH movie IN (
           |    VECTOR INDEX moviePlots
           |    FOR [1, 2, 3]
           |    WHERE movie.imdbRating $comparison
           |    LIMIT 5
           |  )
           |RETURN movie.title AS title
           |// complexPatternAllowed = $complexPatternAllowed
           |""".stripMargin
      ) {
        runSearch(complexPatternAllowed).hasErrors(
          SemanticError(
            GqlHelper.getGql42001_42I73(s"movie.imdbRating $comparison", 114 + optionalLength, 5, 28),
            s"The vector search filter predicate 'movie.imdbRating $comparison' must consist of one or more property predicates joined by AND, and the combined property predicates for each property must specify either an exact value (e.g. x.prop = 1), a half-bounded range (e.g. x.prop >= 1), or a bounded range (e.g. x.prop > 1 AND x.prop < 100). Note that this is not an exhaustive list of valid predicates, see documentation for all rules.",
            p(114 + optionalLength, 5, 28)
          )
        )
      }
    }

    test(
      s"""${maybeOptional}MATCH (movie: Movie)
         |  SEARCH movie IN (
         |    VECTOR INDEX moviePlots
         |    FOR [1, 2, 3]
         |    WHERE movie.year IS NOT NULL
         |    LIMIT 5
         |  )
         |RETURN movie.title AS title
         |// complexPatternAllowed = $complexPatternAllowed
         |""".stripMargin
    ) {
      runSearch(complexPatternAllowed).hasNoErrors
    }

    test(
      s"""${maybeOptional}MATCH (movie: Movie)
         |  SEARCH movie IN (
         |    VECTOR INDEX moviePlots
         |    FOR [1, 2, 3]
         |    WHERE movie.year IS NULL
         |    LIMIT 5
         |  )
         |RETURN movie.title AS title
         |// complexPatternAllowed = $complexPatternAllowed
         |""".stripMargin
    ) {
      runSearch(complexPatternAllowed).hasNoErrors
    }

    // Tests for MATCH restrictions

    test(
      s"""${maybeOptional}MATCH (movie:Movie:Actor {prop:2})
         |  SEARCH movie IN (
         |    VECTOR INDEX moviePlots
         |    FOR [1, 2, 3]
         |    LIMIT 5
         |  )
         |RETURN movie.title AS title
         |// complexPatternAllowed = $complexPatternAllowed
         |""".stripMargin
    ) {
      runSearchWithRewriter(complexPatternAllowed).hasNoErrors
    }

    test(
      s"""${maybeOptional}MATCH (movie:Movie)-[]->()
         |  SEARCH movie IN (
         |    VECTOR INDEX moviePlots
         |    FOR [1, 2, 3]
         |    LIMIT 5
         |  )
         |RETURN movie.title AS title
         |// complexPatternAllowed = $complexPatternAllowed
         |""".stripMargin
    ) {
      runSearchWithRewriter(complexPatternAllowed).hasNoErrors
    }

    test(
      s"""${maybeOptional}MATCH (movie)-[]-()-->()
         |  SEARCH movie IN (
         |    VECTOR INDEX moviePlots
         |    FOR [1, 2, 3]
         |    LIMIT 5
         |  )
         |RETURN movie.title AS title
         |// complexPatternAllowed = $complexPatternAllowed
         |""".stripMargin
    ) {
      val result = runSearchWithRewriter(complexPatternAllowed)
      if (complexPatternAllowed)
        result.hasNoErrors
      else
        result.hasErrors(
          SemanticError(
            GqlHelper.getGql42001_42I72(6 + optionalLength, 1, 7 + optionalLength),
            "In order to have a search clause, a MATCH statement can only have a single node or relationship pattern and no selectors.",
            p(6 + optionalLength, 1, 7 + optionalLength)
          )
        )
    }

    test(
      s"""${maybeOptional}MATCH ()-[r:REL {prop:2}]->()
         |  SEARCH r IN (
         |    VECTOR INDEX moviePlots
         |    FOR [1, 2, 3]
         |    LIMIT 5
         |  )
         |RETURN r
         |// complexPatternAllowed = $complexPatternAllowed
         |""".stripMargin
    ) {
      runSearchWithRewriter(complexPatternAllowed).hasNoErrors
    }

    test(
      s"""${maybeOptional}MATCH ()-[r {prop: 42}]->()-[]->()
         |  SEARCH r IN (
         |    VECTOR INDEX moviePlots
         |    FOR [1, 2, 3]
         |    LIMIT 5
         |  )
         |RETURN r
         |// complexPatternAllowed = $complexPatternAllowed
         |""".stripMargin
    ) {
      val result = runSearchWithRewriter(complexPatternAllowed)
      if (complexPatternAllowed)
        result.hasNoErrors
      else
        result.hasErrors(
          SemanticError(
            GqlHelper.getGql42001_42I72(6 + optionalLength, 1, 7 + optionalLength),
            "In order to have a search clause, a MATCH statement can only have a single node or relationship pattern and no selectors.",
            p(6 + optionalLength, 1, 7 + optionalLength)
          )
        )
    }

    test(
      s"""${maybeOptional}MATCH REPEATABLE ELEMENTS (movie:Movie)-->()
         |  SEARCH movie IN (
         |    VECTOR INDEX moviePlots
         |    FOR [1, 2, 3]
         |    LIMIT 5
         |  )
         |RETURN movie
         |// complexPatternAllowed = $complexPatternAllowed
         |""".stripMargin
    ) {
      runSearchWithRewriter(complexPatternAllowed).hasNoErrors
    }

    test(
      s"""${maybeOptional}MATCH (movie:Movie)-[r]->()
         |  SEARCH movie IN (
         |    VECTOR INDEX moviePlots
         |    FOR [1, 2, 3]
         |    LIMIT 5
         |  )
         |RETURN movie.title AS title
         |// complexPatternAllowed = $complexPatternAllowed
         |""".stripMargin
    ) {
      val result = runSearchWithRewriter(complexPatternAllowed)
      if (complexPatternAllowed)
        result.hasNoErrors
      else
        result.hasErrors(
          SemanticError(
            GqlHelper.getGql42001_42I70(21 + optionalLength, 1, 22 + optionalLength),
            "In order to have a search clause, a MATCH statement can only have one bound variable.",
            p(21 + optionalLength, 1, 22 + optionalLength)
          )
        )
    }

    test(
      s"""${maybeOptional}MATCH (actor)-[]->(movie: Movie)
         |  SEARCH movie IN (
         |    VECTOR INDEX moviePlots
         |    FOR [1, 2, 3]
         |    LIMIT 5
         |  )
         |RETURN movie.title AS title
         |// complexPatternAllowed = $complexPatternAllowed
         |""".stripMargin
    ) {
      val result = runSearchWithRewriter(complexPatternAllowed)
      if (complexPatternAllowed)
        result.hasNoErrors
      else
        result.hasErrors(
          SemanticError(
            GqlHelper.getGql42001_42I70(7 + optionalLength, 1, 8 + optionalLength),
            "In order to have a search clause, a MATCH statement can only have one bound variable.",
            p(7 + optionalLength, 1, 8 + optionalLength)
          )
        )
    }

    test(
      s"""${maybeOptional}MATCH (movie:Movie)-[r]->()
         |  SEARCH r IN (
         |    VECTOR INDEX moviePlots
         |    FOR [1, 2, 3]
         |    LIMIT 5
         |  )
         |RETURN movie.title AS title
         |// complexPatternAllowed = $complexPatternAllowed
         |""".stripMargin
    ) {
      val result = runSearchWithRewriter(complexPatternAllowed)
      if (complexPatternAllowed)
        result.hasNoErrors
      else
        result.hasErrors(
          SemanticError(
            GqlHelper.getGql42001_42I70(7 + optionalLength, 1, 8 + optionalLength),
            "In order to have a search clause, a MATCH statement can only have one bound variable.",
            p(7 + optionalLength, 1, 8 + optionalLength)
          )
        )
    }

    test(
      s"""${maybeOptional}MATCH p = (movie:Movie)-->()
         |  SEARCH movie IN (
         |    VECTOR INDEX moviePlots
         |    FOR [1, 2, 3]
         |    LIMIT 5
         |  )
         |RETURN movie.title AS title
         |// complexPatternAllowed = $complexPatternAllowed
         |""".stripMargin
    ) {
      runSearchWithRewriter(complexPatternAllowed).hasNoErrors
    }

    test(
      s"""${maybeOptional}MATCH p = (movie:Movie)-->(n)
         |  SEARCH movie IN (
         |    VECTOR INDEX moviePlots
         |    FOR [1, 2, 3]
         |    LIMIT 5
         |  )
         |RETURN movie.title AS title
         |// complexPatternAllowed = $complexPatternAllowed
         |""".stripMargin
    ) {
      val result = runSearchWithRewriter(complexPatternAllowed)
      if (complexPatternAllowed)
        result.hasNoErrors
      else
        result.hasErrors(
          SemanticError(
            GqlHelper.getGql42001_42I70(27 + optionalLength, 1, 28 + optionalLength),
            "In order to have a search clause, a MATCH statement can only have one bound variable.",
            p(27 + optionalLength, 1, 28 + optionalLength)
          )
        )
    }

    val invalidPredicatesForNodeSearch = Seq(
      ("(movie:Movie)-->(:Actor)", 24, None),
      ("(movie:Movie)-[]->({prop:'prop'})", 25, None),
      ("(movie:Movie)-->(WHERE true)", 29, Some(4)),
      ("(:Actor|Director)-->(movie)", 13, None),
      ("({name: 'John Travolta'})-->(movie: Movie)", 7, None),
      ("(WHERE false)-[]->(movie)", 13, Some(5)),
      ("(movie)-[:REL]->()", 16, None),
      ("(movie:Movie)<-[{prop: 42}]-()", 22, None),
      ("()-[WHERE true]-(movie)", 16, Some(4))
      // TODO: these cases can be re-added once we add planner support for longer path patterns
      // ("()-[]-(:Actor)-[]->(movie)", 14, None),
      // ("(:Actor)-[]-()-[]->(movie)", 8, None),
      // ("(movie)-[]-()-[]->(:Actor)", 26, None),
      // ("()-[:REL]-()-[]->(movie)", 11, None)
    )

    for {
      (pattern, offset, length) <- invalidPredicatesForNodeSearch
    } yield {

      test(
        s"""${maybeOptional}MATCH $pattern
           |  SEARCH movie IN (
           |    VECTOR INDEX moviePlots
           |    FOR [1, 2, 3]
           |    LIMIT 5
           |  )
           |RETURN movie.title AS title
           |// complexPatternAllowed = $complexPatternAllowed
           |""".stripMargin
      ) {
        val result = runSearchWithRewriter(complexPatternAllowed)
        if (complexPatternAllowed)
          result.hasNoErrors
        else
          result.hasErrors(
            SemanticError(
              GqlHelper.getGql42001_42I71(offset + optionalLength, 1, offset + optionalLength + 1),
              "In order to have a search clause, a MATCH statement can only have predicates on the bound variable.",
              if (length.isDefined)
                InputPosition.withLength(offset + optionalLength, 1, offset + optionalLength + 1, length.get)
              else p(offset + optionalLength, 1, offset + optionalLength + 1)
            )
          )
      }
    }

    val invalidPredicatesForRelSearch = Seq(
      ("()-[r]->(:Movie)", 16, None),
      ("()-[r:REL]->({prop:'prop'})", 19, None),
      ("()-[r: REL {prop:42}]->(WHERE true)", 36, Some(4)),
      ("(:Actor|Director)-[r]->()", 13, None),
      ("({name: 'John Travolta'})-[r]-()", 7, None),
      ("(WHERE false)-[r {prop: 42}]->()", 13, Some(5))
      // TODO: these cases can be re-added once we add planner support for longer path patterns
      // ("(:Actor)-[]-()-[r]->()", 8, None),
      // ("()-[r]-()-[]->(:Movie)", 22, None)
    )

    for {
      (pattern, offset, length) <- invalidPredicatesForRelSearch
    } yield {

      test(
        s"""${maybeOptional}MATCH $pattern
           |  SEARCH r IN (
           |    VECTOR INDEX moviePlots
           |    FOR [1, 2, 3]
           |    LIMIT 5
           |  )
           |RETURN r
           |// complexPatternAllowed = $complexPatternAllowed
           |""".stripMargin
      ) {
        val result = runSearchWithRewriter(complexPatternAllowed)
        if (complexPatternAllowed)
          result.hasNoErrors
        else
          result.hasErrors(
            SemanticError(
              GqlHelper.getGql42001_42I71(offset + optionalLength, 1, offset + optionalLength + 1),
              "In order to have a search clause, a MATCH statement can only have predicates on the bound variable.",
              if (length.isDefined)
                InputPosition.withLength(offset + optionalLength, 1, offset + optionalLength + 1, length.get)
              else p(offset + optionalLength, 1, offset + optionalLength + 1)
            )
          )
      }
    }

    val tooComplexMatchPatterns = Seq(
      ("(movie:Movie), ()", 21),
      ("(movie:Movie)-[]->{1,3}()", 6),
      ("()-[*]->(movie:Movie)", 8),
      ("()-[*..3]->(movie:Movie)", 8)
    )

    for {
      (pattern, offset) <- tooComplexMatchPatterns
    } yield {
      test(
        s"""${maybeOptional}MATCH $pattern
           |  SEARCH movie IN (
           |    VECTOR INDEX moviePlots
           |    FOR [1, 2, 3]
           |    LIMIT 5
           |  )
           |RETURN movie.title AS title
           |// complexPatternAllowed = $complexPatternAllowed
           |""".stripMargin
      ) {
        val result = runSearchWithRewriter(complexPatternAllowed)
        if (complexPatternAllowed)
          result.hasNoErrors
        else
          result.hasErrors(
            SemanticError(
              GqlHelper.getGql42001_42I72(offset + optionalLength, 1, offset + optionalLength + 1),
              "In order to have a search clause, a MATCH statement can only have a single node or relationship pattern and no selectors.",
              p(offset + optionalLength, 1, offset + optionalLength + 1)
            )
          )
      }
    }

    test(
      s"""${maybeOptional}MATCH ANY SHORTEST ()-->(movie:Movie)
         |  SEARCH movie IN (
         |    VECTOR INDEX moviePlots
         |    FOR [1, 2, 3]
         |    LIMIT 5
         |  )
         |RETURN movie.title AS title
         |// complexPatternAllowed = $complexPatternAllowed
         |""".stripMargin
    ) {
      runSearchWithRewriter(complexPatternAllowed).hasErrors(
        SemanticError(
          GqlHelper.getGql42001_42I72(6 + optionalLength, 1, 6 + optionalLength + 1),
          "In order to have a search clause, a MATCH statement can only have a single node or relationship pattern and no selectors.",
          p(6 + optionalLength, 1, 6 + optionalLength + 1)
        )
      )
    }

    test(
      s"""${maybeOptional}MATCH () (()-->(movie:Movie)){1,4} ()
         |  SEARCH movie IN (
         |    VECTOR INDEX moviePlots
         |    FOR [1, 2, 3]
         |    LIMIT 5
         |  )
         |RETURN 1 AS result
         |// complexPatternAllowed = $complexPatternAllowed
         |""".stripMargin
    ) {
      val position = p(47 + optionalLength, 2, 10)
      runSearchWithRewriter(complexPatternAllowed).hasAtLeastErrors(
        SemanticError(
          GqlHelper.getGql22G03_22N27(
            "LIST<NODE>",
            "`movie`",
            java.util.List.of("NODE", "RELATIONSHIP"),
            position.offset,
            position.line,
            position.column
          ),
          "Type mismatch: expected Node or Relationship but was List<Node>",
          position
        )
      )
    }

    test(
      s"""${maybeOptional}MATCH ()-[movie*1..3]->()
         |  SEARCH movie IN (
         |    VECTOR INDEX moviePlots
         |    FOR [1, 2, 3]
         |    LIMIT 5
         |  )
         |RETURN 1 AS result
         |// complexPatternAllowed = $complexPatternAllowed
         |""".stripMargin
    ) {
      val position = p(35 + optionalLength, 2, 10)
      runSearchWithRewriter(complexPatternAllowed).hasAtLeastErrors(
        SemanticError(
          GqlHelper.getGql22G03_22N27(
            "LIST<RELATIONSHIP>",
            "`movie`",
            java.util.List.of("NODE", "RELATIONSHIP"),
            position.offset,
            position.line,
            position.column
          ),
          "Type mismatch: expected Node or Relationship but was List<Relationship>",
          position
        )
      )
    }

    // ---------- Fulltext SEARCH ----------

    // Valid: string-literal query
    test(
      s"""${maybeOptional}MATCH (movie: Movie)
         |  SEARCH movie IN (
         |    FULLTEXT INDEX moviePlots
         |    FOR 'green witch'
         |    LIMIT 5
         |  )
         |RETURN movie.title AS title
         |// complexPatternAllowed = $complexPatternAllowed
         |""".stripMargin
    ) {
      runSearch(complexPatternAllowed).hasNoErrors
    }

    test(
      s"""${maybeOptional}MATCH (actor)-[]->(movie: Movie)
         |  SEARCH movie IN (
         |    FULLTEXT INDEX moviePlots
         |    FOR 'green witch'
         |    LIMIT 5
         |  )
         |RETURN movie.title AS title
         |// complexPatternAllowed = $complexPatternAllowed
         |""".stripMargin
    ) {
      val result = runSearchWithRewriter(complexPatternAllowed)
      if (complexPatternAllowed)
        result.hasNoErrors
      else
        result.hasErrors(
          SemanticError(
            GqlHelper.getGql42001_42I70(7 + optionalLength, 1, 8 + optionalLength),
            "In order to have a search clause, a MATCH statement can only have one bound variable.",
            p(7 + optionalLength, 1, 8 + optionalLength)
          )
        )
    }

    test(
      s"""${maybeOptional}MATCH (movie:Movie)-[r]->()
         |  SEARCH r IN (
         |    FULLTEXT INDEX relNotes
         |    FOR 'green witch'
         |    LIMIT 5
         |  )
         |RETURN movie.title AS title
         |// complexPatternAllowed = $complexPatternAllowed
         |""".stripMargin
    ) {
      val result = runSearchWithRewriter(complexPatternAllowed)
      if (complexPatternAllowed)
        result.hasNoErrors
      else
        result.hasErrors(
          SemanticError(
            GqlHelper.getGql42001_42I70(7 + optionalLength, 1, 8 + optionalLength),
            "In order to have a search clause, a MATCH statement can only have one bound variable.",
            p(7 + optionalLength, 1, 8 + optionalLength)
          )
        )
    }

    test(
      s"""${maybeOptional}MATCH (movie:Movie)-->(:Actor)
         |  SEARCH movie IN (
         |    FULLTEXT INDEX moviePlots
         |    FOR 'green witch'
         |    LIMIT 5
         |  )
         |RETURN movie.title AS title
         |// complexPatternAllowed = $complexPatternAllowed
         |""".stripMargin
    ) {
      val result = runSearchWithRewriter(complexPatternAllowed)
      if (complexPatternAllowed)
        result.hasNoErrors
      else
        result.hasErrors(
          SemanticError(
            GqlHelper.getGql42001_42I71(24 + optionalLength, 1, 25 + optionalLength),
            "In order to have a search clause, a MATCH statement can only have predicates on the bound variable.",
            p(24 + optionalLength, 1, 25 + optionalLength)
          )
        )
    }

    test(
      s"""${maybeOptional}MATCH (movie:Movie), ()
         |  SEARCH movie IN (
         |    FULLTEXT INDEX moviePlots
         |    FOR 'green witch'
         |    LIMIT 5
         |  )
         |RETURN movie.title AS title
         |// complexPatternAllowed = $complexPatternAllowed
         |""".stripMargin
    ) {
      val result = runSearchWithRewriter(complexPatternAllowed)
      if (complexPatternAllowed)
        result.hasNoErrors
      else
        result.hasErrors(
          SemanticError(
            GqlHelper.getGql42001_42I72(21 + optionalLength, 1, 22 + optionalLength),
            "In order to have a search clause, a MATCH statement can only have a single node or relationship pattern and no selectors.",
            p(21 + optionalLength, 1, 22 + optionalLength)
          )
        )
    }

    test(
      s"""${maybeOptional}MATCH ANY SHORTEST ()-->(movie:Movie)
         |  SEARCH movie IN (
         |    FULLTEXT INDEX moviePlots
         |    FOR 'green witch'
         |    LIMIT 5
         |  )
         |RETURN movie.title AS title
         |// complexPatternAllowed = $complexPatternAllowed
         |""".stripMargin
    ) {
      runSearchWithRewriter(complexPatternAllowed).hasErrors(
        SemanticError(
          GqlHelper.getGql42001_42I72(6 + optionalLength, 1, 7 + optionalLength),
          "In order to have a search clause, a MATCH statement can only have a single node or relationship pattern and no selectors.",
          p(6 + optionalLength, 1, 7 + optionalLength)
        )
      )
    }

    // Valid fulltext query expressions (string / string-typed property / parameter / null)
    val validFulltextQueries = Seq("'green witch'", "m.plot", "$queryString", "null")
    for { sq <- validFulltextQueries } yield {
      test(
        s"""${maybeOptional}MATCH (m: Movie {title: "Matrix, The"})
           |MATCH (movie: Movie)
           |  SEARCH movie IN (
           |    FULLTEXT INDEX moviePlots
           |    FOR $sq
           |    LIMIT 5
           |  )
           |RETURN movie.title AS title
           |// complexPatternAllowed = $complexPatternAllowed
           |""".stripMargin
      ) {
        runSearch(complexPatternAllowed).hasNoErrors
      }
    }

    // Valid: WITH ANALYZER (literal + parameter)
    for { analyzer <- Seq("'english'", "$analyzer") } yield {
      test(
        s"""${maybeOptional}MATCH (movie: Movie)
           |  SEARCH movie IN (
           |    FULLTEXT INDEX moviePlots
           |    FOR 'green witch' WITH ANALYZER $analyzer
           |    LIMIT 5
           |  )
           |RETURN movie.title AS title
           |// complexPatternAllowed = $complexPatternAllowed
           |""".stripMargin
      ) {
        runSearch(complexPatternAllowed).hasNoErrors
      }
    }

    // Valid: SKIP / OFFSET / SKIP 0
    for { skipClause <- Seq("SKIP 2", "OFFSET 2", "SKIP 0") } yield {
      test(
        s"""${maybeOptional}MATCH (movie: Movie)
           |  SEARCH movie IN (
           |    FULLTEXT INDEX moviePlots
           |    FOR 'matrix'
           |    $skipClause
           |    LIMIT 5
           |  )
           |RETURN movie.title AS title
           |// complexPatternAllowed = $complexPatternAllowed
           |""".stripMargin
      ) {
        runSearch(complexPatternAllowed).hasNoErrors
      }
    }

    // R2: fulltext query must be STRING
    val invalidFulltextQueries = Seq(
      ("42", "Integer", "INTEGER", Some(2)),
      ("[1, 2, 3]", "List<Integer>", "LIST<INTEGER>", None)
    )
    for { (sq, typeString, cypherTypeString, length) <- invalidFulltextQueries } yield {
      test(
        s"""${maybeOptional}MATCH (movie: Movie)
           |  SEARCH movie IN (
           |    FULLTEXT INDEX moviePlots
           |    FOR $sq
           |    LIMIT 5
           |  )
           |RETURN movie.title AS title
           |// complexPatternAllowed = $complexPatternAllowed
           |""".stripMargin
      ) {
        runSearch(complexPatternAllowed).hasErrors(
          SemanticError(
            GqlHelper.getGql42001_22NB1(
              java.util.List.of("STRING"),
              cypherTypeString,
              79 + optionalLength,
              4,
              9
            ),
            s"Type mismatch: expected String but was $typeString",
            if (length.isDefined) InputPosition.withLength(79 + optionalLength, 4, 9, length.get)
            else p(79 + optionalLength, 4, 9)
          )
        )
      }
    }

    // R3: WHERE is vector-only -> 42N14
    test(
      s"""${maybeOptional}MATCH (movie: Movie)
         |  SEARCH movie IN (
         |    FULLTEXT INDEX moviePlots
         |    FOR 'matrix'
         |    WHERE movie.prop > 42
         |    LIMIT 5
         |  )
         |RETURN movie.title AS title
         |// complexPatternAllowed = $complexPatternAllowed
         |""".stripMargin
    ) {
      runSearch(complexPatternAllowed).hasErrors(
        SemanticError(
          GqlHelper.getGql42001_42N14("WHERE", "FULLTEXT INDEX", 92 + optionalLength, 5, 5),
          "WHERE cannot be used together with FULLTEXT INDEX.",
          p(92 + optionalLength, 5, 5)
        )
      )
    }

    // R5: fulltext SKIP must be INTEGER NOT NULL in [0, 2147483647] -> 42N31
    val invalidSkips: Seq[Any] = Seq(-1, "NULL", 2147483648L)
    for { skipVal <- invalidSkips } yield {
      test(
        s"""${maybeOptional}MATCH (movie: Movie)
           |  SEARCH movie IN (
           |    FULLTEXT INDEX moviePlots
           |    FOR 'matrix'
           |    SKIP $skipVal
           |    LIMIT 5
           |  )
           |RETURN movie.title AS title
           |// complexPatternAllowed = $complexPatternAllowed
           |""".stripMargin
      ) {
        runSearch(complexPatternAllowed).hasErrors(
          SemanticError(
            ErrorGqlStatusObjectImplementation
              .from(GqlStatusInfoCodes.STATUS_42001)
              .atPosition(97 + optionalLength, 5, 10)
              .withCause(ErrorGqlStatusObjectImplementation
                .from(GqlStatusInfoCodes.STATUS_42N31)
                .withParam(GqlParams.StringParam.component, "SKIP")
                .withParam(GqlParams.StringParam.valueType, "INTEGER NOT NULL")
                .withParam(GqlParams.NumberParam.lower, 0)
                .withParam(GqlParams.NumberParam.upper, 2147483647L)
                .withParam(GqlParams.StringParam.value, skipVal.toString)
                .atPosition(97 + optionalLength, 5, 10).build())
              .build(),
            s"Invalid input. '$skipVal' is not a valid value. Must be a non-negative integer smaller than or equal to 2147483647.",
            InputPosition.withLength(97 + optionalLength, 5, 10, skipVal.toString.length)
          )
        )
      }
    }

    // R7: fulltext WITH ANALYZER must be STRING
    test(
      s"""${maybeOptional}MATCH (movie: Movie)
         |  SEARCH movie IN (
         |    FULLTEXT INDEX moviePlots
         |    FOR 'matrix' WITH ANALYZER 42
         |    LIMIT 5
         |  )
         |RETURN movie.title AS title
         |// complexPatternAllowed = $complexPatternAllowed
         |""".stripMargin
    ) {
      runSearch(complexPatternAllowed).hasErrors(
        SemanticError(
          GqlHelper.getGql42001_22NB1(java.util.List.of("STRING"), "INTEGER", 102 + optionalLength, 4, 32),
          "Type mismatch: expected String but was Integer",
          InputPosition.withLength(102 + optionalLength, 4, 32, 2)
        )
      )
    }

    test(
      s"""${maybeOptional}MATCH (movie: Movie)
         |  SEARCH movie IN (
         |    FULLTEXT INDEX moviePlots
         |    FOR 'matrix' WITH ANALYZER movie.lang
         |    LIMIT 5
         |  )
         |RETURN movie.title AS title
         |// complexPatternAllowed = $complexPatternAllowed
         |""".stripMargin
    ) {
      runSearch(complexPatternAllowed).hasErrors(
        SemanticError(
          GqlHelper.getGql42001_42I75("movie.lang", "movie", 107 + optionalLength, 4, 37),
          "Non-predicate expressions in the search clause may not depend on the search clause binding variable.",
          InputPosition(107 + optionalLength, 4, 37)
        )
      )
    }

    // R6: WITH ANALYZER is fulltext-only -> 42N14 (error at analyzer expr position)
    test(
      s"""${maybeOptional}MATCH (movie: Movie)
         |  SEARCH movie IN (
         |    VECTOR INDEX moviePlots
         |    FOR [1, 2, 3] WITH ANALYZER 'english'
         |    LIMIT 5
         |  )
         |RETURN movie.title AS title
         |// complexPatternAllowed = $complexPatternAllowed
         |""".stripMargin
    ) {
      runSearch(complexPatternAllowed).hasErrors(
        SemanticError(
          GqlHelper.getGql42001_42N14("WITH ANALYZER", "VECTOR INDEX", 101 + optionalLength, 4, 33),
          "WITH ANALYZER cannot be used together with VECTOR INDEX.",
          InputPosition.withLength(101 + optionalLength, 4, 33, 9)
        )
      )
    }

    // R4: SKIP / OFFSET is fulltext-only -> 42N14 (error at SKIP/OFFSET keyword position)
    for { skipKw <- Seq("SKIP", "OFFSET") } yield {
      test(
        s"""${maybeOptional}MATCH (movie: Movie)
           |  SEARCH movie IN (
           |    VECTOR INDEX moviePlots
           |    FOR [1, 2, 3]
           |    $skipKw 2
           |    LIMIT 5
           |  )
           |RETURN movie.title AS title
           |// complexPatternAllowed = $complexPatternAllowed
           |""".stripMargin
      ) {
        runSearch(complexPatternAllowed).hasErrors(
          SemanticError(
            GqlHelper.getGql42001_42N14(skipKw, "VECTOR INDEX", 91 + optionalLength, 5, 5),
            s"$skipKw cannot be used together with VECTOR INDEX.",
            p(91 + optionalLength, 5, 5)
          )
        )
      }
    }
  }

  // The index name shadows a variable in scope -> index-type-aware notification

  test(
    """WITH 'x' AS moviePlots
      |MATCH (movie: Movie)
      |  SEARCH movie IN (
      |    FULLTEXT INDEX moviePlots
      |    FOR 'green witch'
      |    LIMIT 5
      |  )
      |RETURN movie.title AS title
      |""".stripMargin
  ) {
    runWith(disabledCypherVersions = Set(CypherVersion.Cypher5)).hasNotifications(
      IdentifierShadowsVariableNotification(InputPosition.withLength(83, 4, 20, 10), "moviePlots", "FULLTEXT INDEX")
    )
  }

  // A SEARCH self-reference error must not be sorted ahead of an earlier, unrelated error.

  test(
    """WITH undefinedVar AS x
      |MATCH (movie: Movie)
      |  SEARCH movie IN (
      |    VECTOR INDEX moviePlots
      |    FOR [1, 2, 3]
      |    WHERE movie.imdbRating >= movie.prop
      |    LIMIT 5
      |  )
      |RETURN movie.title AS title
      |""".stripMargin
  ) {
    runWith(disabledCypherVersions = Set(CypherVersion.Cypher5)).hasErrors(
      SemanticError(
        GqlHelper.getGql42001_42N62("undefinedVar", 5, 1, 6),
        "Variable `undefinedVar` not defined",
        InputPosition(5, 1, 6)
      ),
      SemanticError(
        GqlHelper.getGql42001_42I75("movie.prop", "movie", 145, 6, 36),
        s"Non-predicate expressions in the search clause may not depend on the search clause binding variable.",
        InputPosition(145, 6, 36)
      )
    )
  }

  // The 42I75 message must name the SEARCH clause's binding variable, not the filter predicate's own variable.

  test(
    """MATCH (m: Movie)
      |MATCH (movie: Movie)
      |  SEARCH movie IN (
      |    VECTOR INDEX moviePlots
      |    FOR [1, 2, 3]
      |    WHERE m.imdbRating > m.prop
      |    LIMIT 5
      |  )
      |RETURN movie.title AS title
      |""".stripMargin
  ) {
    runWith(disabledCypherVersions = Set(CypherVersion.Cypher5)).hasErrors(
      SemanticError(
        GqlHelper.getGql42001_42I74("m", "movie", 114, 6, 11),
        "The variable `m` in a vector search filter property predicate must be the same as the search clause binding variable `movie`.",
        InputPosition(114, 6, 11)
      ),
      SemanticError(
        GqlHelper.getGql42001_42I75("m.prop", "movie", 130, 6, 27),
        s"Non-predicate expressions in the search clause may not depend on the search clause binding variable.",
        InputPosition(130, 6, 27)
      )
    )
  }

  // COMBINE is gated behind SemanticFeature.CombineSearch until Planner/Runtime support lands.

  test("COMBINE is rejected when the CombineSearch feature is disabled") {
    runWith(
      """MATCH (movie: Movie)
        |  SEARCH movie IN (
        |    COMBINE (
        |      VECTOR INDEX moviePlots
        |      FOR [1, 2, 3]
        |      LIMIT 5
        |      WEIGHT 0.7,
        |      FULLTEXT INDEX moviePlotsFulltext
        |      FOR 'matrix'
        |      LIMIT 5
        |      WEIGHT 0.3
        |    ) USING WRRF
        |  )
        |RETURN movie.title AS title
        |""".stripMargin,
      disabledCypherVersions = Set(CypherVersion.Cypher5)
    ).hasErrors(
      SemanticError(
        GqlHelper.getGql42001_51N26(
          "The `COMBINE` clause",
          "the `COMBINE` clause",
          45,
          3,
          5
        ),
        "The COMBINE clause is not supported.",
        InputPosition(45, 3, 5)
      )
    )
  }

  test("COMBINE is accepted when the CombineSearch feature is enabled") {
    runWith(
      """MATCH (movie: Movie)
        |  SEARCH movie IN (
        |    COMBINE (
        |      VECTOR INDEX moviePlots
        |      FOR [1, 2, 3]
        |      LIMIT 5
        |      WEIGHT 1,
        |      FULLTEXT INDEX moviePlotsFulltext
        |      FOR 'matrix'
        |      LIMIT 5
        |      WEIGHT 1
        |    ) USING WRRF
        |  )
        |RETURN movie.title AS title
        |""".stripMargin,
      disabledCypherVersions = Set(CypherVersion.Cypher5),
      SemanticFeature.CombineSearch
    ).hasNoErrors
  }

  // WEIGHT and WITH CONSTANT accept FLOAT NOT NULL as well as INTEGER NOT NULL.

  test("COMBINE accepts FLOAT weights and a FLOAT constant") {
    runWith(
      """MATCH (movie: Movie)
        |  SEARCH movie IN (
        |    COMBINE (
        |      VECTOR INDEX moviePlots
        |      FOR [1, 2, 3]
        |      LIMIT 5
        |      WEIGHT 0.7,
        |      FULLTEXT INDEX moviePlotsFulltext
        |      FOR 'matrix'
        |      LIMIT 5
        |      WEIGHT 0.3
        |    ) USING WRRF WITH CONSTANT 60.5
        |  )
        |RETURN movie.title AS title
        |""".stripMargin,
      disabledCypherVersions = Set(CypherVersion.Cypher5),
      SemanticFeature.CombineSearch
    ).hasNoErrors
  }

  test("COMBINE rejects a negative WEIGHT") {
    runWith(
      """MATCH (movie: Movie)
        |  SEARCH movie IN (
        |    COMBINE (
        |      VECTOR INDEX moviePlots
        |      FOR [1, 2, 3]
        |      LIMIT 5
        |      WEIGHT -1,
        |      FULLTEXT INDEX moviePlotsFulltext
        |      FOR 'matrix'
        |      LIMIT 5
        |      WEIGHT 1
        |    ) USING WRRF
        |  )
        |RETURN movie.title AS title
        |""".stripMargin,
      disabledCypherVersions = Set(CypherVersion.Cypher5),
      SemanticFeature.CombineSearch
    ).hasErrors(
      SemanticError(
        ErrorGqlStatusObjectImplementation
          .from(GqlStatusInfoCodes.STATUS_42001)
          .atPosition(132, 7, 14)
          .withCause(ErrorGqlStatusObjectImplementation
            .from(GqlStatusInfoCodes.STATUS_42N31)
            .withParam(GqlParams.StringParam.component, "WEIGHT")
            .withParam(GqlParams.StringParam.valueType, "NUMBER")
            .withParam(GqlParams.NumberParam.lower, 0.0d)
            .withParam(GqlParams.NumberParam.upper, Int.MaxValue.toDouble)
            .withParam(GqlParams.StringParam.value, "-1")
            .atPosition(132, 7, 14).build())
          .build(),
        "Invalid input. '-1' is not a valid value. Must be a non-negative number smaller than or equal to 2.147483647E9.",
        InputPosition.withLength(132, 7, 14, 2)
      )
    )
  }

  test("COMBINE rejects a WEIGHT above Integer.MAX_VALUE") {
    runWith(
      """MATCH (movie: Movie)
        |  SEARCH movie IN (
        |    COMBINE (
        |      VECTOR INDEX moviePlots
        |      FOR [1, 2, 3]
        |      LIMIT 5
        |      WEIGHT 2147483648,
        |      FULLTEXT INDEX moviePlotsFulltext
        |      FOR 'matrix'
        |      LIMIT 5
        |      WEIGHT 1
        |    ) USING WRRF
        |  )
        |RETURN movie.title AS title
        |""".stripMargin,
      disabledCypherVersions = Set(CypherVersion.Cypher5),
      SemanticFeature.CombineSearch
    ).hasErrors(
      SemanticError(
        ErrorGqlStatusObjectImplementation
          .from(GqlStatusInfoCodes.STATUS_42001)
          .atPosition(132, 7, 14)
          .withCause(ErrorGqlStatusObjectImplementation
            .from(GqlStatusInfoCodes.STATUS_42N31)
            .withParam(GqlParams.StringParam.component, "WEIGHT")
            .withParam(GqlParams.StringParam.valueType, "NUMBER")
            .withParam(GqlParams.NumberParam.lower, 0.0d)
            .withParam(GqlParams.NumberParam.upper, Int.MaxValue.toDouble)
            .withParam(GqlParams.StringParam.value, "2147483648")
            .atPosition(132, 7, 14).build())
          .build(),
        "Invalid input. '2147483648' is not a valid value. Must be a non-negative number smaller than or equal to 2.147483647E9.",
        InputPosition.withLength(132, 7, 14, 10)
      )
    )
  }

  test("COMBINE rejects a negative WITH CONSTANT") {
    runWith(
      """MATCH (movie: Movie)
        |  SEARCH movie IN (
        |    COMBINE (
        |      VECTOR INDEX moviePlots
        |      FOR [1, 2, 3]
        |      LIMIT 5
        |      WEIGHT 1,
        |      FULLTEXT INDEX moviePlotsFulltext
        |      FOR 'matrix'
        |      LIMIT 5
        |      WEIGHT 1
        |    ) USING WRRF WITH CONSTANT -1
        |  )
        |RETURN movie.title AS title
        |""".stripMargin,
      disabledCypherVersions = Set(CypherVersion.Cypher5),
      SemanticFeature.CombineSearch
    ).hasErrors(
      SemanticError(
        ErrorGqlStatusObjectImplementation
          .from(GqlStatusInfoCodes.STATUS_42001)
          .atPosition(254, 12, 32)
          .withCause(ErrorGqlStatusObjectImplementation
            .from(GqlStatusInfoCodes.STATUS_42N31)
            .withParam(GqlParams.StringParam.component, "CONSTANT")
            .withParam(GqlParams.StringParam.valueType, "NUMBER")
            .withParam(GqlParams.NumberParam.lower, 0.0d)
            .withParam(GqlParams.NumberParam.upper, Int.MaxValue.toDouble)
            .withParam(GqlParams.StringParam.value, "-1")
            .atPosition(254, 12, 32).build())
          .build(),
        "Invalid input. '-1' is not a valid value. Must be a non-negative number smaller than or equal to 2.147483647E9.",
        InputPosition.withLength(254, 12, 32, 2)
      )
    )
  }

  // COMBINE requires two or more sources.

  test("COMBINE rejects a single source") {
    runWith(
      """MATCH (movie: Movie)
        |  SEARCH movie IN (
        |    COMBINE (
        |      VECTOR INDEX moviePlots
        |      FOR [1, 2, 3]
        |      LIMIT 5
        |      WEIGHT 1
        |    ) USING WRRF
        |  )
        |RETURN movie.title AS title
        |""".stripMargin,
      disabledCypherVersions = Set(CypherVersion.Cypher5),
      SemanticFeature.CombineSearch
    ).hasErrors(
      SemanticError(
        GqlHelper.getGql42001_42I82(1, 45, 3, 5),
        "The COMBINE clause requires two or more sources.",
        p(45, 3, 5)
      )
    )
  }

  test("COMBINE accepts three or more sources") {
    runWith(
      """MATCH (movie: Movie)
        |  SEARCH movie IN (
        |    COMBINE (
        |      VECTOR INDEX moviePlots
        |      FOR [1, 2, 3]
        |      LIMIT 5
        |      WEIGHT 1,
        |      FULLTEXT INDEX moviePlotsFulltext
        |      FOR 'matrix'
        |      LIMIT 5
        |      WEIGHT 1,
        |      VECTOR INDEX moviePlots
        |      FOR [4, 5, 6]
        |      LIMIT 5
        |      WEIGHT 1
        |    ) USING WRRF
        |  )
        |RETURN movie.title AS title
        |""".stripMargin,
      disabledCypherVersions = Set(CypherVersion.Cypher5),
      SemanticFeature.CombineSearch
    ).hasNoErrors
  }

  // WEIGHT/WITH CONSTANT must not reference the SEARCH clause's binding variable.

  test("COMBINE rejects a WEIGHT referencing the search binding variable") {
    runWith(
      """MATCH (movie: Movie)
        |  SEARCH movie IN (
        |    COMBINE (
        |      VECTOR INDEX moviePlots
        |      FOR [1, 2, 3]
        |      LIMIT 5
        |      WEIGHT movie.weight,
        |      FULLTEXT INDEX moviePlotsFulltext
        |      FOR 'matrix'
        |      LIMIT 5
        |      WEIGHT 1
        |    ) USING WRRF
        |  )
        |RETURN movie.title AS title
        |""".stripMargin,
      disabledCypherVersions = Set(CypherVersion.Cypher5),
      SemanticFeature.CombineSearch
    ).hasErrors(
      SemanticError(
        GqlHelper.getGql42001_42I75("movie.weight", "movie", 137, 7, 19),
        "Non-predicate expressions in the search clause may not depend on the search clause binding variable.",
        InputPosition(137, 7, 19)
      )
    )
  }

  test("COMBINE rejects a WITH CONSTANT referencing the search binding variable") {
    runWith(
      """MATCH (movie: Movie)
        |  SEARCH movie IN (
        |    COMBINE (
        |      VECTOR INDEX moviePlots
        |      FOR [1, 2, 3]
        |      LIMIT 5
        |      WEIGHT 1,
        |      FULLTEXT INDEX moviePlotsFulltext
        |      FOR 'matrix'
        |      LIMIT 5
        |      WEIGHT 1
        |    ) USING WRRF WITH CONSTANT movie.constant
        |  )
        |RETURN movie.title AS title
        |""".stripMargin,
      disabledCypherVersions = Set(CypherVersion.Cypher5),
      SemanticFeature.CombineSearch
    ).hasErrors(
      SemanticError(
        GqlHelper.getGql42001_42I75("movie.constant", "movie", 259, 12, 37),
        "Non-predicate expressions in the search clause may not depend on the search clause binding variable.",
        InputPosition(259, 12, 37)
      )
    )
  }

  test("COMBINE rejects a WEIGHT referencing the search binding variable in a nested COMBINE") {
    runWith(
      """MATCH (movie: Movie)
        |  SEARCH movie IN (
        |    COMBINE (
        |      COMBINE (
        |        VECTOR INDEX moviePlots
        |        FOR [1, 2, 3]
        |        LIMIT 5
        |        WEIGHT movie.weight,
        |        FULLTEXT INDEX moviePlotsFulltext
        |        FOR 'matrix'
        |        LIMIT 5
        |        WEIGHT 1
        |      ) USING WRRF
        |      WEIGHT 1,
        |      FULLTEXT INDEX moviePlotsFulltext
        |      FOR 'matrix'
        |      LIMIT 5
        |      WEIGHT 1
        |    ) USING WRRF
        |  )
        |RETURN movie.title AS title
        |""".stripMargin,
      disabledCypherVersions = Set(CypherVersion.Cypher5),
      SemanticFeature.CombineSearch
    ).hasErrors(
      SemanticError(
        GqlHelper.getGql42001_42I75("movie.weight", "movie", 161, 8, 21),
        "Non-predicate expressions in the search clause may not depend on the search clause binding variable.",
        InputPosition(161, 8, 21)
      )
    )
  }
}
