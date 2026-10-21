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
package org.neo4j.cypher.internal.ast.factory.query

import org.neo4j.cypher.internal.ast.Clause
import org.neo4j.cypher.internal.ast.CombinedSource
import org.neo4j.cypher.internal.ast.Search
import org.neo4j.cypher.internal.ast.SearchSource
import org.neo4j.cypher.internal.ast.SearchSource.WRRF
import org.neo4j.cypher.internal.ast.WeightedSource
import org.neo4j.cypher.internal.expressions.UnsignedDecimalIntegerLiteral
import org.neo4j.cypher.internal.util.InputPosition
import org.neo4j.cypher.internal.util.symbols.CTAny

class CombineSearchParserTest extends SearchParserTestBase {

  private val (variable, pattern, patternAst, searchPos) = variablesPatternsAndPositions.head

  // The parser substitutes these literals directly when WEIGHT / WITH CONSTANT is omitted;
  // they are UnsignedDecimalIntegerLiteral, unlike an equal-valued literal written out in the query text.
  private def defaultWeight: UnsignedDecimalIntegerLiteral = UnsignedDecimalIntegerLiteral("1")(pos)
  private def defaultConstant: UnsignedDecimalIntegerLiteral = UnsignedDecimalIntegerLiteral("60")(pos)

  // Two weighted sources, every optional part omitted - WEIGHT defaults to 1, CONSTANT defaults to 60
  test(
    s"""MATCH $pattern
       |  SEARCH $variable IN (
       |    COMBINE (
       |      VECTOR INDEX moviePlotEmbeddings
       |      FOR $$queryVec
       |      LIMIT 10,
       |      FULLTEXT INDEX moviePlotFulltext
       |      FOR $$queryText
       |      LIMIT 10
       |    ) USING WRRF
       |  ) SCORE AS score
       |""".stripMargin
  ) {
    parsesValidSearch[Clause](
      match_(
        patternAst,
        search = Some(Search(
          varFor(variable),
          CombinedSource(
            Seq(
              WeightedSource(
                indexSource(
                  SearchSource.Vector,
                  literalString("moviePlotEmbeddings"),
                  parameter("queryVec", CTAny),
                  limit = limit(10L)
                ),
                defaultWeight
              )(pos),
              WeightedSource(
                indexSource(
                  SearchSource.Fulltext,
                  literalString("moviePlotFulltext"),
                  parameter("queryText", CTAny),
                  limit = limit(10L)
                ),
                defaultWeight
              )(pos)
            ),
            WRRF(defaultConstant),
            None
          )(pos),
          Some(varFor("score"))
        )(pos, Search.PatternComplexity.default))
      ),
      searchPos
    )
  }

  // Two weighted sources with every optional part present - WEIGHT, WITH CONSTANT and COMBINE-level LIMIT
  test(
    s"""MATCH $pattern
       |  SEARCH $variable IN (
       |    COMBINE (
       |      VECTOR INDEX moviePlotEmbeddings
       |      FOR $$queryVec
       |      LIMIT 10
       |      WEIGHT 0.7,
       |      FULLTEXT INDEX moviePlotFulltext
       |      FOR $$queryText
       |      LIMIT 10
       |      WEIGHT 0.3
       |    ) USING WRRF WITH CONSTANT 60
       |    LIMIT 5
       |  ) SCORE AS score
       |""".stripMargin
  ) {
    parsesValidSearch[Clause](
      match_(
        patternAst,
        search = Some(Search(
          varFor(variable),
          CombinedSource(
            Seq(
              WeightedSource(
                indexSource(
                  SearchSource.Vector,
                  literalString("moviePlotEmbeddings"),
                  parameter("queryVec", CTAny),
                  limit = limit(10L)
                ),
                literalFloat(0.7)
              )(pos),
              WeightedSource(
                indexSource(
                  SearchSource.Fulltext,
                  literalString("moviePlotFulltext"),
                  parameter("queryText", CTAny),
                  limit = limit(10L)
                ),
                literalFloat(0.3)
              )(pos)
            ),
            WRRF(literalInt(60L)),
            Some(limit(5L))
          )(pos),
          Some(varFor("score"))
        )(pos, Search.PatternComplexity.default))
      ),
      searchPos
    )
  }

  // Three or more weighted sources
  test(
    s"""MATCH $pattern
       |  SEARCH $variable IN (
       |    COMBINE (
       |      VECTOR INDEX idx1
       |      FOR $$v1
       |      LIMIT 5,
       |      VECTOR INDEX idx2
       |      FOR $$v2
       |      LIMIT 5,
       |      VECTOR INDEX idx3
       |      FOR $$v3
       |      LIMIT 5
       |    ) USING WRRF
       |  )
       |""".stripMargin
  ) {
    parsesValidSearch[Clause](
      match_(
        patternAst,
        search = Some(Search(
          varFor(variable),
          CombinedSource(
            Seq(
              WeightedSource(
                indexSource(SearchSource.Vector, literalString("idx1"), parameter("v1", CTAny), limit = limit(5L)),
                defaultWeight
              )(pos),
              WeightedSource(
                indexSource(SearchSource.Vector, literalString("idx2"), parameter("v2", CTAny), limit = limit(5L)),
                defaultWeight
              )(pos),
              WeightedSource(
                indexSource(SearchSource.Vector, literalString("idx3"), parameter("v3", CTAny), limit = limit(5L)),
                defaultWeight
              )(pos)
            ),
            WRRF(defaultConstant),
            None
          )(pos),
          None
        )(pos, Search.PatternComplexity.default))
      ),
      searchPos
    )
  }

  // Single-source COMBINE - the grammar allows one or more weighted sources; "two or more" is a semantic-only
  // rule, not enforced here, so this must parse successfully rather than fail.
  test(
    s"""MATCH $pattern
       |  SEARCH $variable IN (
       |    COMBINE (
       |      VECTOR INDEX idx1
       |      FOR $$v1
       |      LIMIT 5
       |      WEIGHT 1
       |    ) USING WRRF
       |  )
       |""".stripMargin
  ) {
    parsesValidSearch[Clause](
      match_(
        patternAst,
        search = Some(Search(
          varFor(variable),
          CombinedSource(
            Seq(
              WeightedSource(
                indexSource(SearchSource.Vector, literalString("idx1"), parameter("v1", CTAny), limit = limit(5L)),
                literalInt(1L)
              )(pos)
            ),
            WRRF(defaultConstant),
            None
          )(pos),
          None
        )(pos, Search.PatternComplexity.default))
      ),
      searchPos
    )
  }

  // Nested COMBINE - a weighted source whose own source is itself a CombinedSource
  test(
    s"""MATCH $pattern
       |  SEARCH $variable IN (
       |    COMBINE (
       |      COMBINE (
       |        VECTOR INDEX idx1
       |        FOR $$v1
       |        LIMIT 5
       |        WEIGHT 1.0,
       |        VECTOR INDEX idx2
       |        FOR $$v2
       |        LIMIT 5
       |        WEIGHT 1.0
       |      ) USING WRRF
       |      WEIGHT 0.5,
       |      FULLTEXT INDEX idx3
       |      FOR 'query'
       |      LIMIT 5
       |      WEIGHT 0.5
       |    ) USING WRRF
       |  )
       |""".stripMargin
  ) {
    val innerCombine = CombinedSource(
      Seq(
        WeightedSource(
          indexSource(SearchSource.Vector, literalString("idx1"), parameter("v1", CTAny), limit = limit(5L)),
          literalFloat(1.0)
        )(pos),
        WeightedSource(
          indexSource(SearchSource.Vector, literalString("idx2"), parameter("v2", CTAny), limit = limit(5L)),
          literalFloat(1.0)
        )(pos)
      ),
      WRRF(defaultConstant),
      None
    )(pos)

    parsesValidSearch[Clause](
      match_(
        patternAst,
        search = Some(Search(
          varFor(variable),
          CombinedSource(
            Seq(
              WeightedSource(innerCombine, literalFloat(0.5))(pos),
              WeightedSource(
                indexSource(SearchSource.Fulltext, literalString("idx3"), literalString("query"), limit = limit(5L)),
                literalFloat(0.5)
              )(pos)
            ),
            WRRF(defaultConstant),
            None
          )(pos),
          None
        )(pos, Search.PatternComplexity.default))
      ),
      searchPos
    )
  }

  // SCORE AS still attaches to the enclosing SEARCH, not to COMBINE
  test(
    s"""MATCH $pattern
       |  SEARCH $variable IN (
       |    COMBINE (
       |      VECTOR INDEX idx1
       |      FOR $$v1
       |      LIMIT 5,
       |      VECTOR INDEX idx2
       |      FOR $$v2
       |      LIMIT 5
       |    ) USING WRRF
       |  ) SCORE AS combinedScore
       |""".stripMargin
  ) {
    parsesValidSearch[Clause](
      match_(
        patternAst,
        search = Some(Search(
          varFor(variable),
          CombinedSource(
            Seq(
              WeightedSource(
                indexSource(SearchSource.Vector, literalString("idx1"), parameter("v1", CTAny), limit = limit(5L)),
                defaultWeight
              )(pos),
              WeightedSource(
                indexSource(SearchSource.Vector, literalString("idx2"), parameter("v2", CTAny), limit = limit(5L)),
                defaultWeight
              )(pos)
            ),
            WRRF(defaultConstant),
            None
          )(pos),
          Some(varFor("combinedScore"))
        )(pos, Search.PatternComplexity.default))
      ),
      searchPos
    )
  }

  // Missing USING WRRF after the combined specification body - mandatory, not optional
  test(
    s"""MATCH $pattern
       |  SEARCH $variable IN (
       |    COMBINE (
       |      VECTOR INDEX idx1
       |      FOR $$v1
       |      LIMIT 5
       |    ) LIMIT 5
       |  )
       |""".stripMargin
  ) {
    parsesInvalidSearch[Clause](
      "Invalid input 'LIMIT'",
      searchPos,
      InputPosition(searchPos.offset + 86, 7, 7)
    )
  }

  // Empty combined specification body - the grammar requires at least one weighted source
  test(
    s"""MATCH $pattern
       |  SEARCH $variable IN (
       |    COMBINE () USING WRRF
       |  )
       |""".stripMargin
  ) {
    parsesInvalidSearch[Clause](
      "Invalid input ')'",
      searchPos,
      InputPosition(searchPos.offset + 27, 3, 14)
    )
  }

  // WITH CONSTANT with no expression following it
  test(
    s"""MATCH $pattern
       |  SEARCH $variable IN (
       |    COMBINE (
       |      VECTOR INDEX idx1
       |      FOR $$v1
       |      LIMIT 5
       |    ) USING WRRF WITH CONSTANT
       |  )
       |""".stripMargin
  ) {
    parsesInvalidSearch[Clause](
      "Invalid input ')'",
      searchPos,
      InputPosition(searchPos.offset + 113, 8, 3)
    )
  }

  // COMBINE / WEIGHT / CONSTANT / WRRF are non-reserved words and still parse as ordinary identifiers
  test(
    s"""MATCH $pattern
       |  SEARCH $variable IN (
       |    VECTOR INDEX indexName
       |    FOR {combine: 1, weight: 2, constant: 3, wrrf: 4}.combine
       |    LIMIT 5
       |  )
       |""".stripMargin
  ) {
    parsesValidSearch[Clause](
      match_(
        patternAst,
        search = Some(vectorSearch(
          variable,
          None,
          literalString("indexName"),
          prop(
            mapOf(
              "combine" -> literalInt(1L),
              "weight" -> literalInt(2L),
              "constant" -> literalInt(3L),
              "wrrf" -> literalInt(4L)
            ),
            "combine"
          ),
          5L
        ))
      ),
      searchPos
    )
  }
}
