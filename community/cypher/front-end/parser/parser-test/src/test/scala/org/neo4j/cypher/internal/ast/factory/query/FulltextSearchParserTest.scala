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
import org.neo4j.cypher.internal.ast.Search
import org.neo4j.cypher.internal.ast.SearchSource
import org.neo4j.cypher.internal.ast.Skip
import org.neo4j.cypher.internal.util.symbols.CTAny

class FulltextSearchParserTest extends SearchParserTestBase {

  for {
    (variable, pattern, patternAst, searchPos) <- variablesPatternsAndPositions
  } yield {

    // Fulltext with score
    test(
      s"""MATCH $pattern
         |  SEARCH $variable IN (
         |    FULLTEXT INDEX moviePlots
         |    FOR 'green witch'
         |    LIMIT 5
         |  ) SCORE AS score
         |""".stripMargin
    ) {
      parsesValidSearch[Clause](
        match_(
          patternAst,
          search = Some(
            fulltextSearch(variable, Some("score"), literalString("moviePlots"), literalString("green witch"), 5L)
          )
        ),
        searchPos
      )
    }

    // Fulltext without score
    test(
      s"""MATCH $pattern
         |  SEARCH $variable IN (
         |    FULLTEXT INDEX moviePlots
         |    FOR m.plot
         |    LIMIT 3
         |  )
         |""".stripMargin
    ) {
      parsesValidSearch[Clause](
        match_(
          patternAst,
          search = Some(fulltextSearch(variable, None, literalString("moviePlots"), prop("m", "plot"), 3L))
        ),
        searchPos
      )
    }

    // Fulltext with WITH ANALYZER
    test(
      s"""MATCH $pattern
         |  SEARCH $variable IN (
         |    FULLTEXT INDEX moviePlots
         |    FOR 'such as heaven' WITH ANALYZER 'english'
         |    LIMIT 3
         |  ) SCORE AS score
         |""".stripMargin
    ) {
      parsesValidSearch[Clause](
        match_(
          patternAst,
          search = Some(fulltextSearch(
            variable,
            Some("score"),
            literalString("moviePlots"),
            literalString("such as heaven"),
            3L,
            analyzer = Some(literalString("english"))
          ))
        ),
        searchPos
      )
    }

    // Fulltext with WITH ANALYZER as parameter
    test(
      s"""MATCH $pattern
         |  SEARCH $variable IN (
         |    FULLTEXT INDEX moviePlots
         |    FOR 'such as heaven' WITH ANALYZER $$analyzer
         |    LIMIT 3
         |  ) SCORE AS score
         |""".stripMargin
    ) {
      parsesValidSearch[Clause](
        match_(
          patternAst,
          search = Some(fulltextSearch(
            variable,
            Some("score"),
            literalString("moviePlots"),
            literalString("such as heaven"),
            3L,
            analyzer = Some(parameter("analyzer", CTAny))
          ))
        ),
        searchPos
      )
    }

    // Fulltext with SKIP
    test(
      s"""MATCH $pattern
         |  SEARCH $variable IN (
         |    FULLTEXT INDEX moviePlots
         |    FOR 'matrix'
         |    SKIP 2
         |    LIMIT 5
         |  ) SCORE AS score
         |""".stripMargin
    ) {
      parsesValidSearch[Clause](
        match_(
          patternAst,
          search = Some(fulltextSearch(
            variable,
            Some("score"),
            literalString("moviePlots"),
            literalString("matrix"),
            5L,
            skipNbr = Some(2L)
          ))
        ),
        searchPos
      )
    }

    // Fulltext with OFFSET
    test(
      s"""MATCH $pattern
         |  SEARCH $variable IN (
         |    FULLTEXT INDEX moviePlots
         |    FOR 'matrix'
         |    OFFSET 2
         |    LIMIT 5
         |  ) SCORE AS score
         |""".stripMargin
    ) {
      parsesValidSearch[Clause](
        match_(
          patternAst,
          search = Some(Search(
            varFor(variable),
            indexSource(
              SearchSource.Fulltext,
              literalString("moviePlots"),
              literalString("matrix"),
              skip = Some(offset(2L)),
              limit = limit(5L)
            ),
            Some(varFor("score"))
          )(pos, Search.PatternComplexity.default))
        ),
        searchPos
      )
    }

    // Fulltext with SKIP 0, parameter embedding and WITH ANALYZER combined
    test(
      s"""MATCH $pattern
         |  SEARCH $variable IN (
         |    FULLTEXT INDEX moviePlots
         |    FOR $$queryString WITH ANALYZER 'english'
         |    SKIP 0
         |    LIMIT 5
         |  ) SCORE AS score
         |""".stripMargin
    ) {
      parsesValidSearch[Clause](
        match_(
          patternAst,
          search = Some(fulltextSearch(
            variable,
            Some("score"),
            literalString("moviePlots"),
            parameter("queryString", CTAny),
            5L,
            analyzer = Some(literalString("english")),
            skipNbr = Some(0L)
          ))
        ),
        searchPos
      )
    }

    // Fulltext with WHERE - will fail in semantic checking
    test(
      s"""MATCH $pattern
         |  SEARCH $variable IN (
         |    FULLTEXT INDEX moviePlots
         |    FOR 'matrix'
         |    WHERE $variable.prop > 42
         |    LIMIT 5
         |  ) SCORE AS score
         |""".stripMargin
    ) {
      parsesValidSearch[Clause](
        match_(
          patternAst,
          search = Some(search(
            variable,
            Some("score"),
            SearchSource.Fulltext,
            literalString("moviePlots"),
            literalString("matrix"),
            5L,
            where = Some(where(greaterThan(prop(variable, "prop"), literalInt(42L))))
          ))
        ),
        searchPos
      )
    }

    // Fulltext with negative SKIP - this should parse but will fail in semantic checking
    test(
      s"""MATCH $pattern
         |  SEARCH $variable IN (
         |    FULLTEXT INDEX moviePlots
         |    FOR 'matrix'
         |    SKIP -1
         |    LIMIT 5
         |  ) SCORE AS score
         |""".stripMargin
    ) {
      parsesValidSearch[Clause](
        match_(
          patternAst,
          search = Some(fulltextSearch(
            variable,
            Some("score"),
            literalString("moviePlots"),
            literalString("matrix"),
            5L,
            skipNbr = Some(-1L)
          ))
        ),
        searchPos
      )
    }

    // Fulltext with null SKIP - this should parse but will fail in semantic checking
    test(
      s"""MATCH $pattern
         |  SEARCH $variable IN (
         |    FULLTEXT INDEX moviePlots
         |    FOR 'matrix'
         |    SKIP null
         |    LIMIT 5
         |  ) SCORE AS score
         |""".stripMargin
    ) {
      parsesValidSearch[Clause](
        match_(
          patternAst,
          search = Some(Search(
            varFor(variable),
            indexSource(
              SearchSource.Fulltext,
              literalString("moviePlots"),
              literalString("matrix"),
              skip = Some(Skip(nullLiteral)(pos)),
              limit = limit(5L)
            ),
            Some(varFor("score"))
          )(pos, Search.PatternComplexity.default))
        ),
        searchPos
      )
    }
  }
}
