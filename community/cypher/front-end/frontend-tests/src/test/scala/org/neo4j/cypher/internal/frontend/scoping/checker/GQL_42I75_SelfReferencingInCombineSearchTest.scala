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
package org.neo4j.cypher.internal.frontend.scoping.checker

import org.neo4j.cypher.internal.frontend.scoping.E42I75
import org.neo4j.cypher.internal.frontend.scoping.Passes
import org.neo4j.cypher.internal.frontend.scoping.Versioned.ignoreBeforeCypher25

/**
 * Test for 42I75 - Self-Referencing In COMBINE Search (WEIGHT / WITH CONSTANT)
 */
class GQL_42I75_SelfReferencingInCombineSearchTest extends VariableCheckingWithLocalCallablesTestSuite {
  VariableCheckingWithLocalCallablesTestSuite.register(() => testCases())

  override def testCases(): Seq[TestQuery] = Seq(
    // Negative tests
    TestQuery(
      """MATCH (movie:Movie)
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
        |RETURN movie.title AS title""".stripMargin,
      ignoreBeforeCypher25(E42I75("movie.weight", "movie")),
      Seq("title")
    ),
    TestQuery(
      """MATCH (movie:Movie)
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
        |RETURN movie.title AS title""".stripMargin,
      ignoreBeforeCypher25(E42I75("movie.constant", "movie")),
      Seq("title")
    ),
    TestQuery(
      """MATCH (movie:Movie)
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
        |RETURN movie.title AS title""".stripMargin,
      ignoreBeforeCypher25(E42I75("movie.weight", "movie")),
      Seq("title")
    ),
    // Positive tests
    TestQuery(
      """MATCH (m:Movie {title: 'Matrix, The'})
        |MATCH (movie:Movie)
        |  SEARCH movie IN (
        |    COMBINE (
        |      VECTOR INDEX moviePlots
        |      FOR [1, 2, 3]
        |      LIMIT 5
        |      WEIGHT m.weight,
        |      FULLTEXT INDEX moviePlotsFulltext
        |      FOR 'matrix'
        |      LIMIT 5
        |      WEIGHT 1
        |    ) USING WRRF WITH CONSTANT m.constant
        |  )
        |RETURN movie.title AS title""".stripMargin,
      ignoreBeforeCypher25(Passes),
      Seq("title")
    )
  )
}
