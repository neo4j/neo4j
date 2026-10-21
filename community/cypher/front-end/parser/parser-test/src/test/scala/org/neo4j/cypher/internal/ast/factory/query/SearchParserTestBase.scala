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

import org.neo4j.cypher.internal.ast.test.util.AstParsing.Cypher5
import org.neo4j.cypher.internal.ast.test.util.AstParsingTestBase
import org.neo4j.cypher.internal.ast.test.util.Parsers
import org.neo4j.cypher.internal.ast.test.util.Parses
import org.neo4j.cypher.internal.expressions.PatternElement
import org.neo4j.cypher.internal.util.ASTNode
import org.neo4j.cypher.internal.util.InputPosition
import org.neo4j.cypher.internal.util.test_helpers.GqlExceptionMatchers.gqlStatus
import org.neo4j.gqlstatus.GqlStatusInfoCodes
import org.scalatest.OptionValues

import scala.reflect.ClassTag

trait SearchParserTestBase extends AstParsingTestBase with OptionValues {

  def parsesValidSearch[T <: ASTNode : ClassTag](expected: T, pos: InputPosition)(implicit p: Parsers[T]): Parses[T] =
    parsesIn[T] {
      // 42001 and 42I67 will be added later in the stack, so cannot be asserted on in parser test
      case Cypher5 => _.withSyntaxErrorContaining(
          "Invalid input 'SEARCH': expected"
        ).withSyntaxErrorContaining(s"(line ${pos.line}, column ${pos.column} (offset: ${pos.offset}))")
          .withGqlStatus(gqlStatus(
            GqlStatusInfoCodes.STATUS_42I06,
            "Invalid input 'SEARCH'",
            fuzzyStatusDescr = true
          ))
      case _ => _.toAst(expected)
    }

  def parsesValidSearchWith42001[T <: ASTNode : ClassTag](expected: T, pos: InputPosition)(implicit
    p: Parsers[T]): Parses[T] =
    parsesIn[T] {
      // 42I67 will be added later in the stack, so cannot be asserted on in parser test
      case Cypher5 => _.withSyntaxErrorContaining(
          "Invalid input 'SEARCH': expected"
        ).withSyntaxErrorContaining(s"(line ${pos.line}, column ${pos.column} (offset: ${pos.offset}))")
          .withSyntaxErrorGqlStatus(gqlStatus(
            GqlStatusInfoCodes.STATUS_42I06,
            "Invalid input 'SEARCH'",
            fuzzyStatusDescr = true
          ))
      case _ => _.toAst(expected)
    }

  def parsesInvalidSearch[T <: ASTNode : ClassTag](
    expectedError: String,
    searchPos: InputPosition,
    errorPos: InputPosition
  )(implicit p: Parsers[T]): Parses[T] =
    parsesIn[T] {
      // 42001 will be added later in the stack, so cannot be asserted on in parser test
      case Cypher5 => _.withSyntaxErrorContaining(
          "Invalid input 'SEARCH': expected"
        ).withSyntaxErrorContaining(
          s"(line ${searchPos.line}, column ${searchPos.column} (offset: ${searchPos.offset}))"
        )
          .withGqlStatus(gqlStatus(
            GqlStatusInfoCodes.STATUS_42I06,
            "Invalid input 'SEARCH'",
            fuzzyStatusDescr = true
          ))
      case _ => _.withSyntaxErrorContaining(expectedError)
          .withSyntaxErrorContaining(s"(line ${errorPos.line}, column ${errorPos.column} (offset: ${errorPos.offset}))")
          .withSyntaxErrorGqlStatus(gqlStatus(
            GqlStatusInfoCodes.STATUS_42I06,
            expectedError,
            fuzzyStatusDescr = true
          ))
    }

  def parsesValidSearchWithAstLike[T <: ASTNode : ClassTag](query: String)(assertion: T => Unit)(implicit
    p: Parsers[T]): Unit =
    query should parseIn[T] {
      // 42001 and 42I67 will be added later in the stack, so cannot be asserted on in parser test
      case Cypher5 => _.withSyntaxErrorContaining("Invalid input 'SEARCH': expected")
          .withGqlStatus(gqlStatus(
            GqlStatusInfoCodes.STATUS_42I06,
            "Invalid input 'SEARCH'",
            fuzzyStatusDescr = true
          ))
      case _ => _.withAstLike(assertion)
    }

  val variablesPatternsAndPositions: Seq[(String, String, PatternElement, InputPosition)] =
    Seq(
      ("n", "(n)", nodePat(Some("n")), InputPosition(12, 2, 3)),
      ("r", "()-[r]->()", relationshipChain(nodePat(), relPat(Some("r")), nodePat()), InputPosition(19, 2, 3))
    )
}
