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
package org.neo4j.cypher.internal.ast.factory.expression

import org.neo4j.cypher.internal.ast.IsAfter
import org.neo4j.cypher.internal.ast.IsBefore
import org.neo4j.cypher.internal.ast.IsNotAfter
import org.neo4j.cypher.internal.ast.IsNotBefore
import org.neo4j.cypher.internal.ast.IsNotSameInstant
import org.neo4j.cypher.internal.ast.IsNotSameRepresentation
import org.neo4j.cypher.internal.ast.IsSameInstant
import org.neo4j.cypher.internal.ast.IsSameRepresentation
import org.neo4j.cypher.internal.ast.test.util.AstParsing.Cypher5
import org.neo4j.cypher.internal.ast.test.util.AstParsingTestBase
import org.neo4j.cypher.internal.expressions.Expression

class ChronologicalComparisonParserTest extends AstParsingTestBase {

  test("a IS BEFORE b") {
    parsesInCypher25(IsBefore(varFor("a"), varFor("b"))(pos))
  }

  test("a IS NOT BEFORE b") {
    parsesInCypher25(IsNotBefore(varFor("a"), varFor("b"))(pos))
  }

  test("a IS AFTER b") {
    parsesInCypher25(IsAfter(varFor("a"), varFor("b"))(pos))
  }

  test("a IS NOT AFTER b") {
    parsesInCypher25(IsNotAfter(varFor("a"), varFor("b"))(pos))
  }

  test("a IS SAME INSTANT b") {
    parsesInCypher25(IsSameInstant(varFor("a"), varFor("b"))(pos))
  }

  test("a IS NOT SAME INSTANT b") {
    parsesInCypher25(IsNotSameInstant(varFor("a"), varFor("b"))(pos))
  }

  test("a IS SAME REPRESENTATION b") {
    parsesInCypher25(IsSameRepresentation(varFor("a"), varFor("b"))(pos))
  }

  test("a IS NOT SAME REPRESENTATION b") {
    parsesInCypher25(IsNotSameRepresentation(varFor("a"), varFor("b"))(pos))
  }

  test("a IS BEFORE b + c") {
    parsesInCypher25(IsBefore(varFor("a"), add(varFor("b"), varFor("c")))(pos))
  }

  test("a + b IS BEFORE c") {
    parsesInCypher25(IsBefore(add(varFor("a"), varFor("b")), varFor("c"))(pos))
  }

  test("a IS BEFORE b = c") {
    parsesInCypher25(equals(IsBefore(varFor("a"), varFor("b"))(pos), varFor("c")))
  }

  test("a = b IS BEFORE c") {
    parsesInCypher25(equals(varFor("a"), IsBefore(varFor("b"), varFor("c"))(pos)))
  }

  test("NOT a IS BEFORE b") {
    parsesInCypher25(not(IsBefore(varFor("a"), varFor("b"))(pos)))
  }

  test("a IS BEFORE b AND c IS AFTER d") {
    parsesInCypher25(and(
      IsBefore(varFor("a"), varFor("b"))(pos),
      IsAfter(varFor("c"), varFor("d"))(pos)
    ))
  }

  test("a IS BEFORE b XOR c IS AFTER d") {
    parsesInCypher25(xor(
      IsBefore(varFor("a"), varFor("b"))(pos),
      IsAfter(varFor("c"), varFor("d"))(pos)
    ))
  }

  test("a IS BEFORE b OR c IS AFTER d") {
    parsesInCypher25(or(
      IsBefore(varFor("a"), varFor("b"))(pos),
      IsAfter(varFor("c"), varFor("d"))(pos)
    ))
  }

  test("a IS BEFORE b IS BEFORE c is rejected") {
    failsParsing[Expression]
  }

  test("a IS REPRESENTATION b") {
    failsParsing[Expression]
  }

  private def parsesInCypher25(expected: Expression): Unit =
    parsesIn[Expression] {
      case Cypher5 => _.withAnyFailure
      case _       => _.toAst(expected)
    }
}
