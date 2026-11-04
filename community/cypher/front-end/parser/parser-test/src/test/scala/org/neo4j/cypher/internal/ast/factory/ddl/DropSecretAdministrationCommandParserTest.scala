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
package org.neo4j.cypher.internal.ast.factory.ddl

import org.neo4j.cypher.internal.ast.DropSecret
import org.neo4j.cypher.internal.ast.Statement
import org.neo4j.cypher.internal.ast.test.util.AstParsing.Cypher5

class DropSecretAdministrationCommandParserTest extends AdministrationAndSchemaCommandParserTestBase {

  private val cypher5Error = "Invalid input 'SECRET': expected 'ALIAS', 'COMPOSITE', 'CONSTRAINT'"

  test("DROP SECRET foo") {
    parsesIn[Statement] {
      case Cypher5 => _.withSyntaxErrorContaining(cypher5Error)
      case _       => _.toAst(DropSecret(literalFoo, ifExists = false)(pos))
    }
  }

  test("DROP SECRET $foo") {
    parsesIn[Statement] {
      case Cypher5 => _.withSyntaxErrorContaining(cypher5Error)
      case _       => _.toAst(DropSecret(paramFoo, ifExists = false)(pos))
    }
  }

  test("DROP SECRET $foo IF EXISTS") {
    parsesIn[Statement] {
      case Cypher5 => _.withSyntaxErrorContaining(cypher5Error)
      case _       => _.toAst(DropSecret(paramFoo, ifExists = true)(pos))
    }
  }

  test("DROP SECRET ``") {
    parsesIn[Statement] {
      case Cypher5 => _.withSyntaxErrorContaining(cypher5Error)
      case _       => _.toAst(DropSecret(literalEmpty, ifExists = false)(pos))
    }
  }

  test("DROP SECRET `` IF EXISTS") {
    parsesIn[Statement] {
      case Cypher5 => _.withSyntaxErrorContaining(cypher5Error)
      case _       => _.toAst(DropSecret(literalEmpty, ifExists = true)(pos))
    }
  }

  test("DROP SECRET `f:oo`") {
    parsesIn[Statement] {
      case Cypher5 => _.withSyntaxErrorContaining(cypher5Error)
      case _       => _.toAst(DropSecret(literalFColonOo, ifExists = false)(pos))
    }
  }

  test("DROP SECRET `f:oo` IF EXISTS") {
    parsesIn[Statement] {
      case Cypher5 => _.withSyntaxErrorContaining(cypher5Error)
      case _       => _.toAst(DropSecret(literalFColonOo, ifExists = true)(pos))
    }
  }

  test("DROP SECRET foo IF EXISTS") {
    parsesIn[Statement] {
      case Cypher5 => _.withSyntaxErrorContaining(cypher5Error)
      case _       => _.toAst(DropSecret(literalFoo, ifExists = true)(pos))
    }
  }

  test("DROP SECRET EXISTS") {
    parsesIn[Statement] {
      case Cypher5 => _.withSyntaxErrorContaining(cypher5Error)
      case _       => _.toAst(DropSecret(literal("EXISTS"), ifExists = false)(pos))
    }
  }

  test("DROP SECRETS foo") {
    parsesIn[Statement] {
      case Cypher5 =>
        _.withSyntaxErrorContaining(
          "Invalid input 'SECRETS': expected 'ALIAS', 'COMPOSITE', 'CONSTRAINT', 'DATABASE', 'INDEX', 'ROLE', 'SERVER' or 'USER'"
        )
      case _ =>
        _.withSyntaxErrorContaining(
          "Invalid input 'SECRETS': expected 'ALIAS', 'COMPOSITE', 'CONSTRAINT', 'DATABASE', 'INDEX', 'ROLE', 'AUTH RULE', 'SECRET', 'SERVER' or 'USER'"
        )
    }
  }

  test("DROP SECRET") {
    parsesIn[Statement] {
      case Cypher5 => _.withSyntaxErrorContaining(cypher5Error)
      case _       => _.withSyntaxErrorContaining("Invalid input '': expected a parameter or an identifier")
    }
  }

  test("DROP SECRET IF EXISTS") {
    parsesIn[Statement] {
      case Cypher5 => _.withSyntaxErrorContaining(cypher5Error)
      case _       => _.withSyntaxErrorContaining("Invalid input 'EXISTS': expected 'IF EXISTS' or <EOF>")
    }
  }

  test("DROP SECRET foo IF NOT EXISTS") {
    parsesIn[Statement] {
      case Cypher5 => _.withSyntaxErrorContaining(cypher5Error)
      case _       => _.withSyntaxErrorContaining("Invalid input 'NOT': expected 'EXISTS'")
    }
  }
}
