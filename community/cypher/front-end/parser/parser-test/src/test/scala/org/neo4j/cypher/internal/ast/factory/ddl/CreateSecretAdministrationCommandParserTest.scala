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

import org.neo4j.cypher.internal.ast.CreateSecret
import org.neo4j.cypher.internal.ast.IfExistsDoNothing
import org.neo4j.cypher.internal.ast.IfExistsInvalidSyntax
import org.neo4j.cypher.internal.ast.IfExistsReplace
import org.neo4j.cypher.internal.ast.IfExistsThrowError
import org.neo4j.cypher.internal.ast.SecretFieldReference
import org.neo4j.cypher.internal.ast.SecretFieldValue
import org.neo4j.cypher.internal.ast.Statement
import org.neo4j.cypher.internal.ast.test.util.AstParsing.Cypher5

class CreateSecretAdministrationCommandParserTest extends AdministrationAndSchemaCommandParserTestBase {

  private val cypher5Error = "expected a graph pattern"

  test(
    "CREATE SECRET foo OF TYPE aws SET access_key_id FROM EXTERNAL SECRET 'id' SET secret_access_key FROM EXTERNAL SECRET 'key'"
  ) {
    parsesIn[Statement] {
      case Cypher5 => _.withSyntaxErrorContaining(cypher5Error)
      case _ => _.toAst(CreateSecret(
          literalFoo,
          "aws",
          List(
            SecretFieldReference("access_key_id", literalString("id"))(pos),
            SecretFieldReference("secret_access_key", literalString("key"))(pos)
          ),
          IfExistsThrowError
        )(pos))
    }
  }

  // can be any secret field type
  test(
    "CREATE SECRET foo OF TYPE aws SET access_key_id 'id' SET secret_access_key 'key'"
  ) {
    parsesIn[Statement] {
      case Cypher5 => _.withSyntaxErrorContaining(cypher5Error)
      case _ => _.toAst(CreateSecret(
          literalFoo,
          "aws",
          List(
            SecretFieldValue("access_key_id", literalString("id"))(pos),
            SecretFieldValue("secret_access_key", literalString("key"))(pos)
          ),
          IfExistsThrowError
        )(pos))
    }
  }

  // any order of secret field is valid
  test(
    "CREATE SECRET foo OF TYPE aws SET secret_access_key FROM EXTERNAL SECRET 'key' SET access_key_id FROM EXTERNAL SECRET 'id'"
  ) {
    parsesIn[Statement] {
      case Cypher5 => _.withSyntaxErrorContaining(cypher5Error)
      case _ => _.toAst(CreateSecret(
          literalFoo,
          "aws",
          List(
            SecretFieldReference("secret_access_key", literalString("key"))(pos),
            SecretFieldReference("access_key_id", literalString("id"))(pos)
          ),
          IfExistsThrowError
        )(pos))
    }
  }

  // duplicate secret fields are parsed (need to represent a duplicate in order to reject it)
  test(
    "CREATE SECRET foo OF TYPE aws SET secret_access_key FROM EXTERNAL SECRET 'key' SET secret_access_key FROM EXTERNAL SECRET 'key' SET access_key_id FROM EXTERNAL SECRET 'id'"
  ) {
    parsesIn[Statement] {
      case Cypher5 => _.withSyntaxErrorContaining(cypher5Error)
      case _ => _.toAst(CreateSecret(
          literalFoo,
          "aws",
          List(
            SecretFieldReference("secret_access_key", literalString("key"))(pos),
            SecretFieldReference("secret_access_key", literalString("key"))(pos),
            SecretFieldReference("access_key_id", literalString("id"))(pos)
          ),
          IfExistsThrowError
        )(pos))
    }
  }

  // The parser preserves the given casing of type and field names, the semantic check matches case insensitively
  test(
    "CREATE SECRET foo OF TYPE AWS SET ACCESS_KEY_ID FROM EXTERNAL SECRET 'id' SET SECRET_ACCESS_KEY 'key'"
  ) {
    parsesIn[Statement] {
      case Cypher5 => _.withSyntaxErrorContaining(cypher5Error)
      case _ => _.toAst(CreateSecret(
          literalFoo,
          "AWS",
          List(
            SecretFieldReference("ACCESS_KEY_ID", literalString("id"))(pos),
            SecretFieldValue("SECRET_ACCESS_KEY", literalString("key"))(pos)
          ),
          IfExistsThrowError
        )(pos))
    }
  }

  // An unknown type and unknown field names are still valid syntax, they are rejected by the semantic check
  test(
    "CREATE SECRET foo OF TYPE invalid_type SET invalid_value_name 'value1' SET invalid_reference_name FROM EXTERNAL SECRET 'external_name'"
  ) {
    parsesIn[Statement] {
      case Cypher5 => _.withSyntaxErrorContaining(cypher5Error)
      case _ => _.toAst(CreateSecret(
          literalFoo,
          "invalid_type",
          List(
            SecretFieldValue("invalid_value_name", literalString("value1"))(pos),
            SecretFieldReference("invalid_reference_name", literalString("external_name"))(pos)
          ),
          IfExistsThrowError
        )(pos))
    }
  }

  test(
    "CREATE SECRET foo OF TYPE azure SET tenant_id 'tenant' SET client_id 'client' SET client_secret FROM EXTERNAL SECRET 'secret'"
  ) {
    parsesIn[Statement] {
      case Cypher5 => _.withSyntaxErrorContaining(cypher5Error)
      case _ => _.toAst(CreateSecret(
          literalFoo,
          "azure",
          List(
            SecretFieldValue("tenant_id", literalString("tenant"))(pos),
            SecretFieldValue("client_id", literalString("client"))(pos),
            SecretFieldReference("client_secret", literalString("secret"))(pos)
          ),
          IfExistsThrowError
        )(pos))
    }
  }

  test("CREATE SECRET foo OF TYPE string SET secret_string FROM EXTERNAL SECRET 'secret'") {
    parsesIn[Statement] {
      case Cypher5 => _.withSyntaxErrorContaining(cypher5Error)
      case _ => _.toAst(CreateSecret(
          literalFoo,
          "string",
          List(SecretFieldReference("secret_string", literalString("secret"))(pos)),
          IfExistsThrowError
        )(pos))
    }
  }

  test("CREATE OR REPLACE SECRET foo OF TYPE string SET secret_string FROM EXTERNAL SECRET 'secret'") {
    parsesIn[Statement] {
      case Cypher5 => _.withSyntaxErrorContaining("Invalid input 'SECRET'")
      case _ => _.toAst(CreateSecret(
          literalFoo,
          "string",
          List(SecretFieldReference("secret_string", literalString("secret"))(pos)),
          IfExistsReplace
        )(pos))
    }
  }

  test("CREATE SECRET $foo OF TYPE string SET secret_string FROM EXTERNAL SECRET 'secret'") {
    parsesIn[Statement] {
      case Cypher5 => _.withSyntaxErrorContaining(cypher5Error)
      case _ => _.toAst(CreateSecret(
          paramFoo,
          "string",
          List(SecretFieldReference("secret_string", literalString("secret"))(pos)),
          IfExistsThrowError
        )(pos))
    }
  }

  test("CREATE SECRET foo OF TYPE string SET secret_string FROM EXTERNAL SECRET $ref") {
    parsesIn[Statement] {
      case Cypher5 => _.withSyntaxErrorContaining(cypher5Error)
      case _ => _.toAst(CreateSecret(
          literalFoo,
          "string",
          List(SecretFieldReference("secret_string", stringParam("ref"))(pos)),
          IfExistsThrowError
        )(pos))
    }
  }

  test(
    "CREATE SECRET foo OF TYPE gcp SET project_id 'project1' SET service_account_key FROM EXTERNAL SECRET 'secret'"
  ) {
    parsesIn[Statement] {
      case Cypher5 => _.withSyntaxErrorContaining(cypher5Error)
      case _ => _.toAst(CreateSecret(
          literalFoo,
          "gcp",
          List(
            SecretFieldValue("project_id", literalString("project1"))(pos),
            SecretFieldReference("service_account_key", literalString("secret"))(pos)
          ),
          IfExistsThrowError
        )(pos))
    }
  }

  test("CREATE SECRET foo OF TYPE basic SET username $user SET password FROM EXTERNAL SECRET $ref") {
    parsesIn[Statement] {
      case Cypher5 => _.withSyntaxErrorContaining(cypher5Error)
      case _ => _.toAst(CreateSecret(
          literalFoo,
          "basic",
          List(
            SecretFieldValue("username", stringParam("user"))(pos),
            SecretFieldReference("password", stringParam("ref"))(pos)
          ),
          IfExistsThrowError
        )(pos))
    }
  }

  test("CREATE SECRET `foo bar` OF TYPE string SET secret_string FROM EXTERNAL SECRET 'secret'") {
    parsesIn[Statement] {
      case Cypher5 => _.withSyntaxErrorContaining(cypher5Error)
      case _ => _.toAst(CreateSecret(
          literalString("foo bar"),
          "string",
          List(SecretFieldReference("secret_string", literalString("secret"))(pos)),
          IfExistsThrowError
        )(pos))
    }
  }

  test("CREATE SECRET foo OF TYPE `string` SET `secret_string` FROM EXTERNAL SECRET 'secret'") {
    parsesIn[Statement] {
      case Cypher5 => _.withSyntaxErrorContaining(cypher5Error)
      case _ => _.toAst(CreateSecret(
          literalString("foo"),
          "string",
          List(SecretFieldReference("secret_string", literalString("secret"))(pos)),
          IfExistsThrowError
        )(pos))
    }
  }

  // failure scenarios

  test("CREATE SECRET foo OF TYPE string") {
    parsesIn[Statement] {
      case Cypher5 => _.withSyntaxErrorContaining(cypher5Error)
      case _       => _.withSyntaxErrorContaining("Invalid input '': expected 'SET'")
    }
  }

  test(
    "CREATE SECRET foo OF TYPE aws SET access_key_id FROM EXTERNAL SECRET 'id' secret_access_key FROM EXTERNAL SECRET 'key'"
  ) {
    parsesIn[Statement] {
      case Cypher5 => _.withSyntaxErrorContaining(cypher5Error)
      case _       => _.withSyntaxErrorContaining("Invalid input 'secret_access_key': expected 'SET' or <EOF>")
    }
  }

  test("CREATE SECRET foo OF TYPE string SET secret_string FROM EXTERNAL SECRET 'secret' SET") {
    parsesIn[Statement] {
      case Cypher5 => _.withSyntaxErrorContaining(cypher5Error)
      case _       => _.withSyntaxErrorContaining("Invalid input '': expected an identifier")
    }
  }

  test("CREATE SECRET foo TYPE string SET secret_string FROM EXTERNAL SECRET 'secret'") {
    parsesIn[Statement] {
      case Cypher5 => _.withSyntaxErrorContaining(cypher5Error)
      case _       => _.withSyntaxErrorContaining("Invalid input 'TYPE': expected 'IF NOT EXISTS' or 'OF TYPE'")
    }
  }

  test("CREATE SECRET foo OF string SET secret_string FROM EXTERNAL SECRET 'secret'") {
    parsesIn[Statement] {
      case Cypher5 => _.withSyntaxErrorContaining(cypher5Error)
      case _       => _.withSyntaxErrorContaining("Invalid input 'string': expected 'TYPE'")
    }
  }

  test("CREATE SECRET foo OF TYPE 'string' SET secret_string FROM EXTERNAL SECRET 'secret'") {
    parsesIn[Statement] {
      case Cypher5 => _.withSyntaxErrorContaining(cypher5Error)
      case _       => _.withSyntaxErrorContaining("Invalid input ''string'': expected an identifier")
    }
  }

  test("CREATE SECRET foo OF TYPE string SET 'secret_string' FROM EXTERNAL SECRET 'secret'") {
    parsesIn[Statement] {
      case Cypher5 => _.withSyntaxErrorContaining(cypher5Error)
      case _       => _.withSyntaxErrorContaining("Invalid input ''secret_string'': expected an identifier")
    }
  }

  test("CREATE SECRET foo OF TYPE string SET secret_string") {
    parsesIn[Statement] {
      case Cypher5 => _.withSyntaxErrorContaining(cypher5Error)
      case _ =>
        _.withSyntaxErrorContaining("Invalid input '': expected a parameter, a string or 'FROM EXTERNAL SECRET'")
    }
  }

  test("CREATE SECRET foo OF TYPE string SET secret_string FROM EXTERNAL SECRET") {
    parsesIn[Statement] {
      case Cypher5 => _.withSyntaxErrorContaining(cypher5Error)
      case _       => _.withSyntaxErrorContaining("Invalid input '': expected a parameter or a string")
    }
  }

  test("CREATE SECRET foo OF TYPE string SET secret_string FROM EXTERNAL 'secret'") {
    parsesIn[Statement] {
      case Cypher5 => _.withSyntaxErrorContaining(cypher5Error)
      case _       => _.withSyntaxErrorContaining("Invalid input ''secret'': expected 'SECRET'")
    }
  }

  test("CREATE SECRET foo OF TYPE string SET secret_string FROM SECRET 'secret'") {
    parsesIn[Statement] {
      case Cypher5 => _.withSyntaxErrorContaining(cypher5Error)
      case _       => _.withSyntaxErrorContaining("Invalid input 'SECRET': expected 'EXTERNAL SECRET'")
    }
  }

  test("CREATE SECRET foo OF TYPE basic SET username 42 SET password FROM EXTERNAL SECRET 'secret'") {
    parsesIn[Statement] {
      case Cypher5 => _.withSyntaxErrorContaining(cypher5Error)
      case _ =>
        _.withSyntaxErrorContaining("Invalid input '42': expected a parameter, a string or 'FROM EXTERNAL SECRET'")
    }
  }

  test("CREATE SECRET foo OF TYPE $type SET secret_string FROM EXTERNAL SECRET 'secret'") {
    parsesIn[Statement] {
      case Cypher5 => _.withSyntaxErrorContaining(cypher5Error)
      case _       => _.withSyntaxErrorContaining("Invalid input '$'")
    }
  }

  test("CREATE SECRET foo OF TYPE string SET $field FROM EXTERNAL SECRET 'secret'") {
    parsesIn[Statement] {
      case Cypher5 => _.withSyntaxErrorContaining(cypher5Error)
      case _       => _.withSyntaxErrorContaining("Invalid input '$'")
    }
  }

  test("CREATE SECRET foo IF NOT EXISTS OF TYPE string SET secret_string FROM EXTERNAL SECRET 'secret'") {
    parsesIn[Statement] {
      case Cypher5 => _.withSyntaxErrorContaining(cypher5Error)
      case _ => _.toAst(CreateSecret(
          literalFoo,
          "string",
          List(SecretFieldReference("secret_string", literalString("secret"))(pos)),
          IfExistsDoNothing
        )(pos))
    }
  }

  test(
    "CREATE OR REPLACE SECRET foo IF NOT EXISTS OF TYPE string SET secret_string FROM EXTERNAL SECRET 'secret'"
  ) {
    parsesIn[Statement] {
      case Cypher5 =>
        _.withSyntaxErrorContaining("Invalid input 'SECRET': expected 'ALIAS', 'CONSTRAINT'")
      case _ => _.toAst(CreateSecret(
          literalFoo,
          "string",
          List(SecretFieldReference("secret_string", literalString("secret"))(pos)),
          IfExistsInvalidSyntax
        )(pos))
    }
  }
}
