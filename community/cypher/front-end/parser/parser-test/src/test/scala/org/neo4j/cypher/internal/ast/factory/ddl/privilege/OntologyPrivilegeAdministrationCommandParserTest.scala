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
package org.neo4j.cypher.internal.ast.factory.ddl.privilege

import org.neo4j.cypher.internal.ast.AccessDatabaseAction
import org.neo4j.cypher.internal.ast.AllDatabasesScope
import org.neo4j.cypher.internal.ast.NamedDatabasesScope
import org.neo4j.cypher.internal.ast.Statements
import org.neo4j.cypher.internal.ast.factory.ddl.AdministrationAndSchemaCommandParserTestBase
import org.neo4j.cypher.internal.ast.test.util.AstParsing.Cypher5

class OntologyPrivilegeAdministrationCommandParserTest extends AdministrationAndSchemaCommandParserTestBase {
  // In addition to the tests in DatabasePrivilegeAdministrationCommandParserTest

  test("GRANT CREATE ONTOLOGY ON DATABASE * TO role") {
    failsParsing[Statements].in {
      case Cypher5 => _.withSyntaxErrorContaining("Invalid input ")
      case _       => _.withSyntaxErrorContaining("Invalid input 'ONTOLOGY'")
    }
  }

  test("GRANT DROP ONTOLOGY ON DATABASE * TO role") {
    failsParsing[Statements].in {
      case Cypher5 => _.withSyntaxErrorContaining("Invalid input ")
      case _       => _.withSyntaxErrorContaining("Invalid input 'ONTOLOGY'")
    }
  }

  test("GRANT SHOW ONTOLOGY MANAGEMENT ON DATABASE * TO role") {
    failsParsing[Statements].in {
      case Cypher5 => _.withSyntaxErrorContaining("Invalid input ")
      case _       => _.withSyntaxErrorContaining("Invalid input 'MANAGEMENT'")
    }
  }

  test("GRANT SET ONTOLOGY MANAGEMENT ON DATABASE * TO role") {
    failsParsing[Statements].in {
      case Cypher5 => _.withSyntaxErrorContaining("Invalid input ")
      case _       => _.withSyntaxErrorContaining("Invalid input 'MANAGEMENT'")
    }
  }

  test("GRANT SHOW ONTOLOGY ON DBMS * TO role") {
    failsParsing[Statements].in {
      case Cypher5 => _.withSyntaxErrorContaining("Invalid input ")
      case _       => _.withSyntaxErrorContaining("Invalid input 'DBMS': expected 'DATABASE',")
    }
  }

  test("GRANT SET ONTOLOGY ON DBMS * TO role") {
    failsParsing[Statements].in {
      case Cypher5 => _.withSyntaxErrorContaining("Invalid input ")
      case _       => _.withSyntaxErrorContaining("Invalid input 'DBMS': expected 'DATABASE',")
    }
  }

  test("GRANT ONTOLOGY MANAGEMENT ON DBMS * TO role") {
    failsParsing[Statements].in {
      case Cypher5 => _.withSyntaxErrorContaining("Invalid input ")
      case _       => _.withSyntaxErrorContaining("Invalid input 'DBMS': expected 'DATABASE',")
    }
  }

  test("GRANT READ ONTOLOGY ON DATABASE * TO role") {
    failsParsing[Statements].withSyntaxErrorContaining("Invalid input 'ONTOLOGY': expected '{'")
  }

  test("GRANT ACCESS ON DATABASE * TO ontology, ontologies") {
    assertAst(
      grantDatabasePrivilege(
        AccessDatabaseAction,
        AllDatabasesScope()(pos),
        Seq(literal("ontology"), literal("ontologies")),
        false
      )(pos)
    )
  }

  test("GRANT ACCESS ON DATABASE ontology TO role") {
    assertAst(
      grantDatabasePrivilege(
        AccessDatabaseAction,
        NamedDatabasesScope(Seq(literal("ontology")))(pos),
        Seq(literalRole),
        false
      )(pos)
    )
  }
}
