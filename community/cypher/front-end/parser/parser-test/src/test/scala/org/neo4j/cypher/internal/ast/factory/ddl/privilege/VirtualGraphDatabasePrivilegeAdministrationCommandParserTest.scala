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

import org.neo4j.cypher.internal.ast.Statements
import org.neo4j.cypher.internal.ast.test.util.AstParsingTestBase
import org.neo4j.gqlstatus.GqlStatusInfoCodes

class VirtualGraphDatabasePrivilegeAdministrationCommandParserTest
    extends AstParsingTestBase {

  private def shouldNotParse(query: String): Unit =
    query should notParse[Statements].withSyntaxErrorContaining(
      "Invalid input ",
      GqlStatusInfoCodes.STATUS_42I06,
      "error: syntax error or access rule violation - invalid input. Invalid input ",
      fuzzyStatusDescr = true
    )

  test("grant virtual graph database management") {
    shouldNotParse(
      "GRANT VIRTUAL GRAPH DATABASE MANAGEMENT ON DBMS TO theRole"
    )
  }

  test("grant create virtual graph database") {
    shouldNotParse(
      "GRANT CREATE VIRTUAL GRAPH DATABASE ON DBMS TO theRole"
    )
  }

  test("grant alter virtual graph database") {
    shouldNotParse(
      "GRANT ALTER VIRTUAL GRAPH DATABASE ON DBMS TO theRole"
    )
  }

  test("grant drop virtual graph database") {
    shouldNotParse(
      "GRANT DROP VIRTUAL GRAPH DATABASE ON DBMS TO theRole"
    )
  }

  test("revoke create virtual graph database") {
    shouldNotParse(
      "REVOKE GRANT CREATE VIRTUAL GRAPH DATABASE ON DBMS FROM theRole"
    )
  }
}
