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

import org.neo4j.cypher.internal.ast.Statements
import org.neo4j.cypher.internal.ast.test.util.AstParsingTestBase
import org.neo4j.gqlstatus.GqlStatusInfoCodes

class AlterVirtualGraphDatabaseAdministrationCommandParserTest extends AstParsingTestBase {

  private def shouldNotParse(query: String): Unit =
    query should notParse[Statements].withSyntaxErrorContaining(
      "Invalid input ",
      GqlStatusInfoCodes.STATUS_42I06,
      "error: syntax error or access rule violation - invalid input. Invalid input ",
      fuzzyStatusDescr = true
    )

  test("alter virtual graph datasource and secret") {
    shouldNotParse(
      """ALTER DATABASE virtualMovies IF EXISTS
        |SET DATASOURCE {type: 'sqlite', path: '/tmp/movies.sqlite'}
        |SET SECRET {type: 'anonymous'}
        |""".stripMargin
    )
  }

  test("alter virtual graph datasource with empty map") {
    shouldNotParse(
      "ALTER DATABASE foo SET DATASOURCE {}"
    )
  }

  test("alter virtual graph secret with empty map") {
    shouldNotParse(
      "ALTER DATABASE foo SET SECRET {}"
    )
  }

  test("alter virtual graph mapping") {
    shouldNotParse(
      """ALTER DATABASE virtualMovies IF EXISTS
        |SET MAPPING {sourceURI: 'new_mapping.json'}
        |""".stripMargin
    )
  }

  test("alter virtual graph mapping with empty map") {
    shouldNotParse(
      "ALTER DATABASE foo SET MAPPING {}"
    )
  }

  test("alter virtual graph with empty maps") {
    shouldNotParse(
      """ALTER DATABASE virtualMovies
        |SET SECRET {}
        |SET DATASOURCE {}
        |SET MAPPING {}
        |""".stripMargin
    )
  }
}
