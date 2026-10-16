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

class CreateVirtualGraphDatabaseAdministrationCommandParserTest extends AstParsingTestBase {

  private def shouldNotParse(query: String): Unit =
    query should notParse[Statements].withSyntaxErrorContaining(
      "Invalid input ",
      GqlStatusInfoCodes.STATUS_42I06,
      "error: syntax error or access rule violation - invalid input. Invalid input ",
      fuzzyStatusDescr = true
    )

  test("create virtual graph with maps") {
    shouldNotParse(
      """CREATE VIRTUAL GRAPH DATABASE virtualMovies IF NOT EXISTS
        |SET DATASOURCE {type: 'duckdb', path: 'movies.db'}
        |SET SECRET {type: 'anonymous'}
        |SET MAPPING {sourceURI: 'movies.json'}
        |""".stripMargin
    )
  }

  test("create virtual graph with empty maps") {
    shouldNotParse(
      "CREATE VIRTUAL GRAPH DATABASE foo SET DATASOURCE {} SET SECRET {} SET MAPPING {}"
    )
  }

  test("create or replace virtual graph with snowflake datasource") {
    shouldNotParse(
      """CREATE OR REPLACE VIRTUAL GRAPH DATABASE virtualMovies
        |SET DATASOURCE {
        |  type: "snowflake",
        |  host: "somehost.snowflakecomputing.com",
        |  database: "MOVIES",
        |  schema: "V2",
        |  warehouse: "DEFAULT_WAREHOUSE",
        |  role: "movie_admin"
        |}
        |SET SECRET {
        |  type: "keyfile",
        |  username: "movie_user_ms",
        |  filename: "file:///snowflake.p8"
        |}
        |SET MAPPING {sourceURI: 'file:///movies.json'}
        |""".stripMargin
    )
  }

  test("create or replace virtual graph with empty maps") {
    shouldNotParse(
      "CREATE OR REPLACE VIRTUAL GRAPH DATABASE foo SET DATASOURCE {} SET SECRET {} SET MAPPING {}"
    )
  }

  test("create virtual graph with node and edge tables") {
    shouldNotParse(
      """CREATE OR REPLACE VIRTUAL GRAPH DATABASE virtualMovies
        |SET DATASOURCE {type: 'duckdb', path: 'movies.db'}
        |SET SECRET {type: 'anonymous'}
        |SET MAPPING
        |NODE TABLES (movies, people)
        |EDGE TABLES (
        |  movie_actors
        |    SOURCE KEY (person_id) REFERENCES people (id)
        |    DESTINATION KEY (movie_id) REFERENCES movies (id)
        |)
        |""".stripMargin
    )
  }

  test("create virtual graph with labels and properties") {
    shouldNotParse(
      """CREATE OR REPLACE VIRTUAL GRAPH DATABASE virtualMovies
        |SET DATASOURCE {type: 'duckdb', path: 'movies.db'}
        |SET SECRET {type: 'anonymous'}
        |SET MAPPING
        |NODE TABLES (
        |  movies LABEL Movie PROPERTIES ARE ALL COLUMNS EXCEPT (id),
        |  people LABEL Person
        |)
        |EDGE TABLES (
        |  movie_actors
        |    KEY (person_id, movie_id, role)
        |    SOURCE KEY (person_id) REFERENCES people (id)
        |    DESTINATION KEY (movie_id) REFERENCES movies (id)
        |    LABEL ACTED_IN,
        |  reviews
        |    SOURCE KEY (person_id) REFERENCES people (id)
        |    DESTINATION KEY (movie_id) REFERENCES movies (id)
        |    LABEL REVIEWED
        |    PROPERTIES (summary AS zusammenfassung)
        |)
        |""".stripMargin
    )
  }

  test("create virtual graph with options") {
    shouldNotParse(
      """CREATE OR REPLACE VIRTUAL GRAPH DATABASE virtualMovies
        |SET DATASOURCE {type: 'duckdb', path: 'movies.db'}
        |SET SECRET {type: 'anonymous'}
        |SET MAPPING
        |NODE TABLES (movies)
        |OPTIONS {txLogEnrichment: 'OFF'}
        |""".stripMargin
    )
  }
}
