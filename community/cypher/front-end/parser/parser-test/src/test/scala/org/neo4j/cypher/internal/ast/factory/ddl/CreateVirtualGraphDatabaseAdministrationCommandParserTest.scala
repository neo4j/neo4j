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

import org.neo4j.cypher.internal.CypherVersion
import org.neo4j.cypher.internal.ast.CreateVirtualGraphDatabase
import org.neo4j.cypher.internal.ast.IfExistsDo
import org.neo4j.cypher.internal.ast.IfExistsDoNothing
import org.neo4j.cypher.internal.ast.IfExistsInvalidSyntax
import org.neo4j.cypher.internal.ast.IfExistsReplace
import org.neo4j.cypher.internal.ast.IfExistsThrowError
import org.neo4j.cypher.internal.ast.IndefiniteWait
import org.neo4j.cypher.internal.ast.NamespacedName
import org.neo4j.cypher.internal.ast.NoOptions
import org.neo4j.cypher.internal.ast.NoWait
import org.neo4j.cypher.internal.ast.OptionsMap
import org.neo4j.cypher.internal.ast.Statements
import org.neo4j.cypher.internal.ast.VirtualGraph
import org.neo4j.cypher.internal.ast.WaitUntilComplete
import org.neo4j.cypher.internal.ast.test.util.AstParsing.Cypher5
import org.neo4j.cypher.internal.ast.test.util.AstParsingTestBase
import org.neo4j.cypher.internal.expressions.LabelOrRelTypeName
import org.neo4j.cypher.internal.expressions.Literal
import org.neo4j.cypher.internal.expressions.PropertyKeyName
import org.neo4j.cypher.internal.expressions.SensitiveLiteral
import org.neo4j.cypher.internal.expressions.SensitiveParameter
import org.neo4j.cypher.internal.expressions.SensitiveStringLiteral
import org.neo4j.cypher.internal.expressions.StringLiteral
import org.neo4j.cypher.internal.util.symbols.CTMap

import java.nio.charset.StandardCharsets.UTF_8

class CreateVirtualGraphDatabaseAdministrationCommandParserTest extends AstParsingTestBase {

  private def assertParses(
    query: String,
    expected: CreateVirtualGraphDatabase
  ): Unit =
    query should parseIn[Statements] {
      case Cypher5 => _.withAnyFailure
      case _       => _.toAst(Statements(Seq(expected)))
    }

  private def shouldNotParse(query: String, error: String): Unit =
    query should notParse[Statements].in {
      case Cypher5 => _.withAnyFailure
      case _       => _.withSyntaxErrorContaining(error)
    }

  test("create virtual graph with maps") {
    assertParses(
      """CREATE VIRTUAL GRAPH DATABASE virtualMovies IF NOT EXISTS
        |SET DATASOURCE {type: 'duckdb', path: 'movies.db'}
        |SET SECRET {type: 'anonymous'}
        |SET MAPPING {sourceURI: 'movies.json'}""".stripMargin,
      createVirtualGraph(
        IfExistsDoNothing,
        VirtualGraph.Specification(
          datasource = mapOf("type" -> literal("duckdb"), "path" -> literal("movies.db")),
          mapping = mapOf("sourceURI" -> literal("movies.json")),
          secret = mapOf("type" -> sensitiveLiteral("anonymous"))
        )(pos)
      )
    )
  }

  test("create or replace virtual graph with if not exists") {
    assertParses(
      """CREATE OR REPLACE VIRTUAL GRAPH DATABASE virtualMovies IF NOT EXISTS
        |SET DATASOURCE {type: 'duckdb', path: 'movies.db'}
        |SET SECRET {type: 'anonymous'}
        |SET MAPPING {sourceURI: 'movies.json'}""".stripMargin,
      createVirtualGraph(
        IfExistsInvalidSyntax,
        VirtualGraph.Specification(
          datasource = mapOf("type" -> literal("duckdb"), "path" -> literal("movies.db")),
          mapping = mapOf("sourceURI" -> literal("movies.json")),
          secret = mapOf("type" -> sensitiveLiteral("anonymous"))
        )(pos)
      )
    )
  }

  test("create virtual graph with empty maps") {
    assertParses(
      "CREATE VIRTUAL GRAPH DATABASE virtualMovies SET DATASOURCE {} SET SECRET {} SET MAPPING {}",
      createVirtualGraph(
        IfExistsThrowError,
        VirtualGraph.Specification(datasource = mapOf(), mapping = mapOf(), secret = mapOf())(pos)
      )
    )
  }

  test("create or replace virtual graph with snowflake datasource") {
    assertParses(
      """CREATE OR REPLACE VIRTUAL GRAPH DATABASE virtualMovies
        |SET DATASOURCE {
        |  type: "snowflake",
        |  host: "somehost.snowflakecomputing.com",
        |  database: "MOVIES",
        |  schema: "V2"
        |}
        |SET SECRET {
        |  type: "keyfile",
        |  username: "movie_user_ms",
        |  filename: "file:///snowflake.p8"
        |}
        |SET MAPPING {sourceURI: 'file:///movies.json'}""".stripMargin,
      createVirtualGraph(
        IfExistsReplace,
        VirtualGraph.Specification(
          datasource = mapOf(
            "type" -> literal("snowflake"),
            "host" -> literal("somehost.snowflakecomputing.com"),
            "database" -> literal("MOVIES"),
            "schema" -> literal("V2")
          ),
          mapping = mapOf("sourceURI" -> literal("file:///movies.json")),
          secret = mapOf(
            "type" -> sensitiveLiteral("keyfile"),
            "username" -> sensitiveLiteral("movie_user_ms"),
            "filename" -> sensitiveLiteral("file:///snowflake.p8")
          )
        )(pos)
      )
    )
  }

  test("create or replace virtual graph with empty maps") {
    assertParses(
      "CREATE OR REPLACE VIRTUAL GRAPH DATABASE virtualMovies SET DATASOURCE {} SET SECRET {} SET MAPPING {}",
      createVirtualGraph(
        IfExistsReplace,
        VirtualGraph.Specification(datasource = mapOf(), mapping = mapOf(), secret = mapOf())(pos)
      )
    )
  }

  test("create virtual graph with node and edge tables") {
    assertParses(
      """CREATE OR REPLACE VIRTUAL GRAPH DATABASE virtualMovies
        |SET DATASOURCE {type: 'duckdb', path: 'movies.db'}
        |SET SECRET {type: 'anonymous'}
        |SET MAPPING
        |NODE TABLES (movies, people)
        |EDGE TABLES (
        |  movie_actors
        |    SOURCE KEY (person_id) REFERENCES people (id)
        |    DESTINATION KEY (movie_id) REFERENCES movies (id)
        |)""".stripMargin,
      createVirtualGraph(
        IfExistsReplace,
        VirtualGraph.Specification(
          datasource = mapOf("type" -> literal("duckdb"), "path" -> literal("movies.db")),
          mapping = VirtualGraph.StructuredMapping(
            nodeTables = Seq(nodeTable("movies"), nodeTable("people")),
            edgeTables = Seq(
              edgeTable(
                "movie_actors",
                sourceKey("person_id", "people", "id"),
                destinationKey("movie_id", "movies", "id")
              )
            )
          )(pos),
          secret = mapOf("type" -> sensitiveLiteral("anonymous"))
        )(pos)
      )
    )
  }

  test("create virtual graph with labels and properties") {
    assertParses(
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
        |)""".stripMargin,
      createVirtualGraph(
        IfExistsReplace,
        VirtualGraph.Specification(
          datasource = mapOf("type" -> literal("duckdb"), "path" -> literal("movies.db")),
          mapping = VirtualGraph.StructuredMapping(
            nodeTables = Seq(
              nodeTable(
                "movies",
                labelAndProperties("Movie", Some(VirtualGraph.AllColumns(Seq(VirtualGraph.ColumnName("id")))))
              ),
              nodeTable("people", labelAndProperties("Person"))
            ),
            edgeTables = Seq(
              edgeTable(
                "movie_actors",
                sourceKey("person_id", "people", "id"),
                destinationKey("movie_id", "movies", "id"),
                key = Seq("person_id", "movie_id", "role"),
                labels = Seq(labelAndProperties("ACTED_IN"))
              ),
              edgeTable(
                "reviews",
                sourceKey("person_id", "people", "id"),
                destinationKey("movie_id", "movies", "id"),
                labels = Seq(labelAndProperties(
                  "REVIEWED",
                  Some(VirtualGraph.DerivedProperties(Seq(VirtualGraph.DerivedProperty(
                    VirtualGraph.ColumnName("summary"),
                    Some(PropertyKeyName("zusammenfassung")(pos))
                  ))))
                ))
              )
            )
          )(pos),
          secret = mapOf("type" -> sensitiveLiteral("anonymous"))
        )(pos)
      )
    )
  }

  test("create virtual graph with options") {
    assertParses(
      """CREATE OR REPLACE VIRTUAL GRAPH DATABASE virtualMovies
        |SET DATASOURCE {type: 'duckdb', path: 'movies.db'}
        |SET SECRET {type: 'anonymous'}
        |SET MAPPING
        |NODE TABLES (movies)
        |OPTIONS {txLogEnrichment: 'OFF'}""".stripMargin,
      CreateVirtualGraphDatabase(
        NamespacedName("virtualMovies")(pos),
        IfExistsReplace,
        OptionsMap(Map("txLogEnrichment" -> literal("OFF")))(pos),
        NoWait()(pos),
        None,
        VirtualGraph.Specification(
          datasource = mapOf("type" -> literal("duckdb"), "path" -> literal("movies.db")),
          mapping = VirtualGraph.StructuredMapping(
            nodeTables = Seq(nodeTable("movies")),
            edgeTables = Seq.empty
          )(pos),
          secret = mapOf("type" -> sensitiveLiteral("anonymous"))
        )(pos)
      )(pos)
    )
  }

  test("create virtual graph with default language and wait") {
    assertParses(
      """CREATE VIRTUAL GRAPH DATABASE virtualMovies
        |SET DATASOURCE {type: 'duckdb', path: 'movies.db'}
        |SET SECRET {type: 'anonymous'}
        |SET MAPPING {sourceURI: 'movies.json'}
        |SET DEFAULT LANGUAGE CYPHER 25
        |WAIT""".stripMargin,
      createVirtualGraph(
        IfExistsThrowError,
        VirtualGraph.Specification(
          datasource = mapOf("type" -> literal("duckdb"), "path" -> literal("movies.db")),
          mapping = mapOf("sourceURI" -> literal("movies.json")),
          secret = mapOf("type" -> sensitiveLiteral("anonymous"))
        )(pos),
        defaultLanguage = Some(CypherVersion.Cypher25),
        waitUntilComplete = IndefiniteWait()(defaultPos)
      )
    )
  }

  test("create virtual graph with nowait") {
    assertParses(
      """CREATE VIRTUAL GRAPH DATABASE virtualMovies
        |SET DATASOURCE {type: 'duckdb', path: 'movies.db'}
        |SET SECRET {type: 'anonymous'}
        |SET MAPPING {sourceURI: 'movies.json'}
        |NOWAIT""".stripMargin,
      createVirtualGraph(
        IfExistsThrowError,
        VirtualGraph.Specification(
          datasource = mapOf("type" -> literal("duckdb"), "path" -> literal("movies.db")),
          mapping = mapOf("sourceURI" -> literal("movies.json")),
          secret = mapOf("type" -> sensitiveLiteral("anonymous"))
        )(pos)
      )
    )
  }

  test("create virtual graph with parameter datasource, secret and mapping") {
    """CREATE VIRTUAL GRAPH DATABASE virtualMovies
      |SET DATASOURCE $datasource
      |SET SECRET $secret
      |SET MAPPING $mapping""".stripMargin should parseIn[Statements] {
      case Cypher5 => _.withAnyFailure
      case _ =>
        _.toAst(Statements(Seq(createVirtualGraph(
          IfExistsThrowError,
          VirtualGraph.Specification(
            datasource = parameter("datasource", CTMap),
            mapping = parameter("mapping", CTMap),
            secret = parameter("secret", CTMap)
          )(pos)
        )))).withAstLike { statements =>
          val secret = statements.folder.treeFindByClass[VirtualGraph.Specification].get.secret
          secret shouldBe a[SensitiveParameter]
        }
    }
  }

  test("create virtual graph with optional SET keywords") {
    assertParses(
      """CREATE VIRTUAL GRAPH DATABASE virtualMovies
        |DATASOURCE {type: 'duckdb', path: 'movies.db'}
        |SECRET {type: 'anonymous'}
        |MAPPING {sourceURI: 'movies.json'}
        |DEFAULT LANGUAGE CYPHER 25""".stripMargin,
      createVirtualGraph(
        IfExistsThrowError,
        VirtualGraph.Specification(
          datasource = mapOf("type" -> literal("duckdb"), "path" -> literal("movies.db")),
          mapping = mapOf("sourceURI" -> literal("movies.json")),
          secret = mapOf("type" -> sensitiveLiteral("anonymous"))
        )(pos),
        defaultLanguage = Some(CypherVersion.Cypher25)
      )
    )
  }

  test("create virtual graph keeps key columns as written") {
    assertParses(
      """CREATE OR REPLACE VIRTUAL GRAPH DATABASE virtualMovies
        |SET DATASOURCE {type: 'duckdb', path: 'movies.db'}
        |SET SECRET {type: 'anonymous'}
        |SET MAPPING
        |NODE TABLES (movies, people)
        |EDGE TABLES (
        |  movie_actors
        |    SOURCE KEY (person_id, person_name) REFERENCES people (id, name)
        |    DESTINATION KEY (movie_id) REFERENCES movies
        |)""".stripMargin,
      createVirtualGraph(
        IfExistsReplace,
        VirtualGraph.Specification(
          datasource = mapOf("type" -> literal("duckdb"), "path" -> literal("movies.db")),
          mapping = VirtualGraph.StructuredMapping(
            nodeTables = Seq(nodeTable("movies"), nodeTable("people")),
            edgeTables = Seq(
              edgeTable(
                "movie_actors",
                VirtualGraph.KeyReference(
                  Seq(
                    VirtualGraph.KeyBinding(
                      VirtualGraph.ColumnName("person_id"),
                      Some(VirtualGraph.ColumnName("id"))
                    ),
                    VirtualGraph.KeyBinding(
                      VirtualGraph.ColumnName("person_name"),
                      Some(VirtualGraph.ColumnName("name"))
                    )
                  ),
                  VirtualGraph.QualifiedTableName(Seq("people"))
                ),
                VirtualGraph.KeyReference(
                  Seq(VirtualGraph.KeyBinding(VirtualGraph.ColumnName("movie_id"), None)),
                  VirtualGraph.QualifiedTableName(Seq("movies"))
                )
              )
            )
          )(pos),
          secret = mapOf("type" -> sensitiveLiteral("anonymous"))
        )(pos)
      )
    )
  }

  test("create virtual graph rejects mismatched source key column lists") {
    shouldNotParse(
      """CREATE OR REPLACE VIRTUAL GRAPH DATABASE virtualMovies
        |SET DATASOURCE {type: 'duckdb', path: 'movies.db'}
        |SET SECRET {type: 'anonymous'}
        |SET MAPPING
        |NODE TABLES (movies, people)
        |EDGE TABLES (
        |  movie_actors
        |    SOURCE KEY (person_id, person_name) REFERENCES people (id)
        |    DESTINATION KEY (movie_id) REFERENCES movies (id)
        |)""".stripMargin,
      "The number of columns in the SOURCE KEY list (2) must match the number of referenced columns (1)."
    )
  }

  test("create virtual graph rejects mismatched destination key column lists") {
    shouldNotParse(
      """CREATE OR REPLACE VIRTUAL GRAPH DATABASE virtualMovies
        |SET DATASOURCE {type: 'duckdb', path: 'movies.db'}
        |SET SECRET {type: 'anonymous'}
        |SET MAPPING
        |NODE TABLES (movies, people)
        |EDGE TABLES (
        |  movie_actors
        |    SOURCE KEY (person_id) REFERENCES people (id)
        |    DESTINATION KEY (movie_id, role) REFERENCES movies (id)
        |)""".stripMargin,
      "The number of columns in the DESTINATION KEY list (2) must match the number of referenced columns (1)."
    )
  }

  test("create virtual graph makes nested secret values sensitive") {
    """CREATE VIRTUAL GRAPH DATABASE virtualMovies
      |SET DATASOURCE {type: 'duckdb', path: 'movies.db'}
      |SET SECRET {type: 'basic', auth: {user: 'neo', passwords: ['p1', $p2]}, port: 5432, ssl: true}
      |SET MAPPING {sourceURI: 'movies.json'}""".stripMargin should parseIn[Statements] {
      case Cypher5 => _.withAnyFailure
      case _ => _.withAstLike { statements =>
          val secret = statements.folder.treeFindByClass[VirtualGraph.Specification].get.secret
          secret.folder.findAllByClass[StringLiteral] shouldBe empty
          secret.folder.findAllByClass[Literal].filterNot(_.isInstanceOf[SensitiveLiteral]) shouldBe empty
          secret.folder.findAllByClass[SensitiveStringLiteral].map(l => new String(l.value, UTF_8)) should
            contain theSameElementsAs Seq("basic", "neo", "p1")
          secret.folder.findAllByClass[SensitiveLiteral].collect { case l: Literal => l.asCanonicalStringVal } should
            contain theSameElementsAs Seq("5432", "true")
          secret.folder.findAllByClass[SensitiveParameter].map(_.name) shouldBe Seq("p2")
        }
    }
  }

  private def createVirtualGraph(
    ifExistsDo: IfExistsDo,
    specification: VirtualGraph.Specification,
    defaultLanguage: Option[CypherVersion] = None,
    waitUntilComplete: WaitUntilComplete = NoWait()(pos)
  ): CreateVirtualGraphDatabase =
    CreateVirtualGraphDatabase(
      NamespacedName("virtualMovies")(pos),
      ifExistsDo,
      NoOptions,
      waitUntilComplete,
      defaultLanguage,
      specification
    )(pos)

  private def nodeTable(table: String, labels: VirtualGraph.LabelAndProperties*): VirtualGraph.NodeTable =
    VirtualGraph.NodeTable(VirtualGraph.QualifiedTableName(Seq(table)), None, None, labels)

  private def edgeTable(
    table: String,
    sourceKey: VirtualGraph.KeyReference,
    destinationKey: VirtualGraph.KeyReference,
    key: Seq[String] = Seq.empty,
    labels: Seq[VirtualGraph.LabelAndProperties] = Seq.empty
  ): VirtualGraph.EdgeTable =
    VirtualGraph.EdgeTable(
      VirtualGraph.QualifiedTableName(Seq(table)),
      None,
      if (key.isEmpty) None else Some(VirtualGraph.TableKey(key.map(VirtualGraph.ColumnName.apply))),
      sourceKey,
      destinationKey,
      labels
    )

  private def sourceKey(column: String, table: String, referencedColumn: String): VirtualGraph.KeyReference =
    VirtualGraph.KeyReference(
      Seq(VirtualGraph.KeyBinding(
        VirtualGraph.ColumnName(column),
        Some(VirtualGraph.ColumnName(referencedColumn))
      )),
      VirtualGraph.QualifiedTableName(Seq(table))
    )

  private def destinationKey(column: String, table: String, referencedColumn: String): VirtualGraph.KeyReference =
    VirtualGraph.KeyReference(
      Seq(VirtualGraph.KeyBinding(
        VirtualGraph.ColumnName(column),
        Some(VirtualGraph.ColumnName(referencedColumn))
      )),
      VirtualGraph.QualifiedTableName(Seq(table))
    )

  private def labelAndProperties(
    label: String,
    properties: Option[VirtualGraph.TableProperties] = None
  ): VirtualGraph.LabelAndProperties =
    VirtualGraph.LabelAndProperties(VirtualGraph.NamedLabel(LabelOrRelTypeName(label)(pos)), properties)
}
