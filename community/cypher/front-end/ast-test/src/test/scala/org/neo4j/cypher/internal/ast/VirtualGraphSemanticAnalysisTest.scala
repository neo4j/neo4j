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
package org.neo4j.cypher.internal.ast

import org.neo4j.cypher.internal.CypherVersion
import org.neo4j.cypher.internal.CypherVersionHelpers.versionedSemanticContext
import org.neo4j.cypher.internal.CypherVersionTestSupport
import org.neo4j.cypher.internal.ast.semantics.SemanticError
import org.neo4j.cypher.internal.ast.semantics.SemanticFeature
import org.neo4j.cypher.internal.ast.semantics.SemanticState
import org.neo4j.cypher.internal.util.symbols.CTMap
import org.neo4j.cypher.internal.util.symbols.CTNode
import org.neo4j.cypher.internal.util.symbols.CTString
import org.neo4j.cypher.internal.util.test_helpers.CypherFunSuite

class VirtualGraphSemanticAnalysisTest
    extends CypherFunSuite with AstConstructionTestSupport with CypherVersionTestSupport {

  private val initialState = SemanticState.clean
    .withFeature(SemanticFeature.MultipleDatabases)
    .withFeature(SemanticFeature.VirtualGraph)

  test("CREATE VIRTUAL GRAPH DATABASE accepts map and parameter specifications") {
    val specification = VirtualGraph.Specification(
      datasource = mapOf("type" -> literal("duckdb")),
      secretName = literal("secret_name"),
      mapping = parameter("mapping", CTMap)
    )(pos)

    val statement = createVirtualGraph(specification)
    val result = statement.semanticCheck
      .run(initialState, versionedSemanticContext(CypherVersion.Cypher25))

    result.errors shouldBe empty
    result.state.scope(statement) shouldBe defined
  }

  test("CREATE VIRTUAL GRAPH DATABASE accepts a parameter secret name") {
    val specification = VirtualGraph.Specification(
      datasource = mapOf("type" -> literal("duckdb")),
      secretName = parameter("secret", CTString),
      mapping = mapOf("sourceURI" -> literal("movies.json"))
    )(pos)

    createVirtualGraph(specification).semanticCheck
      .run(initialState, versionedSemanticContext(CypherVersion.Cypher25))
      .errors shouldBe empty
  }

  test("CREATE VIRTUAL GRAPH DATABASE accepts a structured mapping") {
    val specification = VirtualGraph.Specification(
      datasource = mapOf("type" -> literal("duckdb")),
      secretName = literal("secret_name"),
      mapping = VirtualGraph.StructuredMapping(
        nodeTables = Seq(VirtualGraph.NodeTable(
          VirtualGraph.QualifiedTableName(Seq("movies")),
          alias = None,
          key = None,
          labels = Seq.empty
        )),
        edgeTables = Seq.empty
      )(pos)
    )(pos)

    createVirtualGraph(specification).semanticCheck
      .run(initialState, versionedSemanticContext(CypherVersion.Cypher25))
      .errors shouldBe empty
  }

  test("CREATE VIRTUAL GRAPH DATABASE validates expressions nested in the specification") {
    val specification = VirtualGraph.Specification(
      datasource = mapOf("type" -> literal("duckdb"), "path" -> varFor("missing")),
      secretName = literal("secret_name"),
      mapping = mapOf("sourceURI" -> literal("movies.json"))
    )(pos)

    val result = createVirtualGraph(specification).semanticCheck
      .run(initialState, versionedSemanticContext(CypherVersion.Cypher25))

    result.errors shouldBe Seq(SemanticError.variableNotDefined("missing", pos))
  }

  test("CREATE VIRTUAL GRAPH DATABASE requires datasource and mapping to be maps and the secret name to be a string") {
    val specification = VirtualGraph.Specification(
      datasource = literalInt(1),
      secretName = literalInt(2),
      mapping = mapOf("sourceURI" -> literal("movies.json"))
    )(pos)

    val result = createVirtualGraph(specification).semanticCheck
      .run(initialState, versionedSemanticContext(CypherVersion.Cypher25))

    result.errors.map(_.msg) shouldBe Seq(
      "Type mismatch: expected Map but was Integer",
      "secret name must be a String, or a String parameter."
    )
  }

  test("CREATE VIRTUAL GRAPH DATABASE rejects node datasource specifications") {
    val specification = VirtualGraph.Specification(
      datasource = parameter("node", CTNode),
      secretName = literal("secret_name"),
      mapping = mapOf("sourceURI" -> literal("movies.json"))
    )(pos)

    val result = createVirtualGraph(specification).semanticCheck
      .run(initialState, versionedSemanticContext(CypherVersion.Cypher25))

    result.errors shouldBe Seq(
      SemanticError.invalidEntityType(
        "NODE",
        " parameter: node",
        List("MAP"),
        "Type mismatch for parameter 'node': expected Map but was Node",
        pos
      )
    )
  }

  private def createVirtualGraph(specification: VirtualGraph.Specification): CreateVirtualGraphDatabase =
    CreateVirtualGraphDatabase(
      NamespacedName("virtualMovies")(pos),
      IfExistsThrowError,
      NoOptions,
      NoWait()(pos),
      None,
      specification
    )(pos)
}
