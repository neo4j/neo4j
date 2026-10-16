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
package org.neo4j.cypher.internal.parser.v25.ast.factory

import org.neo4j.cypher.internal.parser.v25.Cypher25Parser
import org.neo4j.cypher.internal.parser.v25.Cypher25ParserListener

/**
 * Placeholder for the virtual graph syntax.
 */
trait VirtualGraphBuilder extends Cypher25ParserListener {

  private def unsupported(): Nothing =
    throw new UnsupportedOperationException("Virtual graph AST is not implemented")

  final override def exitCreateVirtualGraphDatabase(ctx: Cypher25Parser.CreateVirtualGraphDatabaseContext): Unit =
    unsupported()

  final override def exitVirtualGraphSpecification(ctx: Cypher25Parser.VirtualGraphSpecificationContext): Unit =
    unsupported()

  final override def exitSetVirtualGraphDatasource(
    ctx: Cypher25Parser.SetVirtualGraphDatasourceContext
  ): Unit = unsupported()

  final override def exitSetVirtualGraphSecret(
    ctx: Cypher25Parser.SetVirtualGraphSecretContext
  ): Unit = unsupported()

  final override def exitSetVirtualGraphMapping(
    ctx: Cypher25Parser.SetVirtualGraphMappingContext
  ): Unit = unsupported()

  final override def exitAlterVirtualGraph(ctx: Cypher25Parser.AlterVirtualGraphContext): Unit = unsupported()

  final override def exitVirtualGraphDatasource(
    ctx: Cypher25Parser.VirtualGraphDatasourceContext
  ): Unit = unsupported()

  final override def exitVirtualGraphSecret(
    ctx: Cypher25Parser.VirtualGraphSecretContext
  ): Unit = unsupported()

  final override def exitVirtualGraphMapping(
    ctx: Cypher25Parser.VirtualGraphMappingContext
  ): Unit = unsupported()

  final override def exitPropertyTables(ctx: Cypher25Parser.PropertyTablesContext): Unit = unsupported()

  final override def exitNodeTables(ctx: Cypher25Parser.NodeTablesContext): Unit = unsupported()

  final override def exitNodeTableList(ctx: Cypher25Parser.NodeTableListContext): Unit = unsupported()

  final override def exitNodeTable(ctx: Cypher25Parser.NodeTableContext): Unit = unsupported()

  final override def exitQualifiedTableName(ctx: Cypher25Parser.QualifiedTableNameContext): Unit = unsupported()

  final override def exitTableKey(ctx: Cypher25Parser.TableKeyContext): Unit = unsupported()

  final override def exitColumnNameList(ctx: Cypher25Parser.ColumnNameListContext): Unit = unsupported()

  final override def exitColumnName(ctx: Cypher25Parser.ColumnNameContext): Unit = unsupported()

  final override def exitLabelAndPropertiesList(
    ctx: Cypher25Parser.LabelAndPropertiesListContext
  ): Unit = unsupported()

  final override def exitLabelAndProperties(ctx: Cypher25Parser.LabelAndPropertiesContext): Unit = unsupported()

  final override def exitTableLabel(ctx: Cypher25Parser.TableLabelContext): Unit = unsupported()

  final override def exitTableProperties(ctx: Cypher25Parser.TablePropertiesContext): Unit = unsupported()

  final override def exitPropertiesAre(ctx: Cypher25Parser.PropertiesAreContext): Unit = unsupported()

  final override def exitDerivedPropertyList(ctx: Cypher25Parser.DerivedPropertyListContext): Unit = unsupported()

  final override def exitDerivedProperty(ctx: Cypher25Parser.DerivedPropertyContext): Unit = unsupported()

  final override def exitEdgeTables(ctx: Cypher25Parser.EdgeTablesContext): Unit = unsupported()

  final override def exitEdgeTableList(ctx: Cypher25Parser.EdgeTableListContext): Unit = unsupported()

  final override def exitEdgeTable(ctx: Cypher25Parser.EdgeTableContext): Unit = unsupported()

  final override def exitSourceKey(ctx: Cypher25Parser.SourceKeyContext): Unit = unsupported()

  final override def exitDestinationKey(ctx: Cypher25Parser.DestinationKeyContext): Unit = unsupported()

  final override def exitTableReference(ctx: Cypher25Parser.TableReferenceContext): Unit = unsupported()

  final override def exitNodeSynonym(ctx: Cypher25Parser.NodeSynonymContext): Unit = unsupported()

  final override def exitEdgeSynonym(ctx: Cypher25Parser.EdgeSynonymContext): Unit = unsupported()
}
