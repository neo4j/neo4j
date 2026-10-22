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

import org.neo4j.cypher.internal.CypherVersion
import org.neo4j.cypher.internal.ast.CreateVirtualGraphDatabase
import org.neo4j.cypher.internal.ast.DatabaseName
import org.neo4j.cypher.internal.ast.NoOptions
import org.neo4j.cypher.internal.ast.NoWait
import org.neo4j.cypher.internal.ast.Options
import org.neo4j.cypher.internal.ast.VirtualGraph
import org.neo4j.cypher.internal.ast.WaitUntilComplete
import org.neo4j.cypher.internal.expressions.Expression
import org.neo4j.cypher.internal.expressions.LabelOrRelTypeName
import org.neo4j.cypher.internal.expressions.Literal
import org.neo4j.cypher.internal.expressions.Parameter
import org.neo4j.cypher.internal.expressions.PropertyKeyName
import org.neo4j.cypher.internal.expressions.SensitiveStringLiteral
import org.neo4j.cypher.internal.expressions.StringLiteral
import org.neo4j.cypher.internal.parser.ast.util.Util.astOpt
import org.neo4j.cypher.internal.parser.ast.util.Util.astSeq
import org.neo4j.cypher.internal.parser.ast.util.Util.ifExistsDo
import org.neo4j.cypher.internal.parser.ast.util.Util.pos
import org.neo4j.cypher.internal.parser.v25.Cypher25Parser
import org.neo4j.cypher.internal.parser.v25.Cypher25Parser.CreateCommandContext
import org.neo4j.cypher.internal.parser.v25.Cypher25ParserListener
import org.neo4j.cypher.internal.util.InputPosition
import org.neo4j.cypher.internal.util.Rewritable.RewritableAny
import org.neo4j.cypher.internal.util.Rewriter
import org.neo4j.cypher.internal.util.bottomUp

/**
 * Builds the AST for the virtual graph syntax.
 */
trait VirtualGraphBuilder extends Cypher25ParserListener {

  final override def exitCreateVirtualGraphDatabase(
    ctx: Cypher25Parser.CreateVirtualGraphDatabaseContext
  ): Unit = {
    val parent = ctx.getParent.asInstanceOf[CreateCommandContext]
    ctx.ast = CreateVirtualGraphDatabase(
      ctx.symbolicAliasNameOrParameter().ast[DatabaseName](),
      ifExistsDo(parent.REPLACE() != null, ctx.EXISTS() != null),
      astOpt[Options](ctx.commandOptions(), NoOptions),
      astOpt[WaitUntilComplete](ctx.waitClause(), NoWait()(InputPosition.NONE)),
      astOpt[CypherVersion](ctx.defaultLanguageSpecification()),
      ctx.virtualGraphSpecification().ast[VirtualGraph.Specification]()
    )(pos(parent))
  }

  final override def exitVirtualGraphSpecification(ctx: Cypher25Parser.VirtualGraphSpecificationContext): Unit = {
    ctx.ast = VirtualGraph.Specification(
      ctx.setVirtualGraphDatasource().ast[Expression](),
      ctx.setVirtualGraphSecret().ast[Expression](),
      ctx.setVirtualGraphMapping().ast[Expression]()
    )(pos(ctx))
  }

  final override def exitSetVirtualGraphDatasource(
    ctx: Cypher25Parser.SetVirtualGraphDatasourceContext
  ): Unit = ctx.ast = ctx.virtualGraphDatasource().ast[Expression]()

  final override def exitSetVirtualGraphSecret(
    ctx: Cypher25Parser.SetVirtualGraphSecretContext
  ): Unit = ctx.ast = ctx.virtualGraphSecret().ast[Expression]()

  final override def exitSetVirtualGraphMapping(
    ctx: Cypher25Parser.SetVirtualGraphMappingContext
  ): Unit = ctx.ast = ctx.virtualGraphMapping().ast[Expression]()

  final override def exitAlterVirtualGraph(ctx: Cypher25Parser.AlterVirtualGraphContext): Unit =
    throw new UnsupportedOperationException("Virtual graph ALTER is not implemented")

  final override def exitVirtualGraphDatasource(
    ctx: Cypher25Parser.VirtualGraphDatasourceContext
  ): Unit = ctx.ast = ctx.mapOrParameter().ast[Expression]()

  final override def exitVirtualGraphSecret(
    ctx: Cypher25Parser.VirtualGraphSecretContext
  ): Unit = ctx.ast = ctx.mapOrParameter().ast[Expression]().endoRewrite(VirtualGraphBuilder.makeSensitive)

  final override def exitVirtualGraphMapping(
    ctx: Cypher25Parser.VirtualGraphMappingContext
  ): Unit = {
    ctx.ast =
      if (ctx.propertyTables() != null) ctx.propertyTables().ast[Expression]()
      else ctx.mapOrParameter().ast[Expression]()
  }

  final override def exitPropertyTables(ctx: Cypher25Parser.PropertyTablesContext): Unit = {
    ctx.ast = VirtualGraph.StructuredMapping(
      ctx.nodeTables().ast[Seq[VirtualGraph.NodeTable]](),
      astOpt[Seq[VirtualGraph.EdgeTable]](ctx.edgeTables(), Seq.empty)
    )(pos(ctx))
  }

  final override def exitNodeTables(ctx: Cypher25Parser.NodeTablesContext): Unit = {
    ctx.ast = ctx.nodeTableList().ast[Seq[VirtualGraph.NodeTable]]()
  }

  final override def exitNodeTableList(ctx: Cypher25Parser.NodeTableListContext): Unit = {
    ctx.ast = astSeq[VirtualGraph.NodeTable](ctx.nodeTable())
  }

  final override def exitNodeTable(ctx: Cypher25Parser.NodeTableContext): Unit = {
    ctx.ast = VirtualGraph.NodeTable(
      ctx.qualifiedTableName().ast[VirtualGraph.QualifiedTableName](),
      astOpt[String](ctx.symbolicNameString()),
      astOpt[VirtualGraph.TableKey](ctx.tableKey()),
      tableDefinition(ctx.labelAndPropertiesList(), ctx.tableProperties())
    )
  }

  final override def exitQualifiedTableName(ctx: Cypher25Parser.QualifiedTableNameContext): Unit = {
    ctx.ast = VirtualGraph.QualifiedTableName(astSeq[String](ctx.symbolicNameString()))
  }

  final override def exitTableKey(ctx: Cypher25Parser.TableKeyContext): Unit = {
    ctx.ast = VirtualGraph.TableKey(ctx.columnNameList().ast[Seq[VirtualGraph.ColumnName]]())
  }

  final override def exitColumnNameList(ctx: Cypher25Parser.ColumnNameListContext): Unit = {
    ctx.ast = astSeq[VirtualGraph.ColumnName](ctx.columnName())
  }

  final override def exitColumnName(ctx: Cypher25Parser.ColumnNameContext): Unit = {
    ctx.ast = VirtualGraph.ColumnName(ctx.symbolicNameString().ast[String]())
  }

  final override def exitLabelAndPropertiesList(
    ctx: Cypher25Parser.LabelAndPropertiesListContext
  ): Unit = {
    ctx.ast = astSeq[VirtualGraph.LabelAndProperties](ctx.labelAndProperties())
  }

  final override def exitLabelAndProperties(ctx: Cypher25Parser.LabelAndPropertiesContext): Unit = {
    ctx.ast = VirtualGraph.LabelAndProperties(
      ctx.tableLabel().ast[VirtualGraph.TableLabel](),
      astOpt[VirtualGraph.TableProperties](ctx.tableProperties())
    )
  }

  final override def exitTableLabel(ctx: Cypher25Parser.TableLabelContext): Unit = {
    ctx.ast =
      if (ctx.DEFAULT() != null) VirtualGraph.DefaultLabel
      else VirtualGraph.NamedLabel(
        LabelOrRelTypeName(ctx.symbolicNameString().ast[String]())(pos(ctx.symbolicNameString()))
      )
  }

  final override def exitTableProperties(ctx: Cypher25Parser.TablePropertiesContext): Unit = {
    ctx.ast =
      if (ctx.NO() != null) VirtualGraph.NoProperties
      else if (ctx.propertiesAre() != null) ctx.propertiesAre().ast[VirtualGraph.TableProperties]()
      else ctx.derivedPropertyList().ast[VirtualGraph.TableProperties]()
  }

  final override def exitPropertiesAre(ctx: Cypher25Parser.PropertiesAreContext): Unit = {
    ctx.ast = VirtualGraph.AllColumns(astOpt[Seq[VirtualGraph.ColumnName]](ctx.columnNameList(), Seq.empty))
  }

  final override def exitDerivedPropertyList(ctx: Cypher25Parser.DerivedPropertyListContext): Unit = {
    ctx.ast = VirtualGraph.DerivedProperties(astSeq[VirtualGraph.DerivedProperty](ctx.derivedProperty()))
  }

  final override def exitDerivedProperty(ctx: Cypher25Parser.DerivedPropertyContext): Unit = {
    val alias = ctx.symbolicNameString()
    ctx.ast = VirtualGraph.DerivedProperty(
      ctx.columnName().ast[VirtualGraph.ColumnName](),
      if (alias != null) Some(PropertyKeyName(alias.ast[String]())(pos(alias))) else None
    )
  }

  final override def exitEdgeTables(ctx: Cypher25Parser.EdgeTablesContext): Unit = {
    ctx.ast = ctx.edgeTableList().ast[Seq[VirtualGraph.EdgeTable]]()
  }

  final override def exitEdgeTableList(ctx: Cypher25Parser.EdgeTableListContext): Unit = {
    ctx.ast = astSeq[VirtualGraph.EdgeTable](ctx.edgeTable())
  }

  final override def exitEdgeTable(ctx: Cypher25Parser.EdgeTableContext): Unit = {
    ctx.ast = VirtualGraph.EdgeTable(
      ctx.qualifiedTableName().ast[VirtualGraph.QualifiedTableName](),
      astOpt[String](ctx.symbolicNameString()),
      astOpt[VirtualGraph.TableKey](ctx.tableKey()),
      ctx.sourceKey().ast[VirtualGraph.KeyReference](),
      ctx.destinationKey().ast[VirtualGraph.KeyReference](),
      tableDefinition(ctx.labelAndPropertiesList(), ctx.tableProperties())
    )
  }

  final override def exitSourceKey(ctx: Cypher25Parser.SourceKeyContext): Unit =
    ctx.ast = keyReference(ctx.columnNameList(0), ctx.columnNameList(1), ctx.tableReference())

  final override def exitDestinationKey(ctx: Cypher25Parser.DestinationKeyContext): Unit =
    ctx.ast = keyReference(ctx.columnNameList(0), ctx.columnNameList(1), ctx.tableReference())

  private def keyReference(
    keyColumns: Cypher25Parser.ColumnNameListContext,
    referencedColumns: Cypher25Parser.ColumnNameListContext,
    tableReference: Cypher25Parser.TableReferenceContext
  ): VirtualGraph.KeyReference =
    VirtualGraph.KeyReference(
      keyBindings(keyColumns, astOpt[Seq[VirtualGraph.ColumnName]](referencedColumns)),
      tableReference.ast[VirtualGraph.QualifiedTableName]()
    )

  final override def exitTableReference(ctx: Cypher25Parser.TableReferenceContext): Unit = {
    ctx.ast = ctx.qualifiedTableName().ast[VirtualGraph.QualifiedTableName]()
  }

  final override def exitNodeSynonym(ctx: Cypher25Parser.NodeSynonymContext): Unit = {}

  final override def exitEdgeSynonym(ctx: Cypher25Parser.EdgeSynonymContext): Unit = {}

  private def keyBindings(
    columnNameList: Cypher25Parser.ColumnNameListContext,
    referencedColumns: Option[Seq[VirtualGraph.ColumnName]]
  ): Seq[VirtualGraph.KeyBinding] = {
    val columns = columnNameList.ast[Seq[VirtualGraph.ColumnName]]()
    referencedColumns match {
      case Some(referenced) =>
        // zip is safe, lengths are checked in Cypher25SyntaxChecker.checkKeyReference
        columns.zip(referenced).map { case (column, referencedColumn) =>
          VirtualGraph.KeyBinding(column, Some(referencedColumn))
        }
      case None => columns.map(column => VirtualGraph.KeyBinding(column, None))
    }
  }

  private def tableDefinition(
    labelAndPropertiesList: Cypher25Parser.LabelAndPropertiesListContext,
    tableProperties: Cypher25Parser.TablePropertiesContext
  ): Seq[VirtualGraph.LabelAndProperties] =
    if (labelAndPropertiesList != null) labelAndPropertiesList.ast[Seq[VirtualGraph.LabelAndProperties]]()
    else if (tableProperties != null)
      Seq(VirtualGraph.LabelAndProperties(
        VirtualGraph.DefaultLabel,
        Some(tableProperties.ast[VirtualGraph.TableProperties]())
      ))
    else Seq.empty
}

object VirtualGraphBuilder {

  private def makeSensitive: Rewriter = bottomUp(Rewriter.lift {
    case stringLiteral: StringLiteral => SensitiveStringLiteral.from(stringLiteral)
    case literal: Literal             => literal.asSensitiveLiteral
    case parameter: Parameter         => Parameter.asSensitiveParameter(parameter)
  })
}
