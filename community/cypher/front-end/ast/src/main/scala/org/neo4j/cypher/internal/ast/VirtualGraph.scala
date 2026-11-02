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

import org.neo4j.cypher.internal.expressions.Expression
import org.neo4j.cypher.internal.expressions.LabelOrRelTypeName
import org.neo4j.cypher.internal.expressions.PropertyKeyName
import org.neo4j.cypher.internal.util.ASTNode
import org.neo4j.cypher.internal.util.InputPosition

object VirtualGraph {

  /**
   * A virtual graph database specification.
   *
   * @param datasource datasource expression, needs to evaluate to a map
   * @param secretName name of the secret to use, needs to evaluate to a string
   * @param mapping mapping expression, needs to evaluate to a map
   * @param position position
   */
  final case class Specification(
    datasource: Expression,
    secretName: Expression,
    mapping: Expression
  )(override val position: InputPosition) extends ASTNode

  /**
   * A structured virtual graph mapping, i.e. a mapping expressed with NODE TABLES/EDGE TABLES.
   * Evaluates to a map.
   *
   * @param nodeTables node table mappings
   * @param edgeTables edge table mappings
   * @param position position
   */
  // NODE TABLES (node table, ...) [EDGE TABLES (edge table, ...)]
  final case class StructuredMapping(
    nodeTables: Seq[NodeTable],
    edgeTables: Seq[EdgeTable]
  )(override val position: InputPosition) extends Expression {

    override def isConstantForQuery: Boolean = true
  }

  // NODE TABLES (table [AS alias] [KEY (column, ...)] {LABEL ... | DEFAULT LABEL ...}, ...)
  final case class NodeTable(
    table: QualifiedTableName,
    alias: Option[String],
    key: Option[TableKey],
    labels: Seq[LabelAndProperties]
  )

  // EDGE TABLES (
  //   table [AS alias] [KEY (column, ...)]
  //   SOURCE KEY (column, ...) REFERENCES table [(column, ...)]
  //   DESTINATION KEY (column, ...) REFERENCES table [(column, ...)]
  //   {LABEL ... | DEFAULT LABEL ...}, ...
  // )
  final case class EdgeTable(
    table: QualifiedTableName,
    alias: Option[String],
    key: Option[TableKey],
    sourceKey: KeyReference,
    destinationKey: KeyReference,
    labels: Seq[LabelAndProperties]
  )

  // KEY (column, ...)
  final case class TableKey(columns: Seq[ColumnName])

  sealed trait TableProperties
  // NO PROPERTIES
  case object NoProperties extends TableProperties
  // PROPERTIES ARE ALL COLUMNS [EXCEPT (column, ...)]
  final case class AllColumns(excludedColumns: Seq[ColumnName]) extends TableProperties
  // PROPERTIES (column [AS property], ...)
  final case class DerivedProperties(properties: Seq[DerivedProperty]) extends TableProperties

  // column [AS property]
  final case class DerivedProperty(column: ColumnName, alias: Option[PropertyKeyName])
  // LABEL label [properties] | DEFAULT LABEL [properties]
  final case class LabelAndProperties(label: TableLabel, properties: Option[TableProperties])

  // The label of a node/edge table.
  sealed trait TableLabel
  // LABEL label
  final case class NamedLabel(name: LabelOrRelTypeName) extends TableLabel
  // DEFAULT LABEL
  case object DefaultLabel extends TableLabel

  // KEY (column, ...) REFERENCES table [(column, ...)]
  final case class KeyReference(
    columns: Seq[KeyBinding],
    references: QualifiedTableName
  )

  final case class KeyBinding(
    relationshipColumn: ColumnName,
    nodeColumn: Option[ColumnName]
  )

  final case class QualifiedTableName(parts: Seq[String])
  final case class ColumnName(name: String)
}
