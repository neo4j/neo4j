/*
 * Copyright (c) "Neo4j"
 * Neo4j Sweden AB [https://neo4j.com]
 *
 * This file is part of Neo4j.
 *
 * Neo4j is free software: you can redistribute it and/or modify
 * it under the terms of the GNU General Public License as published by
 * the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU General Public License for more details.
 *
 * You should have received a copy of the GNU General Public License
 * along with this program.  If not, see <https://www.gnu.org/licenses/>.
 */
package org.neo4j.cypher.internal.logical.plans

import org.neo4j.common.EntityType
import org.neo4j.cypher.internal.ast.GraphReference
import org.neo4j.cypher.internal.ast.SubqueryCall.InTransactionsDisjointByParameters
import org.neo4j.cypher.internal.expressions.ASTCachedPropertyWithValue
import org.neo4j.cypher.internal.expressions.AllReduceAccumulator
import org.neo4j.cypher.internal.expressions.Ands
import org.neo4j.cypher.internal.expressions.CachedProperty
import org.neo4j.cypher.internal.expressions.Equals
import org.neo4j.cypher.internal.expressions.Expression
import org.neo4j.cypher.internal.expressions.LabelName
import org.neo4j.cypher.internal.expressions.LabelToken
import org.neo4j.cypher.internal.expressions.LogicalProperty
import org.neo4j.cypher.internal.expressions.LogicalVariable
import org.neo4j.cypher.internal.expressions.Parameter
import org.neo4j.cypher.internal.expressions.PropertyKeyName
import org.neo4j.cypher.internal.expressions.PropertyKeyToken
import org.neo4j.cypher.internal.expressions.RelTypeName
import org.neo4j.cypher.internal.expressions.RelationshipTypeToken
import org.neo4j.cypher.internal.expressions.SemanticDirection
import org.neo4j.cypher.internal.expressions.Variable
import org.neo4j.cypher.internal.expressions.VariableGrouping
import org.neo4j.cypher.internal.frontend.phases.ResolvedNonLocalCall
import org.neo4j.cypher.internal.ir.CSVFormat
import org.neo4j.cypher.internal.ir.CreateCommand
import org.neo4j.cypher.internal.ir.CreateNode
import org.neo4j.cypher.internal.ir.CreateRelationship
import org.neo4j.cypher.internal.ir.EagernessReason
import org.neo4j.cypher.internal.ir.PatternLength
import org.neo4j.cypher.internal.ir.SelectivePathPattern.PathCount
import org.neo4j.cypher.internal.ir.SetMutatingPattern
import org.neo4j.cypher.internal.ir.ShortestRelationshipPattern
import org.neo4j.cypher.internal.ir.SimpleMutatingPattern
import org.neo4j.cypher.internal.ir.SinglePlannerQuery
import org.neo4j.cypher.internal.ir.VarPatternLength
import org.neo4j.cypher.internal.logical.plans.Expand.ExpandAll
import org.neo4j.cypher.internal.logical.plans.Expand.ExpandInto
import org.neo4j.cypher.internal.logical.plans.Expand.ExpansionMode
import org.neo4j.cypher.internal.logical.plans.Expand.VariablePredicate
import org.neo4j.cypher.internal.logical.plans.FindShortestPaths.SameNodeMode
import org.neo4j.cypher.internal.logical.plans.LogicalPlan.VERBOSE_TO_STRING
import org.neo4j.cypher.internal.logical.plans.LogicalPlan.safeGet
import org.neo4j.cypher.internal.logical.plans.Prober.FlowProbe
import org.neo4j.cypher.internal.logical.plans.Prober.Probe
import org.neo4j.cypher.internal.logical.plans.StatefulShortestPath.LengthBounds
import org.neo4j.cypher.internal.logical.plans.StatefulShortestPath.Mapping
import org.neo4j.cypher.internal.logical.plans.TraversalPathMode.Trail
import org.neo4j.cypher.internal.macros.AssertMacros3
import org.neo4j.cypher.internal.util.CancellationChecker
import org.neo4j.cypher.internal.util.Foldable
import org.neo4j.cypher.internal.util.Foldable.TraverseChildren
import org.neo4j.cypher.internal.util.InputPosition
import org.neo4j.cypher.internal.util.Repetition
import org.neo4j.cypher.internal.util.Rewritable
import org.neo4j.cypher.internal.util.Rewritable.IteratorEq
import org.neo4j.cypher.internal.util.attribution.Id
import org.neo4j.cypher.internal.util.attribution.IdGen
import org.neo4j.cypher.internal.util.attribution.Identifiable
import org.neo4j.cypher.internal.util.attribution.SameId
import org.neo4j.cypher.internal.util.collection.immutable.ListSet
import org.neo4j.exceptions.InternalException
import org.neo4j.exceptions.ShortestPathCommonEndNodesForbiddenException.shortestPathCommonEndNodes
import org.neo4j.graphdb.schema.IndexType
import org.neo4j.util.Preconditions

import java.lang.reflect.Method

import scala.annotation.tailrec
import scala.collection.mutable
import scala.util.hashing.MurmurHash3

// -------
// HELPERS
// -------

case object Flattener extends LogicalPlans.Mapper[Seq[LogicalPlan]] {
  override def onLeaf(plan: LogicalPlan): Seq[LogicalPlan] = Seq(plan)

  override def onOneChildPlan(plan: LogicalPlan, source: Seq[LogicalPlan]): Seq[LogicalPlan] = plan +: source

  override def onTwoChildPlan(plan: LogicalPlan, lhs: Seq[LogicalPlan], rhs: Seq[LogicalPlan]): Seq[LogicalPlan] =
    (plan +: lhs) ++ rhs

  def create(plan: LogicalPlan, cancellationChecker: CancellationChecker): Seq[LogicalPlan] =
    LogicalPlans.map(plan, this)(cancellationChecker)
}

sealed trait IndexUsage {
  def identifier: LogicalVariable
}

final case class SchemaLabelIndexUsage(
  identifier: LogicalVariable,
  labels: Seq[LabelToken],
  propertyTokens: Seq[PropertyKeyToken]
) extends IndexUsage

final case class SchemaRelationshipIndexUsage(
  identifier: LogicalVariable,
  relTypes: Seq[RelationshipTypeToken],
  propertyTokens: Seq[PropertyKeyToken]
) extends IndexUsage

final case class SchemaSemanticNodeIndexUsage(
  identifier: LogicalVariable,
  labels: Seq[LabelToken],
  propertyTokens: Seq[PropertyKeyToken]
) extends IndexUsage

final case class SchemaSemanticRelationshipIndexUsage(
  identifier: LogicalVariable,
  labels: Seq[RelationshipTypeToken],
  propertyTokens: Seq[PropertyKeyToken]
) extends IndexUsage

final case class SchemaIndexLookupUsage(identifier: LogicalVariable, entityType: EntityType) extends IndexUsage

trait IndexSeekNames {
  def PLAN_DESCRIPTION_INDEX_SCAN_NAME: String
  def PLAN_DESCRIPTION_INDEX_SEEK_NAME: String
  def PLAN_DESCRIPTION_INDEX_SEEK_RANGE_NAME: String
  def PLAN_DESCRIPTION_UNIQUE_INDEX_SEEK_NAME: String
  def PLAN_DESCRIPTION_UNIQUE_INDEX_SEEK_RANGE_NAME: String
  def PLAN_DESCRIPTION_UNIQUE_LOCKING_INDEX_SEEK_NAME: String
}

// ---------------------------------
// LOGICAL_PLAN AND ABSTRACT CLASSES
// ---------------------------------

object LogicalPlan {
  val LOWEST_TX_LAYER = 0
  val VERBOSE_TO_STRING = false

  def safeGet(maybe: Option[LogicalVariable]): LogicalVariable =
    maybe.getOrElse(
      throw InternalException.internalError(
        this.getClass.getSimpleName,
        "Variable was removed too early."
      )
    )
}

/**
 * A LogicalPlan is an algebraic query, which is represented by a query tree whose leaves are database relations and
 * non-leaf nodes are algebraic operators like selections, projections, and joins. An intermediate node indicates the
 * application of the corresponding operator on the relations generated by its children, the result of which is then sent
 * further up. Thus, the edges of a tree represent data flow from bottom to top, i.e., from the leaves, which correspond
 * to data in the database, to the root, which is the final operator producing the query answer.
 */
sealed abstract class LogicalPlan(idGen: IdGen)
    extends Product
    with Foldable
    with Rewritable
    with Identifiable {

  self =>

  def lhs: Option[LogicalPlan]
  def rhs: Option[LogicalPlan]

  /**
   * Symbols available after the current plan, regardless of whether this is a top-level query, or a sub-query on RHS of an Apply.
   */
  def localAvailableSymbols: Set[LogicalVariable]

  /**
   * Symbols available after the current plan, including arguments coming from LHS of an Apply.
   */
  final def availableSymbols: Set[LogicalVariable] = {
    val importedSymbols = leftmostLeaf match {
      case lp: LogicalLeafPlan => lp.argumentIds
      case _                   => Set.empty
    }
    localAvailableSymbols ++ importedSymbols
  }

  val distinctness: Distinctness

  override val id: Id = idGen.id()

  override val hashCode: Int = MurmurHash3.productHash(self)

  override def equals(obj: scala.Any): Boolean = {
    if (!obj.isInstanceOf[LogicalPlan]) false
    else {
      val otherPlan = obj.asInstanceOf[LogicalPlan]
      if (this.eq(otherPlan)) return true
      if (this.getClass != otherPlan.getClass) return false
      val stack = new mutable.Stack[(Iterator[Any], Iterator[Any])]()
      var p1 = this.productIterator
      var p2 = otherPlan.productIterator
      while (p1.hasNext && p2.hasNext) {
        val continue =
          (p1.next(), p2.next()) match {
            case (lp1: LogicalPlan, lp2: LogicalPlan) =>
              if (lp1.getClass != lp2.getClass) {
                false
              } else {
                stack.push((p1, p2))
                p1 = lp1.productIterator
                p2 = lp2.productIterator
                true
              }
            case (_: LogicalPlan, _) => false
            case (_, _: LogicalPlan) => false
            case (a1, a2)            => a1 == a2
          }

        if (!continue) return false
        while (!p1.hasNext && !p2.hasNext && stack.nonEmpty) {
          val (p1New, p2New) = stack.pop()
          p1 = p1New
          p2 = p2New
        }
      }
      p1.isEmpty && p2.isEmpty
    }
  }

  def leaves: Seq[LogicalPlan] = this.folder.treeFold(Seq.empty[LogicalPlan]) {
    case plan: LogicalPlan if plan.lhs.isEmpty && plan.rhs.isEmpty => acc => TraverseChildren(acc :+ plan)
  }

  @tailrec
  final def leftmostLeaf: LogicalPlan = lhs match {
    case Some(plan) => plan.leftmostLeaf
    case None       => this
  }

  def copyPlanWithIdGen(idGen: IdGen): LogicalPlan = {
    try {
      val arguments = this.treeChildren.toList :+ idGen
      copyConstructor.invoke(this, arguments: _*).asInstanceOf[this.type]
    } catch {
      case e: IllegalArgumentException if e.getMessage.startsWith("wrong number of arguments") =>
        throw InternalException.internalError(
          this.getClass.getSimpleName,
          "Logical plans need to be case classes, and have the IdGen in a separate constructor",
          e
        )
    }
  }

  lazy val copyConstructor: Method = this.getClass.getMethods.find(_.getName == "copy").get

  def dup(children: Seq[AnyRef]): this.type =
    if (children.iterator eqElements this.treeChildren) {
      this
    } else {
      val constructor = this.copyConstructor
      val params = constructor.getParameterTypes
      val args = children.toIndexedSeq
      val resultingPlan =
        if (
          params.length == args.length + 1
          && params.last.isAssignableFrom(classOf[IdGen])
        )
          constructor.invoke(this, args :+ SameId(this.id): _*).asInstanceOf[this.type]
        else if (
          (params.length == args.length + 2)
          && params(params.length - 2).isAssignableFrom(classOf[SinglePlannerQuery])
          && params(params.length - 1).isAssignableFrom(classOf[IdGen])
        )
          constructor.invoke(this, args :+ SameId(this.id): _*).asInstanceOf[this.type]
        else
          constructor.invoke(this, args: _*).asInstanceOf[this.type]
      resultingPlan.asInstanceOf[this.type]
    }

  def isLeaf: Boolean = lhs.isEmpty && rhs.isEmpty

  override def toString: String = {
    if (VERBOSE_TO_STRING) {
      verboseToString
    } else {
      LogicalPlanToPlanBuilderString(this)
    }
  }

  def verboseToString: String = {
    def planRepresentation(plan: LogicalPlan): String = {
      val children = plan.lhs.toIndexedSeq ++ plan.rhs.toIndexedSeq
      val nonChildFields = plan.productIterator.filterNot(children.contains).mkString(", ")
      val prodPrefix = plan.productPrefix
      s"$prodPrefix($nonChildFields)"
    }

    LogicalPlanTreeRenderer.render(this, "| ", planRepresentation)
  }

  def satisfiesExpressionDependencies(e: Expression): Boolean =
    e.dependencies.forall(availableSymbols.contains)

  def debugId: String = f"0x$hashCode%08x"

  def flatten(cancellationChecker: CancellationChecker): Seq[LogicalPlan] = Flattener.create(this, cancellationChecker)

  /**
   * @return `true` if this plan can perform updates.
   *         Recurses into child plans.
   */
  def readOnly: Boolean = !this.folder.treeExists {
    case p: LogicalPlan => p.isUpdatingPlan
  }

  /**
   * @return `true` if this plan can perform updates.
   *         Does not recurse into child plans.
   */
  def isUpdatingPlan: Boolean = this match {
    case _: UpdatingPlan => true
    case procedureCall: ProcedureCall =>
      !procedureCall.call.containsNoUpdates
    case _ => false
  }

  def indexUsage(): Seq[IndexUsage] = {
    this.folder.fold(Seq.empty[IndexUsage]) {
      case MultiNodeIndexSeek(indexPlans) =>
        acc => acc ++ indexPlans.flatMap(_.indexUsage())
      case NodeByLabelScan(idName, _, _, _) =>
        acc => acc :+ SchemaIndexLookupUsage(idName, EntityType.NODE)
      case PartitionedNodeByLabelScan(idName, _, _) =>
        acc => acc :+ SchemaIndexLookupUsage(idName, EntityType.NODE)
      case DirectedRelationshipTypeScan(Some(idName), _, _, _, _, _) =>
        acc => acc :+ SchemaIndexLookupUsage(idName, EntityType.RELATIONSHIP)
      case UndirectedRelationshipTypeScan(Some(idName), _, _, _, _, _) =>
        acc => acc :+ SchemaIndexLookupUsage(idName, EntityType.RELATIONSHIP)
      case PartitionedDirectedRelationshipTypeScan(Some(idName), _, _, _, _) =>
        acc => acc :+ SchemaIndexLookupUsage(idName, EntityType.RELATIONSHIP)
      case PartitionedUndirectedRelationshipTypeScan(Some(idName), _, _, _, _) =>
        acc => acc :+ SchemaIndexLookupUsage(idName, EntityType.RELATIONSHIP)
      case NodeVectorIndexSearch(idName, entityTypes, properties, _, _, _, _, _, _, _) =>
        acc => acc :+ SchemaSemanticNodeIndexUsage(idName, entityTypes, properties.map(_.propertyKeyToken))
      case UndirectedRelationshipVectorIndexSearch(maybeIdName, _, _, entityTypes, properties, _, _, _, _, _, _, _) =>
        acc =>
          acc :+ SchemaSemanticRelationshipIndexUsage(
            maybeIdName.getOrElse(Variable("UNKNOWN")(InputPosition.NONE, isIsolated = false)),
            entityTypes,
            properties.map(_.propertyKeyToken)
          )
      case DirectedRelationshipVectorIndexSearch(maybeIdName, _, _, entityTypes, properties, _, _, _, _, _, _, _) =>
        acc =>
          acc :+ SchemaSemanticRelationshipIndexUsage(
            maybeIdName.getOrElse(Variable("UNKNOWN")(InputPosition.NONE, isIsolated = false)),
            entityTypes,
            properties.map(_.propertyKeyToken)
          )
      case NodeFulltextIndexSearch(idName, entityTypes, properties, _, _, _, _, _, _, _, _) =>
        acc => acc :+ SchemaSemanticNodeIndexUsage(idName, entityTypes, properties.map(_.propertyKeyToken))
      case UndirectedRelationshipFulltextIndexSearch(
          maybeIdName,
          _,
          _,
          entityTypes,
          properties,
          _,
          _,
          _,
          _,
          _,
          _,
          _,
          _
        ) =>
        acc =>
          acc :+ SchemaSemanticRelationshipIndexUsage(
            maybeIdName.getOrElse(Variable("UNKNOWN")(InputPosition.NONE, isIsolated = false)),
            entityTypes,
            properties.map(_.propertyKeyToken)
          )
      case DirectedRelationshipFulltextIndexSearch(
          maybeIdName,
          _,
          _,
          entityTypes,
          properties,
          _,
          _,
          _,
          _,
          _,
          _,
          _,
          _
        ) =>
        acc =>
          acc :+ SchemaSemanticRelationshipIndexUsage(
            maybeIdName.getOrElse(Variable("UNKNOWN")(InputPosition.NONE, isIsolated = false)),
            entityTypes,
            properties.map(_.propertyKeyToken)
          )
      case relIndexScan: RelationshipIndexLeafPlan if relIndexScan.idName.isDefined =>
        acc =>
          acc :+
            SchemaRelationshipIndexUsage(
              relIndexScan.idName.get,
              relIndexScan.typeTokens,
              relIndexScan.properties.map(_.propertyKeyToken)
            )
      case nodeIndexPlan: NodeIndexLeafPlan =>
        acc =>
          acc :+
            SchemaLabelIndexUsage(
              nodeIndexPlan.idName,
              nodeIndexPlan.labels,
              nodeIndexPlan.properties.map(_.propertyKeyToken)
            )
    }
  }
}

// Marker interface for all plans that aggregate inputs.
sealed trait AggregatingPlan extends LogicalPlan {
  def groupingExpressions: Map[LogicalVariable, Expression]
  def aggregationExpressions: Map[LogicalVariable, Expression]
  def orderToLeverage: Seq[Expression]

  /**
   * Adds grouping expressions to this plan.
   * If the plan already has grouping expressions with the same keys, they are overridden.
   */
  def addGroupingExpressions(newGroupingExpressions: Map[LogicalVariable, Expression]): AggregatingPlan

  def withNewExpressions(
    newGroupingExpressions: Map[LogicalVariable, Expression],
    newAggregationExpressions: Map[LogicalVariable, Expression] = Map.empty[LogicalVariable, Expression],
    newOrderToLeverage: Seq[Expression] = Seq.empty[Expression]
  )(idGen: IdGen): AggregatingPlan
}

/**
 * Marker interface for all plans that performs updates.
 * IMPORTANT NOTE:
 * This does not include write procedure calls.
 * So, to exhaustively check for all plans that can perform updates,
 * you have to include [[ProcedureCall]] if `!procedureCall.call.containsNoUpdates`.
 *
 * [[LogicalPlan.isUpdatingPlan]] does that check for you if needed.
 */
sealed trait UpdatingPlan extends LogicalPlan

sealed trait UpdatingUnaryPlan extends LogicalUnaryPlan with UpdatingPlan {
  override def withLhs(source: LogicalPlan)(idGen: IdGen): UpdatingUnaryPlan
  final override val distinctness: Distinctness = source.distinctness
}

// Marker trait for relationship type scans
sealed trait RelationshipTypeScan {
  def idName: Option[LogicalVariable]
}

sealed abstract class LogicalBinaryPlan(idGen: IdGen) extends LogicalPlan(idGen) {
  final lazy val hasUpdatingRhs: Boolean = !right.readOnly
  final def lhs: Option[LogicalPlan] = Some(left)
  final def rhs: Option[LogicalPlan] = Some(right)

  def left: LogicalPlan
  def right: LogicalPlan

  /**
   * A copy of this plan with a new LHS
   */
  def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalBinaryPlan

  /**
   * A copy of this plan with a new LHS
   */
  def withRhs(newRHS: LogicalPlan)(idGen: IdGen): LogicalBinaryPlan
}

object LogicalUnaryPlan {

  def unapply(v: LogicalPlan): Option[LogicalPlan] = v match {
    case lup: LogicalUnaryPlan => Some(lup.source)
    case _                     => None
  }
}

sealed abstract class LogicalUnaryPlan(idGen: IdGen) extends LogicalPlan(idGen) {
  final def lhs: Option[LogicalPlan] = Some(source)
  final def rhs: Option[LogicalPlan] = None

  def source: LogicalPlan

  /**
   * A copy of this plan with a new LHS
   */
  def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalUnaryPlan
}

sealed abstract class LogicalLeafPlan(idGen: IdGen) extends LogicalPlan(idGen) {
  final def lhs: Option[LogicalPlan] = None
  final def rhs: Option[LogicalPlan] = None

  /**
   * Argument variables for this plan.
   *
   * Important! Liveness analysis depends on that these are correct, and can cause runtime failures if they are not.
   */
  def argumentIds: Set[LogicalVariable]

  def usedVariables: Set[LogicalVariable]

  def addArgumentIds(argsToAdd: Set[LogicalVariable]): LogicalLeafPlan
  def withoutArgumentIds(argsToExclude: Set[LogicalVariable]): LogicalLeafPlan
  def removeArgumentIds(): LogicalLeafPlan
}

sealed abstract class NodeLogicalLeafPlan(idGen: IdGen) extends LogicalLeafPlan(idGen) {
  def idName: LogicalVariable
  override val distinctness: Distinctness = DistinctColumns(idName)
}

sealed abstract class RelationshipLogicalLeafPlan(idGen: IdGen) extends LogicalLeafPlan(idGen) {
  def idName: Option[LogicalVariable]
  def leftNode: Option[LogicalVariable]
  def rightNode: Option[LogicalVariable]
  def directed: Boolean

  def updateVariables(
    idName: Option[LogicalVariable] = idName,
    leftNode: Option[LogicalVariable] = leftNode,
    rightNode: Option[LogicalVariable] = rightNode
  ): RelationshipLogicalLeafPlan

  override val distinctness: Distinctness = (directed, idName) match {
    case (true, Some(rel)) => DistinctColumns(rel)
    case _                 => NotDistinct
  }

  override val localAvailableSymbols: Set[LogicalVariable] = argumentIds ++ idName ++ leftNode ++ rightNode

}

sealed trait MultiEntityLogicalLeafPlan extends PhysicalPlanningPlan {
  def idNames: Set[LogicalVariable]
  def innerLogicalPlans: Seq[LogicalPlan]
}

sealed trait IndexedPropertyProvidingPlan {

  /**
   * All properties
   */
  def properties: Seq[IndexedProperty]

  /**
   * Indexed properties that will be retrieved from the index and cached in the row.
   */
  def cachedProperties: Seq[CachedProperty]

  /**
   * Create a copy of this plan, swapping out the properties
   */
  def withMappedProperties(f: IndexedProperty => IndexedProperty): IndexedPropertyProvidingPlan

  /**
   * Get a copy of this index plan where getting values is disabled
   */
  def copyWithoutGettingValues: IndexedPropertyProvidingPlan
}

sealed abstract class NodeIndexLeafPlan(idGen: IdGen) extends NodeLogicalLeafPlan(idGen)
    with IndexedPropertyProvidingPlan {
  def labels: Seq[LabelToken]

  override def cachedProperties: Seq[CachedProperty] = properties.flatMap(_.maybeCachedProperty(idName))

  override def withMappedProperties(f: IndexedProperty => IndexedProperty): NodeIndexLeafPlan

  override def copyWithoutGettingValues: NodeIndexLeafPlan

  /**
   * Index leaf plans usually provide distinct entities.
   * Unfortunately, the "duplicate and missing read" anomaly that can occur in concurrent workloads under
   * read-commited isolation level can lead to missing and duplicated entities being returned from an index.
   *
   * When MVCC is enabled, this can be reverted, since with the higher serializable isolation level
   * these anomalies cannot occur anymore.
   */
  override val distinctness: Distinctness = NotDistinct

  def indexType: IndexType

  def indexOrder: IndexOrder
}

sealed abstract class NodeIndexSingleLabelLeafPlan(idGen: IdGen) extends NodeIndexLeafPlan(idGen) {
  def label: LabelToken
  override def labels: Seq[LabelToken] = Seq(label)
}

sealed abstract class RelationshipIndexLeafPlan(idGen: IdGen) extends RelationshipLogicalLeafPlan(idGen)
    with IndexedPropertyProvidingPlan {
  def typeTokens: Seq[RelationshipTypeToken]

  override def cachedProperties: Seq[CachedProperty] = idName match {
    case Some(rel) => properties.flatMap(_.maybeCachedProperty(rel))
    case _         => Seq.empty
  }

  override def withMappedProperties(f: IndexedProperty => IndexedProperty): RelationshipIndexLeafPlan

  override def copyWithoutGettingValues: RelationshipIndexLeafPlan

  /**
   * Index leaf plans usually provide distinct entities.
   * Unfortunately, the "duplicate and missing read" anomaly that can occur in concurrent workloads under
   * read-commited isolation level can lead to missing and duplicated entities being returned from an index.
   *
   * When MVCC is enabled, this can be reverted, since with the higher serializable isolation level
   * these anomalies cannot occur anymore.
   */
  override val distinctness: Distinctness = NotDistinct

  def indexType: IndexType

  def indexOrder: IndexOrder
}

sealed trait SingleTypeMixin {
  self: RelationshipIndexLeafPlan =>
  def typeToken: RelationshipTypeToken
  override def typeTokens: Seq[RelationshipTypeToken] = Seq(typeToken)
}

sealed abstract class RelationshipSingleTypeIndexLeafPlan(idGen: IdGen) extends RelationshipIndexLeafPlan(idGen)
    with SingleTypeMixin

sealed abstract class MultiNodeIndexLeafPlan(idGen: IdGen) extends LogicalLeafPlan(idGen)
    with MultiEntityLogicalLeafPlan
    with IndexedPropertyProvidingPlan {

  /**
   * Index leaf plans usually provide distinct entities.
   * Unfortunately, the "duplicate and missing read" anomaly that can occur in concurrent workloads under
   * read-commited isolation level can lead to missing and duplicated entities being returned from an index.
   *
   * When MVCC is enabled, this can be reverted, since with the higher serializable isolation level
   * these anomalies cannot occur anymore.
   */
  override val distinctness: Distinctness = NotDistinct
}

sealed abstract class NodeIndexSeekLeafPlan(idGen: IdGen) extends NodeIndexLeafPlan(idGen) {

  def valueExpr: QueryExpression[Expression]

  def properties: Seq[IndexedProperty]

  def indexOrder: IndexOrder

  override def withMappedProperties(f: IndexedProperty => IndexedProperty): NodeIndexSeekLeafPlan
}

sealed abstract class NodeIndexSeekSingleLabelLeafPlan(idGen: IdGen) extends NodeIndexSeekLeafPlan(idGen) {
  def label: LabelToken

  override def labels: Seq[LabelToken] = Seq(label)

  override def withMappedProperties(f: IndexedProperty => IndexedProperty): NodeIndexSeekSingleLabelLeafPlan
}

sealed abstract class MultiRelationshipIndexLeafPlan(idGen: IdGen) extends RelationshipLogicalLeafPlan(idGen)
    with MultiEntityLogicalLeafPlan
    with IndexedPropertyProvidingPlan {}

sealed abstract class RelationshipIndexSeekLeafPlan(idGen: IdGen) extends RelationshipIndexLeafPlan(idGen) {

  def valueExpr: QueryExpression[Expression]

  def properties: Seq[IndexedProperty]

  def indexOrder: IndexOrder

  def unique: Boolean

  def updateVariables(
    idName: Option[LogicalVariable] = idName,
    leftNode: Option[LogicalVariable] = leftNode,
    rightNode: Option[LogicalVariable] = rightNode
  ): RelationshipIndexSeekLeafPlan

  override def withMappedProperties(f: IndexedProperty => IndexedProperty): RelationshipIndexSeekLeafPlan
}

sealed abstract class RelationshipSingleTypeIndexSeekLeafPlan(idGen: IdGen) extends RelationshipIndexSeekLeafPlan(idGen)
    with SingleTypeMixin {
  override def withMappedProperties(f: IndexedProperty => IndexedProperty): RelationshipSingleTypeIndexSeekLeafPlan

  override def updateVariables(
    idName: Option[LogicalVariable] = idName,
    leftNode: Option[LogicalVariable] = leftNode,
    rightNode: Option[LogicalVariable] = rightNode
  ): RelationshipSingleTypeIndexSeekLeafPlan
}

/**
 * A plan that limits selectivity on child plans.
 */
sealed trait LimitingLogicalPlan extends LogicalUnaryPlan

/**
 * A plan that eventually exhausts all input from LHS.
 */
sealed trait ExhaustiveLogicalPlan extends LogicalPlan

/**
 * A plan that exhausts all input from LHS before producing it's first output.
 */
sealed trait EagerLogicalPlan extends ExhaustiveLogicalPlan

/**
 * A plan that consumes only a single row from RHS for every row in LHS.
 * It yields a subset of the LHS rows.
 */
sealed trait SingleFromRightLogicalPlan extends LogicalBinaryPlan {
  final def source: LogicalPlan = left
  final def inner: LogicalPlan = right
  final override val distinctness: Distinctness = source.distinctness
}

/**
 * A leaf plan that is unaffected by changes to the transaction state after yielding the first row.
 */
sealed trait StableLeafPlan extends LogicalLeafPlan

sealed trait ProjectingPlan extends LogicalUnaryPlan {

  /**
   * override def withLhs(newLHS: LogicalPlan): LogicalUnaryPlan = copy(source = newLHS)
   */
  def projectExpressions: Map[LogicalVariable, Expression]
}

sealed abstract class AbstractVarExpand(
  val from: LogicalVariable,
  val types: Seq[RelTypeName],
  val maybeTo: Option[LogicalVariable],
  val nodePredicates: Seq[VariablePredicate],
  val relationshipPredicates: Seq[VariablePredicate],
  idGen: IdGen
) extends LogicalUnaryPlan(idGen) {
  def to: LogicalVariable = LogicalPlan.safeGet(maybeTo)

  def withNewPredicates(
    newNodePredicates: Seq[VariablePredicate],
    newRelationshipPredicates: Seq[VariablePredicate]
  )(idGen: IdGen): AbstractVarExpand

  final override val distinctness: Distinctness = NotDistinct
}

/**
 * Marker trait for all Apply plans. These are plans that execute their rhs
 * at least once for every lhs row, and pass the lhs as the argument to the rhs.
 */
sealed trait ApplyPlan extends LogicalBinaryPlan

object ApplyPlan {
  def unapply(applyPlan: ApplyPlan): Option[(LogicalPlan, LogicalPlan)] = Some((applyPlan.left, applyPlan.right))
}

sealed abstract class AbstractLetSelectOrSemiApply(left: LogicalPlan, val idName: LogicalVariable)(idGen: IdGen)
    extends LogicalBinaryPlan(idGen) with ApplyPlan with SingleFromRightLogicalPlan {

  def expression: Expression

  override val localAvailableSymbols: Set[LogicalVariable] = left.localAvailableSymbols + idName
}

sealed abstract class AbstractLetSemiApply(left: LogicalPlan, right: LogicalPlan, idName: LogicalVariable)(implicit
  idGen: IdGen)
    extends LogicalBinaryPlan(idGen) with ApplyPlan with SingleFromRightLogicalPlan {

  override val localAvailableSymbols: Set[LogicalVariable] = left.localAvailableSymbols + idName
}

sealed abstract class AbstractSelectOrSemiApply(left: LogicalPlan)(idGen: IdGen)
    extends LogicalBinaryPlan(idGen) with ApplyPlan with SingleFromRightLogicalPlan {

  override val localAvailableSymbols: Set[LogicalVariable] = left.localAvailableSymbols

  def expression: Expression
}

sealed abstract class AbstractSemiApply(left: LogicalPlan)(idGen: IdGen)
    extends LogicalBinaryPlan(idGen) with ApplyPlan with SingleFromRightLogicalPlan {

  override val localAvailableSymbols: Set[LogicalVariable] = left.localAvailableSymbols
}

/**
 * Not sealed sub-hierarchy of command plans.
 */
abstract class CommandLogicalPlan(idGen: IdGen, argumentIds: Set[LogicalVariable])
    extends LogicalLeafPlan(idGen = idGen) {
  def commandDescription: String

  def defaultColumns: List[CommandDefaultColumn]

  def yieldColumns: List[CommandYieldColumn]

  def columnVariables: Set[LogicalVariable]

  // Empty for the ones that don't have any input variables
  // Override in subclass for when there are input variables
  override def usedVariables: Set[LogicalVariable] = Set.empty

  override val localAvailableSymbols: Set[LogicalVariable] = argumentIds ++ columnVariables

  final override val distinctness: Distinctness = NotDistinct
}

/**
 * Marker trait for all plans that are only introduced during physical planning.
 * (E.g. in [[pipelinedPrePhysicalPlanRewriter]])
 */
sealed trait PhysicalPlanningPlan extends LogicalPlan

sealed trait PartitionedScanPlan extends PhysicalPlanningPlan

/**
 * Marker trait for all plans that are only generated in tests.
 */
sealed trait TestOnlyPlan extends LogicalPlan

/**
 * Allows non-sealed sub-hierarchies of logical plans.
 */
abstract class LogicalPlanExtension(idGen: IdGen) extends LogicalPlan(idGen) {
  override val distinctness: Distinctness = NotDistinct
}

/**
 * Allows non-sealed sub-hierarchies of logical leaf plans.
 */
abstract class LogicalLeafPlanExtension(idGen: IdGen) extends LogicalLeafPlan(idGen) {
  override val distinctness: Distinctness = NotDistinct
}

// ----------------
// CONCRETE CLASSES
// ----------------

/**
 * Aggregation is a more advanced version of Distinct, where source rows are grouped by the
 * values of the groupingsExpressions. When the source is fully consumed, one row is produced
 * for every group, containing the values of the groupingExpressions for that row, as well as
 * aggregates computed on all the rows in that group.
 *
 * If there are no groupingExpressions, aggregates are computed over all source rows.
 */
case class Aggregation(
  override val source: LogicalPlan,
  override val groupingExpressions: Map[LogicalVariable, Expression],
  override val aggregationExpressions: Map[LogicalVariable, Expression]
)(implicit idGen: IdGen)
    extends LogicalUnaryPlan(idGen) with EagerLogicalPlan with AggregatingPlan with ProjectingPlan {

  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalUnaryPlan = copy(source = newLHS)(idGen)

  override def addGroupingExpressions(newGroupingExpressions: Map[LogicalVariable, Expression]): AggregatingPlan =
    copy(groupingExpressions = groupingExpressions ++ newGroupingExpressions)

  override val projectExpressions: Map[LogicalVariable, Expression] = groupingExpressions

  val groupingKeys: Set[LogicalVariable] = groupingExpressions.keySet

  override val localAvailableSymbols: Set[LogicalVariable] = groupingKeys ++ aggregationExpressions.keySet

  override val distinctness: Distinctness = Distinctness.distinctColumnsOfAggregation(groupingKeys)

  def orderToLeverage: Seq[Expression] = Seq.empty[Expression]

  override def withNewExpressions(
    newGroupingExpressions: Map[LogicalVariable, Expression],
    newAggregationExpressions: Map[LogicalVariable, Expression],
    newOrderToLeverage: Seq[Expression]
  )(idGen: IdGen): AggregatingPlan = {
    AssertMacros3.checkOnlyWhenAssertionsAreEnabled(
      newOrderToLeverage.isEmpty,
      s"Order to leverage expressions are not allowed in ${getClass.getSimpleName}."
    )
    copy(groupingExpressions = newGroupingExpressions, aggregationExpressions = newAggregationExpressions)(idGen)
  }
}

/**
 * Produce one row for every node in the graph. Each row contains the contents of argument, and
 * a node assigned to the variable IdName.
 */
case class AllNodesScan(idName: LogicalVariable, argumentIds: Set[LogicalVariable])(implicit idGen: IdGen)
    extends NodeLogicalLeafPlan(idGen) with StableLeafPlan {

  override val localAvailableSymbols: Set[LogicalVariable] = argumentIds + idName

  override def usedVariables: Set[LogicalVariable] = Set.empty

  override def withoutArgumentIds(argsToExclude: Set[LogicalVariable]): AllNodesScan =
    copy(argumentIds = argumentIds -- argsToExclude)(SameId(this.id))

  override def removeArgumentIds(): AllNodesScan =
    copy(argumentIds = Set.empty)(SameId(this.id))

  override def addArgumentIds(argsToAdd: Set[LogicalVariable]): LogicalLeafPlan =
    copy(argumentIds = argumentIds ++ argsToAdd)(SameId(this.id))
}

/**
* Partitioned version of the AllNodesScan operator, should only be used for parallel runtime.
*/
case class PartitionedAllNodesScan(idName: LogicalVariable, argumentIds: Set[LogicalVariable])(implicit idGen: IdGen)
    extends NodeLogicalLeafPlan(idGen) with StableLeafPlan with PartitionedScanPlan {

  override val localAvailableSymbols: Set[LogicalVariable] = argumentIds + idName

  override def usedVariables: Set[LogicalVariable] = Set.empty

  override def withoutArgumentIds(argsToExclude: Set[LogicalVariable]): PartitionedAllNodesScan =
    copy(argumentIds = argumentIds -- argsToExclude)(SameId(this.id))

  override def removeArgumentIds(): PartitionedAllNodesScan =
    copy(argumentIds = Set.empty)(SameId(this.id))

  override def addArgumentIds(argsToAdd: Set[LogicalVariable]): LogicalLeafPlan =
    copy(argumentIds = argumentIds ++ argsToAdd)(SameId(this.id))
}

/**
 * Produces exactly one row, if its source produces zero rows. Otherwise produces zero rows.
 * If a row is produced, that row will only contain values in the argument columns.
 * Anti can only be planned on the RHS of an Apply.
 */
case class Anti(override val source: LogicalPlan)(implicit idGen: IdGen) extends LogicalUnaryPlan(idGen)
    with PhysicalPlanningPlan {

  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalUnaryPlan = copy(source = newLHS)(idGen)

  override val localAvailableSymbols: Set[LogicalVariable] = source.localAvailableSymbols

  override val distinctness: Distinctness = AtMostOneRow
}

/**
 * AntiConditionalApply works like ConditionalApply, but with reversed condition.
 *
 * for ( leftRow <- left ) {
 *   if ( !condition( leftRow ) ) {
 *     produce leftRow
 *   } else {
 *     right.setArgument( leftRow )
 *     for ( rightRow <- right ) {
 *       produce rightRow
 *     }
 *   }
 * }
 */
case class AntiConditionalApply(
  override val left: LogicalPlan,
  override val right: LogicalPlan,
  items: Seq[LogicalVariable]
)(
  implicit idGen: IdGen
) extends LogicalBinaryPlan(idGen) with ApplyPlan {

  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalBinaryPlan = copy(left = newLHS)(idGen)
  override def withRhs(newRHS: LogicalPlan)(idGen: IdGen): LogicalBinaryPlan = copy(right = newRHS)(idGen)

  override val localAvailableSymbols: Set[LogicalVariable] =
    left.localAvailableSymbols ++ right.localAvailableSymbols ++ items

  override val distinctness: Distinctness = Distinctness.distinctColumnsOfBinaryPlan(left, right)
}

/**
 * For every row in left, set that row as the argument, and produce all rows from right
 *
 * {{{
 * for ( leftRow <- left ) {
 *   right.setArgument( leftRow )
 *   for ( rightRow <- right ) {
 *     produce rightRow
 *   }
 * }
 * }}}
 */
case class Apply(override val left: LogicalPlan, override val right: LogicalPlan)(
  implicit idGen: IdGen
) extends LogicalBinaryPlan(idGen) with ApplyPlan {

  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalBinaryPlan = copy(left = newLHS)(idGen)
  override def withRhs(newRHS: LogicalPlan)(idGen: IdGen): LogicalBinaryPlan = copy(right = newRHS)(idGen)

  override val localAvailableSymbols: Set[LogicalVariable] = left.localAvailableSymbols ++ right.localAvailableSymbols

  override val distinctness: Distinctness = Distinctness.distinctColumnsOfBinaryPlan(left, right)
}

/**
 * Produce a single row with the contents of argument
 */
case class Argument(argumentIds: Set[LogicalVariable] = Set.empty)(implicit idGen: IdGen) extends LogicalLeafPlan(idGen)
    with StableLeafPlan {

  override val localAvailableSymbols: Set[LogicalVariable] = argumentIds

  override def usedVariables: Set[LogicalVariable] = Set.empty

  override def withoutArgumentIds(argsToExclude: Set[LogicalVariable]): Argument =
    copy(argumentIds = argumentIds -- argsToExclude)(SameId(this.id))

  override def removeArgumentIds(): Argument =
    copy(argumentIds = Set.empty)(SameId(this.id))

  override val distinctness: Distinctness = AtMostOneRow

  override def addArgumentIds(argsToAdd: Set[LogicalVariable]): LogicalLeafPlan =
    copy(argumentIds = argumentIds ++ argsToAdd)(SameId(this.id))
}

/**
 * Plan used to indicate that argument completion needs to be tracked
 *
 * NOTE: Only introduced by physical plan rewriter in pipelined runtime
 */
case class ArgumentTracker(override val source: LogicalPlan)(implicit idGen: IdGen) extends LogicalUnaryPlan(idGen)
    with PhysicalPlanningPlan {
  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalUnaryPlan = copy(source = newLHS)(idGen)

  override val localAvailableSymbols: Set[LogicalVariable] = source.localAvailableSymbols

  override val distinctness: Distinctness = source.distinctness
}

/**
 * Produces one or zero rows containing the nodes with the given labels and property values.
 *
 * This operator is used on label/property combinations under uniqueness constraint, meaning that a single matching
 * node is guaranteed per seek.
 */
case class AssertingMultiNodeIndexSeek(
  node: LogicalVariable,
  nodeIndexSeeks: Seq[NodeIndexSeekSingleLabelLeafPlan]
)(implicit idGen: IdGen)
    extends MultiNodeIndexLeafPlan(idGen) with StableLeafPlan {

  override def addArgumentIds(argsToAdd: Set[LogicalVariable]): LogicalLeafPlan =
    copy(nodeIndexSeeks =
      nodeIndexSeeks.map(_.addArgumentIds(argsToAdd).asInstanceOf[NodeIndexSeekSingleLabelLeafPlan])
    )(
      SameId(this.id)
    )

  override val localAvailableSymbols: Set[LogicalVariable] =
    nodeIndexSeeks.flatMap(_.localAvailableSymbols).toSet

  override def usedVariables: Set[LogicalVariable] = nodeIndexSeeks.flatMap(_.usedVariables).toSet

  override def argumentIds: Set[LogicalVariable] =
    nodeIndexSeeks.flatMap(_.argumentIds).toSet

  override def cachedProperties: Seq[CachedProperty] =
    nodeIndexSeeks.flatMap(_.cachedProperties)

  override def properties: Seq[IndexedProperty] =
    nodeIndexSeeks.flatMap(_.properties)

  override def withoutArgumentIds(argsToExclude: Set[LogicalVariable]): MultiNodeIndexLeafPlan =
    copy(nodeIndexSeeks =
      nodeIndexSeeks.map(_.withoutArgumentIds(argsToExclude).asInstanceOf[NodeIndexSeekSingleLabelLeafPlan])
    )(
      SameId(this.id)
    )

  override def removeArgumentIds(): MultiNodeIndexLeafPlan =
    copy(nodeIndexSeeks = nodeIndexSeeks.map(_.removeArgumentIds().asInstanceOf[NodeIndexSeekSingleLabelLeafPlan]))(
      SameId(this.id)
    )

  override def withMappedProperties(f: IndexedProperty => IndexedProperty): MultiNodeIndexLeafPlan =
    AssertingMultiNodeIndexSeek(node, nodeIndexSeeks.map(_.withMappedProperties(f)))(SameId(this.id))

  override def copyWithoutGettingValues: AssertingMultiNodeIndexSeek =
    // NOTE: This is only used by a top-down rewriter (removeCachedProperties).
    // Since our generalized tree rewriters will descend into children (including Seq) we do not need to do anything
    this

  override def idNames: Set[LogicalVariable] =
    nodeIndexSeeks.map(_.idName).toSet

  override val distinctness: Distinctness = AtMostOneRow

  override def innerLogicalPlans: Seq[LogicalPlan] = nodeIndexSeeks
}

/**
 * Produces one or zero rows containing the relationships with the given labels and property values.
 *
 * This operator is used on label/property combinations under uniqueness constraint, meaning that a single matching
 * relationship is guaranteed per seek.
 */
case class AssertingMultiRelationshipIndexSeek(
  relationship: Option[LogicalVariable],
  leftNode: Option[LogicalVariable],
  rightNode: Option[LogicalVariable],
  directed: Boolean,
  relIndexSeeks: Seq[RelationshipSingleTypeIndexSeekLeafPlan]
)(
  implicit idGen: IdGen
) extends MultiRelationshipIndexLeafPlan(idGen) with StableLeafPlan with PhysicalPlanningPlan {

  override val localAvailableSymbols: Set[LogicalVariable] =
    relIndexSeeks.flatMap(_.localAvailableSymbols).toSet

  override def usedVariables: Set[LogicalVariable] = relIndexSeeks.flatMap(_.usedVariables).toSet

  override def argumentIds: Set[LogicalVariable] =
    relIndexSeeks.flatMap(_.argumentIds).toSet

  override def cachedProperties: Seq[CachedProperty] =
    relIndexSeeks.flatMap(_.cachedProperties)

  override def properties: Seq[IndexedProperty] =
    relIndexSeeks.flatMap(_.properties)

  override def withoutArgumentIds(argsToExclude: Set[LogicalVariable]): MultiRelationshipIndexLeafPlan =
    copy(relIndexSeeks =
      relIndexSeeks.map(_.withoutArgumentIds(argsToExclude).asInstanceOf[RelationshipSingleTypeIndexSeekLeafPlan])
    )(
      SameId(this.id)
    )

  override def removeArgumentIds(): MultiRelationshipIndexLeafPlan =
    copy(relIndexSeeks =
      relIndexSeeks.map(_.removeArgumentIds().asInstanceOf[RelationshipSingleTypeIndexSeekLeafPlan])
    )(
      SameId(this.id)
    )

  override def addArgumentIds(argsToAdd: Set[LogicalVariable]): LogicalLeafPlan =
    copy(relIndexSeeks =
      relIndexSeeks.map(_.addArgumentIds(argsToAdd).asInstanceOf[RelationshipSingleTypeIndexSeekLeafPlan])
    )(
      SameId(this.id)
    )

  override def withMappedProperties(f: IndexedProperty => IndexedProperty): MultiRelationshipIndexLeafPlan =
    AssertingMultiRelationshipIndexSeek(
      relationship,
      leftNode,
      rightNode,
      directed,
      relIndexSeeks.map(_.withMappedProperties(f))
    )(SameId(this.id))

  override def copyWithoutGettingValues: AssertingMultiRelationshipIndexSeek =
    // NOTE: This is only used by a top-down rewriter (removeCachedProperties).
    // Since our generalized tree rewriters will descend into children (including Seq) we do not need to do anything
    this

  override def idNames: Set[LogicalVariable] =
    relIndexSeeks.flatMap(_.idName).toSet

  override def idName: Option[LogicalVariable] = relationship

  override val distinctness: Distinctness = AtMostOneRow

  override def innerLogicalPlans: Seq[LogicalPlan] = relIndexSeeks

  override def updateVariables(
    idName: Option[LogicalVariable],
    leftNode: Option[LogicalVariable],
    rightNode: Option[LogicalVariable]
  ): RelationshipLogicalLeafPlan =
    copy(relationship = idName, leftNode = leftNode, rightNode = rightNode)(SameId(this.id))
}

/**
 * For every row in left, assert that all rows in right produce the same value
 * for the variable IdName. Produce the rows from left.
 *
 * for ( leftRow <- left )
 *   for ( rightRow <- right )
 *     assert( leftRow(node) == rightRow(node) )
 *   produce leftRow
 *
 * This operator is planned for merges using unique index seeks.
 */
case class AssertSameNode(node: LogicalVariable, override val left: LogicalPlan, override val right: LogicalPlan)(
  implicit idGen: IdGen
) extends LogicalBinaryPlan(idGen) {

  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalBinaryPlan = copy(left = newLHS)(idGen)
  override def withRhs(newRHS: LogicalPlan)(idGen: IdGen): LogicalBinaryPlan = copy(right = newRHS)(idGen)

  override val localAvailableSymbols: Set[LogicalVariable] =
    left.localAvailableSymbols ++ right.localAvailableSymbols + node

  override val distinctness: Distinctness = left.distinctness
}

/**
 * For every row in left, assert that all rows in right produce the same value
 * for the variable idName. Produce the rows from left.
 *
 * {{{
 * for ( leftRow <- left )
 *   for ( rightRow <- right )
 *     assert( leftRow(idName) == rightRow(idName) )
 *   produce leftRow
 * }}}
 *
 * This operator is planned for merges using unique index seeks.
 */
case class AssertSameRelationship(
  idName: LogicalVariable,
  override val left: LogicalPlan,
  override val right: LogicalPlan
)(implicit idGen: IdGen) extends LogicalBinaryPlan(idGen) {

  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalBinaryPlan = copy(left = newLHS)(idGen)
  override def withRhs(newRHS: LogicalPlan)(idGen: IdGen): LogicalBinaryPlan = copy(right = newRHS)(idGen)

  override val localAvailableSymbols: Set[LogicalVariable] =
    left.localAvailableSymbols ++ right.localAvailableSymbols + idName

  override val distinctness: Distinctness = left.distinctness
}

/**
 * Used to solve queries like: `(start) [(innerStart)-->(innerEnd)]{i, j} (end)`,
 * if both `start` and `end` are bound, with a bidirectional search.
 *
 * @param left                              source plan
 * @param right                             2 options for the inner plan to repeat
 * @param repetition                        how many times to repeat the RHS on each partial result
 * @param start                             the outside node variable where the quantified pattern
 *                                          starts. Assumed to be present in the output of `left`.
 *                                          [[start]] (and for subsequent iterations [[innerEnd]]) is projected to [[innerStart]].
 * @param end                               the outside node variable where the quantified pattern
 *                                          ends. Projected in output if present.
 * @param innerStart                        the node variable where the inner pattern starts
 * @param innerEnd                          the node variable where the inner pattern ends.
 *                                          [[innerEnd]] will eventually be projected to [[end]] (if present).
 * @param nodeVariableGroupings             node variables to aggregate
 * @param relationshipVariableGroupings     relationship variables to aggregate
 * @param innerRelationships                all inner relationships, whether they get projected or not
 * @param previouslyBoundRelationships      all relationship variables of the same MATCH that are present in lhs
 * @param previouslyBoundRelationshipGroups all relationship group variables of the same MATCH that are present in lhs
 * @param reverseGroupVariableProjections   if `true` reverse the group variable lists
 */
case class BidirectionalRepeatTrail(
  override val left: LogicalPlan,
  override val right: RepeatOptions,
  repetition: Repetition,
  start: LogicalVariable,
  end: LogicalVariable,
  innerStart: LogicalVariable,
  innerEnd: LogicalVariable,
  nodeVariableGroupings: Set[VariableGrouping],
  relationshipVariableGroupings: Set[VariableGrouping],
  innerRelationships: Set[LogicalVariable],
  previouslyBoundRelationships: Set[LogicalVariable],
  previouslyBoundRelationshipGroups: Set[LogicalVariable],
  reverseGroupVariableProjections: Boolean
)(implicit idGen: IdGen)
    extends LogicalBinaryPlan(idGen) with ApplyPlan {
  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalBinaryPlan = copy(left = newLHS)(idGen)

  override def withRhs(newRHS: LogicalPlan)(idGen: IdGen): LogicalBinaryPlan = {
    newRHS match {
      case x: RepeatOptions => copy(right = x)(idGen)
      case _ => throw new IllegalArgumentException("BidirectionalRepeatTrail must have RepeatOptions as its RHS.")
    }
  }

  override val localAvailableSymbols: Set[LogicalVariable] =
    left.localAvailableSymbols + end + start ++ nodeVariableGroupings.map(_.group) ++ relationshipVariableGroupings.map(
      _.group
    )

  override val distinctness: Distinctness = NotDistinct
}

/**
 * Two options that both solve the inner part of a QPP.
 *
 * @param left solves the inner part of the QPP by starting from the left node.
 * @param right solves the inner part of the QPP by starting from the right node.
 */
case class RepeatOptions(
  override val left: LogicalPlan,
  override val right: LogicalPlan
)(implicit idGen: IdGen)
    extends LogicalBinaryPlan(idGen) {
  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalBinaryPlan = copy(left = newLHS)(idGen)
  override def withRhs(newRHS: LogicalPlan)(idGen: IdGen): LogicalBinaryPlan = copy(right = newRHS)(idGen)

  override def localAvailableSymbols: Set[LogicalVariable] = left.localAvailableSymbols

  override val distinctness: Distinctness = NotDistinct
}

/**
 * Reads properties of a set of nodes or relationships and caches them in the current row.
 * Later accesses to this property can then read from this cache instead of reading from the store.
 */
case class CacheProperties(override val source: LogicalPlan, properties: Set[LogicalProperty])(implicit idGen: IdGen)
    extends LogicalUnaryPlan(idGen) {
  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalUnaryPlan = copy(source = newLHS)(idGen)
  override val localAvailableSymbols: Set[LogicalVariable] = source.localAvailableSymbols

  override val distinctness: Distinctness = source.distinctness
}

/**
 * Similar to [[CacheProperties]] but in the context of a sharded properties database.
 * Retrieves properties, in batches, for the properties shards.
 */
case class RemoteBatchProperties(
  override val source: LogicalPlan,
  properties: Set[LogicalProperty]
)(implicit idGen: IdGen) extends LogicalUnaryPlan(idGen) {
  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalUnaryPlan = copy(source = newLHS)(idGen)
  override val localAvailableSymbols: Set[LogicalVariable] = source.localAvailableSymbols

  override val distinctness: Distinctness = source.distinctness
}

/**
 * Similar to [[RemoteBatchProperties]] but it also applies property predicates serverside.
 */
case class RemoteBatchPropertiesWithFilter(
  override val source: LogicalPlan,
  predicates: Set[Expression],
  properties: Set[LogicalProperty]
)(implicit idGen: IdGen) extends LogicalUnaryPlan(idGen) {
  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalUnaryPlan = copy(source = newLHS)(idGen)

  override val localAvailableSymbols: Set[LogicalVariable] = source.localAvailableSymbols

  override val distinctness: Distinctness = source.distinctness
}

/**
 * Similar to [[NodeIndexSeek]] but in the context of a sharded properties database.
 * For every node with the given label and property values, produces rows with that node.
 */
case class RemoteNodeIndexSeek(
  idName: LogicalVariable,
  override val label: LabelToken,
  properties: Seq[IndexedProperty],
  valueExpr: QueryExpression[Expression],
  argumentIds: Set[LogicalVariable],
  indexOrder: IndexOrder,
  override val indexType: IndexType,
  supportPartitionedScan: Boolean
)(implicit idGen: IdGen) extends NodeIndexSeekSingleLabelLeafPlan(idGen) {
  override val localAvailableSymbols: Set[LogicalVariable] = argumentIds + idName

  override def usedVariables: Set[LogicalVariable] = valueExpr.expressions.flatMap(_.dependencies).toSet

  override def withoutArgumentIds(argsToExclude: Set[LogicalVariable]): RemoteNodeIndexSeek =
    copy(argumentIds = argumentIds -- argsToExclude)(SameId(this.id))

  override def removeArgumentIds(): RemoteNodeIndexSeek =
    copy(argumentIds = Set.empty)(SameId(this.id))

  override def copyWithoutGettingValues: RemoteNodeIndexSeek =
    copy(properties = properties.map(_.copy(getValueFromIndex = DoNotGetValue)))(SameId(this.id))

  override def withMappedProperties(f: IndexedProperty => IndexedProperty): RemoteNodeIndexSeek =
    copy(properties = properties.map(f))(SameId(this.id))

  override def addArgumentIds(argsToAdd: Set[LogicalVariable]): LogicalLeafPlan =
    copy(argumentIds = argumentIds ++ argsToAdd)(SameId(this.id))
}

/**
 * Similar to [[NodeUniqueIndexSeek]] but in the context of a sharded properties database.
 * For a node with the given label and property values, produces at most one row with that node.
 */
case class RemoteNodeUniqueIndexSeek(
  idName: LogicalVariable,
  override val label: LabelToken,
  properties: Seq[IndexedProperty],
  valueExpr: QueryExpression[Expression],
  argumentIds: Set[LogicalVariable],
  indexOrder: IndexOrder,
  override val indexType: IndexType,
  supportPartitionedScan: Boolean
)(implicit idGen: IdGen) extends NodeIndexSeekSingleLabelLeafPlan(idGen) {
  override val localAvailableSymbols: Set[LogicalVariable] = argumentIds + idName

  override def usedVariables: Set[LogicalVariable] = valueExpr.expressions.flatMap(_.dependencies).toSet

  override def withoutArgumentIds(argsToExclude: Set[LogicalVariable]): RemoteNodeUniqueIndexSeek =
    copy(argumentIds = argumentIds -- argsToExclude)(SameId(this.id))

  override def removeArgumentIds(): RemoteNodeUniqueIndexSeek =
    copy(argumentIds = Set.empty)(SameId(this.id))

  override def copyWithoutGettingValues: RemoteNodeUniqueIndexSeek =
    copy(properties = properties.map(_.copy(getValueFromIndex = DoNotGetValue)))(SameId(this.id))

  override def withMappedProperties(f: IndexedProperty => IndexedProperty): RemoteNodeUniqueIndexSeek =
    copy(properties = properties.map(f))(SameId(this.id))

  override def addArgumentIds(argsToAdd: Set[LogicalVariable]): LogicalLeafPlan =
    copy(argumentIds = argumentIds ++ argsToAdd)(SameId(this.id))

  override val distinctness: Distinctness = {
    valueExpr match {
      case _: SingleQueryExpression[_] =>
        AtMostOneRow
      case comp: CompositeQueryExpression[_] if comp.exact =>
        AtMostOneRow
      case _ =>
        NotDistinct
    }
  }
}

/**
 * Similar to [[DirectedRelationshipIndexSeek]] but in the context of a sharded properties database.
 */
case class RemoteDirectedRelationshipIndexSeek(
  idName: Option[LogicalVariable],
  startNode: Option[LogicalVariable],
  endNode: Option[LogicalVariable],
  override val typeToken: RelationshipTypeToken,
  properties: Seq[IndexedProperty],
  valueExpr: QueryExpression[Expression],
  argumentIds: Set[LogicalVariable],
  indexOrder: IndexOrder,
  override val indexType: IndexType,
  supportPartitionedScan: Boolean
)(implicit idGen: IdGen) extends RelationshipSingleTypeIndexSeekLeafPlan(idGen) {

  override def usedVariables: Set[LogicalVariable] = valueExpr.expressions.flatMap(_.dependencies).toSet

  override def withoutArgumentIds(argsToExclude: Set[LogicalVariable]): RemoteDirectedRelationshipIndexSeek =
    copy(argumentIds = argumentIds -- argsToExclude)(SameId(this.id))

  override def removeArgumentIds(): RemoteDirectedRelationshipIndexSeek =
    copy(argumentIds = Set.empty)(SameId(this.id))

  override def copyWithoutGettingValues: RemoteDirectedRelationshipIndexSeek =
    copy(properties = properties.map(_.copy(getValueFromIndex = DoNotGetValue)))(SameId(this.id))

  override def withMappedProperties(f: IndexedProperty => IndexedProperty): RemoteDirectedRelationshipIndexSeek =
    copy(properties = properties.map(f))(SameId(this.id))

  override def leftNode: Option[LogicalVariable] = startNode

  override def rightNode: Option[LogicalVariable] = endNode

  override def unique: Boolean = false

  override def directed: Boolean = true

  override def updateVariables(
    idName: Option[LogicalVariable],
    leftNode: Option[LogicalVariable],
    rightNode: Option[LogicalVariable]
  ): RemoteDirectedRelationshipIndexSeek =
    copy(idName = idName, startNode = leftNode, endNode = rightNode)(SameId(this.id))

  override def addArgumentIds(argsToAdd: Set[LogicalVariable]): LogicalLeafPlan =
    copy(argumentIds = argumentIds ++ argsToAdd)(SameId(this.id))
}

object RemoteDirectedRelationshipIndexSeek extends IndexSeekNames {
  override val PLAN_DESCRIPTION_INDEX_SCAN_NAME = "RemoteDirectedRelationshipIndexScan"
  override val PLAN_DESCRIPTION_INDEX_SEEK_NAME = "RemoteDirectedRelationshipIndexSeek"
  override val PLAN_DESCRIPTION_INDEX_SEEK_RANGE_NAME = "RemoteDirectedRelationshipIndexSeekByRange"
  override val PLAN_DESCRIPTION_UNIQUE_INDEX_SEEK_NAME = "RemoteDirectedRelationshipUniqueIndexSeek"
  override val PLAN_DESCRIPTION_UNIQUE_INDEX_SEEK_RANGE_NAME = "RemoteDirectedRelationshipUniqueIndexSeekByRange"
  override val PLAN_DESCRIPTION_UNIQUE_LOCKING_INDEX_SEEK_NAME = "RemoteDirectedRelationshipUniqueIndexSeek(Locking)"

  def apply(
    idName: LogicalVariable,
    startNode: LogicalVariable,
    endNode: LogicalVariable,
    typeToken: RelationshipTypeToken,
    properties: Seq[IndexedProperty],
    valueExpr: QueryExpression[Expression],
    argumentIds: Set[LogicalVariable],
    indexOrder: IndexOrder,
    indexType: IndexType,
    supportPartitionedScan: Boolean
  )(implicit idGen: IdGen): RemoteDirectedRelationshipIndexSeek =
    new RemoteDirectedRelationshipIndexSeek(
      Some(idName),
      Some(startNode),
      Some(endNode),
      typeToken,
      properties,
      valueExpr,
      argumentIds,
      indexOrder,
      indexType,
      supportPartitionedScan
    )(idGen)
}

/**
 * Similar to [[UndirectedRelationshipIndexSeek]] but in the context of a sharded properties database.
 */
case class RemoteUndirectedRelationshipIndexSeek(
  idName: Option[LogicalVariable],
  leftNode: Option[LogicalVariable],
  rightNode: Option[LogicalVariable],
  override val typeToken: RelationshipTypeToken,
  properties: Seq[IndexedProperty],
  valueExpr: QueryExpression[Expression],
  argumentIds: Set[LogicalVariable],
  indexOrder: IndexOrder,
  override val indexType: IndexType,
  supportPartitionedScan: Boolean
)(implicit idGen: IdGen) extends RelationshipSingleTypeIndexSeekLeafPlan(idGen) {

  override def usedVariables: Set[LogicalVariable] = valueExpr.expressions.flatMap(_.dependencies).toSet

  override def withoutArgumentIds(argsToExclude: Set[LogicalVariable]): RemoteUndirectedRelationshipIndexSeek =
    copy(argumentIds = argumentIds -- argsToExclude)(SameId(this.id))

  override def removeArgumentIds(): RemoteUndirectedRelationshipIndexSeek =
    copy(argumentIds = Set.empty)(SameId(this.id))

  override def copyWithoutGettingValues: RemoteUndirectedRelationshipIndexSeek =
    copy(properties = properties.map(_.copy(getValueFromIndex = DoNotGetValue)))(SameId(this.id))

  override def withMappedProperties(f: IndexedProperty => IndexedProperty): RemoteUndirectedRelationshipIndexSeek =
    copy(properties = properties.map(f))(SameId(this.id))

  override def unique: Boolean = false

  override def directed: Boolean = false

  override def updateVariables(
    idName: Option[LogicalVariable],
    leftNode: Option[LogicalVariable],
    rightNode: Option[LogicalVariable]
  ): RemoteUndirectedRelationshipIndexSeek =
    copy(idName = idName, leftNode = leftNode, rightNode = rightNode)(SameId(this.id))

  override def addArgumentIds(argsToAdd: Set[LogicalVariable]): LogicalLeafPlan =
    copy(argumentIds = argumentIds ++ argsToAdd)(SameId(this.id))
}

object RemoteUndirectedRelationshipIndexSeek extends IndexSeekNames {
  override val PLAN_DESCRIPTION_INDEX_SCAN_NAME = "RemoteUndirectedRelationshipIndexScan"
  override val PLAN_DESCRIPTION_INDEX_SEEK_NAME = "RemoteUndirectedRelationshipIndexSeek"
  override val PLAN_DESCRIPTION_INDEX_SEEK_RANGE_NAME = "RemoteUndirectedRelationshipIndexSeekByRange"
  override val PLAN_DESCRIPTION_UNIQUE_INDEX_SEEK_NAME = "RemoteUndirectedRelationshipUniqueIndexSeek"
  override val PLAN_DESCRIPTION_UNIQUE_INDEX_SEEK_RANGE_NAME = "RemoteUndirectedRelationshipUniqueIndexSeekByRange"
  override val PLAN_DESCRIPTION_UNIQUE_LOCKING_INDEX_SEEK_NAME = "RemoteUndirectedRelationshipUniqueIndexSeek(Locking)"

  def apply(
    idName: LogicalVariable,
    leftNode: LogicalVariable,
    rightNode: LogicalVariable,
    typeToken: RelationshipTypeToken,
    properties: Seq[IndexedProperty],
    valueExpr: QueryExpression[Expression],
    argumentIds: Set[LogicalVariable],
    indexOrder: IndexOrder,
    indexType: IndexType,
    supportPartitionedScan: Boolean
  )(implicit idGen: IdGen): RemoteUndirectedRelationshipIndexSeek =
    new RemoteUndirectedRelationshipIndexSeek(
      Some(idName),
      Some(leftNode),
      Some(rightNode),
      typeToken,
      properties,
      valueExpr,
      argumentIds,
      indexOrder,
      indexType,
      supportPartitionedScan
    )(idGen)
}

/**
 * Similar to [[DirectedRelationshipUniqueIndexSeek]] but in the context of a sharded properties database.
 */
case class RemoteDirectedRelationshipUniqueIndexSeek(
  idName: Option[LogicalVariable],
  startNode: Option[LogicalVariable],
  endNode: Option[LogicalVariable],
  override val typeToken: RelationshipTypeToken,
  properties: Seq[IndexedProperty],
  valueExpr: QueryExpression[Expression],
  argumentIds: Set[LogicalVariable],
  indexOrder: IndexOrder,
  override val indexType: IndexType
)(implicit idGen: IdGen) extends RelationshipSingleTypeIndexSeekLeafPlan(idGen) {

  override def usedVariables: Set[LogicalVariable] = valueExpr.expressions.flatMap(_.dependencies).toSet

  override def withoutArgumentIds(argsToExclude: Set[LogicalVariable]): RemoteDirectedRelationshipUniqueIndexSeek =
    copy(argumentIds = argumentIds -- argsToExclude)(SameId(this.id))

  override def removeArgumentIds(): RemoteDirectedRelationshipUniqueIndexSeek =
    copy(argumentIds = Set.empty)(SameId(this.id))

  override def copyWithoutGettingValues: RemoteDirectedRelationshipUniqueIndexSeek =
    copy(properties = properties.map(_.copy(getValueFromIndex = DoNotGetValue)))(SameId(this.id))

  override def withMappedProperties(f: IndexedProperty => IndexedProperty): RemoteDirectedRelationshipUniqueIndexSeek =
    copy(properties = properties.map(f))(SameId(this.id))

  override def leftNode: Option[LogicalVariable] = startNode

  override def rightNode: Option[LogicalVariable] = endNode

  override def unique: Boolean = true

  override def directed: Boolean = true

  override def updateVariables(
    idName: Option[LogicalVariable],
    leftNode: Option[LogicalVariable],
    rightNode: Option[LogicalVariable]
  ): RemoteDirectedRelationshipUniqueIndexSeek =
    copy(idName = idName, startNode = leftNode, endNode = rightNode)(SameId(this.id))

  override def addArgumentIds(argsToAdd: Set[LogicalVariable]): LogicalLeafPlan =
    copy(argumentIds = argumentIds ++ argsToAdd)(SameId(this.id))

  override val distinctness: Distinctness = {
    valueExpr match {
      case _: SingleQueryExpression[_] =>
        AtMostOneRow
      case comp: CompositeQueryExpression[_] if comp.exact =>
        AtMostOneRow
      case _ =>
        NotDistinct
    }
  }
}

object RemoteDirectedRelationshipUniqueIndexSeek {

  def apply(
    idName: LogicalVariable,
    startNode: LogicalVariable,
    endNode: LogicalVariable,
    typeToken: RelationshipTypeToken,
    properties: Seq[IndexedProperty],
    valueExpr: QueryExpression[Expression],
    argumentIds: Set[LogicalVariable],
    indexOrder: IndexOrder,
    indexType: IndexType
  )(implicit idGen: IdGen): RemoteDirectedRelationshipUniqueIndexSeek =
    new RemoteDirectedRelationshipUniqueIndexSeek(
      Some(idName),
      Some(startNode),
      Some(endNode),
      typeToken,
      properties,
      valueExpr,
      argumentIds,
      indexOrder,
      indexType
    )(idGen)
}

/**
 * Similar to [[UndirectedRelationshipUniqueIndexSeek]] but in the context of a sharded properties database.
 */
case class RemoteUndirectedRelationshipUniqueIndexSeek(
  idName: Option[LogicalVariable],
  leftNode: Option[LogicalVariable],
  rightNode: Option[LogicalVariable],
  override val typeToken: RelationshipTypeToken,
  properties: Seq[IndexedProperty],
  valueExpr: QueryExpression[Expression],
  argumentIds: Set[LogicalVariable],
  indexOrder: IndexOrder,
  override val indexType: IndexType
)(implicit idGen: IdGen) extends RelationshipSingleTypeIndexSeekLeafPlan(idGen) {

  override def usedVariables: Set[LogicalVariable] = valueExpr.expressions.flatMap(_.dependencies).toSet

  override def withoutArgumentIds(argsToExclude: Set[LogicalVariable]): RemoteUndirectedRelationshipUniqueIndexSeek =
    copy(argumentIds = argumentIds -- argsToExclude)(SameId(this.id))

  override def removeArgumentIds(): RemoteUndirectedRelationshipUniqueIndexSeek =
    copy(argumentIds = Set.empty)(SameId(this.id))

  override def copyWithoutGettingValues: RemoteUndirectedRelationshipUniqueIndexSeek =
    copy(properties = properties.map(_.copy(getValueFromIndex = DoNotGetValue)))(SameId(this.id))

  override def withMappedProperties(f: IndexedProperty => IndexedProperty)
    : RemoteUndirectedRelationshipUniqueIndexSeek =
    copy(properties = properties.map(f))(SameId(this.id))

  override def unique: Boolean = true

  override def directed: Boolean = false

  override def updateVariables(
    idName: Option[LogicalVariable],
    leftNode: Option[LogicalVariable],
    rightNode: Option[LogicalVariable]
  ): RemoteUndirectedRelationshipUniqueIndexSeek =
    copy(idName = idName, leftNode = leftNode, rightNode = rightNode)(SameId(this.id))

  override def addArgumentIds(argsToAdd: Set[LogicalVariable]): LogicalLeafPlan =
    copy(argumentIds = argumentIds ++ argsToAdd)(SameId(this.id))

  override val distinctness: Distinctness = {
    valueExpr match {
      case _: SingleQueryExpression[_] =>
        AtMostOneRow
      case comp: CompositeQueryExpression[_] if comp.exact =>
        AtMostOneRow
      case _ =>
        NotDistinct
    }
  }
}

object RemoteUndirectedRelationshipUniqueIndexSeek {

  def apply(
    idName: LogicalVariable,
    leftNode: LogicalVariable,
    rightNode: LogicalVariable,
    typeToken: RelationshipTypeToken,
    properties: Seq[IndexedProperty],
    valueExpr: QueryExpression[Expression],
    argumentIds: Set[LogicalVariable],
    indexOrder: IndexOrder,
    indexType: IndexType
  )(implicit idGen: IdGen): RemoteUndirectedRelationshipUniqueIndexSeek =
    new RemoteUndirectedRelationshipUniqueIndexSeek(
      Some(idName),
      Some(leftNode),
      Some(rightNode),
      typeToken,
      properties,
      valueExpr,
      argumentIds,
      indexOrder,
      indexType
    )(idGen)
}

case class PropertyKeyNameOrder(propertyKeyName: PropertyKeyName, order: PropertyKeyNameOrder.Order)

object PropertyKeyNameOrder {
  sealed trait Order
  case object Ascending extends Order
  case object Descending extends Order
}

/**
 * Similar to [[RemoteBatchProperties]] but with property operations applied on the server.
 */
case class RemoteBatchPropertiesWithPushdownOperators(
  override val source: LogicalPlan,
  variable: LogicalVariable,
  entityType: org.neo4j.cypher.internal.expressions.EntityType,
  properties: Set[PropertyKeyName],
  predicates: Seq[Expression] = Seq.empty,
  distinctBy: Option[Expression] = None,
  orderBy: Seq[PropertyKeyNameOrder] = Seq.empty,
  limit: Option[Expression] = None,
  importedConstantValues: Set[Expression] = Set.empty,
  importedPerRowValues: Map[LogicalVariable, Expression] = Map.empty
)(idGen: IdGen) extends LogicalUnaryPlan(idGen) {
  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalUnaryPlan = copy(source = newLHS)(idGen)
  override val localAvailableSymbols: Set[LogicalVariable] = source.localAvailableSymbols

  override val distinctness: Distinctness = source.distinctness
}

/**
 * Cartesian Product
 *
 * {{{
 * for ( leftRow <- left )
 *   for ( rightRow <- right )
 *     produce (leftRow merge rightRow)
 * }}}
 */
case class CartesianProduct(
  override val left: LogicalPlan,
  override val right: LogicalPlan
)(implicit idGen: IdGen) extends LogicalBinaryPlan(idGen) {

  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalBinaryPlan = copy(left = newLHS)(idGen)
  override def withRhs(newRHS: LogicalPlan)(idGen: IdGen): LogicalBinaryPlan = copy(right = newRHS)(idGen)

  override val localAvailableSymbols: Set[LogicalVariable] = left.localAvailableSymbols ++ right.localAvailableSymbols

  override val distinctness: Distinctness = Distinctness.distinctColumnsOfBinaryPlan(left, right)
}

/**
 * This is a variation of apply, which only executes 'right' if all variables in 'items' != NO_VALUE.
 *
 * for ( leftRow <- left ) {
 *   if ( condition( leftRow ) ) {
 *     produce leftRow
 *   } else {
 *     right.setArgument( leftRow )
 *     for ( rightRow <- right ) {
 *       produce rightRow
 *     }
 *   }
 * }
 */
case class ConditionalApply(
  override val left: LogicalPlan,
  override val right: LogicalPlan,
  items: Seq[LogicalVariable]
)(
  implicit idGen: IdGen
) extends LogicalBinaryPlan(idGen) with ApplyPlan {

  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalBinaryPlan = copy(left = newLHS)(idGen)
  override def withRhs(newRHS: LogicalPlan)(idGen: IdGen): LogicalBinaryPlan = copy(right = newRHS)(idGen)

  override val localAvailableSymbols: Set[LogicalVariable] =
    left.localAvailableSymbols ++ right.localAvailableSymbols ++ items

  override val distinctness: Distinctness = Distinctness.distinctColumnsOfBinaryPlan(left, right)
}

/**
 * For each input row, create new nodes and relationships.
 */
case class Create(override val source: LogicalPlan, commands: Seq[CreateCommand])(
  implicit idGen: IdGen
) extends LogicalUnaryPlan(idGen) with UpdatingUnaryPlan {

  def nodes: Seq[CreateNode] = commands.collect {
    case c: CreateNode => c
  }

  def relationships: Seq[CreateRelationship] = commands.collect {
    case c: CreateRelationship => c
  }

  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalUnaryPlan with UpdatingUnaryPlan =
    copy(source = newLHS)(idGen)

  override val localAvailableSymbols: Set[LogicalVariable] = {
    source.localAvailableSymbols ++ commands.map(_.variable)
  }
}

/**
 * For each input row, delete the entity specified by 'expression'. Entity can be a node, relationship or path.
 */
case class DeleteExpression(override val source: LogicalPlan, expression: Expression)(implicit idGen: IdGen)
    extends LogicalUnaryPlan(idGen) with UpdatingUnaryPlan {

  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalUnaryPlan with UpdatingUnaryPlan =
    copy(source = newLHS)(idGen)

  override val localAvailableSymbols: Set[LogicalVariable] = source.localAvailableSymbols
}

/**
 * For each input row, delete the node specified by 'expression' from the graph.
 */
case class DeleteNode(override val source: LogicalPlan, expression: Expression)(implicit idGen: IdGen)
    extends LogicalUnaryPlan(idGen) with UpdatingUnaryPlan {

  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalUnaryPlan with UpdatingUnaryPlan =
    copy(source = newLHS)(idGen)

  override val localAvailableSymbols: Set[LogicalVariable] = source.localAvailableSymbols
}

/**
 * For each input row, delete the path specified by 'expression' from the graph.
 */
case class DeletePath(override val source: LogicalPlan, expression: Expression)(implicit idGen: IdGen)
    extends LogicalUnaryPlan(idGen) with UpdatingUnaryPlan {

  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalUnaryPlan with UpdatingUnaryPlan =
    copy(source = newLHS)(idGen)

  override val localAvailableSymbols: Set[LogicalVariable] = source.localAvailableSymbols
}

/**
 * For each input row, delete the relationship specified by 'expression' from the graph.
 */
case class DeleteRelationship(override val source: LogicalPlan, expression: Expression)(implicit idGen: IdGen)
    extends LogicalUnaryPlan(idGen) with UpdatingUnaryPlan {

  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalUnaryPlan with UpdatingUnaryPlan =
    copy(source = newLHS)(idGen)

  override val localAvailableSymbols: Set[LogicalVariable] = source.localAvailableSymbols
}

/**
 * For each input row, delete the entity specified by 'expression' from the graph. If the entity is a
 *   node) all it's relationships are also deleted
 *   path) all nodes in the path and all their relationships are deleted.
 */
case class DetachDeleteExpression(override val source: LogicalPlan, expression: Expression)(implicit idGen: IdGen)
    extends LogicalUnaryPlan(idGen) with UpdatingUnaryPlan {

  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalUnaryPlan with UpdatingUnaryPlan =
    copy(source = newLHS)(idGen)

  override val localAvailableSymbols: Set[LogicalVariable] = source.localAvailableSymbols
}

/**
 * For each input row, delete the node specified by 'expression' and all its relationships from the graph.
 */
case class DetachDeleteNode(override val source: LogicalPlan, expression: Expression)(implicit idGen: IdGen)
    extends LogicalUnaryPlan(idGen) with UpdatingUnaryPlan {

  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalUnaryPlan with UpdatingUnaryPlan =
    copy(source = newLHS)(idGen)

  override val localAvailableSymbols: Set[LogicalVariable] = source.localAvailableSymbols
}

/**
 * For each input row, delete the path specified by 'expression' from the graph. All nodes in the path and all their
 * relationships are deleted.
 */
case class DetachDeletePath(override val source: LogicalPlan, expression: Expression)(implicit idGen: IdGen)
    extends LogicalUnaryPlan(idGen) with UpdatingUnaryPlan {

  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalUnaryPlan with UpdatingUnaryPlan =
    copy(source = newLHS)(idGen)

  override val localAvailableSymbols: Set[LogicalVariable] = source.localAvailableSymbols
}

/**
 * Scans all relationships and produces one row for each relationship it finds.
 *
 * Given each found `relationship`, the rows will have the following structure:
 *
 *  - `{idName: relationship, startNode: relationship.startNode, endNode: relationship.endNode}`
 */
case class DirectedAllRelationshipsScan(
  idName: Option[LogicalVariable],
  startNode: Option[LogicalVariable],
  endNode: Option[LogicalVariable],
  argumentIds: Set[LogicalVariable]
)(implicit idGen: IdGen)
    extends RelationshipLogicalLeafPlan(idGen) with StableLeafPlan {

  override def usedVariables: Set[LogicalVariable] = Set.empty

  override def withoutArgumentIds(argsToExclude: Set[LogicalVariable]): DirectedAllRelationshipsScan =
    copy(argumentIds = argumentIds -- argsToExclude)(SameId(this.id))

  override def removeArgumentIds(): DirectedAllRelationshipsScan =
    copy(argumentIds = Set.empty)(SameId(this.id))

  override def leftNode: Option[LogicalVariable] = startNode

  override def rightNode: Option[LogicalVariable] = endNode

  override def directed: Boolean = true

  override val distinctness: Distinctness = idName.fold[Distinctness](NotDistinct)(DistinctColumns(_))

  override def addArgumentIds(argsToAdd: Set[LogicalVariable]): LogicalLeafPlan =
    copy(argumentIds = argumentIds ++ argsToAdd)(SameId(this.id))

  override def updateVariables(
    idName: Option[LogicalVariable],
    leftNode: Option[LogicalVariable],
    rightNode: Option[LogicalVariable]
  ): RelationshipLogicalLeafPlan =
    copy(idName = idName, startNode = leftNode, endNode = rightNode)(SameId(this.id))
}

object DirectedAllRelationshipsScan {

  def apply(
    idName: LogicalVariable,
    startNode: LogicalVariable,
    endNode: LogicalVariable,
    argumentIds: Set[LogicalVariable]
  )(implicit idGen: IdGen): DirectedAllRelationshipsScan =
    new DirectedAllRelationshipsScan(Some(idName), Some(startNode), Some(endNode), argumentIds)(idGen)
}

case class PartitionedDirectedAllRelationshipsScan(
  idName: Option[LogicalVariable],
  startNode: Option[LogicalVariable],
  endNode: Option[LogicalVariable],
  argumentIds: Set[LogicalVariable]
)(implicit idGen: IdGen)
    extends RelationshipLogicalLeafPlan(idGen) with StableLeafPlan with PartitionedScanPlan {

  override def usedVariables: Set[LogicalVariable] = Set.empty

  override def withoutArgumentIds(argsToExclude: Set[LogicalVariable]): PartitionedDirectedAllRelationshipsScan =
    copy(argumentIds = argumentIds -- argsToExclude)(SameId(this.id))

  override def removeArgumentIds(): PartitionedDirectedAllRelationshipsScan =
    copy(argumentIds = Set.empty)(SameId(this.id))

  override def leftNode: Option[LogicalVariable] = startNode

  override def rightNode: Option[LogicalVariable] = endNode

  override def directed: Boolean = true

  override val distinctness: Distinctness = idName.fold[Distinctness](NotDistinct)(DistinctColumns(_))

  override def addArgumentIds(argsToAdd: Set[LogicalVariable]): LogicalLeafPlan =
    copy(argumentIds = argumentIds ++ argsToAdd)(SameId(this.id))

  override def updateVariables(
    idName: Option[LogicalVariable],
    leftNode: Option[LogicalVariable],
    rightNode: Option[LogicalVariable]
  ): RelationshipLogicalLeafPlan =
    copy(idName = idName, startNode = leftNode, endNode = rightNode)(SameId(this.id))
}

/**
 * For each relationship element id in 'relIds', fetch the corresponding relationship. For each relationship,
 * produce one row containing:
 *   - argument
 *   - the relationship as 'idName'
 *   - the start node as 'startNode'
 *   - the end node as 'endNode'
 */
case class DirectedRelationshipByElementIdSeek(
  idName: Option[LogicalVariable],
  relIds: SeekableArgs,
  startNode: Option[LogicalVariable],
  endNode: Option[LogicalVariable],
  argumentIds: Set[LogicalVariable]
)(implicit idGen: IdGen)
    extends RelationshipLogicalLeafPlan(idGen) {

  override def usedVariables: Set[LogicalVariable] = relIds.expr.dependencies

  override def withoutArgumentIds(argsToExclude: Set[LogicalVariable]): DirectedRelationshipByElementIdSeek =
    copy(argumentIds = argumentIds -- argsToExclude)(SameId(this.id))

  override def removeArgumentIds(): DirectedRelationshipByElementIdSeek =
    copy(argumentIds = Set.empty)(SameId(this.id))

  override def leftNode: Option[LogicalVariable] = startNode

  override def rightNode: Option[LogicalVariable] = endNode

  override def directed: Boolean = true

  override def addArgumentIds(argsToAdd: Set[LogicalVariable]): LogicalLeafPlan =
    copy(argumentIds = argumentIds ++ argsToAdd)(SameId(this.id))

  override def updateVariables(
    idName: Option[LogicalVariable],
    leftNode: Option[LogicalVariable],
    rightNode: Option[LogicalVariable]
  ): RelationshipLogicalLeafPlan =
    copy(idName = idName, startNode = leftNode, endNode = rightNode)(SameId(this.id))
}

object DirectedRelationshipByElementIdSeek {

  def apply(
    idName: LogicalVariable,
    relIds: SeekableArgs,
    startNode: LogicalVariable,
    endNode: LogicalVariable,
    argumentIds: Set[LogicalVariable]
  )(implicit idGen: IdGen): DirectedRelationshipByElementIdSeek =
    new DirectedRelationshipByElementIdSeek(Some(idName), relIds, Some(startNode), Some(endNode), argumentIds)
}

/**
 * For each relationship id in 'relIds', fetch the corresponding relationship. For each relationship,
 * produce one row containing:
 *   - argument
 *   - the relationship as 'idName'
 *   - the start node as 'startNode'
 *   - the end node as 'endNode'
 */
case class DirectedRelationshipByIdSeek(
  idName: Option[LogicalVariable],
  relIds: SeekableArgs,
  startNode: Option[LogicalVariable],
  endNode: Option[LogicalVariable],
  argumentIds: Set[LogicalVariable]
)(implicit idGen: IdGen)
    extends RelationshipLogicalLeafPlan(idGen) {

  override def usedVariables: Set[LogicalVariable] = relIds.expr.dependencies

  override def withoutArgumentIds(argsToExclude: Set[LogicalVariable]): DirectedRelationshipByIdSeek =
    copy(argumentIds = argumentIds -- argsToExclude)(SameId(this.id))

  override def removeArgumentIds(): DirectedRelationshipByIdSeek =
    copy(argumentIds = Set.empty)(SameId(this.id))

  override def leftNode: Option[LogicalVariable] = startNode

  override def rightNode: Option[LogicalVariable] = endNode

  override def directed: Boolean = true

  override def addArgumentIds(argsToAdd: Set[LogicalVariable]): LogicalLeafPlan =
    copy(argumentIds = argumentIds ++ argsToAdd)(SameId(this.id))

  override def updateVariables(
    idName: Option[LogicalVariable],
    leftNode: Option[LogicalVariable],
    rightNode: Option[LogicalVariable]
  ): RelationshipLogicalLeafPlan =
    copy(idName = idName, startNode = leftNode, endNode = rightNode)(SameId(this.id))
}

object DirectedRelationshipByIdSeek {

  def apply(
    idName: LogicalVariable,
    relIds: SeekableArgs,
    startNode: LogicalVariable,
    endNode: LogicalVariable,
    argumentIds: Set[LogicalVariable]
  )(implicit idGen: IdGen): DirectedRelationshipByIdSeek =
    new DirectedRelationshipByIdSeek(Some(idName), relIds, Some(startNode), Some(endNode), argumentIds)(idGen)
}

/**
 * This operator does a full scan of an index, producing rows for all entries that contain a string value.
 *
 * Given each found `relationship`, the rows will have the following structure:
 *
 *  - `{idName: relationship, startNode: relationship.startNode, endNode: relationship.endNode}`
 */
case class DirectedRelationshipIndexContainsScan(
  idName: Option[LogicalVariable],
  startNode: Option[LogicalVariable],
  endNode: Option[LogicalVariable],
  override val typeToken: RelationshipTypeToken,
  property: IndexedProperty,
  valueExpr: Expression,
  argumentIds: Set[LogicalVariable],
  indexOrder: IndexOrder,
  override val indexType: IndexType
)(implicit idGen: IdGen)
    extends RelationshipSingleTypeIndexLeafPlan(idGen) with StableLeafPlan {

  override def properties: Seq[IndexedProperty] = Seq(property)

  override def usedVariables: Set[LogicalVariable] = valueExpr.dependencies

  override def withoutArgumentIds(argsToExclude: Set[LogicalVariable]): DirectedRelationshipIndexContainsScan =
    copy(argumentIds = argumentIds -- argsToExclude)(SameId(this.id))

  override def removeArgumentIds(): DirectedRelationshipIndexContainsScan =
    copy(argumentIds = Set.empty)(SameId(this.id))

  override def copyWithoutGettingValues: DirectedRelationshipIndexContainsScan =
    copy(property = property.copy(getValueFromIndex = DoNotGetValue))(SameId(this.id))

  override def withMappedProperties(f: IndexedProperty => IndexedProperty): RelationshipIndexLeafPlan =
    copy(property = f(property))(SameId(this.id))

  override def leftNode: Option[LogicalVariable] = startNode

  override def rightNode: Option[LogicalVariable] = endNode

  override def directed: Boolean = true

  override def addArgumentIds(argsToAdd: Set[LogicalVariable]): LogicalLeafPlan =
    copy(argumentIds = argumentIds ++ argsToAdd)(SameId(this.id))

  override def updateVariables(
    idName: Option[LogicalVariable],
    leftNode: Option[LogicalVariable],
    rightNode: Option[LogicalVariable]
  ): RelationshipLogicalLeafPlan =
    copy(idName = idName, startNode = leftNode, endNode = rightNode)(SameId(this.id))
}

object DirectedRelationshipIndexContainsScan {

  def apply(
    idName: LogicalVariable,
    startNode: LogicalVariable,
    endNode: LogicalVariable,
    typeToken: RelationshipTypeToken,
    property: IndexedProperty,
    valueExpr: Expression,
    argumentIds: Set[LogicalVariable],
    indexOrder: IndexOrder,
    indexType: IndexType
  )(implicit idGen: IdGen) = new DirectedRelationshipIndexContainsScan(
    Some(idName),
    Some(startNode),
    Some(endNode),
    typeToken,
    property,
    valueExpr,
    argumentIds,
    indexOrder,
    indexType
  )

}

/**
 * This operator does a full scan of an index, producing rows for all entries that end with a string value
 *
 * Given each found `relationship`, the rows will have the following structure:
 *
 *  - `{idName: relationship, startNode: relationship.startNode, endNode: relationship.endNode}`
 */
case class DirectedRelationshipIndexEndsWithScan(
  idName: Option[LogicalVariable],
  startNode: Option[LogicalVariable],
  endNode: Option[LogicalVariable],
  override val typeToken: RelationshipTypeToken,
  property: IndexedProperty,
  valueExpr: Expression,
  argumentIds: Set[LogicalVariable],
  indexOrder: IndexOrder,
  override val indexType: IndexType
)(implicit idGen: IdGen)
    extends RelationshipSingleTypeIndexLeafPlan(idGen) with StableLeafPlan {

  override def properties: Seq[IndexedProperty] = Seq(property)

  override def usedVariables: Set[LogicalVariable] = valueExpr.dependencies

  override def withoutArgumentIds(argsToExclude: Set[LogicalVariable]): DirectedRelationshipIndexEndsWithScan =
    copy(argumentIds = argumentIds -- argsToExclude)(SameId(this.id))

  override def removeArgumentIds(): DirectedRelationshipIndexEndsWithScan =
    copy(argumentIds = Set.empty)(SameId(this.id))

  override def copyWithoutGettingValues: DirectedRelationshipIndexEndsWithScan =
    copy(property = property.copy(getValueFromIndex = DoNotGetValue))(SameId(this.id))

  override def withMappedProperties(f: IndexedProperty => IndexedProperty): DirectedRelationshipIndexEndsWithScan =
    copy(property = f(property))(SameId(this.id))

  override def leftNode: Option[LogicalVariable] = startNode

  override def rightNode: Option[LogicalVariable] = endNode

  override def directed: Boolean = true

  override def addArgumentIds(argsToAdd: Set[LogicalVariable]): LogicalLeafPlan =
    copy(argumentIds = argumentIds ++ argsToAdd)(SameId(this.id))

  override def updateVariables(
    idName: Option[LogicalVariable],
    leftNode: Option[LogicalVariable],
    rightNode: Option[LogicalVariable]
  ): RelationshipLogicalLeafPlan =
    copy(idName = idName, startNode = leftNode, endNode = rightNode)(SameId(this.id))
}

object DirectedRelationshipIndexEndsWithScan {

  def apply(
    idName: LogicalVariable,
    startNode: LogicalVariable,
    endNode: LogicalVariable,
    typeToken: RelationshipTypeToken,
    property: IndexedProperty,
    valueExpr: Expression,
    argumentIds: Set[LogicalVariable],
    indexOrder: IndexOrder,
    indexType: IndexType
  )(implicit idGen: IdGen) = new DirectedRelationshipIndexEndsWithScan(
    Some(idName),
    Some(startNode),
    Some(endNode),
    typeToken,
    property,
    valueExpr,
    argumentIds,
    indexOrder,
    indexType
  )
}

/**
 * This operator does a full scan of an index, producing one row per entry.
 *
 *
 *  - `{idName: relationship, startNode: relationship.startNode, endNode: relationship.endNode}`
 */
case class DirectedRelationshipIndexScan(
  idName: Option[LogicalVariable],
  startNode: Option[LogicalVariable],
  endNode: Option[LogicalVariable],
  override val typeToken: RelationshipTypeToken,
  properties: Seq[IndexedProperty],
  argumentIds: Set[LogicalVariable],
  indexOrder: IndexOrder,
  override val indexType: IndexType,
  supportPartitionedScan: Boolean
)(implicit idGen: IdGen)
    extends RelationshipSingleTypeIndexLeafPlan(idGen) with StableLeafPlan {

  override def usedVariables: Set[LogicalVariable] = Set.empty

  override def withoutArgumentIds(argsToExclude: Set[LogicalVariable]): DirectedRelationshipIndexScan =
    copy(argumentIds = argumentIds -- argsToExclude)(SameId(this.id))

  override def removeArgumentIds(): DirectedRelationshipIndexScan =
    copy(argumentIds = Set.empty)(SameId(this.id))

  override def copyWithoutGettingValues: DirectedRelationshipIndexScan =
    copy(properties = properties.map(_.copy(getValueFromIndex = DoNotGetValue)))(SameId(this.id))

  override def withMappedProperties(f: IndexedProperty => IndexedProperty): DirectedRelationshipIndexScan =
    copy(properties = properties.map(f))(SameId(this.id))

  override def leftNode: Option[LogicalVariable] = startNode

  override def rightNode: Option[LogicalVariable] = endNode

  override def directed: Boolean = true

  override def addArgumentIds(argsToAdd: Set[LogicalVariable]): LogicalLeafPlan =
    copy(argumentIds = argumentIds ++ argsToAdd)(SameId(this.id))

  override def updateVariables(
    idName: Option[LogicalVariable],
    leftNode: Option[LogicalVariable],
    rightNode: Option[LogicalVariable]
  ): RelationshipLogicalLeafPlan =
    copy(idName = idName, startNode = leftNode, endNode = rightNode)(SameId(this.id))
}

object DirectedRelationshipIndexScan {

  def apply(
    idName: LogicalVariable,
    startNode: LogicalVariable,
    endNode: LogicalVariable,
    typeToken: RelationshipTypeToken,
    properties: Seq[IndexedProperty],
    argumentIds: Set[LogicalVariable],
    indexOrder: IndexOrder,
    indexType: IndexType,
    supportPartitionedScan: Boolean
  )(implicit idGen: IdGen) =
    new DirectedRelationshipIndexScan(
      Some(idName),
      Some(startNode),
      Some(endNode),
      typeToken,
      properties,
      argumentIds,
      indexOrder,
      indexType,
      supportPartitionedScan
    )
}

case class PartitionedDirectedRelationshipIndexScan(
  idName: Option[LogicalVariable],
  startNode: Option[LogicalVariable],
  endNode: Option[LogicalVariable],
  override val typeToken: RelationshipTypeToken,
  properties: Seq[IndexedProperty],
  argumentIds: Set[LogicalVariable],
  override val indexType: IndexType
)(implicit idGen: IdGen)
    extends RelationshipSingleTypeIndexLeafPlan(idGen) with StableLeafPlan with PartitionedScanPlan {

  override def usedVariables: Set[LogicalVariable] = Set.empty

  override def withoutArgumentIds(argsToExclude: Set[LogicalVariable]): PartitionedDirectedRelationshipIndexScan =
    copy(argumentIds = argumentIds -- argsToExclude)(SameId(this.id))

  override def removeArgumentIds(): PartitionedDirectedRelationshipIndexScan =
    copy(argumentIds = Set.empty)(SameId(this.id))

  override def copyWithoutGettingValues: PartitionedDirectedRelationshipIndexScan =
    copy(properties = properties.map(_.copy(getValueFromIndex = DoNotGetValue)))(SameId(this.id))

  override def withMappedProperties(f: IndexedProperty => IndexedProperty): PartitionedDirectedRelationshipIndexScan =
    copy(properties = properties.map(f))(SameId(this.id))

  override def leftNode: Option[LogicalVariable] = startNode

  override def rightNode: Option[LogicalVariable] = endNode

  override def directed: Boolean = true

  override def indexOrder: IndexOrder = IndexOrderNone

  override def addArgumentIds(argsToAdd: Set[LogicalVariable]): LogicalLeafPlan =
    copy(argumentIds = argumentIds ++ argsToAdd)(SameId(this.id))

  override def updateVariables(
    idName: Option[LogicalVariable],
    leftNode: Option[LogicalVariable],
    rightNode: Option[LogicalVariable]
  ): RelationshipLogicalLeafPlan =
    copy(idName = idName, startNode = leftNode, endNode = rightNode)(SameId(this.id))
}

/**
 * For every relationship with the given type and property values, produces rows with that relationship.
 *
 * Given each found `relationship`, the rows will have the following structure:
 *
 *  - `{idName: relationship, startNode: relationship.startNode, endNode: relationship.endNode}`
 */
case class DirectedRelationshipIndexSeek(
  idName: Option[LogicalVariable],
  startNode: Option[LogicalVariable],
  endNode: Option[LogicalVariable],
  override val typeToken: RelationshipTypeToken,
  properties: Seq[IndexedProperty],
  valueExpr: QueryExpression[Expression],
  argumentIds: Set[LogicalVariable],
  indexOrder: IndexOrder,
  override val indexType: IndexType,
  supportPartitionedScan: Boolean
)(implicit idGen: IdGen) extends RelationshipSingleTypeIndexSeekLeafPlan(idGen) with StableLeafPlan {

  override def usedVariables: Set[LogicalVariable] = valueExpr.expressions.flatMap(_.dependencies).toSet

  override def withoutArgumentIds(argsToExclude: Set[LogicalVariable]): DirectedRelationshipIndexSeek =
    copy(argumentIds = argumentIds -- argsToExclude)(SameId(this.id))

  override def removeArgumentIds(): DirectedRelationshipIndexSeek =
    copy(argumentIds = Set.empty)(SameId(this.id))

  override def copyWithoutGettingValues: DirectedRelationshipIndexSeek =
    copy(properties = properties.map(_.copy(getValueFromIndex = DoNotGetValue)))(SameId(this.id))

  override def withMappedProperties(f: IndexedProperty => IndexedProperty): DirectedRelationshipIndexSeek =
    copy(properties = properties.map(f))(SameId(this.id))

  override def leftNode: Option[LogicalVariable] = startNode

  override def rightNode: Option[LogicalVariable] = endNode

  override def unique: Boolean = false

  override def directed: Boolean = true

  override def updateVariables(
    idName: Option[LogicalVariable],
    leftNode: Option[LogicalVariable],
    rightNode: Option[LogicalVariable]
  ): DirectedRelationshipIndexSeek =
    copy(idName = idName, startNode = leftNode, endNode = rightNode)(SameId(this.id))

  override def addArgumentIds(argsToAdd: Set[LogicalVariable]): LogicalLeafPlan =
    copy(argumentIds = argumentIds ++ argsToAdd)(SameId(this.id))
}

case class PartitionedDirectedRelationshipIndexSeek(
  idName: Option[LogicalVariable],
  startNode: Option[LogicalVariable],
  endNode: Option[LogicalVariable],
  override val typeToken: RelationshipTypeToken,
  properties: Seq[IndexedProperty],
  valueExpr: QueryExpression[Expression],
  argumentIds: Set[LogicalVariable],
  override val indexType: IndexType
)(implicit idGen: IdGen) extends RelationshipSingleTypeIndexSeekLeafPlan(idGen) with StableLeafPlan
    with PartitionedScanPlan {

  override def indexOrder: IndexOrder = IndexOrderNone

  override def usedVariables: Set[LogicalVariable] = valueExpr.expressions.flatMap(_.dependencies).toSet

  override def withoutArgumentIds(argsToExclude: Set[LogicalVariable]): PartitionedDirectedRelationshipIndexSeek =
    copy(argumentIds = argumentIds -- argsToExclude)(SameId(this.id))

  override def removeArgumentIds(): PartitionedDirectedRelationshipIndexSeek =
    copy(argumentIds = Set.empty)(SameId(this.id))

  override def copyWithoutGettingValues: PartitionedDirectedRelationshipIndexSeek =
    copy(properties = properties.map(_.copy(getValueFromIndex = DoNotGetValue)))(SameId(this.id))

  override def withMappedProperties(f: IndexedProperty => IndexedProperty): PartitionedDirectedRelationshipIndexSeek =
    copy(properties = properties.map(f))(SameId(this.id))

  override def leftNode: Option[LogicalVariable] = startNode

  override def rightNode: Option[LogicalVariable] = endNode

  override def unique: Boolean = false

  override def directed: Boolean = true

  override def updateVariables(
    idName: Option[LogicalVariable],
    leftNode: Option[LogicalVariable],
    rightNode: Option[LogicalVariable]
  ): PartitionedDirectedRelationshipIndexSeek =
    copy(idName = idName, startNode = leftNode, endNode = rightNode)(SameId(this.id))

  override def addArgumentIds(argsToAdd: Set[LogicalVariable]): LogicalLeafPlan =
    copy(argumentIds = argumentIds ++ argsToAdd)(SameId(this.id))
}

object DirectedRelationshipIndexSeek extends IndexSeekNames {
  override val PLAN_DESCRIPTION_INDEX_SCAN_NAME = "DirectedRelationshipIndexScan"
  override val PLAN_DESCRIPTION_INDEX_SEEK_NAME = "DirectedRelationshipIndexSeek"
  override val PLAN_DESCRIPTION_INDEX_SEEK_RANGE_NAME = "DirectedRelationshipIndexSeekByRange"
  override val PLAN_DESCRIPTION_UNIQUE_INDEX_SEEK_NAME = "DirectedRelationshipUniqueIndexSeek"
  override val PLAN_DESCRIPTION_UNIQUE_INDEX_SEEK_RANGE_NAME = "DirectedRelationshipUniqueIndexSeekByRange"
  override val PLAN_DESCRIPTION_UNIQUE_LOCKING_INDEX_SEEK_NAME = "DirectedRelationshipUniqueIndexSeek(Locking)"

  def apply(
    idName: LogicalVariable,
    startNode: LogicalVariable,
    endNode: LogicalVariable,
    typeToken: RelationshipTypeToken,
    properties: Seq[IndexedProperty],
    valueExpr: QueryExpression[Expression],
    argumentIds: Set[LogicalVariable],
    indexOrder: IndexOrder,
    indexType: IndexType,
    supportPartitionedScan: Boolean
  )(implicit idGen: IdGen): DirectedRelationshipIndexSeek =
    new DirectedRelationshipIndexSeek(
      Some(idName),
      Some(startNode),
      Some(endNode),
      typeToken,
      properties,
      valueExpr,
      argumentIds,
      indexOrder,
      indexType,
      supportPartitionedScan
    )(idGen)
}

case class DirectedRelationshipVectorIndexSearch(
  idName: Option[LogicalVariable],
  startNode: Option[LogicalVariable],
  endNode: Option[LogicalVariable],
  override val typeTokens: Seq[RelationshipTypeToken],
  properties: Seq[IndexedProperty],
  score: Option[LogicalVariable],
  indexName: String,
  vector: Expression,
  limit: Expression,
  entityFilter: EntityFilterQueryExpression[Expression],
  maybePropertyFilter: Option[QueryExpression[Expression]],
  argumentIds: Set[LogicalVariable]
)(implicit idGen: IdGen) extends RelationshipIndexLeafPlan(idGen) with StableLeafPlan {

  override val localAvailableSymbols: Set[LogicalVariable] = argumentIds ++ idName ++ leftNode ++ rightNode ++ score

  override def usedVariables: Set[LogicalVariable] =
    vector.dependencies ++ limit.dependencies ++ entityFilter.expressions.flatMap(
      _.dependencies
    ) ++ maybePropertyFilter.map(
      _.expressions.flatMap(_.dependencies)
    ).getOrElse(Set.empty)

  override def withoutArgumentIds(argsToExclude: Set[LogicalVariable]): DirectedRelationshipVectorIndexSearch =
    copy(argumentIds = argumentIds -- argsToExclude)(SameId(this.id))

  override def removeArgumentIds(): DirectedRelationshipVectorIndexSearch =
    copy(argumentIds = Set.empty)(SameId(this.id))

  override def copyWithoutGettingValues: DirectedRelationshipVectorIndexSearch =
    copy(properties = properties.map(_.copy(getValueFromIndex = DoNotGetValue)))(SameId(this.id))

  override def withMappedProperties(f: IndexedProperty => IndexedProperty): DirectedRelationshipVectorIndexSearch =
    copy(properties = properties.map(f))(SameId(this.id))

  override def leftNode: Option[LogicalVariable] = startNode

  override def rightNode: Option[LogicalVariable] = endNode

  override def directed: Boolean = true

  override def updateVariables(
    idName: Option[LogicalVariable],
    leftNode: Option[LogicalVariable],
    rightNode: Option[LogicalVariable]
  ): DirectedRelationshipVectorIndexSearch =
    copy(idName = idName, startNode = leftNode, endNode = rightNode)(SameId(this.id))

  override def addArgumentIds(argsToAdd: Set[LogicalVariable]): LogicalLeafPlan =
    copy(argumentIds = argumentIds ++ argsToAdd)(SameId(this.id))

  override def indexType: IndexType = IndexType.VECTOR

  override def indexOrder: IndexOrder = IndexOrderNone
}

case class UndirectedRelationshipVectorIndexSearch(
  idName: Option[LogicalVariable],
  startNode: Option[LogicalVariable],
  endNode: Option[LogicalVariable],
  override val typeTokens: Seq[RelationshipTypeToken],
  properties: Seq[IndexedProperty],
  score: Option[LogicalVariable],
  indexName: String,
  vector: Expression,
  limit: Expression,
  entityFilter: EntityFilterQueryExpression[Expression],
  maybePropertyFilter: Option[QueryExpression[Expression]],
  argumentIds: Set[LogicalVariable]
)(implicit idGen: IdGen) extends RelationshipIndexLeafPlan(idGen) with StableLeafPlan {

  override val localAvailableSymbols: Set[LogicalVariable] = argumentIds ++ idName ++ leftNode ++ rightNode ++ score

  override def usedVariables: Set[LogicalVariable] =
    vector.dependencies ++ limit.dependencies ++ entityFilter.expressions.flatMap(
      _.dependencies
    ) ++ maybePropertyFilter.map(
      _.expressions.flatMap(_.dependencies)
    ).getOrElse(Set.empty)

  override def withoutArgumentIds(argsToExclude: Set[LogicalVariable]): UndirectedRelationshipVectorIndexSearch =
    copy(argumentIds = argumentIds -- argsToExclude)(SameId(this.id))

  override def removeArgumentIds(): UndirectedRelationshipVectorIndexSearch =
    copy(argumentIds = Set.empty)(SameId(this.id))

  override def copyWithoutGettingValues: UndirectedRelationshipVectorIndexSearch =
    copy(properties = properties.map(_.copy(getValueFromIndex = DoNotGetValue)))(SameId(this.id))

  override def withMappedProperties(f: IndexedProperty => IndexedProperty): UndirectedRelationshipVectorIndexSearch =
    copy(properties = properties.map(f))(SameId(this.id))

  override def leftNode: Option[LogicalVariable] = startNode

  override def rightNode: Option[LogicalVariable] = endNode

  override def directed: Boolean = false

  override def updateVariables(
    idName: Option[LogicalVariable],
    leftNode: Option[LogicalVariable],
    rightNode: Option[LogicalVariable]
  ): UndirectedRelationshipVectorIndexSearch =
    copy(idName = idName, startNode = leftNode, endNode = rightNode)(SameId(this.id))

  override def addArgumentIds(argsToAdd: Set[LogicalVariable]): LogicalLeafPlan =
    copy(argumentIds = argumentIds ++ argsToAdd)(SameId(this.id))

  override def indexType: IndexType = IndexType.VECTOR

  override def indexOrder: IndexOrder = IndexOrderNone
}

case class DirectedRelationshipFulltextIndexSearch(
  idName: Option[LogicalVariable],
  startNode: Option[LogicalVariable],
  endNode: Option[LogicalVariable],
  override val typeTokens: Seq[RelationshipTypeToken],
  properties: Seq[IndexedProperty],
  score: Option[LogicalVariable],
  indexName: String,
  queryString: Expression,
  limit: Expression,
  analyzer: Option[Expression],
  skip: Option[Expression],
  entityFilter: EntityFilterQueryExpression[Expression],
  argumentIds: Set[LogicalVariable]
)(implicit idGen: IdGen) extends RelationshipIndexLeafPlan(idGen) with StableLeafPlan {

  override val localAvailableSymbols: Set[LogicalVariable] = argumentIds ++ idName ++ leftNode ++ rightNode ++ score

  override def usedVariables: Set[LogicalVariable] =
    queryString.dependencies ++
      analyzer.map(_.dependencies).getOrElse(Set.empty) ++
      skip.map(_.dependencies).getOrElse(Set.empty) ++
      limit.dependencies ++ entityFilter.expressions.flatMap(
        _.dependencies
      )

  override def withoutArgumentIds(argsToExclude: Set[LogicalVariable]): DirectedRelationshipFulltextIndexSearch =
    copy(argumentIds = argumentIds -- argsToExclude)(SameId(this.id))

  override def removeArgumentIds(): DirectedRelationshipFulltextIndexSearch =
    copy(argumentIds = Set.empty)(SameId(this.id))

  override def copyWithoutGettingValues: DirectedRelationshipFulltextIndexSearch =
    copy(properties = properties.map(_.copy(getValueFromIndex = DoNotGetValue)))(SameId(this.id))

  override def withMappedProperties(f: IndexedProperty => IndexedProperty): DirectedRelationshipFulltextIndexSearch =
    copy(properties = properties.map(f))(SameId(this.id))

  override def leftNode: Option[LogicalVariable] = startNode

  override def rightNode: Option[LogicalVariable] = endNode

  override def directed: Boolean = true

  override def updateVariables(
    idName: Option[LogicalVariable],
    leftNode: Option[LogicalVariable],
    rightNode: Option[LogicalVariable]
  ): DirectedRelationshipFulltextIndexSearch =
    copy(idName = idName, startNode = leftNode, endNode = rightNode)(SameId(this.id))

  override def addArgumentIds(argsToAdd: Set[LogicalVariable]): LogicalLeafPlan =
    copy(argumentIds = argumentIds ++ argsToAdd)(SameId(this.id))

  override def indexType: IndexType = IndexType.FULLTEXT

  override def indexOrder: IndexOrder = IndexOrderNone
}

case class UndirectedRelationshipFulltextIndexSearch(
  idName: Option[LogicalVariable],
  startNode: Option[LogicalVariable],
  endNode: Option[LogicalVariable],
  override val typeTokens: Seq[RelationshipTypeToken],
  properties: Seq[IndexedProperty],
  score: Option[LogicalVariable],
  indexName: String,
  queryString: Expression,
  limit: Expression,
  analyzer: Option[Expression],
  skip: Option[Expression],
  entityFilter: EntityFilterQueryExpression[Expression],
  argumentIds: Set[LogicalVariable]
)(implicit idGen: IdGen) extends RelationshipIndexLeafPlan(idGen) with StableLeafPlan {

  override val localAvailableSymbols: Set[LogicalVariable] = argumentIds ++ idName ++ leftNode ++ rightNode ++ score

  override def usedVariables: Set[LogicalVariable] =
    queryString.dependencies ++
      analyzer.map(_.dependencies).getOrElse(Set.empty) ++
      skip.map(_.dependencies).getOrElse(Set.empty) ++
      limit.dependencies ++ entityFilter.expressions.flatMap(
        _.dependencies
      )

  override def withoutArgumentIds(argsToExclude: Set[LogicalVariable]): UndirectedRelationshipFulltextIndexSearch =
    copy(argumentIds = argumentIds -- argsToExclude)(SameId(this.id))

  override def removeArgumentIds(): UndirectedRelationshipFulltextIndexSearch =
    copy(argumentIds = Set.empty)(SameId(this.id))

  override def copyWithoutGettingValues: UndirectedRelationshipFulltextIndexSearch =
    copy(properties = properties.map(_.copy(getValueFromIndex = DoNotGetValue)))(SameId(this.id))

  override def withMappedProperties(f: IndexedProperty => IndexedProperty): UndirectedRelationshipFulltextIndexSearch =
    copy(properties = properties.map(f))(SameId(this.id))

  override def leftNode: Option[LogicalVariable] = startNode

  override def rightNode: Option[LogicalVariable] = endNode

  override def directed: Boolean = false

  override def updateVariables(
    idName: Option[LogicalVariable],
    leftNode: Option[LogicalVariable],
    rightNode: Option[LogicalVariable]
  ): UndirectedRelationshipFulltextIndexSearch =
    copy(idName = idName, startNode = leftNode, endNode = rightNode)(SameId(this.id))

  override def addArgumentIds(argsToAdd: Set[LogicalVariable]): LogicalLeafPlan =
    copy(argumentIds = argumentIds ++ argsToAdd)(SameId(this.id))

  override def indexType: IndexType = IndexType.FULLTEXT

  override def indexOrder: IndexOrder = IndexOrderNone
}

/**
 * Scans the relationship by type and produces one row for each relationship it finds.
 *
 * Given each found `relationship`, the rows will have the following structure:
 *
 *  - `{idName: relationship, startNode: relationship.startNode, endNode: relationship.endNode}`
 */
case class DirectedRelationshipTypeScan(
  idName: Option[LogicalVariable],
  startNode: Option[LogicalVariable],
  relType: RelTypeName,
  endNode: Option[LogicalVariable],
  argumentIds: Set[LogicalVariable],
  indexOrder: IndexOrder
)(implicit idGen: IdGen)
    extends RelationshipLogicalLeafPlan(idGen) with RelationshipTypeScan with StableLeafPlan {

  override def usedVariables: Set[LogicalVariable] = Set.empty

  override def withoutArgumentIds(argsToExclude: Set[LogicalVariable]): DirectedRelationshipTypeScan =
    copy(argumentIds = argumentIds -- argsToExclude)(SameId(this.id))

  override def removeArgumentIds(): DirectedRelationshipTypeScan =
    copy(argumentIds = Set.empty)(SameId(this.id))

  override def leftNode: Option[LogicalVariable] = startNode

  override def rightNode: Option[LogicalVariable] = endNode

  override def directed: Boolean = true

  override def addArgumentIds(argsToAdd: Set[LogicalVariable]): LogicalLeafPlan =
    copy(argumentIds = argumentIds ++ argsToAdd)(SameId(this.id))

  override def updateVariables(
    idName: Option[LogicalVariable],
    leftNode: Option[LogicalVariable],
    rightNode: Option[LogicalVariable]
  ): RelationshipLogicalLeafPlan =
    copy(idName = idName, startNode = leftNode, endNode = rightNode)(SameId(this.id))
}

object DirectedRelationshipTypeScan {

  def apply(
    idName: LogicalVariable,
    startNode: LogicalVariable,
    relType: RelTypeName,
    endNode: LogicalVariable,
    argumentIds: Set[LogicalVariable],
    indexOrder: IndexOrder
  )(implicit idGen: IdGen): DirectedRelationshipTypeScan =
    new DirectedRelationshipTypeScan(Some(idName), Some(startNode), relType, Some(endNode), argumentIds, indexOrder)
}

case class DynamicDirectedRelationshipTypeLookup(
  idName: Option[LogicalVariable],
  startNode: Option[LogicalVariable],
  relType: DynamicElement,
  endNode: Option[LogicalVariable],
  argumentIds: Set[LogicalVariable],
  indexOrder: IndexOrder,
  propertyPredicates: Map[PropertyKeyToken, Expression]
)(implicit idGen: IdGen)
    extends RelationshipLogicalLeafPlan(idGen) with RelationshipTypeScan with StableLeafPlan {

  override def usedVariables: Set[LogicalVariable] = relType.dependencies

  override def withoutArgumentIds(argsToExclude: Set[LogicalVariable]): DynamicDirectedRelationshipTypeLookup =
    copy(argumentIds = argumentIds -- argsToExclude)(SameId(this.id))

  override def removeArgumentIds(): DynamicDirectedRelationshipTypeLookup =
    copy(argumentIds = Set.empty)(SameId(this.id))

  override def leftNode: Option[LogicalVariable] = startNode

  override def rightNode: Option[LogicalVariable] = endNode

  override def directed: Boolean = true

  override def addArgumentIds(argsToAdd: Set[LogicalVariable]): LogicalLeafPlan =
    copy(argumentIds = argumentIds ++ argsToAdd)(SameId(this.id))

  override def updateVariables(
    idName: Option[LogicalVariable],
    leftNode: Option[LogicalVariable],
    rightNode: Option[LogicalVariable]
  ): RelationshipLogicalLeafPlan =
    copy(idName = idName, startNode = leftNode, endNode = rightNode)(SameId(this.id))
}

case class PartitionedDirectedRelationshipTypeScan(
  idName: Option[LogicalVariable],
  startNode: Option[LogicalVariable],
  relType: RelTypeName,
  endNode: Option[LogicalVariable],
  argumentIds: Set[LogicalVariable]
)(implicit idGen: IdGen)
    extends RelationshipLogicalLeafPlan(idGen) with RelationshipTypeScan with StableLeafPlan with PartitionedScanPlan {

  override def usedVariables: Set[LogicalVariable] = Set.empty

  override def withoutArgumentIds(argsToExclude: Set[LogicalVariable]): PartitionedDirectedRelationshipTypeScan =
    copy(argumentIds = argumentIds -- argsToExclude)(SameId(this.id))

  override def removeArgumentIds(): PartitionedDirectedRelationshipTypeScan =
    copy(argumentIds = Set.empty)(SameId(this.id))

  override def leftNode: Option[LogicalVariable] = startNode

  override def rightNode: Option[LogicalVariable] = endNode

  override def directed: Boolean = true

  override def addArgumentIds(argsToAdd: Set[LogicalVariable]): LogicalLeafPlan =
    copy(argumentIds = argumentIds ++ argsToAdd)(SameId(this.id))

  override def updateVariables(
    idName: Option[LogicalVariable],
    leftNode: Option[LogicalVariable],
    rightNode: Option[LogicalVariable]
  ): RelationshipLogicalLeafPlan =
    copy(idName = idName, startNode = leftNode, endNode = rightNode)(SameId(this.id))
}

/**
 * Produces one or zero rows containing relationship per given type and property value combination.
 *
 * This operator is used on type/property combinations under uniqueness constraint.
 *
 * Given each found `relationship`, the rows will have the following structure:
 *
 *  - `{idName: relationship, startNode: relationship.startNode, endNode: relationship.endNode}`
 */
case class DirectedRelationshipUniqueIndexSeek(
  idName: Option[LogicalVariable],
  startNode: Option[LogicalVariable],
  endNode: Option[LogicalVariable],
  override val typeToken: RelationshipTypeToken,
  properties: Seq[IndexedProperty],
  valueExpr: QueryExpression[Expression],
  argumentIds: Set[LogicalVariable],
  indexOrder: IndexOrder,
  override val indexType: IndexType
)(implicit idGen: IdGen) extends RelationshipSingleTypeIndexSeekLeafPlan(idGen) with StableLeafPlan {

  override def usedVariables: Set[LogicalVariable] = valueExpr.expressions.flatMap(_.dependencies).toSet

  override def withoutArgumentIds(argsToExclude: Set[LogicalVariable]): DirectedRelationshipUniqueIndexSeek =
    copy(argumentIds = argumentIds -- argsToExclude)(SameId(this.id))

  override def removeArgumentIds(): DirectedRelationshipUniqueIndexSeek =
    copy(argumentIds = Set.empty)(SameId(this.id))

  override def copyWithoutGettingValues: DirectedRelationshipUniqueIndexSeek =
    copy(properties = properties.map(_.copy(getValueFromIndex = DoNotGetValue)))(SameId(this.id))

  override def withMappedProperties(f: IndexedProperty => IndexedProperty): DirectedRelationshipUniqueIndexSeek =
    copy(properties = properties.map(f))(SameId(this.id))

  override def leftNode: Option[LogicalVariable] = startNode

  override def rightNode: Option[LogicalVariable] = endNode

  override def unique: Boolean = true

  override def directed: Boolean = true

  override def updateVariables(
    idName: Option[LogicalVariable],
    leftNode: Option[LogicalVariable],
    rightNode: Option[LogicalVariable]
  ): DirectedRelationshipUniqueIndexSeek =
    copy(idName = idName, startNode = leftNode, endNode = rightNode)(SameId(this.id))

  override def addArgumentIds(argsToAdd: Set[LogicalVariable]): LogicalLeafPlan =
    copy(argumentIds = argumentIds ++ argsToAdd)(SameId(this.id))

  override val distinctness: Distinctness = {
    valueExpr match {
      case _: SingleQueryExpression[_] =>
        AtMostOneRow
      case comp: CompositeQueryExpression[_] if comp.exact =>
        AtMostOneRow
      case _ =>
        /** see [[RelationshipIndexLeafPlan.distinctness]] */
        NotDistinct
    }
  }
}

object DirectedRelationshipUniqueIndexSeek {

  def apply(
    idName: LogicalVariable,
    startNode: LogicalVariable,
    endNode: LogicalVariable,
    typeToken: RelationshipTypeToken,
    properties: Seq[IndexedProperty],
    valueExpr: QueryExpression[Expression],
    argumentIds: Set[LogicalVariable],
    indexOrder: IndexOrder,
    indexType: IndexType
  )(implicit idGen: IdGen): DirectedRelationshipUniqueIndexSeek =
    new DirectedRelationshipUniqueIndexSeek(
      Some(idName),
      Some(startNode),
      Some(endNode),
      typeToken,
      properties,
      valueExpr,
      argumentIds,
      indexOrder,
      indexType
    )(idGen)
}

/**
 * Produce one row for every relationship in the graph that has at least one of the provided types.
 * This row contains the relationship (assigned to 'idName') and the contents of argument.
 */
case class DirectedUnionRelationshipTypesScan(
  idName: Option[LogicalVariable],
  startNode: Option[LogicalVariable],
  types: Seq[RelTypeName],
  endNode: Option[LogicalVariable],
  argumentIds: Set[LogicalVariable],
  indexOrder: IndexOrder
)(implicit idGen: IdGen)
    extends RelationshipLogicalLeafPlan(idGen) with StableLeafPlan {

  override def usedVariables: Set[LogicalVariable] = Set.empty

  override def withoutArgumentIds(argsToExclude: Set[LogicalVariable]): DirectedUnionRelationshipTypesScan =
    copy(argumentIds = argumentIds -- argsToExclude)(SameId(this.id))

  override def removeArgumentIds(): DirectedUnionRelationshipTypesScan =
    copy(argumentIds = Set.empty)(SameId(this.id))

  override def leftNode: Option[LogicalVariable] = startNode

  override def rightNode: Option[LogicalVariable] = endNode

  override def directed: Boolean = true

  override def addArgumentIds(argsToAdd: Set[LogicalVariable]): LogicalLeafPlan =
    copy(argumentIds = argumentIds ++ argsToAdd)(SameId(this.id))

  override def updateVariables(
    idName: Option[LogicalVariable],
    leftNode: Option[LogicalVariable],
    rightNode: Option[LogicalVariable]
  ): RelationshipLogicalLeafPlan =
    copy(idName = idName, startNode = leftNode, endNode = rightNode)(SameId(this.id))
}

object DirectedUnionRelationshipTypesScan {

  def apply(
    idName: LogicalVariable,
    startNode: LogicalVariable,
    types: Seq[RelTypeName],
    endNode: LogicalVariable,
    argumentIds: Set[LogicalVariable],
    indexOrder: IndexOrder
  )(implicit idGen: IdGen): DirectedUnionRelationshipTypesScan =
    new DirectedUnionRelationshipTypesScan(Some(idName), Some(startNode), types, Some(endNode), argumentIds, indexOrder)
}

case class PartitionedDirectedUnionRelationshipTypesScan(
  idName: Option[LogicalVariable],
  startNode: Option[LogicalVariable],
  types: Seq[RelTypeName],
  endNode: Option[LogicalVariable],
  argumentIds: Set[LogicalVariable]
)(implicit idGen: IdGen)
    extends RelationshipLogicalLeafPlan(idGen) with StableLeafPlan with PartitionedScanPlan {

  override def usedVariables: Set[LogicalVariable] = Set.empty

  override def withoutArgumentIds(argsToExclude: Set[LogicalVariable]): PartitionedDirectedUnionRelationshipTypesScan =
    copy(argumentIds = argumentIds -- argsToExclude)(SameId(this.id))

  override def removeArgumentIds(): PartitionedDirectedUnionRelationshipTypesScan =
    copy(argumentIds = Set.empty)(SameId(this.id))

  override def leftNode: Option[LogicalVariable] = startNode

  override def rightNode: Option[LogicalVariable] = endNode

  override def directed: Boolean = true

  override def addArgumentIds(argsToAdd: Set[LogicalVariable]): LogicalLeafPlan =
    copy(argumentIds = argumentIds ++ argsToAdd)(SameId(this.id))

  override def updateVariables(
    idName: Option[LogicalVariable],
    leftNode: Option[LogicalVariable],
    rightNode: Option[LogicalVariable]
  ): RelationshipLogicalLeafPlan =
    copy(idName = idName, startNode = leftNode, endNode = rightNode)(SameId(this.id))
}

/**
 * Distinct produces source rows without changing them, but omitting rows
 * which have been produced before. That is, the order of rows is unchanged, but each
 * unique combination of values is only produced once.
 */
case class Distinct(
  override val source: LogicalPlan,
  override val groupingExpressions: Map[LogicalVariable, Expression]
)(
  implicit idGen: IdGen
) extends LogicalUnaryPlan(idGen) with ProjectingPlan with AggregatingPlan {

  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalUnaryPlan = copy(source = newLHS)(idGen)

  override def addGroupingExpressions(newGroupingExpressions: Map[LogicalVariable, Expression]): AggregatingPlan =
    copy(groupingExpressions = groupingExpressions ++ newGroupingExpressions)

  override val projectExpressions: Map[LogicalVariable, Expression] = groupingExpressions
  override val localAvailableSymbols: Set[LogicalVariable] = groupingExpressions.keySet

  override val distinctness: Distinctness = Distinctness.distinctColumnsOfDistinct(source, groupingExpressions)

  override def aggregationExpressions: Map[LogicalVariable, Expression] = Map.empty

  def orderToLeverage: Seq[Expression] = Seq.empty[Expression]

  override def withNewExpressions(
    newGroupingExpressions: Map[LogicalVariable, Expression],
    newAggregationExpressions: Map[LogicalVariable, Expression],
    newOrderToLeverage: Seq[Expression]
  )(idGen: IdGen): AggregatingPlan = {
    AssertMacros3.checkOnlyWhenAssertionsAreEnabled(
      newAggregationExpressions.isEmpty,
      s"Aggregation expressions are not allowed in ${getClass.getSimpleName}."
    )
    AssertMacros3.checkOnlyWhenAssertionsAreEnabled(
      newOrderToLeverage.isEmpty,
      s"Order to leverage expressions are not allowed in ${getClass.getSimpleName}."
    )
    copy(groupingExpressions = newGroupingExpressions)(idGen)
  }
}

/**
 * Consumes and buffers all source rows, marks the transaction as stable, and then produces all rows.
 */
case class Eager(
  override val source: LogicalPlan,
  reasons: ListSet[EagernessReason] = ListSet(EagernessReason.Unknown)
)(implicit idGen: IdGen) extends LogicalUnaryPlan(idGen) with EagerLogicalPlan {

  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalUnaryPlan = copy(source = newLHS)(idGen)

  override val localAvailableSymbols: Set[LogicalVariable] = source.localAvailableSymbols

  override val distinctness: Distinctness = source.distinctness
}

/*
 * Produce zero rows, regardless of source.
 */
case class EmptyResult(override val source: LogicalPlan)(implicit idGen: IdGen) extends LogicalUnaryPlan(idGen)
    with EagerLogicalPlan {

  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalUnaryPlan = copy(source = newLHS)(idGen)

  override val localAvailableSymbols: Set[LogicalVariable] = source.localAvailableSymbols

  override val distinctness: Distinctness = AtMostOneRow
}

/**
 * Throws exception if evaluated.
 */
case class ErrorPlan(override val source: LogicalPlan, exception: Exception)(implicit idGen: IdGen)
    extends LogicalUnaryPlan(idGen) {

  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalUnaryPlan = copy(source = newLHS)(idGen)

  override val localAvailableSymbols: Set[LogicalVariable] = source.localAvailableSymbols

  override val distinctness: Distinctness = source.distinctness
}

/*
 * Only produce the first 'count' rows from source but exhausts the source. Used for plan where the source has side effects that need to happen
 * regardless of the limit.
 */
case class ExhaustiveLimit(override val source: LogicalPlan, count: Expression)(implicit idGen: IdGen)
    extends LogicalUnaryPlan(idGen) with ExhaustiveLogicalPlan {
  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalUnaryPlan = copy(source = newLHS)(idGen)

  override val localAvailableSymbols: Set[LogicalVariable] = source.localAvailableSymbols

  override val distinctness: Distinctness = Distinctness.distinctColumnsOfLimit(count, source)
}

object Expand {
  sealed trait ExpansionMode

  /**
   * Expand relationships (a)-[r]-(b) for a given a, and populate r and b
   */
  case object ExpandAll extends ExpansionMode

  /**
   * Expand relationships (a)-[r]-(b) for a given a and b, and populate r
   */
  case object ExpandInto extends ExpansionMode

  case class VariablePredicate(variable: LogicalVariable, predicate: Expression)

  def apply(
    source: LogicalPlan,
    from: LogicalVariable,
    dir: SemanticDirection,
    types: Seq[RelTypeName],
    to: LogicalVariable,
    relName: LogicalVariable,
    mode: ExpansionMode
  )(implicit idGen: IdGen) =
    new Expand(
      source,
      from,
      dir,
      types,
      Some(to),
      Some(relName),
      mode
    )
}

/**
 * For every source row, traverse all the relationships of 'from' which fulfill the
 * provided constraints. Produce one row per traversed relationships, and add the
 * relationship and end node as values on the produced rows.
 */
case class Expand(
  override val source: LogicalPlan,
  from: LogicalVariable,
  dir: SemanticDirection,
  types: Seq[RelTypeName],
  maybeTo: Option[LogicalVariable],
  maybeRelName: Option[LogicalVariable],
  mode: ExpansionMode = ExpandAll
)(implicit idGen: IdGen)
    extends LogicalUnaryPlan(idGen) {
  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalUnaryPlan = copy(source = newLHS)(idGen)
  override val localAvailableSymbols: Set[LogicalVariable] = source.localAvailableSymbols ++ maybeRelName ++ maybeTo
  override val distinctness: Distinctness = Distinctness.distinctColumnsOfExpand(source, from, dir, maybeRelName)

  def to: LogicalVariable = LogicalPlan.safeGet(maybeTo)
  def relName: LogicalVariable = safeGet(maybeRelName)
}

/**
 * This works exactly like Expand, but if no matching relationships are found, a single
 * row is produced instead populated by the argument, and the 'relName' and 'to' variables
 * are set to NO_VALUE.
 */
case class OptionalExpand(
  override val source: LogicalPlan,
  from: LogicalVariable,
  dir: SemanticDirection,
  types: Seq[RelTypeName],
  maybeTo: Option[LogicalVariable],
  maybeRelName: Option[LogicalVariable],
  mode: ExpansionMode = ExpandAll,
  predicate: Option[Expression] = None
)(implicit idGen: IdGen)
    extends LogicalUnaryPlan(idGen) {

  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalUnaryPlan = copy(source = newLHS)(idGen)
  override val localAvailableSymbols: Set[LogicalVariable] = source.localAvailableSymbols ++ maybeRelName ++ maybeTo
  override val distinctness: Distinctness = NotDistinct
  def to: LogicalVariable = LogicalPlan.safeGet(maybeTo)
  def relName: LogicalVariable = safeGet(maybeRelName)
}

object OptionalExpand {

  def apply(
    source: LogicalPlan,
    from: LogicalVariable,
    dir: SemanticDirection,
    types: Seq[RelTypeName],
    to: LogicalVariable,
    relName: LogicalVariable,
    mode: ExpansionMode,
    predicate: Option[Expression]
  )(implicit idGen: IdGen) =
    new OptionalExpand(
      source,
      from,
      dir,
      types,
      Some(to),
      Some(relName),
      mode,
      predicate
    )
}

/**
 * For every source row, explore all homogeneous paths starting in 'from', that fulfill the provided
 * criteria. Paths are homogeneous in that all relationships have to fulfill the same relationship
 * predicate, and all nodes have to fulfill the same node predicate. For each explored
 * path that is longer or equal to length.min, and shorter than length.max, a row is produced.
 *
 * The relationships and end node of the corresponding path are added to the produced row.
 */
case class VarExpand(
  override val source: LogicalPlan,
  override val from: LogicalVariable,
  dir: SemanticDirection,
  projectedDir: SemanticDirection,
  override val types: Seq[RelTypeName],
  override val maybeTo: Option[LogicalVariable],
  maybeRelName: Option[LogicalVariable],
  length: VarPatternLength,
  expansionMode: ExpansionMode = ExpandAll,
  override val nodePredicates: Seq[VariablePredicate] = Seq.empty,
  override val relationshipPredicates: Seq[VariablePredicate] = Seq.empty,
  pathMode: TraversalPathMode = TraversalPathMode.Trail
)(implicit idGen: IdGen)
    extends AbstractVarExpand(from, types, maybeTo, nodePredicates, relationshipPredicates, idGen) {
  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalUnaryPlan = copy(source = newLHS)(idGen)
  override val localAvailableSymbols: Set[LogicalVariable] = source.localAvailableSymbols ++ maybeRelName ++ maybeTo

  def relName: LogicalVariable = safeGet(maybeRelName)

  override def withNewPredicates(
    newNodePredicates: Seq[VariablePredicate],
    newRelationshipPredicates: Seq[VariablePredicate]
  )(idGen: IdGen): VarExpand =
    copy(nodePredicates = newNodePredicates, relationshipPredicates = newRelationshipPredicates)(idGen)

}

object VarExpand {

  def apply(
    source: LogicalPlan,
    from: LogicalVariable,
    dir: SemanticDirection,
    projectedDir: SemanticDirection,
    types: Seq[RelTypeName],
    to: LogicalVariable,
    relName: LogicalVariable,
    length: VarPatternLength
  )(implicit idGen: IdGen): VarExpand =
    new VarExpand(
      source,
      from,
      dir,
      projectedDir,
      types,
      Some(to),
      Some(relName),
      length
    )(idGen)
}

/**
 * In essence a VarExpand, where some paths are not explored if they could not produce an unseen
 * end node. Used to serve DISTINCT VarExpands where the individual paths are not of interest. This
 * operator does not guarantee unique end nodes, but it will produce less of them than the regular
 * VarExpand.
 *
 * Only the end node is added to produced rows.
 */
case class PruningVarExpand(
  override val source: LogicalPlan,
  override val from: LogicalVariable,
  dir: SemanticDirection,
  override val types: Seq[RelTypeName],
  override val maybeTo: Option[LogicalVariable],
  minLength: Int,
  maxLength: Int,
  override val nodePredicates: Seq[VariablePredicate] = Seq.empty,
  override val relationshipPredicates: Seq[VariablePredicate] = Seq.empty,
  traversalPathMode: TraversalPathMode = TraversalPathMode.Trail
)(implicit idGen: IdGen)
    extends AbstractVarExpand(from, types, maybeTo, nodePredicates, relationshipPredicates, idGen) {
  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalUnaryPlan = copy(source = newLHS)(idGen)
  override val localAvailableSymbols: Set[LogicalVariable] = source.localAvailableSymbols ++ maybeTo

  override def withNewPredicates(
    newNodePredicates: Seq[VariablePredicate],
    newRelationshipPredicates: Seq[VariablePredicate]
  )(idGen: IdGen): PruningVarExpand =
    copy(nodePredicates = newNodePredicates, relationshipPredicates = newRelationshipPredicates)(idGen)
}

object PruningVarExpand {

  def apply(
    source: LogicalPlan,
    from: LogicalVariable,
    dir: SemanticDirection,
    types: Seq[RelTypeName],
    to: LogicalVariable,
    minLength: Int,
    maxLength: Int
  )(implicit idGen: IdGen) = new PruningVarExpand(source, from, dir, types, Some(to), minLength, maxLength)
}

/**
 * In essence a VarExpand, where some paths are not explored if they could not produce an unseen
 * end node. Used to serve DISTINCT VarExpands where the individual paths are not of interest. This
 * operator does guarantee unique end nodes for a given input, and it will produce less of them than the regular
 * VarExpand.
 *
 * Only the end node is added to produced rows.
 */
case class BFSPruningVarExpand(
  override val source: LogicalPlan,
  override val from: LogicalVariable,
  dir: SemanticDirection,
  override val types: Seq[RelTypeName],
  override val maybeTo: Option[LogicalVariable],
  includeStartNode: Boolean,
  maxLength: Int,
  depthName: Option[LogicalVariable],
  expansionMode: ExpansionMode,
  override val nodePredicates: Seq[VariablePredicate] = Seq.empty,
  override val relationshipPredicates: Seq[VariablePredicate] = Seq.empty,
  traversalPathMode: TraversalPathMode = TraversalPathMode.Trail
)(implicit idGen: IdGen)
    extends AbstractVarExpand(from, types, maybeTo, nodePredicates, relationshipPredicates, idGen) {

  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalUnaryPlan = copy(source = newLHS)(idGen)
  override val localAvailableSymbols: Set[LogicalVariable] = source.localAvailableSymbols ++ maybeTo ++ depthName

  override def withNewPredicates(
    newNodePredicates: Seq[VariablePredicate],
    newRelationshipPredicates: Seq[VariablePredicate]
  )(idGen: IdGen): BFSPruningVarExpand =
    copy(nodePredicates = newNodePredicates, relationshipPredicates = newRelationshipPredicates)(idGen)

}

case class PathPropagatingBFS(
  left: LogicalPlan,
  right: LogicalPlan,
  from: LogicalVariable,
  dir: SemanticDirection,
  projectedDir: SemanticDirection,
  types: Seq[RelTypeName],
  to: LogicalVariable,
  relName: LogicalVariable,
  length: VarPatternLength,
  nodePredicates: Seq[VariablePredicate] = Seq.empty,
  relationshipPredicates: Seq[VariablePredicate] = Seq.empty
)(implicit idGen: IdGen) extends LogicalBinaryPlan(idGen) with ApplyPlan {

  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalBinaryPlan = copy(left = newLHS)(idGen)

  override def withRhs(newRHS: LogicalPlan)(idGen: IdGen): LogicalBinaryPlan = copy(right = newRHS)(idGen)

  override val localAvailableSymbols: Set[LogicalVariable] =
    left.localAvailableSymbols + relName + to ++ right.localAvailableSymbols

  override val distinctness: Distinctness = NotDistinct

  def withNewPredicates(
    newNodePredicates: Seq[VariablePredicate],
    newRelationshipPredicates: Seq[VariablePredicate]
  )(idGen: IdGen): PathPropagatingBFS =
    copy(nodePredicates = newNodePredicates, relationshipPredicates = newRelationshipPredicates)(idGen)
}

/**
 * Find the shortest paths between two nodes, as specified by 'shortestPath'. For each shortest path found produce a
 * row containing the source row and the found path.
 */
case class FindShortestPaths(
  override val source: LogicalPlan,
  pattern: ShortestRelationshipPattern,
  perStepNodePredicates: Seq[VariablePredicate] = Seq.empty,
  perStepRelPredicates: Seq[VariablePredicate] = Seq.empty,
  pathPredicates: Seq[Expression] = Seq.empty,
  withFallBack: Boolean = false,
  sameNodeMode: SameNodeMode = FindShortestPaths.DisallowSameNode,
  pathMode: TraversalPathMode = Trail
)(implicit idGen: IdGen)
    extends LogicalUnaryPlan(idGen) {

  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalUnaryPlan = copy(source = newLHS)(idGen)

  override val localAvailableSymbols: Set[LogicalVariable] = source.localAvailableSymbols ++ pattern.availableSymbols

  override val distinctness: Distinctness = NotDistinct
}

object FindShortestPaths {

  sealed trait SameNodeMode {

    /**
     * Return `true`, if the algorithm should return an empty result.
     * Return `false`, if the algorithm should attempt to find the shortest paths between source and target.
     * Throw if it is forbidden to have same nodes and `sourceId == targetId`.
     */
    def shouldReturnEmptyResult(sourceId: Long, targetId: Long, allowZeroLength: Boolean): Boolean
  }

  case object DisallowSameNode extends SameNodeMode {

    override def shouldReturnEmptyResult(sourceId: Long, targetId: Long, allowZeroLength: Boolean): Boolean =
      if (!allowZeroLength && sourceId == targetId) {
        throw shortestPathCommonEndNodes();
      } else {
        false
      }
  }

  case object SkipSameNode extends SameNodeMode {

    override def shouldReturnEmptyResult(sourceId: Long, targetId: Long, allowZeroLength: Boolean): Boolean =
      !allowZeroLength && sourceId == targetId
  }

  case object AllowSameNode extends SameNodeMode {

    override def shouldReturnEmptyResult(sourceId: Long, targetId: Long, allowZeroLength: Boolean): Boolean =
      false
  }
}

object StatefulShortestPath {

  /**
   * Defines the paths to find for each combination of start and end nodes.
   */
  sealed trait Selector {
    def k: PathCount
    def isGroup: Boolean
  }

  object Selector {

    /**
     * Returns the shortest, second-shortest, etc. up to k paths.
     * If there are multiple paths of same length, picks arbitrarily.
     */
    case class Shortest(k: PathCount) extends Selector {
      def isGroup: Boolean = false
    }

    /**
     * Finds all shortest paths, all second shortest paths, etc. up to all Kth shortest paths.
     * ALL SHORTEST is represented as SHORTEST 1 GROUPS.
     */
    case class ShortestGroups(k: PathCount) extends Selector {
      def isGroup: Boolean = true
    }
  }

  /**
   * Singleton node & relationship variables in the NFA are namespaced to avoid clashing with row variables.
   * This class provides the mappings between those renames for the purposes of writing the singletons to the row.
   * Group variables are also namespaced but those are already handled by [[VariableGrouping]].
   *
   * Note that the source node variable is _not_ mapped in this way because it already exists in the input row.
   */
  case class Mapping(nfaExprVar: LogicalVariable, rowVar: LogicalVariable)

  case class LengthBounds(min: Int, max: Option[Int])

  object LengthBounds {
    val none: LengthBounds = LengthBounds(0, None)
  }
}

/**
 *
 * @param sourceNode                    the source node of the shortest path algorithm
 * @param targetNode                    the target node of the shortest path algorithm
 * @param nfa                           the NFA describing the valid paths
 * @param nonInlinedPreFilters          all filters that were not inlined into the NFA
 * @param nodeVariableGroupings         node variables to aggregate
 * @param relationshipVariableGroupings relationship variables to aggregate
 * @param singletonNodeVariables        all node singletons of the path pattern that should get projected into the outgoing row.
 * @param singletonRelationshipVariables    all relationship singletons of the path pattern that should get projected into the outgoing row.
 * @param selector                      the selector for the shortest path algorithm
 * @param solvedExpressionAsString      the string for EXPLAIN
 * @param reverseGroupVariableProjections   if `true` reverse the group variable lists
 */
case class StatefulShortestPath(
  override val source: LogicalPlan,
  sourceNode: LogicalVariable,
  targetNode: LogicalVariable,
  nfa: NFA,
  mode: ExpansionMode,
  nonInlinedPreFilters: Option[Expression],
  override val nodeVariableGroupings: Set[VariableGrouping],
  override val relationshipVariableGroupings: Set[VariableGrouping],
  singletonNodeVariables: Set[Mapping],
  singletonRelationshipVariables: Set[Mapping],
  selector: StatefulShortestPath.Selector,
  solvedExpressionAsString: String,
  reverseGroupVariableProjections: Boolean,
  bounds: LengthBounds,
  pathMode: TraversalPathMode
)(implicit idGen: IdGen)
    extends LogicalUnaryPlan(idGen) with PlanWithVariableGroupings {

  AssertMacros3.checkOnlyWhenAssertionsAreEnabled(
    // With ExpandInto, we must not have predicates on the target node
    mode != ExpandInto || nfa.finalState.variablePredicate.isEmpty,
    "Expand into and predicates on the target node are forbidden: \n" + nfa.toDotString
  )

  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalUnaryPlan = copy(source = newLHS)(idGen)

  override def withVariableGroupings(
    nodeVariableGroupings: Set[VariableGrouping],
    relationshipVariableGroupings: Set[VariableGrouping]
  )(idGen: IdGen): PlanWithVariableGroupings = copy(
    nodeVariableGroupings = nodeVariableGroupings,
    relationshipVariableGroupings = relationshipVariableGroupings
  )(idGen)

  override val localAvailableSymbols: Set[LogicalVariable] = source.localAvailableSymbols ++
    singletonNodeVariables.map(_.rowVar) ++
    singletonRelationshipVariables.map(_.rowVar) ++
    nodeVariableGroupings.map(_.group) ++
    relationshipVariableGroupings.map(_.group)

  override val distinctness: Distinctness = NotDistinct

  def boundNodes: Set[LogicalVariable] = Set(Option(sourceNode), Option.when(mode == ExpandInto)(targetNode)).flatten
}

/**
 * Foreach is an operator that performs the provided side-effects for each item in the provided list.
 */
case class Foreach(
  source: LogicalPlan,
  variable: LogicalVariable,
  expression: Expression,
  mutations: collection.Seq[SimpleMutatingPattern]
)(implicit idGen: IdGen)
    extends LogicalUnaryPlan(idGen) with UpdatingUnaryPlan {

  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalUnaryPlan with UpdatingUnaryPlan =
    copy(source = newLHS)(idGen)

  override def localAvailableSymbols: Set[LogicalVariable] =
    source.localAvailableSymbols // NOTE: variable is not available outside
}

/**
 * ForeachApply is a side-effect type apply, which operates on a list value. Each left row is used to compute a
 * list, and each value in this list applied as the argument to right. Left rows are produced unchanged.
 *
 * {{{
 * for ( leftRow <- left)
 *   list <- expression.evaluate( leftRow )
 *   for ( value <- list )
 *     right.setArgument( value )
 *     for ( rightRow <- right )
 *       // just consume
 *
 *   produce leftRow
 * }}}
 */
case class ForeachApply(
  override val left: LogicalPlan,
  override val right: LogicalPlan,
  variable: LogicalVariable,
  expression: Expression
)(implicit idGen: IdGen)
    extends LogicalBinaryPlan(idGen) with ApplyPlan {

  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalBinaryPlan = copy(left = newLHS)(idGen)
  override def withRhs(newRHS: LogicalPlan)(idGen: IdGen): LogicalBinaryPlan = copy(right = newRHS)(idGen)

  override val localAvailableSymbols: Set[LogicalVariable] =
    left.localAvailableSymbols // NOTE: right.localAvailableSymbols and variable are not available outside

  override val distinctness: Distinctness = left.distinctness
}

/**
 * Produce rows from a query state input stream. Only one input operator can
 * exist per logical plan tree, and it has to be the left-most leaf.
 *
 * @param nullable if there can be null values among the nodes, relationships or variables
 */
case class Input(
  nodes: Seq[LogicalVariable],
  relationships: Seq[LogicalVariable],
  variables: Seq[LogicalVariable],
  nullable: Boolean
)(implicit idGen: IdGen) extends LogicalLeafPlan(idGen) with StableLeafPlan {
  override val localAvailableSymbols: Set[LogicalVariable] = nodes.toSet ++ relationships ++ variables
  override def argumentIds: Set[LogicalVariable] = Set.empty
  override def usedVariables: Set[LogicalVariable] = Set.empty
  override def withoutArgumentIds(argsToExclude: Set[LogicalVariable]): Input = this
  override val distinctness: Distinctness = NotDistinct
  override def addArgumentIds(argsToAdd: Set[LogicalVariable]): LogicalLeafPlan = this
  override def removeArgumentIds(): LogicalLeafPlan = this
}

object Input {

  def apply(variables: Seq[String])(implicit idGen: IdGen): Input =
    new Input(Seq.empty, Seq.empty, variables.map(Variable(_)(InputPosition.NONE, Variable.isIsolatedDefault)), true)(
      idGen
    )
}

/**
 * Produce one row for every node in the graph that has all of the provided labels. This row contains the node (assigned to 'idName')
 * and the contents of argument.
 */
case class IntersectionNodeByLabelsScan(
  idName: LogicalVariable,
  labels: Seq[LabelName],
  argumentIds: Set[LogicalVariable],
  indexOrder: IndexOrder
)(implicit idGen: IdGen)
    extends NodeLogicalLeafPlan(idGen) with StableLeafPlan {

  override val localAvailableSymbols: Set[LogicalVariable] = argumentIds + idName

  override def usedVariables: Set[LogicalVariable] = Set.empty

  override def withoutArgumentIds(argsToExclude: Set[LogicalVariable]): IntersectionNodeByLabelsScan =
    copy(argumentIds = argumentIds -- argsToExclude)(SameId(this.id))

  override def removeArgumentIds(): IntersectionNodeByLabelsScan =
    copy(argumentIds = Set.empty)(SameId(this.id))

  override def addArgumentIds(argsToAdd: Set[LogicalVariable]): LogicalLeafPlan =
    copy(argumentIds = argumentIds ++ argsToAdd)(SameId(this.id))
}

case class PartitionedIntersectionNodeByLabelsScan(
  idName: LogicalVariable,
  labels: Seq[LabelName],
  argumentIds: Set[LogicalVariable]
)(implicit idGen: IdGen)
    extends NodeLogicalLeafPlan(idGen) with StableLeafPlan with PartitionedScanPlan {

  override val localAvailableSymbols: Set[LogicalVariable] = argumentIds + idName

  override def usedVariables: Set[LogicalVariable] = Set.empty

  override def withoutArgumentIds(argsToExclude: Set[LogicalVariable]): PartitionedIntersectionNodeByLabelsScan =
    copy(argumentIds = argumentIds -- argsToExclude)(SameId(this.id))

  override def removeArgumentIds(): PartitionedIntersectionNodeByLabelsScan =
    copy(argumentIds = Set.empty)(SameId(this.id))

  override def addArgumentIds(argsToAdd: Set[LogicalVariable]): LogicalLeafPlan =
    copy(argumentIds = argumentIds ++ argsToAdd)(SameId(this.id))
}

/**
 * Variant of NodeHashJoin. Also builds a hash table using 'left' and produces merged left and right rows using this
 * table. In addition, also produces left rows with missing key values, and left rows that were not matched
 * by any right row. In these additional rows, variables from the opposing stream are set to NO_VALUE.
 *
 * This is equivalent to a left outer join in relational algebra.
 */
case class LeftOuterHashJoin(
  nodes: Set[LogicalVariable],
  override val left: LogicalPlan,
  override val right: LogicalPlan
)(
  implicit idGen: IdGen
) extends LogicalBinaryPlan(idGen) with EagerLogicalPlan {
  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalBinaryPlan = copy(left = newLHS)(idGen)
  override def withRhs(newRHS: LogicalPlan)(idGen: IdGen): LogicalBinaryPlan = copy(right = newRHS)(idGen)

  override val localAvailableSymbols: Set[LogicalVariable] = left.localAvailableSymbols ++ right.localAvailableSymbols

  override val distinctness: Distinctness = Distinctness.distinctColumnsOfBinaryPlan(left, right)
}

/**
 * Like LetSemiApply, but with a precondition 'expr'. If 'expr' is true, 'idName' will be set to true without
 * executing right.
 *{{{
 * for ( leftRow <- left ) {
 *   if ( leftRow.evaluate( expr) ) {
 *     leftRow('idName') = true
 *     produce leftRow
 *   } else {
 *     right.setArgument( leftRow )
 *     leftRow('idName') = right.nonEmpty ? true : (expr.isNull ? NULL : false)
 *     produce leftRow
 *   }
 * }
 *}}}
 */
case class LetSelectOrSemiApply(
  override val left: LogicalPlan,
  override val right: LogicalPlan,
  override val idName: LogicalVariable,
  override val expression: Expression
)(implicit idGen: IdGen)
    extends AbstractLetSelectOrSemiApply(left, idName)(idGen) {
  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalBinaryPlan = copy(left = newLHS)(idGen)
  override def withRhs(newRHS: LogicalPlan)(idGen: IdGen): LogicalBinaryPlan = copy(right = newRHS)(idGen)
}

/**
 * Like LetAntiSemiApply, but with a precondition 'expr'. If 'expr' is true, 'idName' will be set to true without
 * executing right.
 *{{{
 * for ( leftRow <- left ) {
 *   if ( leftRow.evaluate( expr) ) {
 *     leftRow('idName') = true
 *     produce leftRow
 *   } else {
 *     right.setArgument( leftRow )
 *     leftRow('idName') = right.isEmpty ? true : (expr.isNull ? NULL : false)
 *     produce leftRow
 *   }
 * }
 * }}}
 */
case class LetSelectOrAntiSemiApply(
  override val left: LogicalPlan,
  override val right: LogicalPlan,
  override val idName: LogicalVariable,
  override val expression: Expression
)(implicit idGen: IdGen)
    extends AbstractLetSelectOrSemiApply(left, idName)(idGen) {
  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalBinaryPlan = copy(left = newLHS)(idGen)
  override def withRhs(newRHS: LogicalPlan)(idGen: IdGen): LogicalBinaryPlan = copy(right = newRHS)(idGen)
}

/**
 * For every row in left, set that row as the argument, and apply to right. Produce left row, and set 'idName' =
 * true if right contains at least one row.
 *{{{
 * for ( leftRow <- left ) {
 *   right.setArgument( leftRow )
 *   leftRow('idName') = right.nonEmpty
 *   produce leftRow
 * }
 * }}}
 */
case class LetSemiApply(override val left: LogicalPlan, override val right: LogicalPlan, idName: LogicalVariable)(
  implicit idGen: IdGen
) extends AbstractLetSemiApply(left, right, idName)(idGen) {
  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalBinaryPlan = copy(left = newLHS)(idGen)
  override def withRhs(newRHS: LogicalPlan)(idGen: IdGen): LogicalBinaryPlan = copy(right = newRHS)(idGen)
}

/**
 * For every row in left, set that row as the argument, and apply to right. Produce left row, and set 'idName' =
 * true if right contains no rows.
 *{{{
 * for ( leftRow <- left ) {
 *   right.setArgument( leftRow )
 *   leftRow('idName') = right.isEmpty
 *   produce leftRow
 * }
 * }}}
 */
case class LetAntiSemiApply(override val left: LogicalPlan, override val right: LogicalPlan, idName: LogicalVariable)(
  implicit idGen: IdGen
) extends AbstractLetSemiApply(left, right, idName)(idGen) {
  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalBinaryPlan = copy(left = newLHS)(idGen)
  override def withRhs(newRHS: LogicalPlan)(idGen: IdGen): LogicalBinaryPlan = copy(right = newRHS)(idGen)
}

/*
 * Only produce the first 'count' rows from source.
 */
case class Limit(override val source: LogicalPlan, count: Expression)(implicit idGen: IdGen)
    extends LogicalUnaryPlan(idGen) with LimitingLogicalPlan {
  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalUnaryPlan = copy(source = newLHS)(idGen)

  override val localAvailableSymbols: Set[LogicalVariable] = source.localAvailableSymbols

  override val distinctness: Distinctness = Distinctness.distinctColumnsOfLimit(count, source)
}

/**
 * Operator which loads a CSV from some URL. For every source row, the CSV is loaded. Each CSV line is produced as a
 * row consisting of the current source row + one value holding the CSV line data.
 *
 * If the CSV file has headers, each line will represented in Cypher as a MapValue, if the file has no header, each
 * line will be a ListValue.
 */
case class LoadCSV(
  override val source: LogicalPlan,
  url: Expression,
  variableName: LogicalVariable,
  format: CSVFormat,
  fieldTerminator: Option[String],
  legacyCsvQuoteEscaping: Boolean,
  csvBufferSize: Int
)(implicit idGen: IdGen) extends LogicalUnaryPlan(idGen) {

  override val localAvailableSymbols: Set[LogicalVariable] = source.localAvailableSymbols + variableName

  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalUnaryPlan = copy(source = newLHS)(idGen)

  override val distinctness: Distinctness = NotDistinct
}

/**
 * Merge executes the inner plan and on each found row it executes `onMatch`. If there are no found rows
 * it will first run `createNodes` and `createRelationships` followed by `onCreate`
 */
case class Merge(
  read: LogicalPlan,
  createNodes: Seq[CreateNode],
  createRelationships: Seq[CreateRelationship],
  onMatch: Seq[SetMutatingPattern],
  onCreate: Seq[SetMutatingPattern],
  nodesToLock: Set[LogicalVariable]
)(implicit idGen: IdGen) extends LogicalUnaryPlan(idGen) with UpdatingUnaryPlan {
  override def source: LogicalPlan = read

  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalUnaryPlan with UpdatingUnaryPlan =
    copy(read = newLHS)(idGen)

  override def localAvailableSymbols: Set[LogicalVariable] = read.localAvailableSymbols
}

case class FusedMerge(
  read: LogicalPlan,
  createNodes: Seq[CreateNode],
  createRelationships: Seq[CreateRelationship],
  onMatch: Seq[SetMutatingPattern],
  onCreate: Seq[SetMutatingPattern],
  nodesToLock: Set[LogicalVariable]
)(implicit idGen: IdGen) extends LogicalUnaryPlan(idGen) with UpdatingUnaryPlan with PhysicalPlanningPlan {
  override def source: LogicalPlan = read

  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalUnaryPlan with UpdatingUnaryPlan =
    copy(read = newLHS)(idGen)

  override def localAvailableSymbols: Set[LogicalVariable] = read.localAvailableSymbols
}

object FusedMerge {

  def apply(merge: Merge): FusedMerge = {
    FusedMerge(
      merge.read,
      merge.createNodes,
      merge.createRelationships,
      merge.onMatch,
      merge.onCreate,
      merge.nodesToLock
    )(SameId(merge.id))
  }
}

case class MergeInto(
  source: LogicalPlan,
  idName: LogicalVariable,
  leftNode: LogicalVariable,
  dir: SemanticDirection,
  relType: RelTypeName,
  rightNode: LogicalVariable,
  onMatchProperties: Seq[(PropertyKeyName, Expression)],
  onCreateProperties: Seq[(PropertyKeyName, Expression)]
)(implicit idGen: IdGen) extends LogicalUnaryPlan(idGen) with UpdatingUnaryPlan {
  override def withLhs(source: LogicalPlan)(idGen: IdGen): UpdatingUnaryPlan = copy(source = source)(idGen)
  override def localAvailableSymbols: Set[LogicalVariable] = Set(idName, leftNode, rightNode)
}

case class LockNodes(override val source: LogicalPlan, nodesToLock: Set[LogicalVariable])(implicit idGen: IdGen)
    extends LogicalUnaryPlan(idGen)
    with PhysicalPlanningPlan {
  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalUnaryPlan = copy(source = newLHS)(idGen)

  override val localAvailableSymbols: Set[LogicalVariable] = source.localAvailableSymbols ++ nodesToLock

  override val distinctness: Distinctness = source.distinctness
}

/**
 * Produces one or zero rows containing the nodes per given labels and property value combination.
 *
 * This operator is used on label/property combinations under uniqueness constraint, meaning that a single matching
 * node is guaranteed per seek.
 */
case class MultiNodeIndexSeek(nodeIndexSeeks: Seq[NodeIndexSeekSingleLabelLeafPlan])(implicit idGen: IdGen)
    extends MultiNodeIndexLeafPlan(idGen) with StableLeafPlan {

  override val localAvailableSymbols: Set[LogicalVariable] =
    nodeIndexSeeks.flatMap(_.localAvailableSymbols).toSet

  override def usedVariables: Set[LogicalVariable] = nodeIndexSeeks.flatMap(_.usedVariables).toSet

  override def argumentIds: Set[LogicalVariable] =
    nodeIndexSeeks.flatMap(_.argumentIds).toSet

  override def cachedProperties: Seq[CachedProperty] =
    nodeIndexSeeks.flatMap(_.cachedProperties)

  override def properties: Seq[IndexedProperty] =
    nodeIndexSeeks.flatMap(_.properties)

  override def withoutArgumentIds(argsToExclude: Set[LogicalVariable]): MultiNodeIndexLeafPlan =
    copy(
      nodeIndexSeeks.map(_.withoutArgumentIds(argsToExclude).asInstanceOf[NodeIndexSeekSingleLabelLeafPlan])
    )(SameId(this.id))

  override def removeArgumentIds(): MultiNodeIndexLeafPlan =
    copy(nodeIndexSeeks.map(_.removeArgumentIds().asInstanceOf[NodeIndexSeekSingleLabelLeafPlan]))(SameId(this.id))

  override def addArgumentIds(argsToAdd: Set[LogicalVariable]): LogicalLeafPlan =
    copy(nodeIndexSeeks =
      nodeIndexSeeks.map(_.addArgumentIds(argsToAdd).asInstanceOf[NodeIndexSeekSingleLabelLeafPlan])
    )(
      SameId(this.id)
    )

  override def withMappedProperties(f: IndexedProperty => IndexedProperty): MultiNodeIndexLeafPlan =
    MultiNodeIndexSeek(nodeIndexSeeks.map(_.withMappedProperties(f)))(SameId(this.id))

  override def copyWithoutGettingValues: MultiNodeIndexSeek =
    // NOTE: This is only used by a top-down rewriter (removeCachedProperties).
    // Since our generalized tree rewriters will descend into children (including Seq) we do not need to do anything
    this

  override def idNames: Set[LogicalVariable] =
    nodeIndexSeeks.map(_.idName).toSet

  override def innerLogicalPlans: Seq[LogicalPlan] = nodeIndexSeeks
}

/**
 * For each node element id in 'nodeIds', fetch the corresponding node. Produce one row with the contents of argument and
 * the node (assigned to 'idName').
 */
case class NodeByElementIdSeek(idName: LogicalVariable, nodeIds: SeekableArgs, argumentIds: Set[LogicalVariable])(
  implicit idGen: IdGen
) extends NodeLogicalLeafPlan(idGen) {

  override val localAvailableSymbols: Set[LogicalVariable] = argumentIds + idName

  override def usedVariables: Set[LogicalVariable] = nodeIds.expr.dependencies

  override def withoutArgumentIds(argsToExclude: Set[LogicalVariable]): NodeByElementIdSeek =
    copy(argumentIds = argumentIds -- argsToExclude)(SameId(this.id))

  override def removeArgumentIds(): NodeByElementIdSeek =
    copy(argumentIds = Set.empty)(SameId(this.id))

  override def addArgumentIds(argsToAdd: Set[LogicalVariable]): LogicalLeafPlan =
    copy(argumentIds = argumentIds ++ argsToAdd)(SameId(this.id))
}

/**
 * For each nodeId in 'nodeIds', fetch the corresponding node. Produce one row with the contents of argument and
 * the node (assigned to 'idName').
 */
case class NodeByIdSeek(idName: LogicalVariable, nodeIds: SeekableArgs, argumentIds: Set[LogicalVariable])(implicit
  idGen: IdGen)
    extends NodeLogicalLeafPlan(idGen) {

  override val localAvailableSymbols: Set[LogicalVariable] = argumentIds + idName

  override def usedVariables: Set[LogicalVariable] = nodeIds.expr.dependencies

  override def withoutArgumentIds(argsToExclude: Set[LogicalVariable]): NodeByIdSeek =
    copy(argumentIds = argumentIds -- argsToExclude)(SameId(this.id))

  override def removeArgumentIds(): NodeByIdSeek =
    copy(argumentIds = Set.empty)(SameId(this.id))

  override def addArgumentIds(argsToAdd: Set[LogicalVariable]): LogicalLeafPlan =
    copy(argumentIds = argumentIds ++ argsToAdd)(SameId(this.id))
}

/**
 * Produce one row for every node in the graph labelled 'label'. This row contains the node (assigned to 'idName')
 * and the contents of argument.
 */
case class NodeByLabelScan(
  idName: LogicalVariable,
  label: LabelName,
  argumentIds: Set[LogicalVariable],
  indexOrder: IndexOrder
)(implicit idGen: IdGen) extends NodeLogicalLeafPlan(idGen) with StableLeafPlan {

  override val localAvailableSymbols: Set[LogicalVariable] = argumentIds + idName

  override def usedVariables: Set[LogicalVariable] = Set.empty

  override def withoutArgumentIds(argsToExclude: Set[LogicalVariable]): NodeByLabelScan =
    copy(argumentIds = argumentIds -- argsToExclude)(SameId(this.id))

  override def removeArgumentIds(): NodeByLabelScan =
    copy(argumentIds = Set.empty)(SameId(this.id))

  override def addArgumentIds(argsToAdd: Set[LogicalVariable]): LogicalLeafPlan =
    copy(argumentIds = argumentIds ++ argsToAdd)(SameId(this.id))
}

/**
 * Represents either a dynamic node label expression, or a dynamic relationship type expression,
 * along with a boolean logic operator that defines how the expression should be evaluated.
 */
sealed trait DynamicElement {

  /**
   * All variables referenced from the dynamic label expression (or any of its children).
   */
  def dependencies: Set[LogicalVariable]
}

object DynamicElement {
  sealed trait SetOperator { val name: String }
  case object All extends SetOperator { override val name: String = "DynamicElement.All" }
  case object Any extends SetOperator { override val name: String = "DynamicElement.Any" }

  /** expr must evaluate at runtime to a string or list of strings, representing label names to which the operator is applied */
  case class Simple(expr: Expression, operator: SetOperator) extends DynamicElement {
    override def dependencies: Set[LogicalVariable] = expr.dependencies
  }
  // TODO: Complex case
}

/**
 * Produce one row for every node in the graph that has labels matching the labelExpr predicate and properties matching
 * the propertyPredicates map. May use an index seek based on property predicates if it can find an appropriate one.
 *
 * This row contains the node (assigned to 'idName') and the contents of argument.
 */
case class DynamicLabelNodeLookup(
  idName: LogicalVariable,
  labelExpr: DynamicElement,
  argumentIds: Set[LogicalVariable],
  propertyPredicates: Map[PropertyKeyToken, Expression]
)(implicit idGen: IdGen) extends NodeLogicalLeafPlan(idGen) with StableLeafPlan {

  override val localAvailableSymbols: Set[LogicalVariable] = argumentIds + idName

  override def usedVariables: Set[LogicalVariable] = labelExpr.dependencies

  override def withoutArgumentIds(argsToExclude: Set[LogicalVariable]): DynamicLabelNodeLookup =
    copy(argumentIds = argumentIds -- argsToExclude)(SameId(this.id))

  override def removeArgumentIds(): DynamicLabelNodeLookup =
    copy(argumentIds = Set.empty)(SameId(this.id))

  override def addArgumentIds(argsToAdd: Set[LogicalVariable]): LogicalLeafPlan =
    copy(argumentIds = argumentIds ++ argsToAdd)(SameId(this.id))
}

/**
 * Partitioned version of the NodeByLabelsScan operator, should only be used for parallel runtime.
 */
case class PartitionedNodeByLabelScan(
  idName: LogicalVariable,
  label: LabelName,
  argumentIds: Set[LogicalVariable]
)(implicit idGen: IdGen) extends NodeLogicalLeafPlan(idGen) with StableLeafPlan with PartitionedScanPlan {

  override val localAvailableSymbols: Set[LogicalVariable] = argumentIds + idName

  override def usedVariables: Set[LogicalVariable] = Set.empty

  override def withoutArgumentIds(argsToExclude: Set[LogicalVariable]): PartitionedNodeByLabelScan =
    copy(argumentIds = argumentIds -- argsToExclude)(SameId(this.id))

  override def removeArgumentIds(): PartitionedNodeByLabelScan =
    copy(argumentIds = Set.empty)(SameId(this.id))

  override def addArgumentIds(argsToAdd: Set[LogicalVariable]): LogicalLeafPlan =
    copy(argumentIds = argumentIds ++ argsToAdd)(SameId(this.id))
}

/**
 * Produce a single row with the contents of argument and a new value 'idName'. For each label in 'labelNames' the
 * number of nodes with that label is fetched from the counts store. These counts are multiplied together, and the
 * result is assigned to 'idName'
 *
 * Returns only a single row, thus a StableLeafPlan.
 */
case class NodeCountFromCountStore(
  idName: LogicalVariable,
  labelNames: List[Option[LabelName]],
  argumentIds: Set[LogicalVariable]
)(
  implicit idGen: IdGen
) extends LogicalLeafPlan(idGen) with StableLeafPlan {

  override val localAvailableSymbols: Set[LogicalVariable] = argumentIds + idName

  override def usedVariables: Set[LogicalVariable] = Set.empty

  override def withoutArgumentIds(argsToExclude: Set[LogicalVariable]): NodeCountFromCountStore =
    copy(argumentIds = argumentIds -- argsToExclude)(SameId(this.id))

  override def removeArgumentIds(): NodeCountFromCountStore =
    copy(argumentIds = Set.empty)(SameId(this.id))

  override val distinctness: Distinctness = AtMostOneRow

  override def addArgumentIds(argsToAdd: Set[LogicalVariable]): LogicalLeafPlan =
    copy(argumentIds = argumentIds ++ argsToAdd)(SameId(this.id))
}

/**
 * Join two result streams using a hash table. 'Left' is completely consumed and buffered in a hash table, using a
 * tuple consisting of the values assigned to 'nodes'. For every 'right' row, lookup the corresponding 'left' rows
 * based on 'nodes'. For each corresponding left row, merge that with the current right row and produce.
 *
 * hashTable = {}
 * for ( leftRow <- left )
 *   group = hashTable.getOrUpdate( key( leftRow, nodes ), List[Row]() )
 *   group += leftRow
 *
 * for ( rightRow <- right )
 *   group = hashTable.get( key( rightRow, nodes ) )
 *   for ( leftRow <- group )
 *     produce (leftRow merge rightRow)
 */
case class NodeHashJoin(nodes: Set[LogicalVariable], override val left: LogicalPlan, override val right: LogicalPlan)(
  implicit idGen: IdGen
) extends LogicalBinaryPlan(idGen) with EagerLogicalPlan {
  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalBinaryPlan = copy(left = newLHS)(idGen)
  override def withRhs(newRHS: LogicalPlan)(idGen: IdGen): LogicalBinaryPlan = copy(right = newRHS)(idGen)

  override val localAvailableSymbols: Set[LogicalVariable] = left.localAvailableSymbols ++ right.localAvailableSymbols

  override val distinctness: Distinctness = Distinctness.distinctColumnsOfBinaryPlan(left, right)
}

/**
 * This operator does a full scan of an index, producing rows for all entries that contain a string value
 *
 * It's much slower than an index seek, since all index entries must be examined, but also much faster than an
 * all-nodes scan or label scan followed by a property value filter.
 */
case class NodeIndexContainsScan(
  idName: LogicalVariable,
  override val label: LabelToken,
  property: IndexedProperty,
  valueExpr: Expression,
  argumentIds: Set[LogicalVariable],
  indexOrder: IndexOrder,
  override val indexType: IndexType
)(implicit idGen: IdGen)
    extends NodeIndexSingleLabelLeafPlan(idGen) with StableLeafPlan {

  override def properties: Seq[IndexedProperty] = Seq(property)

  override val localAvailableSymbols: Set[LogicalVariable] = argumentIds + idName

  override def usedVariables: Set[LogicalVariable] = valueExpr.dependencies

  override def withoutArgumentIds(argsToExclude: Set[LogicalVariable]): NodeIndexContainsScan =
    copy(argumentIds = argumentIds -- argsToExclude)(SameId(this.id))

  override def removeArgumentIds(): NodeIndexContainsScan =
    copy(argumentIds = Set.empty)(SameId(this.id))

  override def copyWithoutGettingValues: NodeIndexContainsScan =
    copy(property = property.copy(getValueFromIndex = DoNotGetValue))(SameId(this.id))

  override def withMappedProperties(f: IndexedProperty => IndexedProperty): NodeIndexLeafPlan =
    copy(property = f(property))(SameId(this.id))

  override def addArgumentIds(argsToAdd: Set[LogicalVariable]): LogicalLeafPlan =
    copy(argumentIds = argumentIds ++ argsToAdd)(SameId(this.id))
}

/**
 * This operator does a full scan of an index, producing rows for all entries that end with a string value
 *
 * It's much slower than an index seek, since all index entries must be examined, but also much faster than an
 * all-nodes scan or label scan followed by a property value filter.
 */
case class NodeIndexEndsWithScan(
  idName: LogicalVariable,
  override val label: LabelToken,
  property: IndexedProperty,
  valueExpr: Expression,
  argumentIds: Set[LogicalVariable],
  indexOrder: IndexOrder,
  override val indexType: IndexType
)(implicit idGen: IdGen)
    extends NodeIndexSingleLabelLeafPlan(idGen) with StableLeafPlan {

  override def properties: Seq[IndexedProperty] = Seq(property)

  override val localAvailableSymbols: Set[LogicalVariable] = argumentIds + idName

  override def usedVariables: Set[LogicalVariable] = valueExpr.dependencies

  override def withoutArgumentIds(argsToExclude: Set[LogicalVariable]): NodeIndexEndsWithScan =
    copy(argumentIds = argumentIds -- argsToExclude)(SameId(this.id))

  override def removeArgumentIds(): NodeIndexEndsWithScan =
    copy(argumentIds = Set.empty)(SameId(this.id))

  override def copyWithoutGettingValues: NodeIndexEndsWithScan =
    copy(property = property.copy(getValueFromIndex = DoNotGetValue))(SameId(this.id))

  override def withMappedProperties(f: IndexedProperty => IndexedProperty): NodeIndexLeafPlan =
    copy(property = f(property))(SameId(this.id))

  override def addArgumentIds(argsToAdd: Set[LogicalVariable]): LogicalLeafPlan =
    copy(argumentIds = argumentIds ++ argsToAdd)(SameId(this.id))
}

/**
 * This operator does a full scan of an index, producing one row per entry.
 */
case class NodeIndexScan(
  idName: LogicalVariable,
  override val label: LabelToken,
  properties: Seq[IndexedProperty],
  argumentIds: Set[LogicalVariable],
  indexOrder: IndexOrder,
  override val indexType: IndexType,
  supportPartitionedScan: Boolean
)(implicit idGen: IdGen)
    extends NodeIndexSingleLabelLeafPlan(idGen) with StableLeafPlan {

  override val localAvailableSymbols: Set[LogicalVariable] = argumentIds + idName

  override def usedVariables: Set[LogicalVariable] = Set.empty

  override def withoutArgumentIds(argsToExclude: Set[LogicalVariable]): NodeIndexScan =
    copy(argumentIds = argumentIds -- argsToExclude)(SameId(this.id))

  override def removeArgumentIds(): NodeIndexScan =
    copy(argumentIds = Set.empty)(SameId(this.id))

  override def copyWithoutGettingValues: NodeIndexScan =
    copy(properties = properties.map(_.copy(getValueFromIndex = DoNotGetValue)))(SameId(this.id))

  override def withMappedProperties(f: IndexedProperty => IndexedProperty): NodeIndexLeafPlan =
    copy(properties = properties.map(f))(SameId(this.id))

  override def addArgumentIds(argsToAdd: Set[LogicalVariable]): LogicalLeafPlan =
    copy(argumentIds = argumentIds ++ argsToAdd)(SameId(this.id))
}

/**
 * Partitioned version of the NodeIndexScan operator, should only be used for parallel runtime.
 */
case class PartitionedNodeIndexScan(
  idName: LogicalVariable,
  override val label: LabelToken,
  properties: Seq[IndexedProperty],
  argumentIds: Set[LogicalVariable],
  override val indexType: IndexType
)(implicit idGen: IdGen)
    extends NodeIndexSingleLabelLeafPlan(idGen) with StableLeafPlan with PartitionedScanPlan {

  override val localAvailableSymbols: Set[LogicalVariable] = argumentIds + idName

  override def usedVariables: Set[LogicalVariable] = Set.empty

  override def indexOrder: IndexOrder = IndexOrderNone

  override def withoutArgumentIds(argsToExclude: Set[LogicalVariable]): PartitionedNodeIndexScan =
    copy(argumentIds = argumentIds -- argsToExclude)(SameId(this.id))

  override def removeArgumentIds(): PartitionedNodeIndexScan =
    copy(argumentIds = Set.empty)(SameId(this.id))

  override def copyWithoutGettingValues: PartitionedNodeIndexScan =
    copy(properties = properties.map(_.copy(getValueFromIndex = DoNotGetValue)))(SameId(this.id))

  override def withMappedProperties(f: IndexedProperty => IndexedProperty): PartitionedNodeIndexScan =
    copy(properties = properties.map(f))(SameId(this.id))

  override def addArgumentIds(argsToAdd: Set[LogicalVariable]): LogicalLeafPlan =
    copy(argumentIds = argumentIds ++ argsToAdd)(SameId(this.id))
}

case class NodeVectorIndexSearch(
  idName: LogicalVariable,
  labels: Seq[LabelToken],
  properties: Seq[IndexedProperty],
  score: Option[LogicalVariable],
  indexName: String,
  vector: Expression,
  limit: Expression,
  entityFilter: EntityFilterQueryExpression[Expression],
  maybePropertyFilter: Option[QueryExpression[Expression]],
  argumentIds: Set[LogicalVariable]
)(implicit idGen: IdGen) extends NodeIndexLeafPlan(idGen) with StableLeafPlan {
  override val localAvailableSymbols: Set[LogicalVariable] = argumentIds + idName ++ score

  override def usedVariables: Set[LogicalVariable] =
    vector.dependencies ++ limit.dependencies ++ entityFilter.expressions.flatMap(
      _.dependencies
    ) ++ maybePropertyFilter.map(
      _.expressions.flatMap(_.dependencies)
    ).getOrElse(Set.empty)

  override def withoutArgumentIds(argsToExclude: Set[LogicalVariable]): NodeVectorIndexSearch =
    copy(argumentIds = argumentIds -- argsToExclude)(SameId(this.id))

  override def removeArgumentIds(): NodeVectorIndexSearch =
    copy(argumentIds = Set.empty)(SameId(this.id))

  override def addArgumentIds(argsToAdd: Set[LogicalVariable]): LogicalLeafPlan =
    copy(argumentIds = argumentIds ++ argsToAdd)(SameId(this.id))

  override def copyWithoutGettingValues: NodeVectorIndexSearch =
    copy(properties = properties.map(_.copy(getValueFromIndex = DoNotGetValue)))(SameId(this.id))

  override def withMappedProperties(f: IndexedProperty => IndexedProperty): NodeVectorIndexSearch =
    copy(properties = properties.map(f))(SameId(this.id))

  override def indexType: IndexType = IndexType.VECTOR

  override def indexOrder: IndexOrder = IndexOrderNone
}

case class NodeFulltextIndexSearch(
  idName: LogicalVariable,
  labels: Seq[LabelToken],
  properties: Seq[IndexedProperty],
  score: Option[LogicalVariable],
  indexName: String,
  queryString: Expression,
  analyzer: Option[Expression],
  skip: Option[Expression],
  limit: Expression,
  entityFilter: EntityFilterQueryExpression[Expression],
  argumentIds: Set[LogicalVariable]
)(implicit idGen: IdGen) extends NodeIndexLeafPlan(idGen) with StableLeafPlan {
  override val localAvailableSymbols: Set[LogicalVariable] = argumentIds + idName ++ score

  override def usedVariables: Set[LogicalVariable] =
    queryString.dependencies ++
      analyzer.map(_.dependencies).getOrElse(Set.empty) ++
      skip.map(_.dependencies).getOrElse(Set.empty) ++
      limit.dependencies ++ entityFilter.expressions.flatMap(_.dependencies)

  override def withoutArgumentIds(argsToExclude: Set[LogicalVariable]): NodeFulltextIndexSearch =
    copy(argumentIds = argumentIds -- argsToExclude)(SameId(this.id))

  override def removeArgumentIds(): NodeFulltextIndexSearch =
    copy(argumentIds = Set.empty)(SameId(this.id))

  override def addArgumentIds(argsToAdd: Set[LogicalVariable]): LogicalLeafPlan =
    copy(argumentIds = argumentIds ++ argsToAdd)(SameId(this.id))

  override def copyWithoutGettingValues: NodeFulltextIndexSearch =
    copy(properties = properties.map(_.copy(getValueFromIndex = DoNotGetValue)))(SameId(this.id))

  override def withMappedProperties(f: IndexedProperty => IndexedProperty): NodeFulltextIndexSearch =
    copy(properties = properties.map(f))(SameId(this.id))

  override def indexType: IndexType = IndexType.FULLTEXT

  override def indexOrder: IndexOrder = IndexOrderNone
}

/**
 * For every node with the given label and property values, produces rows with that node.
 */
case class NodeIndexSeek(
  idName: LogicalVariable,
  override val label: LabelToken,
  properties: Seq[IndexedProperty],
  valueExpr: QueryExpression[Expression],
  argumentIds: Set[LogicalVariable],
  indexOrder: IndexOrder,
  override val indexType: IndexType,
  supportPartitionedScan: Boolean
)(implicit idGen: IdGen) extends NodeIndexSeekSingleLabelLeafPlan(idGen) with StableLeafPlan with PartitionedScanPlan {

  override val localAvailableSymbols: Set[LogicalVariable] = argumentIds + idName

  override def usedVariables: Set[LogicalVariable] = valueExpr.expressions.flatMap(_.dependencies).toSet

  override def withoutArgumentIds(argsToExclude: Set[LogicalVariable]): NodeIndexSeek =
    copy(argumentIds = argumentIds -- argsToExclude)(SameId(this.id))

  override def removeArgumentIds(): NodeIndexSeek =
    copy(argumentIds = Set.empty)(SameId(this.id))

  override def copyWithoutGettingValues: NodeIndexSeek =
    copy(properties = properties.map(_.copy(getValueFromIndex = DoNotGetValue)))(SameId(this.id))

  override def withMappedProperties(f: IndexedProperty => IndexedProperty): NodeIndexSeek =
    copy(properties = properties.map(f))(SameId(this.id))

  override def addArgumentIds(argsToAdd: Set[LogicalVariable]): LogicalLeafPlan =
    copy(argumentIds = argumentIds ++ argsToAdd)(SameId(this.id))
}

case class PartitionedNodeIndexSeek(
  idName: LogicalVariable,
  override val label: LabelToken,
  properties: Seq[IndexedProperty],
  valueExpr: QueryExpression[Expression],
  argumentIds: Set[LogicalVariable],
  override val indexType: IndexType
)(implicit idGen: IdGen) extends NodeIndexSingleLabelLeafPlan(idGen) with StableLeafPlan with PartitionedScanPlan {

  override def indexOrder: IndexOrder = IndexOrderNone

  override val localAvailableSymbols: Set[LogicalVariable] = argumentIds + idName

  override def usedVariables: Set[LogicalVariable] = valueExpr.expressions.flatMap(_.dependencies).toSet

  override def withoutArgumentIds(argsToExclude: Set[LogicalVariable]): PartitionedNodeIndexSeek =
    copy(argumentIds = argumentIds -- argsToExclude)(SameId(this.id))

  override def removeArgumentIds(): PartitionedNodeIndexSeek =
    copy(argumentIds = Set.empty)(SameId(this.id))

  override def copyWithoutGettingValues: PartitionedNodeIndexSeek =
    copy(properties = properties.map(_.copy(getValueFromIndex = DoNotGetValue)))(SameId(this.id))

  override def withMappedProperties(f: IndexedProperty => IndexedProperty): PartitionedNodeIndexSeek =
    copy(properties = properties.map(f))(SameId(this.id))

  override def addArgumentIds(argsToAdd: Set[LogicalVariable]): LogicalLeafPlan =
    copy(argumentIds = argumentIds ++ argsToAdd)(SameId(this.id))
}

object NodeIndexSeek extends IndexSeekNames {
  override val PLAN_DESCRIPTION_INDEX_SCAN_NAME: String = "NodeIndexScan"
  override val PLAN_DESCRIPTION_INDEX_SEEK_NAME = "NodeIndexSeek"
  override val PLAN_DESCRIPTION_INDEX_SEEK_RANGE_NAME = "NodeIndexSeekByRange"
  override val PLAN_DESCRIPTION_UNIQUE_INDEX_SEEK_NAME = "NodeUniqueIndexSeek"
  override val PLAN_DESCRIPTION_UNIQUE_INDEX_SEEK_RANGE_NAME = "NodeUniqueIndexSeekByRange"
  override val PLAN_DESCRIPTION_UNIQUE_LOCKING_INDEX_SEEK_NAME = "NodeUniqueIndexSeek(Locking)"
}

case class MergeUniqueNode(
  idName: LogicalVariable,
  override val label: LabelToken,
  properties: Seq[IndexedProperty],
  seekExpressions: Seq[Expression],
  argumentIds: Set[LogicalVariable],
  override val indexOrder: IndexOrder,
  override val indexType: IndexType,
  onMatchProperties: Seq[(PropertyKeyName, Expression)],
  onCreateProperties: Seq[(PropertyKeyName, Expression)],
  onMatchLabels: Set[LabelName] = Set.empty,
  onCreateLabels: Set[LabelName] = Set.empty
)(implicit idGen: IdGen) extends NodeIndexSingleLabelLeafPlan(idGen) with StableLeafPlan with UpdatingPlan {
  override def localAvailableSymbols: Set[LogicalVariable] = Set(idName)

  override def usedVariables: Set[LogicalVariable] =
    (seekExpressions ++ onMatchProperties.map(_._2) ++ onCreateProperties.map(_._2)).flatMap(_.dependencies).toSet

  override def addArgumentIds(argsToAdd: Set[LogicalVariable]): LogicalLeafPlan =
    copy(argumentIds = argumentIds ++ argsToAdd)(SameId(this.id))

  override def withoutArgumentIds(argsToExclude: Set[LogicalVariable]): MergeUniqueNode =
    copy(argumentIds = argumentIds -- argsToExclude)(SameId(this.id))

  override def removeArgumentIds(): MergeUniqueNode =
    copy(argumentIds = Set.empty)(SameId(this.id))

  override def withMappedProperties(f: IndexedProperty => IndexedProperty): NodeIndexLeafPlan =
    copy(properties = properties.map(f))(SameId(this.id))

  override def copyWithoutGettingValues: NodeIndexLeafPlan =
    copy(properties = properties.map(_.copy(getValueFromIndex = DoNotGetValue)))(SameId(this.id))

}

/**
 * Similar to [[MergeUniqueNode]] but in the context of a sharded properties database.
 */
case class RemoteMergeUniqueNode(
  idName: LogicalVariable,
  override val label: LabelToken,
  properties: Seq[IndexedProperty],
  seekExpressions: Seq[Expression],
  argumentIds: Set[LogicalVariable],
  override val indexOrder: IndexOrder,
  override val indexType: IndexType,
  onMatchProperties: Seq[(PropertyKeyName, Expression)],
  onCreateProperties: Seq[(PropertyKeyName, Expression)]
)(implicit idGen: IdGen) extends NodeIndexSingleLabelLeafPlan(idGen) with StableLeafPlan with UpdatingPlan {
  override def localAvailableSymbols: Set[LogicalVariable] = Set(idName)

  override def usedVariables: Set[LogicalVariable] =
    (seekExpressions ++ onMatchProperties.map(_._2) ++ onCreateProperties.map(_._2)).flatMap(_.dependencies).toSet

  override def addArgumentIds(argsToAdd: Set[LogicalVariable]): LogicalLeafPlan =
    copy(argumentIds = argumentIds ++ argsToAdd)(SameId(this.id))

  override def withoutArgumentIds(argsToExclude: Set[LogicalVariable]): RemoteMergeUniqueNode =
    copy(argumentIds = argumentIds -- argsToExclude)(SameId(this.id))

  override def removeArgumentIds(): RemoteMergeUniqueNode =
    copy(argumentIds = Set.empty)(SameId(this.id))

  override def withMappedProperties(f: IndexedProperty => IndexedProperty): NodeIndexLeafPlan =
    copy(properties = properties.map(f))(SameId(this.id))

  override def copyWithoutGettingValues: NodeIndexLeafPlan =
    copy(properties = properties.map(_.copy(getValueFromIndex = DoNotGetValue)))(SameId(this.id))

}

/**
 * Produces one or zero rows containing the node per given label and property value combination.
 *
 * This operator is used on label/property combinations under uniqueness constraint, meaning that a single matching
 * node is guaranteed.
 */
case class NodeUniqueIndexSeek(
  idName: LogicalVariable,
  override val label: LabelToken,
  properties: Seq[IndexedProperty],
  valueExpr: QueryExpression[Expression],
  argumentIds: Set[LogicalVariable],
  indexOrder: IndexOrder,
  override val indexType: IndexType,
  supportPartitionedScan: Boolean
)(implicit idGen: IdGen) extends NodeIndexSeekSingleLabelLeafPlan(idGen) with StableLeafPlan {

  override val localAvailableSymbols: Set[LogicalVariable] = argumentIds + idName

  override def usedVariables: Set[LogicalVariable] = valueExpr.expressions.flatMap(_.dependencies).toSet

  override def withoutArgumentIds(argsToExclude: Set[LogicalVariable]): NodeUniqueIndexSeek =
    copy(argumentIds = argumentIds -- argsToExclude)(SameId(this.id))

  override def removeArgumentIds(): NodeUniqueIndexSeek =
    copy(argumentIds = Set.empty)(SameId(this.id))

  override def copyWithoutGettingValues: NodeUniqueIndexSeek =
    copy(properties = properties.map(_.copy(getValueFromIndex = DoNotGetValue)))(SameId(this.id))

  override def withMappedProperties(f: IndexedProperty => IndexedProperty): NodeUniqueIndexSeek =
    copy(properties = properties.map(f))(SameId(this.id))

  override def addArgumentIds(argsToAdd: Set[LogicalVariable]): LogicalLeafPlan =
    copy(argumentIds = argumentIds ++ argsToAdd)(SameId(this.id))

  override val distinctness: Distinctness = {
    valueExpr match {
      case _: SingleQueryExpression[_] =>
        AtMostOneRow
      case comp: CompositeQueryExpression[_] if comp.exact =>
        AtMostOneRow
      case _ =>
        /** see [[NodeIndexLeafPlan.distinctness]] */
        NotDistinct
    }
  }
}

/**
 * NOTE: This plan is only for testing
 */
case class NonFuseable(override val source: LogicalPlan)(implicit idGen: IdGen) extends LogicalUnaryPlan(idGen)
    with TestOnlyPlan {
  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalUnaryPlan = copy(source = newLHS)(idGen)

  override val localAvailableSymbols: Set[LogicalVariable] = source.localAvailableSymbols

  override val distinctness: Distinctness = source.distinctness
}

/**
 * NOTE: This plan is only for testing
 */
case class InjectCompilationError(override val source: LogicalPlan)(implicit idGen: IdGen)
    extends LogicalUnaryPlan(idGen) with TestOnlyPlan {
  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalUnaryPlan = copy(source = newLHS)(idGen)

  override val localAvailableSymbols: Set[LogicalVariable] = source.localAvailableSymbols

  override val distinctness: Distinctness = source.distinctness
}

/**
 * NOTE: This plan is only for testing
 */
case class NonPipelined(override val source: LogicalPlan)(implicit idGen: IdGen) extends LogicalUnaryPlan(idGen)
    with TestOnlyPlan {

  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalUnaryPlan = copy(source = newLHS)(idGen)

  override val localAvailableSymbols: Set[LogicalVariable] = source.localAvailableSymbols

  override val distinctness: Distinctness = source.distinctness
}

/**
 * NOTE: This plan is only for testing
 */
case class NonPipelinedStreaming(override val source: LogicalPlan, expandFactor: Long)(implicit idGen: IdGen)
    extends LogicalUnaryPlan(idGen) with TestOnlyPlan {

  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalUnaryPlan = copy(source = newLHS)(idGen)

  override val localAvailableSymbols: Set[LogicalVariable] = source.localAvailableSymbols

  override val distinctness: Distinctness = source.distinctness
}

case class NullifyMetadata(override val source: LogicalPlan, key: String, planId: Int)(implicit idGen: IdGen)
    extends LogicalUnaryPlan(idGen) with PhysicalPlanningPlan {

  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalUnaryPlan = copy(source = newLHS)(idGen)

  override def localAvailableSymbols: Set[LogicalVariable] = source.localAvailableSymbols

  override val distinctness: Distinctness = source.distinctness
}

/**
 * Produces source rows, unless source is empty. In that case, a single row is produced containing argument and any
 * non-argument variables set to NO_VALUE.
 */
case class Optional(
  override val source: LogicalPlan,
  protectedSymbols: Set[LogicalVariable] = Set.empty
)(implicit idGen: IdGen) extends LogicalUnaryPlan(idGen) {

  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalUnaryPlan = copy(source = newLHS)(idGen)

  override val localAvailableSymbols: Set[LogicalVariable] = source.localAvailableSymbols

  override val distinctness: Distinctness = source.distinctness
}

/**
 * OrderedAggregation is like Aggregation, except that it relies on the input coming
 * in a particular order, which it can leverage by keeping less state to aggregate at any given time.
 */
case class OrderedAggregation(
  override val source: LogicalPlan,
  override val groupingExpressions: Map[LogicalVariable, Expression],
  override val aggregationExpressions: Map[LogicalVariable, Expression],
  override val orderToLeverage: Seq[Expression]
)(implicit idGen: IdGen)
    extends LogicalUnaryPlan(idGen) with AggregatingPlan with ProjectingPlan {

  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalUnaryPlan = copy(source = newLHS)(idGen)

  override def addGroupingExpressions(newGroupingExpressions: Map[LogicalVariable, Expression]): AggregatingPlan =
    copy(groupingExpressions = groupingExpressions ++ newGroupingExpressions)

  override def withNewExpressions(
    newGroupingExpressions: Map[LogicalVariable, Expression],
    newAggregationExpressions: Map[LogicalVariable, Expression],
    newOrderToLeverage: Seq[Expression]
  )(idGen: IdGen): AggregatingPlan = {
    copy(
      groupingExpressions = newGroupingExpressions,
      aggregationExpressions = newAggregationExpressions,
      orderToLeverage = newOrderToLeverage
    )(idGen)
  }
  override val projectExpressions: Map[LogicalVariable, Expression] = groupingExpressions

  val groupingKeys: Set[LogicalVariable] = groupingExpressions.keySet

  override val localAvailableSymbols: Set[LogicalVariable] = groupingKeys ++ aggregationExpressions.keySet

  AssertMacros3.checkOnlyWhenAssertionsAreEnabled(
    orderToLeverage.forall(exp => groupingExpressions.values.exists(_ == exp)),
    s"""orderToLeverage expressions can only be grouping expression values, i.e. the expressions _before_ the aggregation.
       |Grouping expressions: $groupingExpressions
       |   Order to leverage: $orderToLeverage
       |   """.stripMargin
  )

  override val distinctness: Distinctness = Distinctness.distinctColumnsOfAggregation(groupingKeys)

}

/**
 * OrderedDistinct is like Distinct, except that it relies on the input coming
 * * in a particular order, which it can leverage by keeping less state to aggregate at any given time.
 */
case class OrderedDistinct(
  override val source: LogicalPlan,
  override val groupingExpressions: Map[LogicalVariable, Expression],
  override val orderToLeverage: Seq[Expression]
)(implicit idGen: IdGen) extends LogicalUnaryPlan(idGen) with ProjectingPlan with AggregatingPlan {

  override val projectExpressions: Map[LogicalVariable, Expression] = groupingExpressions
  override val localAvailableSymbols: Set[LogicalVariable] = groupingExpressions.keySet

  override val distinctness: Distinctness = Distinctness.distinctColumnsOfDistinct(source, groupingExpressions)

  override def aggregationExpressions: Map[LogicalVariable, Expression] = Map.empty

  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalUnaryPlan = copy(source = newLHS)(idGen)

  override def addGroupingExpressions(newGroupingExpressions: Map[LogicalVariable, Expression]): AggregatingPlan =
    copy(groupingExpressions = groupingExpressions ++ newGroupingExpressions)

  override def withNewExpressions(
    newGroupingExpressions: Map[LogicalVariable, Expression],
    newAggregationExpressions: Map[LogicalVariable, Expression],
    newOrderToLeverage: Seq[Expression]
  )(idGen: IdGen): AggregatingPlan = {
    AssertMacros3.checkOnlyWhenAssertionsAreEnabled(
      newAggregationExpressions.isEmpty,
      s"Aggregation expressions are not allowed in ${getClass.getSimpleName}."
    )
    copy(groupingExpressions = newGroupingExpressions, orderToLeverage = newOrderToLeverage)(idGen)
  }

  AssertMacros3.checkOnlyWhenAssertionsAreEnabled(
    orderToLeverage.forall(exp => groupingExpressions.values.exists(_ == exp)),
    s"""orderToLeverage expressions can only be grouping expression values, i.e. the expressions _before_ the distinct.
       |Grouping expressions: $groupingExpressions
       |   Order to leverage: $orderToLeverage
       |   """.stripMargin
  )
}

/**
 * Given two inputs that are both sorted on the same columns (`sortedColumns`),
 * produce the 'left' rows, and the 'right' rows merged in that order.
 * This operator does not guarantee row uniqueness.
 */
case class OrderedUnion(left: LogicalPlan, right: LogicalPlan, sortedColumns: Seq[ColumnOrder])(implicit idGen: IdGen)
    extends LogicalBinaryPlan(idGen) {

  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalBinaryPlan = copy(left = newLHS)(idGen)
  override def withRhs(newRHS: LogicalPlan)(idGen: IdGen): LogicalBinaryPlan = copy(right = newRHS)(idGen)

  override lazy val localAvailableSymbols: Set[LogicalVariable] = {
    // a hack to perform set intersection by name (ignoring other data like offset)
    val names = left.localAvailableSymbols.map(_.name) intersect right.localAvailableSymbols.map(_.name)
    left.availableSymbols.filter(v => names.contains(v.name)) ++ right.availableSymbols.filter(v =>
      names.contains(v.name)
    )
  }
  override val distinctness: Distinctness = NotDistinct
}

/**
 * Given an input that is sorted on a prefix of columns, e.g. [a],
 * produce an output that is sorted on more columns, e.g. [a, b, c].
 *
 * @param skipSortingPrefixLength skip sorting so many rows at the beginning.
 *                                This is an improvement if we know that these rows are skipped afterwards anyway.
 */
case class PartialSort(
  override val source: LogicalPlan,
  alreadySortedPrefix: Seq[ColumnOrder],
  stillToSortSuffix: Seq[ColumnOrder],
  skipSortingPrefixLength: Option[Expression] = None
)(implicit idGen: IdGen) extends LogicalUnaryPlan(idGen) {
  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalUnaryPlan = copy(source = newLHS)(idGen)
  override val localAvailableSymbols: Set[LogicalVariable] = source.localAvailableSymbols
  override val distinctness: Distinctness = source.distinctness
}

/*
 * Consume rows that are already sorted by `alreadySortedPrefix`. Sort, in chunks, by `stillToSortSuffix`.
 * Only retain the first 'limit' rows, which are produced once the TopTable is full and the current
 * chunk is read completely.
 */
case class PartialTop(
  override val source: LogicalPlan,
  alreadySortedPrefix: Seq[ColumnOrder],
  stillToSortSuffix: Seq[ColumnOrder],
  limit: Expression,
  skipSortingPrefixLength: Option[Expression] = None
)(implicit idGen: IdGen) extends LogicalUnaryPlan(idGen) with LimitingLogicalPlan {
  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalUnaryPlan = copy(source = newLHS)(idGen)

  override val localAvailableSymbols: Set[LogicalVariable] = source.localAvailableSymbols

  override val distinctness: Distinctness = Distinctness.distinctColumnsOfLimit(limit, source)
}

/**
 * Plan used to indicate that order needs to be preserved.
 */
case class PreserveOrder(override val source: LogicalPlan)(implicit idGen: IdGen) extends LogicalUnaryPlan(idGen)
    with EagerLogicalPlan with PhysicalPlanningPlan {

  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalUnaryPlan = copy(source = newLHS)(idGen)

  override val localAvailableSymbols: Set[LogicalVariable] = source.localAvailableSymbols

  override val distinctness: Distinctness = source.distinctness
}

/**
 * Install a probe to observe data flowing through the query
 *
 * NOTE: This plan is only for testing
 */
case class PipelineBreaker(override val source: LogicalPlan, flowProbe: Option[FlowProbe] = None)(implicit idGen: IdGen)
    extends LogicalUnaryPlan(idGen) with TestOnlyPlan {

  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalUnaryPlan = copy(source = newLHS)(idGen)

  override val localAvailableSymbols: Set[LogicalVariable] = source.localAvailableSymbols

  override val distinctness: Distinctness = source.distinctness
}

/**
 * Install a probe to observe data flowing through the query
 *
 * NOTE: This plan is only for testing
 */
case class Prober(override val source: LogicalPlan, probe: Probe)(implicit idGen: IdGen)
    extends LogicalUnaryPlan(idGen) with TestOnlyPlan {

  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalUnaryPlan = copy(source = newLHS)(idGen)

  override val localAvailableSymbols: Set[LogicalVariable] = source.localAvailableSymbols

  override val distinctness: Distinctness = source.distinctness
}

/**
 * Test-only plan.
 *
 * Asserts that the cached-property slot of every property in `properties` that should be populated is populated. 
 * Rows pass through unchanged.
 */
case class AssertCachedProperties(
  override val source: LogicalPlan,
  properties: Set[LogicalProperty]
)(implicit idGen: IdGen) extends LogicalUnaryPlan(idGen) with TestOnlyPlan {

  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalUnaryPlan = copy(source = newLHS)(idGen)

  override val localAvailableSymbols: Set[LogicalVariable] = source.localAvailableSymbols

  override val distinctness: Distinctness = source.distinctness
}

object Prober {

  trait Probe {

    /**
     * Called on each row that passes through this operator.
     *
     * NOTE: The row and state objects are transient and any data that needs to be stored
     * should be copied before the call returns.
     *
     * @param row a CypherRow representation
     * @param state the QueryState
     */
    def onRow(row: AnyRef, state: AnyRef): Unit

    /**
     * A name to identify the prober in debug information.
     * E.g. in pipelined runtime, the name will be included in the WorkIdentity.workDescription of the operator
     */
    def name: String = ""
  }

  object NoopProbe extends Probe {
    override def onRow(row: AnyRef, state: AnyRef): Unit = {}
  }

  trait FlowProbe {
    // Sink
    def onCanPut(canPut: Boolean): Boolean
    def onPut(batch: AnyRef, state: AnyRef): AnyRef

    // Source
    def onHasData(hasData: Boolean): Boolean
    def onTake(batch: AnyRef, state: AnyRef): AnyRef
  }

  object NoopFlowProbe extends FlowProbe {
    override def onCanPut(canPut: Boolean): Boolean = canPut
    override def onPut(batch: AnyRef, state: AnyRef): AnyRef = batch
    override def onHasData(hasData: Boolean): Boolean = hasData
    override def onTake(batch: AnyRef, state: AnyRef): AnyRef = batch
  }

  object UnlimitedBufferFlowProbe extends FlowProbe {
    override def onCanPut(canPut: Boolean): Boolean = true
    override def onPut(batch: AnyRef, state: AnyRef): AnyRef = batch
    override def onHasData(hasData: Boolean): Boolean = hasData
    override def onTake(batch: AnyRef, state: AnyRef): AnyRef = batch
  }
}

/**
 * For every source row, call the procedure 'call'.
 *
 *   If the procedure returns a stream, produce one row per result in this stream with result appended to the row
 *   If the procedure returns void, produce the source row
 */
case class ProcedureCall(override val source: LogicalPlan, call: ResolvedNonLocalCall)(implicit idGen: IdGen)
    extends LogicalUnaryPlan(idGen) {

  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalUnaryPlan = copy(source = newLHS)(idGen)

  override val localAvailableSymbols: Set[LogicalVariable] =
    source.localAvailableSymbols ++ call.callResults.map(_.variable)

  override val distinctness: Distinctness = NotDistinct
}

/**
 * Column to return in ProduceResult.
 *
 * For queries like `MATCH (n:L {p:1}) RETURN n` need to know what properties are cached
 * so that we can use them when doing "value-population" of `n`.
 */
case class Column(variable: LogicalVariable, cachedProperties: Set[ASTCachedPropertyWithValue])

/**
 * For every source row, produce a row containing only the variables in 'columns'. The ProduceResult operator is
 * always planned as the root operator in a logical plan tree.
 */
case class ProduceResult(
  override val source: LogicalPlan,
  returnColumns: Seq[Column]
)(implicit idGen: IdGen)
    extends LogicalUnaryPlan(idGen) {

  def columns: Seq[LogicalVariable] = returnColumns.map(_.variable)

  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalUnaryPlan = copy(source = newLHS)(idGen)

  override val localAvailableSymbols: Set[LogicalVariable] = source.localAvailableSymbols

  override val distinctness: Distinctness = source.distinctness

  def withNewReturnColumns(newColumns: Seq[Column]): ProduceResult =
    copy(returnColumns = newColumns)(SameId(this.id))
}

object ProduceResult {

  def withNoCachedProperties(source: LogicalPlan, columns: Seq[LogicalVariable])(implicit
    idGen: IdGen): ProduceResult = {
    new ProduceResult(source, columns.map(c => Column(c, Set.empty)))(idGen)
  }
}

/**
 * This operator adheres to the following semantics. When we have a relationship list in scope and want retrieve the end
 * nodes of the resulting path like,
 *
 * {{{
 *   WITH ... AS rels
 *   MATCH (start)-[rels*]->(end)
 * }}}
 *
 * it should be equivalent to
 *
 * {{{
 *   WITH ... AS rels
 *   MATCH (start)-[rels2*]->(end)
 *   WHERE rels = rels2
 * }}}
 *
 * ProjectEndpoints accepts some parameters who together describe a path:
 *  - a single relationship or a relationship list,
 *  - a list of relationship types,
 *  - the direction of the path,
 *  - length quantifiers if it's a var-length path,
 *  - the names of the start and end nodes, and whether they are in scope or not,
 * It then returns the start and end nodes of any paths which are induced by the relationship(s) and matches the pattern.
 * Just like in the example above. There are a couple of different cases that should be considered:
 *
 *  - If 'rels == NO_VALUE', or 'rels' doesn't induce a valid path, or 'rels' does not match the specified 'types',
 *    the operator will return nothing.
 *
 *  - If 'direction' is OUTGOING, then produce one row where start is set to the source node of the first relationship
 *   in rels, and end is set to the target node of the last relationship. If a given node is in scope, say start. Then
 *   we require that the node in scope is equal to the source node of the first relationship of the relationship list.
 *   Otherwise return nothing.
 *
 *   - If 'direction' is INCOMING, produce one row where start is set to the target node of the first relationship in
 *   the list, and end is set to the source node of the last relationship. If a given node is in scope, say start. Then
 *   we require that the node in scope is equal to the target node of the first relationship of the relationship list.
 *   Otherwise return nothing.
 *
 *   - if 'direction' is BOTH, produce rows for each path for which the relationship list is a valid path where
 *   the internal relationships may be oriented in any order. In most cases, this will only produce one row. I.e
 *   if for example,
 *
 *      rels = `[(0)-[0]->(1), (2)-[1]->(1)]`,
 *
 *   then there is only one way to orient the relationships to build a valid undirected path,
 *
 *      `(0)-[0]->(1)<-[1]-(2)`
 *
 *   and we would return one row where start = 0, end = 2. There are cases which will produce two rows. Consider
 *   for example a scenario where
 *
 *    rels = `[(0)-[0]->(1), (1)-[1]->(0)]`,
 *
 *   then there it's possible to create two valid undirected paths with the given relationship list,
 *
 *    `(0)-[0]->(1)-[1]->(0)`,
 *    `(1)<-[0]-(0)<-[1]-(1)`,
 *
 *   in which case we'd return two rows, one with start=end=0, and one with start=end=1.
 *
 *   ASSUMPTION:
 *   If neither the start or end node is in scope, then it's guaranteed that the relationship list is non-empty.
 *   Otherwise we'd essentially need to implement an all node scan inside projectEndpoints, as with nothing in scope
 *   the following
 *   {{{
 *    WITH [] AS rels
 *    MATCH (a)-[rels2*0..]->(b)
 *    WHERE rels = rels2
 *    return a, b
 *   }}},
 *   would return every single pair of nodes (a, a) in the graph.
 *
 */
case class ProjectEndpoints(
  override val source: LogicalPlan,
  rels: LogicalVariable,
  start: LogicalVariable,
  startInScope: Boolean,
  end: LogicalVariable,
  endInScope: Boolean,
  types: Seq[RelTypeName],
  direction: SemanticDirection,
  length: PatternLength
)(implicit idGen: IdGen)
    extends LogicalUnaryPlan(idGen) {

  Preconditions.checkArgument(
    startInScope || endInScope || length.isSimple || length.asInstanceOf[VarPatternLength].min > 0,
    "Var length pattern including length 0, with no start or end node in scope, must not be solved by ProjectEndpoints."
  )

  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalUnaryPlan = copy(source = newLHS)(idGen)

  override val localAvailableSymbols: Set[LogicalVariable] = source.localAvailableSymbols + rels + start + end

  override val distinctness: Distinctness = NotDistinct
}

/**
 * For each source row produce:
 * - the projected expressions (`projectExpressions`)
 * - all columns from the source
 *
 * For each entry in 'expressions', the produced row get an extra variable
 * name as the key, with the value of the expression.
 *
 * Implementations are allowed to ignore the `discardSymbols`
 * (for performance reasons for example).
 */
case class Projection(
  override val source: LogicalPlan,
  projectExpressions: Map[LogicalVariable, Expression]
)(implicit idGen: IdGen) extends LogicalUnaryPlan(idGen) with ProjectingPlan {

  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalUnaryPlan = copy(source = newLHS)(idGen)

  override val localAvailableSymbols: Set[LogicalVariable] = source.localAvailableSymbols ++ projectExpressions.keySet

  override val distinctness: Distinctness = source.distinctness.renameColumns(projectExpressions)
}

/**
 * Produce a single row with the contents of argument and a new value 'idName'. For each
 * relationship type in 'typeNames', the number of relationship matching
 *
 *   (:startLabel)-[:type]->(:endLabel)
 *
 * is fetched from the counts store. These counts are summed, and the result is
 * assigned to 'idName'.
 *
 * Returns only a single row, thus a StableLeafPlan.
 */
case class RelationshipCountFromCountStore(
  idName: LogicalVariable,
  startLabel: Option[LabelName],
  typeNames: Seq[RelTypeName],
  endLabel: Option[LabelName],
  argumentIds: Set[LogicalVariable]
)(implicit idGen: IdGen)
    extends LogicalLeafPlan(idGen) with StableLeafPlan {

  override val localAvailableSymbols = Set(idName)

  override def usedVariables: Set[LogicalVariable] = Set.empty

  override def withoutArgumentIds(argsToExclude: Set[LogicalVariable]): RelationshipCountFromCountStore =
    copy(argumentIds = argumentIds -- argsToExclude)(SameId(this.id))

  override def removeArgumentIds(): RelationshipCountFromCountStore =
    copy(argumentIds = Set.empty)(SameId(this.id))

  override val distinctness: Distinctness = AtMostOneRow

  override def addArgumentIds(argsToAdd: Set[LogicalVariable]): LogicalLeafPlan =
    copy(argumentIds = argumentIds ++ argsToAdd)(SameId(this.id))
}

/**
 * For each source row, the labels in 'labelNamed' are removed from the node 'idName'.
 * The source row is produced.
 */
case class RemoveLabels(
  override val source: LogicalPlan,
  idName: LogicalVariable,
  labelNames: Set[LabelName],
  labelExpressions: Set[Expression]
)(implicit idGen: IdGen) extends LogicalUnaryPlan(idGen) with UpdatingUnaryPlan {

  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalUnaryPlan with UpdatingUnaryPlan =
    copy(source = newLHS)(idGen)

  override val localAvailableSymbols: Set[LogicalVariable] = source.localAvailableSymbols + idName
}

/**
 * Variant of NodeHashJoin. Also builds a hash table using 'left' and produces merged left and right rows using this
 * table. In addition, also produces left rows with missing key values, and right rows that were not matched
 * in the hash table. In these additional rows, variables from the opposing stream are set to NO_VALUE.
 *
 * This is equivalent to a right outer join in relational algebra.
 */
case class RightOuterHashJoin(
  nodes: Set[LogicalVariable],
  override val left: LogicalPlan,
  override val right: LogicalPlan
)(
  implicit idGen: IdGen
) extends LogicalBinaryPlan(idGen) with EagerLogicalPlan {

  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalBinaryPlan = copy(left = newLHS)(idGen)
  override def withRhs(newRHS: LogicalPlan)(idGen: IdGen): LogicalBinaryPlan = copy(right = newRHS)(idGen)

  override val localAvailableSymbols: Set[LogicalVariable] = left.localAvailableSymbols ++ right.localAvailableSymbols

  override val distinctness: Distinctness = Distinctness.distinctColumnsOfBinaryPlan(left, right)
}

/**
 * RollUp is the inverse of the Unwind operator. For each left row,
 * right is executed. For each right row produced, a single column value
 * is extracted and inserted into a collection. which is assigned to 'collectionName'.
 * The left row is produced.
 *
 * It is used for sub queries that return collections, such as pattern expressions (returns
 * a collection of paths) and pattern comprehension.
 *
 */
case class RollUpApply(
  override val left: LogicalPlan,
  override val right: LogicalPlan,
  collectionName: LogicalVariable,
  variableToCollect: LogicalVariable
)(implicit idGen: IdGen)
    extends LogicalBinaryPlan(idGen) with ApplyPlan {

  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalBinaryPlan = copy(left = newLHS)(idGen)
  override def withRhs(newRHS: LogicalPlan)(idGen: IdGen): LogicalBinaryPlan = copy(right = newRHS)(idGen)

  override val localAvailableSymbols: Set[LogicalVariable] = left.localAvailableSymbols + collectionName

  override val distinctness: Distinctness = left.distinctness
}

/**
 * Fragment of a composite query to be executed on a component.
 *
 * @param query a standalone Cypher query to execute on the component
 * @param graphReference the component on which to execute the query fragment
 * @param parameters query parameters used inside of the query fragment
 * @param importsAsParameters variables imported from the outer query inside of the query fragment are passed via additional parameters; mapping from the parameters to the original variables
 * @param columns values returned by the query fragment
 */
case class RunQueryAt(
  override val source: LogicalPlan,
  query: String,
  graphReference: GraphReference,
  parameters: Set[Parameter],
  importsAsParameters: Map[Parameter, LogicalVariable],
  columns: Set[LogicalVariable]
)(implicit idGen: IdGen) extends LogicalUnaryPlan(idGen) {
  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalUnaryPlan = copy(source = newLHS)(idGen)
  override def localAvailableSymbols: Set[LogicalVariable] = source.localAvailableSymbols.union(columns)
  override val distinctness: Distinctness = NotDistinct
}

/**
 * For each source row, produce it if all predicates are true.
 */
case class Selection(predicate: Ands, override val source: LogicalPlan)(implicit idGen: IdGen)
    extends LogicalUnaryPlan(idGen) {
  assert(predicate.exprs.nonEmpty, "A selection plan should never be created without predicates")

  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalUnaryPlan = copy(source = newLHS)(idGen)

  override val localAvailableSymbols: Set[LogicalVariable] = source.localAvailableSymbols

  override val distinctness: Distinctness = source.distinctness
}

object Selection {

  def apply(predicates: Seq[Expression], source: LogicalPlan)(implicit idGen: IdGen): Selection = {
    assert(predicates.nonEmpty, "A selection plan should never be created without predicates")
    Selection(Ands(predicates)(predicates.head.position), source)
  }

  case class LabelAndRelTypeInfo(
    labelInfo: Map[LogicalVariable, Set[LabelName]],
    relTypeInfo: Map[LogicalVariable, RelTypeName]
  )
}

/**
 * Like SemiApply, but with a precondition 'expr'. If 'expr' is true, left row will be produced without
 * executing right.
 *{{{
 * for ( leftRow <- left ) {
 *   if ( leftRow.evaluate( expr) ) {
 *     produce leftRow
 *   } else {
 *     right.setArgument( leftRow )
 *     if ( right.nonEmpty ) {
 *       produce leftRow
 *     }
 *   }
 * }
 * }}}
 */
case class SelectOrSemiApply(override val left: LogicalPlan, override val right: LogicalPlan, expression: Expression)(
  implicit idGen: IdGen
) extends AbstractSelectOrSemiApply(left)(idGen) {
  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalBinaryPlan = copy(left = newLHS)(idGen)
  override def withRhs(newRHS: LogicalPlan)(idGen: IdGen): LogicalBinaryPlan = copy(right = newRHS)(idGen)
}

/**
 * Like AntiSemiApply, but with a precondition 'expr'. If 'expr' is true, left row will be produced without
 * executing right.
 *{{{
 * for ( leftRow <- left ) {
 *   if ( leftRow.evaluate( expr) ) {
 *     produce leftRow
 *   } else {
 *     right.setArgument( leftRow )
 *     if ( right.isEmpty ) {
 *       produce leftRow
 *     }
 *   }
 * }
 *}}}
 */
case class SelectOrAntiSemiApply(
  override val left: LogicalPlan,
  override val right: LogicalPlan,
  expression: Expression
)(implicit idGen: IdGen)
    extends AbstractSelectOrSemiApply(left)(idGen) {
  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalBinaryPlan = copy(left = newLHS)(idGen)
  override def withRhs(newRHS: LogicalPlan)(idGen: IdGen): LogicalBinaryPlan = copy(right = newRHS)(idGen)
}

/**
 * For every row in 'left', set that row as the argument, and apply to 'right'. Produce left row, but only if right
 * produces at least one row.
 *
 * for ( leftRow <- left ) {
 *   right.setArgument( leftRow )
 *   if ( right.nonEmpty ) {
 *     produce leftRow
 *   }
 * }
 */
case class SemiApply(override val left: LogicalPlan, override val right: LogicalPlan)(implicit idGen: IdGen)
    extends AbstractSemiApply(left)(idGen) {
  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalBinaryPlan = copy(left = newLHS)(idGen)
  override def withRhs(newRHS: LogicalPlan)(idGen: IdGen): LogicalBinaryPlan = copy(right = newRHS)(idGen)
}

/**
 * For every row in 'left', set that row as the argument, and apply to 'right'. Produce left row, but only if right
 * produces no rows.
 *
 * for ( leftRow <- left ) {
 *   right.setArgument( leftRow )
 *   if ( right.isEmpty ) {
 *     produce leftRow
 *   }
 * }
 */
case class AntiSemiApply(override val left: LogicalPlan, override val right: LogicalPlan)(implicit idGen: IdGen)
    extends AbstractSemiApply(left)(idGen) {
  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalBinaryPlan = copy(left = newLHS)(idGen)
  override def withRhs(newRHS: LogicalPlan)(idGen: IdGen): LogicalBinaryPlan = copy(right = newRHS)(idGen)
}

/**
 * For each source row, add the labels in 'labelNamed' to the node 'idName'.
 * The source row is produced.
 */
case class SetLabels(
  override val source: LogicalPlan,
  idName: LogicalVariable,
  labelNames: Set[LabelName],
  labelExpressions: Set[Expression]
)(implicit idGen: IdGen) extends LogicalUnaryPlan(idGen) with UpdatingUnaryPlan {

  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalUnaryPlan with UpdatingUnaryPlan =
    copy(source = newLHS)(idGen)

  override val localAvailableSymbols: Set[LogicalVariable] = source.localAvailableSymbols + idName
}

case class SetNodeProperties(
  override val source: LogicalPlan,
  idName: LogicalVariable,
  items: Seq[(PropertyKeyName, Expression)]
)(implicit idGen: IdGen)
    extends LogicalUnaryPlan(idGen) with UpdatingUnaryPlan {

  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalUnaryPlan with UpdatingUnaryPlan =
    copy(source = newLHS)(idGen)

  override val localAvailableSymbols: Set[LogicalVariable] = source.localAvailableSymbols + idName
}

/**
 * for ( row <- source )
 *   node = row.get(idName)
 *   for ( (key,value) <- row.evaluate( expression ) )
 *     node.setProperty( key, value )
 *
 *   node.clearUntouchedProperties() // Clear properties which weren't set above
 *   produce row
 */
case class SetNodePropertiesFromMap(
  override val source: LogicalPlan,
  idName: LogicalVariable,
  expression: Expression,
  removeOtherProps: Boolean
)(implicit idGen: IdGen)
    extends LogicalUnaryPlan(idGen) with UpdatingUnaryPlan {

  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalUnaryPlan with UpdatingUnaryPlan =
    copy(source = newLHS)(idGen)

  override val localAvailableSymbols: Set[LogicalVariable] = source.localAvailableSymbols + idName
}

/**
 * for ( row <- source )
 *   node = row.get(idName)
 *   node.setProperty( propertyKey, row.evaluate(value) )
 *
 *   produce row
 */
case class SetNodeProperty(
  override val source: LogicalPlan,
  idName: LogicalVariable,
  propertyKey: PropertyKeyName,
  value: Expression
)(implicit idGen: IdGen)
    extends LogicalUnaryPlan(idGen) with UpdatingUnaryPlan {

  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalUnaryPlan with UpdatingUnaryPlan =
    copy(source = newLHS)(idGen)

  override val localAvailableSymbols: Set[LogicalVariable] = source.localAvailableSymbols + idName
}

case class SetProperties(
  override val source: LogicalPlan,
  entity: Expression,
  items: Seq[(PropertyKeyName, Expression)]
)(implicit idGen: IdGen) extends LogicalUnaryPlan(idGen) with UpdatingUnaryPlan {

  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalUnaryPlan with UpdatingUnaryPlan =
    copy(source = newLHS)(idGen)

  override val localAvailableSymbols: Set[LogicalVariable] = source.localAvailableSymbols
}

/**
 * for ( row <- source )
 * thing = row.get(idName)
 * for ( (key,value) <- row.evaluate( expression ) )
 *     thing.setProperty( key, value )
 *
 * produce row
 */
case class SetPropertiesFromMap(
  override val source: LogicalPlan,
  entity: Expression,
  expression: Expression,
  removeOtherProps: Boolean
)(implicit idGen: IdGen) extends LogicalUnaryPlan(idGen) with UpdatingUnaryPlan {

  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalUnaryPlan with UpdatingUnaryPlan =
    copy(source = newLHS)(idGen)

  override val localAvailableSymbols: Set[LogicalVariable] = source.localAvailableSymbols
}

/**
 * for ( row <- source )
 *   entity = row.get(idName)
 *   entity.setProperty( propertyKey, row.evaluate(value) )
 *
 *   produce row
 */
case class SetProperty(
  override val source: LogicalPlan,
  entity: Expression,
  propertyKey: PropertyKeyName,
  value: Expression
)(implicit idGen: IdGen) extends LogicalUnaryPlan(idGen) with UpdatingUnaryPlan {

  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalUnaryPlan with UpdatingUnaryPlan =
    copy(source = newLHS)(idGen)

  override val localAvailableSymbols: Set[LogicalVariable] = source.localAvailableSymbols
}

case class SetDynamicProperty(
  override val source: LogicalPlan,
  entityExpression: Expression,
  propertyExpression: Expression,
  valueExpression: Expression
)(implicit idGen: IdGen) extends LogicalUnaryPlan(idGen) with UpdatingUnaryPlan {

  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalUnaryPlan with UpdatingUnaryPlan =
    copy(source = newLHS)(idGen)

  override val localAvailableSymbols: Set[LogicalVariable] = source.localAvailableSymbols
}

case class SetRelationshipProperties(
  override val source: LogicalPlan,
  idName: LogicalVariable,
  items: Seq[(PropertyKeyName, Expression)]
)(implicit idGen: IdGen)
    extends LogicalUnaryPlan(idGen) with UpdatingUnaryPlan {

  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalUnaryPlan with UpdatingUnaryPlan =
    copy(source = newLHS)(idGen)

  override val localAvailableSymbols: Set[LogicalVariable] = source.localAvailableSymbols + idName
}

/**
 * for ( row <- source )
 *   rel = row.get(idName)
 *   for ( (key,value) <- row.evaluate( expression ) )
 *     rel.setProperty( key, value )
 *
 *   rel.clearUntouchedProperties() // Clear properties which weren't set above
 *   produce row
 */
case class SetRelationshipPropertiesFromMap(
  override val source: LogicalPlan,
  idName: LogicalVariable,
  expression: Expression,
  removeOtherProps: Boolean
)(implicit idGen: IdGen) extends LogicalUnaryPlan(idGen) with UpdatingUnaryPlan {

  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalUnaryPlan with UpdatingUnaryPlan =
    copy(source = newLHS)(idGen)

  override val localAvailableSymbols: Set[LogicalVariable] = source.localAvailableSymbols + idName
}

/**
 * for ( row <- source )
 *   rel = row.get(idName)
 *   rel.setProperty( propertyKey, row.evaluate(value) )
 *
 *   produce row
 */
case class SetRelationshipProperty(
  override val source: LogicalPlan,
  idName: LogicalVariable,
  propertyKey: PropertyKeyName,
  expression: Expression
)(implicit idGen: IdGen) extends LogicalUnaryPlan(idGen) with UpdatingUnaryPlan {

  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalUnaryPlan with UpdatingUnaryPlan =
    copy(source = newLHS)(idGen)

  override val localAvailableSymbols: Set[LogicalVariable] = source.localAvailableSymbols + idName
}

/*
 * Produce source rows except the first 'count' rows, which are ignored.
 */
case class Skip(override val source: LogicalPlan, count: Expression)(implicit idGen: IdGen)
    extends LogicalUnaryPlan(idGen) {
  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalUnaryPlan = copy(source = newLHS)(idGen)

  override val localAvailableSymbols: Set[LogicalVariable] = source.localAvailableSymbols

  override val distinctness: Distinctness = source.distinctness
}

/**
 * Buffer all source rows and sort them according to 'sortItems'. Produce the rows in sorted order.
 */
case class Sort(override val source: LogicalPlan, sortItems: Seq[ColumnOrder])(implicit idGen: IdGen)
    extends LogicalUnaryPlan(idGen) with EagerLogicalPlan {

  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalUnaryPlan = copy(source = newLHS)(idGen)

  override val localAvailableSymbols: Set[LogicalVariable] = source.localAvailableSymbols

  override val distinctness: Distinctness = source.distinctness
}

/**
 * SubqueryForeach is a side-effect type Apply. Each left row is applied as the argument to right. Left rows are produced unchanged.
 *
 * {{{
 * for ( leftRow <- left)
 *   right.setArgument( leftRow )
 *   for ( rightRow <- right )
 *     // just consume
 *
 *   produce leftRow
 * }}}
 */
case class SubqueryForeach(override val left: LogicalPlan, override val right: LogicalPlan)(implicit idGen: IdGen)
    extends LogicalBinaryPlan(idGen) with ApplyPlan {

  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalBinaryPlan = copy(left = newLHS)(idGen)
  override def withRhs(newRHS: LogicalPlan)(idGen: IdGen): LogicalBinaryPlan = copy(right = newRHS)(idGen)

  override val localAvailableSymbols: Set[LogicalVariable] =
    left.localAvailableSymbols // NOTE: right.localAvailableSymbols are not available outside

  override val distinctness: Distinctness = left.distinctness
}

/*
 * Sort source rows according to the ordering in 'sortItems'. Only retain the first 'limit' rows, which are
 * produced once source if fully consumed.
 */
case class Top(override val source: LogicalPlan, sortItems: Seq[ColumnOrder], limit: Expression)(implicit idGen: IdGen)
    extends LogicalUnaryPlan(idGen) with EagerLogicalPlan {
  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalUnaryPlan = copy(source = newLHS)(idGen)
  override val localAvailableSymbols: Set[LogicalVariable] = source.localAvailableSymbols
  override val distinctness: Distinctness = Distinctness.distinctColumnsOfLimit(limit, source)
}

/**
 * Special case TOP for the case when we only want one element, and all others that have the same value (tied for first place)
 */
case class Top1WithTies(override val source: LogicalPlan, sortItems: Seq[ColumnOrder])(implicit idGen: IdGen)
    extends LogicalUnaryPlan(idGen) with EagerLogicalPlan {
  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalUnaryPlan = copy(source = newLHS)(idGen)

  override val localAvailableSymbols: Set[LogicalVariable] = source.localAvailableSymbols

  override val distinctness: Distinctness = source.distinctness
}

/**
 * Common class for all plans that need to project group variables.
 */
sealed trait PlanWithVariableGroupings extends LogicalPlan {

  /**
   * @return node variables to aggregate
   */
  def nodeVariableGroupings: Set[VariableGrouping]

  /**
   * @return relationship variables to aggregate
   */
  def relationshipVariableGroupings: Set[VariableGrouping]

  /**
   * @return a copy with updated variable groupings
   */
  def withVariableGroupings(
    nodeVariableGroupings: Set[VariableGrouping],
    relationshipVariableGroupings: Set[VariableGrouping]
  )(idGen: IdGen): PlanWithVariableGroupings
}

/**
 * Base class for repeated pattern expansion.
 * Used to solve queries like: `(start) [(innerStart)-->(innerEnd)]{i, j} (end)`
 */
sealed abstract class Repeat(idGen: IdGen)
    extends LogicalBinaryPlan(idGen) with ApplyPlan with PlanWithVariableGroupings {

  def repetition: Repetition
  def start: LogicalVariable
  def end: LogicalVariable
  def innerStart: LogicalVariable
  def innerEnd: LogicalVariable
  def reverseGroupVariableProjections: Boolean
  def innerRelationships: Set[LogicalVariable]
  def expansionMode: ExpansionMode
  def accumulatorMappings: Set[AllReduceAccumulator]

  override val localAvailableSymbols: Set[LogicalVariable] =
    left.localAvailableSymbols + end + start ++ nodeVariableGroupings.map(_.group) ++ relationshipVariableGroupings.map(
      _.group
    )

  override val distinctness: Distinctness = NotDistinct
}

/**
 * Repeated pattern expansion with a unique constraint on relationships.
 * Used to solve queries like: `(start) [(innerStart)-->(innerEnd)]{i, j} (end)`
 *
 * @param left                              source plan
 * @param right                             inner plan to repeat
 * @param repetition                        how many times to repeat the RHS on each partial result
 * @param start                             the outside node variable where the quantified pattern
 *                                          starts. Assumed to be present in the output of `left`.
 *                                          [[start]] (and for subsequent iterations [[innerEnd]]) is projected to [[innerStart]].
 * @param end                               the outside node variable where the quantified pattern
 *                                          ends. Projected in output if present.
 * @param innerStart                        the node variable where the inner pattern starts
 * @param innerEnd                          the node variable where the inner pattern ends.
 *                                          [[innerEnd]] will eventually be projected to [[end]] (if present).
 * @param nodeVariableGroupings             node variables to aggregate
 * @param relationshipVariableGroupings     relationship variables to aggregate
 * @param innerRelationships                all inner relationships, whether they get projected or not
 * @param previouslyBoundRelationships      all relationship variables of the same MATCH that are present in lhs that are not provably disjoint
 * @param previouslyBoundRelationshipGroups all relationship group variables of the same MATCH that are present in lhs that are not provably disjoint
 * @param reverseGroupVariableProjections   if `true` reverse the group variable lists
 */
case class RepeatTrail(
  left: LogicalPlan,
  right: LogicalPlan,
  repetition: Repetition,
  start: LogicalVariable,
  end: LogicalVariable,
  innerStart: LogicalVariable,
  innerEnd: LogicalVariable,
  nodeVariableGroupings: Set[VariableGrouping],
  relationshipVariableGroupings: Set[VariableGrouping],
  innerRelationships: Set[LogicalVariable],
  previouslyBoundRelationships: Set[LogicalVariable],
  previouslyBoundRelationshipGroups: Set[LogicalVariable],
  reverseGroupVariableProjections: Boolean,
  expansionMode: ExpansionMode = ExpandAll,
  accumulatorMappings: Set[AllReduceAccumulator] = Set.empty
)(implicit idGen: IdGen) extends Repeat(idGen) {
  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalBinaryPlan = copy(left = newLHS)(idGen)
  override def withRhs(newRHS: LogicalPlan)(idGen: IdGen): LogicalBinaryPlan = copy(right = newRHS)(idGen)

  override def withVariableGroupings(
    nodeVariableGroupings: Set[VariableGrouping],
    relationshipVariableGroupings: Set[VariableGrouping]
  )(idGen: IdGen): PlanWithVariableGroupings = copy(
    nodeVariableGroupings = nodeVariableGroupings,
    relationshipVariableGroupings = relationshipVariableGroupings
  )(idGen)
}

/**
 * Repeated pattern expansion without any unique constraint.
 * Used to solve queries like: `(start) [(innerStart)-->(innerEnd)]{i, j} (end)`
 *
 * @param left                              source plan
 * @param right                             inner plan to repeat
 * @param repetition                        how many times to repeat the RHS on each partial result
 * @param start                             the outside node variable where the quantified pattern
 *                                          starts. Assumed to be present in the output of `left`.
 *                                          [[start]] (and for subsequent iterations [[innerEnd]]) is projected to [[innerStart]].
 * @param end                               the outside node variable where the quantified pattern
 *                                          ends. Projected in output if present.
 * @param innerStart                        the node variable where the inner pattern starts
 * @param innerEnd                          the node variable where the inner pattern ends.
 *                                          [[innerEnd]] will eventually be projected to [[end]] (if present).
 * @param nodeVariableGroupings             node variables to aggregate
 * @param relationshipVariableGroupings     relationship variables to aggregate
 * @param reverseGroupVariableProjections   if `true` reverse the group variable lists
 */
case class RepeatWalk(
  left: LogicalPlan,
  right: LogicalPlan,
  repetition: Repetition,
  start: LogicalVariable,
  end: LogicalVariable,
  innerStart: LogicalVariable,
  innerEnd: LogicalVariable,
  nodeVariableGroupings: Set[VariableGrouping],
  relationshipVariableGroupings: Set[VariableGrouping],
  reverseGroupVariableProjections: Boolean,
  innerRelationships: Set[LogicalVariable],
  expansionMode: ExpansionMode = ExpandAll,
  accumulatorMappings: Set[AllReduceAccumulator] = Set.empty
)(implicit idGen: IdGen) extends Repeat(idGen) {
  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalBinaryPlan = copy(left = newLHS)(idGen)
  override def withRhs(newRHS: LogicalPlan)(idGen: IdGen): LogicalBinaryPlan = copy(right = newRHS)(idGen)

  override def withVariableGroupings(
    nodeVariableGroupings: Set[VariableGrouping],
    relationshipVariableGroupings: Set[VariableGrouping]
  )(idGen: IdGen): PlanWithVariableGroupings = copy(
    nodeVariableGroupings = nodeVariableGroupings,
    relationshipVariableGroupings = relationshipVariableGroupings
  )(idGen)
}

/**
 * Repeated pattern expansion with a unique constraint on nodes.
 * Used to solve queries like: `(start) [(innerStart)-->(innerEnd)]{i, j} (end)`
 *
 * @param left                              source plan
 * @param right                             inner plan to repeat
 * @param repetition                        how many times to repeat the RHS on each partial result
 * @param start                             the outside node variable where the quantified pattern
 *                                          starts. Assumed to be present in the output of `left`.
 *                                          [[start]] (and for subsequent iterations [[innerEnd]]) is projected to [[innerStart]].
 * @param end                               the outside node variable where the quantified pattern
 *                                          ends. Projected in output if present.
 * @param innerStart                        the node variable where the inner pattern starts
 * @param innerEnd                          the node variable where the inner pattern ends.
 *                                          [[innerEnd]] will eventually be projected to [[end]] (if present).
 * @param nodeVariableGroupings             node variables to aggregate
 * @param relationshipVariableGroupings     relationship variables to aggregate
 * @param innerRelationships                all inner relationships, whether they get projected or not
 * @param innerNodes                        all inner nodes, whether they get projected or not
 * @param previouslyBoundNodes              all node variables of the same path pattern that are present in lhs that are not provably disjoint
 * @param previouslyBoundNodeGroups         all node group variables of the same path pattern that are present in lhs that are not provably disjoint
 * @param reverseGroupVariableProjections   if `true` reverse the group variable lists
 */
case class RepeatAcyclic(
  left: LogicalPlan,
  right: LogicalPlan,
  repetition: Repetition,
  start: LogicalVariable,
  end: LogicalVariable,
  innerStart: LogicalVariable,
  innerEnd: LogicalVariable,
  nodeVariableGroupings: Set[VariableGrouping],
  innerNodes: Set[LogicalVariable],
  previouslyBoundNodes: Set[LogicalVariable], // in the current PATH pattern
  previouslyBoundNodeGroups: Set[LogicalVariable], // in the current PATH pattern
  relationshipVariableGroupings: Set[VariableGrouping],
  innerRelationships: Set[LogicalVariable],
  previouslyBoundRelationships: Set[LogicalVariable], // in the current GRAPH pattern (MATCH clause)
  previouslyBoundRelationshipGroups: Set[LogicalVariable], // in the current GRAPH pattern (MATCH clause)
  reverseGroupVariableProjections: Boolean,
  expansionMode: ExpansionMode = ExpandAll,
  accumulatorMappings: Set[AllReduceAccumulator] = Set.empty
)(implicit idGen: IdGen) extends Repeat(idGen) {
  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalBinaryPlan = copy(left = newLHS)(idGen)
  override def withRhs(newRHS: LogicalPlan)(idGen: IdGen): LogicalBinaryPlan = copy(right = newRHS)(idGen)

  /**
   * Used to order inner nodes when converting to physical plan, since the inner nodes array of the physical operator
   * assumes the inner start node is at the first position and inner end at the last position.
   *
   * @param node logical node variable
   */
  def orderInnerNode(node: LogicalVariable): Int =
    if (innerEnd == node) 2 else if (innerStart == node) 0 else 1

  override def withVariableGroupings(
    nodeVariableGroupings: Set[VariableGrouping],
    relationshipVariableGroupings: Set[VariableGrouping]
  )(idGen: IdGen): PlanWithVariableGroupings = copy(
    nodeVariableGroupings = nodeVariableGroupings,
    relationshipVariableGroupings = relationshipVariableGroupings
  )(idGen)
}

/**
 * For every batchSize rows in left:
 *   Begin a new transaction
 *   For every row in batch:
 *     Evaluate RHS with left row as an argument
 *     Record right output rows
 *   Once the output from RHS is depleted:
 *     Commit transaction
 *     Produce all recorded output rows
 *
 * {{{
 * for ( batch <- left.grouped(batchSize) {
 *   beginTx()
 *   for ( leftRow <- batch ) {
 *     right.setArgument( leftRow )
 *     for ( rightRow <- right ) {
 *       record( rightRow )
 *     }
 *   }
 *   commitTx()
 *   for ( r <- recordedRows ) {
 *     produce r
 *   }
 * }
 * }}}
 */
case class TransactionApply(
  override val left: LogicalPlan,
  override val right: LogicalPlan,
  batchSize: Expression,
  concurrency: TransactionConcurrency,
  onErrorBehaviour: TransactionalPlan.ErrorHandling,
  maybeReportAs: Option[LogicalVariable],
  maybeDisjointByParameters: Option[InTransactionsDisjointByParameters],
  effectiveDisjointBy: Seq[Expression] = Seq.empty
)(
  implicit idGen: IdGen
) extends LogicalBinaryPlan(idGen) with ApplyPlan with TransactionalPlan {

  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): TransactionApply = copy(left = newLHS)(idGen)
  override def withRhs(newRHS: LogicalPlan)(idGen: IdGen): TransactionApply = copy(right = newRHS)(idGen)

  override val localAvailableSymbols: Set[LogicalVariable] =
    left.localAvailableSymbols ++ right.localAvailableSymbols ++ maybeReportAs.toList

  override val distinctness: Distinctness = Distinctness.distinctColumnsOfBinaryPlan(left, right)
}

/**
 * Plan used to indicate that argument completion needs to be tracked
 *
 * NOTE: Only introduced by physical plan rewriter in pipelined runtime
 */
case class TransactionCommit(override val source: LogicalPlan, batchSize: Expression)(implicit idGen: IdGen)
    extends LogicalUnaryPlan(idGen) with PhysicalPlanningPlan {
  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalUnaryPlan = copy(source = newLHS)(idGen)

  override val localAvailableSymbols: Set[LogicalVariable] = source.localAvailableSymbols

  override val distinctness: Distinctness = source.distinctness
}

/**
 * For every batchSize rows in left:
 *   Begin a new transaction
 *   For every row in batch:
 *     Evaluate RHS with left row as an argument
 *     Record the original left row
 *   Once the output from all RHS in batch is depleted:
 *     Commit transaction
 *     Produce all recorded output rows
 *
 * {{{
 * for ( batch <- left.grouped(batchSize) ) {
 *   beginTx()
 *   for ( leftRow <- batch ) {
 *     right.setArgument( leftRow )
 *     for ( rightRow <- right ) {
 *       // just consume
 *     }
 *     record( leftRow )
 *   }
 *   commitTx()
 *   for ( r <- recordedRows ) {
 *     produce r
 *   }
 * }
 * }}}
 */
case class TransactionForeach(
  override val left: LogicalPlan,
  override val right: LogicalPlan,
  batchSize: Expression,
  concurrency: TransactionConcurrency,
  onErrorBehaviour: TransactionalPlan.ErrorHandling,
  maybeReportAs: Option[LogicalVariable],
  maybeDisjointByParameters: Option[InTransactionsDisjointByParameters],
  effectiveDisjointBy: Seq[Expression] = Seq.empty
)(
  implicit idGen: IdGen
) extends LogicalBinaryPlan(idGen) with ApplyPlan with TransactionalPlan {

  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): TransactionForeach = copy(left = newLHS)(idGen)
  override def withRhs(newRHS: LogicalPlan)(idGen: IdGen): TransactionForeach = copy(right = newRHS)(idGen)

  override val localAvailableSymbols: Set[LogicalVariable] = left.localAvailableSymbols ++ maybeReportAs.toList

  override val distinctness: Distinctness = left.distinctness
}

object TransactionForeach {
  val defaultBatchSize: Long = 1000L
}

/**
 * Triadic selection is used to solve a common query pattern:
 * MATCH (a)-->(b)-->(c) WHERE NOT (a)-->(c)
 *
 * If this query can be solved by starting from (a) and expand first (a)-->(b)
 * and expanding (b)-->(c), we can replace the filter with a triadic selection
 * that runs the (a)-->(b) as its left hand side, caching the results for use in
 * filtering the results of its right hand side which is the (b)-->(c) expands.
 * The filtering is based on the pattern expression predicate. The classical
 * example is the friend of a friend that is not already a friend, as shown above,
 * but this works for other cases too, like fof that is a friend.
 *
 * Since the two expands are done by sub-plans, they can be substantially more
 * complex than single expands. However, what patterns actually get here need to
 * be identified by the triadic selection finder.
 *
 * In effect the triadic selection interprets the predicate pattern in:
 *     MATCH (<source>){-->(build)}{-->(target)}
 *     WHERE NOT (<source>)-->(<target>)
 *
 * as the predicate:
 *
 * WHERE (<target>) NOT IN Set(<build>, for <source>)
 *
 * With a plan that looks like:
 *
 * +TriadicSelection (c) NOT IN (b)
 * | \
 * | +<target>       (b)-->(c)
 * | |
 * | +Argument       (b)
 * |
 * +<build>          (a)-->(b)
 * |
 * +<source>         (a)
 */
case class TriadicSelection(
  override val left: LogicalPlan,
  override val right: LogicalPlan,
  positivePredicate: Boolean,
  sourceId: LogicalVariable,
  seenId: LogicalVariable,
  targetId: LogicalVariable
)(implicit idGen: IdGen)
    extends LogicalBinaryPlan(idGen) with ApplyPlan {

  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalBinaryPlan = copy(left = newLHS)(idGen)
  override def withRhs(newRHS: LogicalPlan)(idGen: IdGen): LogicalBinaryPlan = copy(right = newRHS)(idGen)

  override val localAvailableSymbols: Set[LogicalVariable] = left.localAvailableSymbols ++ right.localAvailableSymbols

  override val distinctness: Distinctness = Distinctness.distinctColumnsOfBinaryPlan(left, right)
}

/**
 * TriadicBuild and TriadicFilter are used by Pipelined to perform the same logic as TriadicSelection.
 * 'triadicSelectionId' is used to link corresponding Build and Filter plans.
 */
case class TriadicBuild(
  override val source: LogicalPlan,
  sourceId: LogicalVariable,
  seenId: LogicalVariable,
  triadicSelectionId: Some[Id]
) // wrapped in Some because Id is a value class and doesn't play well with rewriting
(implicit idGen: IdGen)
    extends LogicalUnaryPlan(idGen) with PhysicalPlanningPlan {

  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalUnaryPlan = copy(source = newLHS)(idGen)

  override def localAvailableSymbols: Set[LogicalVariable] = source.localAvailableSymbols

  override val distinctness: Distinctness = source.distinctness
}

case class TriadicFilter(
  override val source: LogicalPlan,
  positivePredicate: Boolean,
  sourceId: LogicalVariable,
  targetId: LogicalVariable,
  triadicSelectionId: Some[Id]
) // wrapped in Some because Id is a value class and doesn't play well with rewriting
(implicit idGen: IdGen)
    extends LogicalUnaryPlan(idGen) with PhysicalPlanningPlan {
  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalUnaryPlan = copy(source = newLHS)(idGen)
  override def localAvailableSymbols: Set[LogicalVariable] = source.localAvailableSymbols
  override val distinctness: Distinctness = source.distinctness
}

/**
 * Scans all relationships and produces two rows for each relationship it finds.
 *
 * Given each found `relationship`, the rows will have the following structure:
 *
 *  - `{idName: relationship, leftNode: relationship.startNode, relationship.endNode}`
 *  - `{idName: relationship, leftNode: relationship.endNode, relationship.startNode}`
 */
case class UndirectedAllRelationshipsScan(
  idName: Option[LogicalVariable],
  leftNode: Option[LogicalVariable],
  rightNode: Option[LogicalVariable],
  argumentIds: Set[LogicalVariable]
)(implicit idGen: IdGen)
    extends RelationshipLogicalLeafPlan(idGen) with StableLeafPlan {

  override def usedVariables: Set[LogicalVariable] = Set.empty

  override def withoutArgumentIds(argsToExclude: Set[LogicalVariable]): UndirectedAllRelationshipsScan =
    copy(argumentIds = argumentIds -- argsToExclude)(SameId(this.id))

  override def removeArgumentIds(): UndirectedAllRelationshipsScan =
    copy(argumentIds = Set.empty)(SameId(this.id))

  override def directed: Boolean = false

  override def addArgumentIds(argsToAdd: Set[LogicalVariable]): LogicalLeafPlan =
    copy(argumentIds = argumentIds ++ argsToAdd)(SameId(this.id))

  def updateVariables(
    idName: Option[LogicalVariable],
    leftNode: Option[LogicalVariable],
    rightNode: Option[LogicalVariable]
  ): RelationshipLogicalLeafPlan =
    copy(idName = idName, leftNode = leftNode, rightNode = rightNode)(SameId(this.id))

}

object UndirectedAllRelationshipsScan {

  def apply(
    idName: LogicalVariable,
    startNode: LogicalVariable,
    endNode: LogicalVariable,
    argumentIds: Set[LogicalVariable]
  )(implicit idGen: IdGen): UndirectedAllRelationshipsScan =
    new UndirectedAllRelationshipsScan(Some(idName), Some(startNode), Some(endNode), argumentIds)(idGen)
}

case class PartitionedUndirectedAllRelationshipsScan(
  idName: Option[LogicalVariable],
  leftNode: Option[LogicalVariable],
  rightNode: Option[LogicalVariable],
  argumentIds: Set[LogicalVariable]
)(implicit idGen: IdGen)
    extends RelationshipLogicalLeafPlan(idGen) with StableLeafPlan with PartitionedScanPlan {

  override def usedVariables: Set[LogicalVariable] = Set.empty

  override def withoutArgumentIds(argsToExclude: Set[LogicalVariable]): PartitionedUndirectedAllRelationshipsScan =
    copy(argumentIds = argumentIds -- argsToExclude)(SameId(this.id))

  override def removeArgumentIds(): PartitionedUndirectedAllRelationshipsScan =
    copy(argumentIds = Set.empty)(SameId(this.id))

  override def directed: Boolean = false

  override def addArgumentIds(argsToAdd: Set[LogicalVariable]): LogicalLeafPlan =
    copy(argumentIds = argumentIds ++ argsToAdd)(SameId(this.id))

  def updateVariables(
    idName: Option[LogicalVariable],
    leftNode: Option[LogicalVariable],
    rightNode: Option[LogicalVariable]
  ): RelationshipLogicalLeafPlan =
    copy(idName = idName, leftNode = leftNode, rightNode = rightNode)(SameId(this.id))
}

/**
 * For each relationship element id in 'relIds', fetch the corresponding relationship. For each relationship,
 * produce two rows containing argument and the relationship assigned to 'idName'. In addition, one of these
 * rows has the relationship start node as 'leftNode' and the end node as 'rightNode', while the other produced
 * row has the end node as 'leftNode' = endNode and the start node as 'rightNode'.
 */
case class UndirectedRelationshipByElementIdSeek(
  idName: Option[LogicalVariable],
  relIds: SeekableArgs,
  leftNode: Option[LogicalVariable],
  rightNode: Option[LogicalVariable],
  argumentIds: Set[LogicalVariable]
)(implicit idGen: IdGen)
    extends RelationshipLogicalLeafPlan(idGen) {

  override def usedVariables: Set[LogicalVariable] = relIds.expr.dependencies

  override def withoutArgumentIds(argsToExclude: Set[LogicalVariable]): UndirectedRelationshipByElementIdSeek =
    copy(argumentIds = argumentIds -- argsToExclude)(SameId(this.id))

  override def removeArgumentIds(): UndirectedRelationshipByElementIdSeek =
    copy(argumentIds = Set.empty)(SameId(this.id))

  override def directed: Boolean = false

  override def addArgumentIds(argsToAdd: Set[LogicalVariable]): LogicalLeafPlan =
    copy(argumentIds = argumentIds ++ argsToAdd)(SameId(this.id))

  override def updateVariables(
    idName: Option[LogicalVariable],
    leftNode: Option[LogicalVariable],
    rightNode: Option[LogicalVariable]
  ): RelationshipLogicalLeafPlan =
    copy(idName = idName, leftNode = leftNode, rightNode = rightNode)(SameId(this.id))
}

object UndirectedRelationshipByElementIdSeek {

  def apply(
    idName: LogicalVariable,
    relIds: SeekableArgs,
    leftNode: LogicalVariable,
    rightNode: LogicalVariable,
    argumentIds: Set[LogicalVariable]
  )(implicit idGen: IdGen): UndirectedRelationshipByElementIdSeek =
    new UndirectedRelationshipByElementIdSeek(Some(idName), relIds, Some(leftNode), Some(rightNode), argumentIds)(idGen)
}

/**
 * For each relationship id in 'relIds', fetch the corresponding relationship. For each relationship,
 * produce two rows containing argument and the relationship assigned to 'idName'. In addition, one of these
 * rows has the relationship start node as 'leftNode' and the end node as 'rightNode', while the other produced
 * row has the end node as 'leftNode' = endNode and the start node as 'rightNode'.
 */
case class UndirectedRelationshipByIdSeek(
  idName: Option[LogicalVariable],
  relIds: SeekableArgs,
  leftNode: Option[LogicalVariable],
  rightNode: Option[LogicalVariable],
  argumentIds: Set[LogicalVariable]
)(implicit idGen: IdGen)
    extends RelationshipLogicalLeafPlan(idGen) {

  override def usedVariables: Set[LogicalVariable] = relIds.expr.dependencies

  override def withoutArgumentIds(argsToExclude: Set[LogicalVariable]): UndirectedRelationshipByIdSeek =
    copy(argumentIds = argumentIds -- argsToExclude)(SameId(this.id))

  override def removeArgumentIds(): UndirectedRelationshipByIdSeek =
    copy(argumentIds = Set.empty)(SameId(this.id))

  override def directed: Boolean = false

  override def addArgumentIds(argsToAdd: Set[LogicalVariable]): LogicalLeafPlan =
    copy(argumentIds = argumentIds ++ argsToAdd)(SameId(this.id))

  override def updateVariables(
    idName: Option[LogicalVariable],
    leftNode: Option[LogicalVariable],
    rightNode: Option[LogicalVariable]
  ): RelationshipLogicalLeafPlan =
    copy(idName = idName, leftNode = leftNode, rightNode = rightNode)(SameId(this.id))
}

object UndirectedRelationshipByIdSeek {

  def apply(
    idName: LogicalVariable,
    relIds: SeekableArgs,
    leftNode: LogicalVariable,
    rightNode: LogicalVariable,
    argumentIds: Set[LogicalVariable]
  )(implicit idGen: IdGen): UndirectedRelationshipByIdSeek =
    new UndirectedRelationshipByIdSeek(Some(idName), relIds, Some(leftNode), Some(rightNode), argumentIds)(idGen)
}

/**
 * This operator does a full scan of an index, producing two rows, on for each direction, for all entries that contain a string value
 *
 * Given each found `relationship`, the rows will have the following structure:
 *
 *  - `{idName: relationship, leftNode: relationship.startNode, relationship.endNode}`
 *  - `{idName: relationship, leftNode: relationship.endNode, relationship.startNode}`
 */
case class UndirectedRelationshipIndexContainsScan(
  idName: Option[LogicalVariable],
  leftNode: Option[LogicalVariable],
  rightNode: Option[LogicalVariable],
  override val typeToken: RelationshipTypeToken,
  property: IndexedProperty,
  valueExpr: Expression,
  argumentIds: Set[LogicalVariable],
  indexOrder: IndexOrder,
  override val indexType: IndexType
)(implicit idGen: IdGen)
    extends RelationshipSingleTypeIndexLeafPlan(idGen) with StableLeafPlan {

  override def properties: Seq[IndexedProperty] = Seq(property)

  override def usedVariables: Set[LogicalVariable] = valueExpr.dependencies

  override def withoutArgumentIds(argsToExclude: Set[LogicalVariable]): UndirectedRelationshipIndexContainsScan =
    copy(argumentIds = argumentIds -- argsToExclude)(SameId(this.id))

  override def removeArgumentIds(): UndirectedRelationshipIndexContainsScan =
    copy(argumentIds = Set.empty)(SameId(this.id))

  override def copyWithoutGettingValues: UndirectedRelationshipIndexContainsScan =
    copy(property = property.copy(getValueFromIndex = DoNotGetValue))(SameId(this.id))

  override def withMappedProperties(f: IndexedProperty => IndexedProperty): RelationshipIndexLeafPlan =
    copy(property = f(property))(SameId(this.id))

  override def directed: Boolean = false

  override def addArgumentIds(argsToAdd: Set[LogicalVariable]): LogicalLeafPlan =
    copy(argumentIds = argumentIds ++ argsToAdd)(SameId(this.id))

  override def updateVariables(
    idName: Option[LogicalVariable],
    leftNode: Option[LogicalVariable],
    rightNode: Option[LogicalVariable]
  ): RelationshipLogicalLeafPlan =
    copy(idName = idName, leftNode = leftNode, rightNode = rightNode)(SameId(this.id))
}

object UndirectedRelationshipIndexContainsScan {

  def apply(
    idName: LogicalVariable,
    startNode: LogicalVariable,
    endNode: LogicalVariable,
    typeToken: RelationshipTypeToken,
    property: IndexedProperty,
    valueExpr: Expression,
    argumentIds: Set[LogicalVariable],
    indexOrder: IndexOrder,
    indexType: IndexType
  )(implicit idGen: IdGen) = new UndirectedRelationshipIndexContainsScan(
    Some(idName),
    Some(startNode),
    Some(endNode),
    typeToken,
    property,
    valueExpr,
    argumentIds,
    indexOrder,
    indexType
  )

}

/**
 * This operator does a full scan of an index, producing two rows, one for each direction, for all entries that end with a string value
 *
 * Given each found `relationship`, the rows will have the following structure:
 *
 *  - `{idName: relationship, leftNode: relationship.startNode, relationship.endNode}`
 *  - `{idName: relationship, leftNode: relationship.endNode, relationship.startNode}`
 */
case class UndirectedRelationshipIndexEndsWithScan(
  idName: Option[LogicalVariable],
  leftNode: Option[LogicalVariable],
  rightNode: Option[LogicalVariable],
  override val typeToken: RelationshipTypeToken,
  property: IndexedProperty,
  valueExpr: Expression,
  argumentIds: Set[LogicalVariable],
  indexOrder: IndexOrder,
  override val indexType: IndexType
)(implicit idGen: IdGen)
    extends RelationshipSingleTypeIndexLeafPlan(idGen) with StableLeafPlan {

  override def properties: Seq[IndexedProperty] = Seq(property)

  override def usedVariables: Set[LogicalVariable] = valueExpr.dependencies

  override def withoutArgumentIds(argsToExclude: Set[LogicalVariable]): UndirectedRelationshipIndexEndsWithScan =
    copy(argumentIds = argumentIds -- argsToExclude)(SameId(this.id))

  override def removeArgumentIds(): UndirectedRelationshipIndexEndsWithScan =
    copy(argumentIds = Set.empty)(SameId(this.id))

  override def copyWithoutGettingValues: UndirectedRelationshipIndexEndsWithScan =
    copy(property = property.copy(getValueFromIndex = DoNotGetValue))(SameId(this.id))

  override def withMappedProperties(f: IndexedProperty => IndexedProperty): UndirectedRelationshipIndexEndsWithScan =
    copy(property = f(property))(SameId(this.id))

  override def directed: Boolean = false

  override def addArgumentIds(argsToAdd: Set[LogicalVariable]): LogicalLeafPlan =
    copy(argumentIds = argumentIds ++ argsToAdd)(SameId(this.id))

  override def updateVariables(
    idName: Option[LogicalVariable],
    leftNode: Option[LogicalVariable],
    rightNode: Option[LogicalVariable]
  ): RelationshipLogicalLeafPlan =
    copy(idName = idName, leftNode = leftNode, rightNode = rightNode)(SameId(this.id))
}

object UndirectedRelationshipIndexEndsWithScan {

  def apply(
    idName: LogicalVariable,
    startNode: LogicalVariable,
    endNode: LogicalVariable,
    typeToken: RelationshipTypeToken,
    property: IndexedProperty,
    valueExpr: Expression,
    argumentIds: Set[LogicalVariable],
    indexOrder: IndexOrder,
    indexType: IndexType
  )(implicit idGen: IdGen) = new UndirectedRelationshipIndexEndsWithScan(
    Some(idName),
    Some(startNode),
    Some(endNode),
    typeToken,
    property,
    valueExpr,
    argumentIds,
    indexOrder,
    indexType
  )
}

/**
 * This operator does a full scan of an index, producing two rows per entry.
 *
 * Given each found `relationship`, the rows will have the following structure:
 *
 *  - `{idName: relationship, leftNode: relationship.startNode, relationship.endNode}`
 *  - `{idName: relationship, leftNode: relationship.endNode, relationship.startNode}`
 */
case class UndirectedRelationshipIndexScan(
  idName: Option[LogicalVariable],
  leftNode: Option[LogicalVariable],
  rightNode: Option[LogicalVariable],
  override val typeToken: RelationshipTypeToken,
  properties: Seq[IndexedProperty],
  argumentIds: Set[LogicalVariable],
  indexOrder: IndexOrder,
  override val indexType: IndexType,
  supportPartitionedScan: Boolean
)(implicit idGen: IdGen)
    extends RelationshipSingleTypeIndexLeafPlan(idGen) with StableLeafPlan {

  override def usedVariables: Set[LogicalVariable] = Set.empty

  override def withoutArgumentIds(argsToExclude: Set[LogicalVariable]): UndirectedRelationshipIndexScan =
    copy(argumentIds = argumentIds -- argsToExclude)(SameId(this.id))

  override def removeArgumentIds(): UndirectedRelationshipIndexScan =
    copy(argumentIds = Set.empty)(SameId(this.id))

  override def copyWithoutGettingValues: UndirectedRelationshipIndexScan =
    copy(properties = properties.map(_.copy(getValueFromIndex = DoNotGetValue)))(SameId(this.id))

  override def withMappedProperties(f: IndexedProperty => IndexedProperty): UndirectedRelationshipIndexScan =
    copy(properties = properties.map(f))(SameId(this.id))

  override def directed: Boolean = false

  override def addArgumentIds(argsToAdd: Set[LogicalVariable]): LogicalLeafPlan =
    copy(argumentIds = argumentIds ++ argsToAdd)(SameId(this.id))

  override def updateVariables(
    idName: Option[LogicalVariable],
    leftNode: Option[LogicalVariable],
    rightNode: Option[LogicalVariable]
  ): RelationshipLogicalLeafPlan =
    copy(idName = idName, leftNode = leftNode, rightNode = rightNode)(SameId(this.id))
}

object UndirectedRelationshipIndexScan {

  def apply(
    idName: LogicalVariable,
    startNode: LogicalVariable,
    endNode: LogicalVariable,
    typeToken: RelationshipTypeToken,
    properties: Seq[IndexedProperty],
    argumentIds: Set[LogicalVariable],
    indexOrder: IndexOrder,
    indexType: IndexType,
    supportPartitionedScan: Boolean
  )(implicit idGen: IdGen) =
    new UndirectedRelationshipIndexScan(
      Some(idName),
      Some(startNode),
      Some(endNode),
      typeToken,
      properties,
      argumentIds,
      indexOrder,
      indexType,
      supportPartitionedScan
    )
}

case class PartitionedUndirectedRelationshipIndexScan(
  idName: Option[LogicalVariable],
  leftNode: Option[LogicalVariable],
  rightNode: Option[LogicalVariable],
  override val typeToken: RelationshipTypeToken,
  properties: Seq[IndexedProperty],
  argumentIds: Set[LogicalVariable],
  override val indexType: IndexType
)(implicit idGen: IdGen)
    extends RelationshipSingleTypeIndexLeafPlan(idGen) with StableLeafPlan with PartitionedScanPlan {

  override def usedVariables: Set[LogicalVariable] = Set.empty

  override def withoutArgumentIds(argsToExclude: Set[LogicalVariable]): PartitionedUndirectedRelationshipIndexScan =
    copy(argumentIds = argumentIds -- argsToExclude)(SameId(this.id))

  override def removeArgumentIds(): PartitionedUndirectedRelationshipIndexScan =
    copy(argumentIds = Set.empty)(SameId(this.id))

  override def copyWithoutGettingValues: PartitionedUndirectedRelationshipIndexScan =
    copy(properties = properties.map(_.copy(getValueFromIndex = DoNotGetValue)))(SameId(this.id))

  override def withMappedProperties(f: IndexedProperty => IndexedProperty): PartitionedUndirectedRelationshipIndexScan =
    copy(properties = properties.map(f))(SameId(this.id))

  override def directed: Boolean = false

  override def indexOrder: IndexOrder = IndexOrderNone

  override def addArgumentIds(argsToAdd: Set[LogicalVariable]): LogicalLeafPlan =
    copy(argumentIds = argumentIds ++ argsToAdd)(SameId(this.id))

  override def updateVariables(
    idName: Option[LogicalVariable],
    leftNode: Option[LogicalVariable],
    rightNode: Option[LogicalVariable]
  ): RelationshipLogicalLeafPlan =
    copy(idName = idName, leftNode = leftNode, rightNode = rightNode)(SameId(this.id))
}

/**
 * For every relationship with the given type and property values, produces two rows for each relationship.
 *
 * Given each found `relationship`, the rows will have the following structure:
 *
 *  - `{idName: relationship, leftNode: relationship.startNode, relationship.endNode}`
 *  - `{idName: relationship, leftNode: relationship.endNode, relationship.startNode}`
 */
case class UndirectedRelationshipIndexSeek(
  idName: Option[LogicalVariable],
  leftNode: Option[LogicalVariable],
  rightNode: Option[LogicalVariable],
  override val typeToken: RelationshipTypeToken,
  properties: Seq[IndexedProperty],
  valueExpr: QueryExpression[Expression],
  argumentIds: Set[LogicalVariable],
  indexOrder: IndexOrder,
  override val indexType: IndexType,
  supportPartitionedScan: Boolean
)(implicit idGen: IdGen) extends RelationshipSingleTypeIndexSeekLeafPlan(idGen) with StableLeafPlan {

  override def usedVariables: Set[LogicalVariable] = valueExpr.expressions.flatMap(_.dependencies).toSet

  override def withoutArgumentIds(argsToExclude: Set[LogicalVariable]): UndirectedRelationshipIndexSeek =
    copy(argumentIds = argumentIds -- argsToExclude)(SameId(this.id))

  override def removeArgumentIds(): UndirectedRelationshipIndexSeek =
    copy(argumentIds = Set.empty)(SameId(this.id))

  override def copyWithoutGettingValues: UndirectedRelationshipIndexSeek =
    copy(properties = properties.map(_.copy(getValueFromIndex = DoNotGetValue)))(SameId(this.id))

  override def withMappedProperties(f: IndexedProperty => IndexedProperty): UndirectedRelationshipIndexSeek =
    copy(properties = properties.map(f))(SameId(this.id))

  override def unique: Boolean = false

  override def directed: Boolean = false

  override def updateVariables(
    idName: Option[LogicalVariable],
    leftNode: Option[LogicalVariable],
    rightNode: Option[LogicalVariable]
  ): UndirectedRelationshipIndexSeek =
    copy(idName = idName, leftNode = leftNode, rightNode = rightNode)(SameId(this.id))

  override def addArgumentIds(argsToAdd: Set[LogicalVariable]): LogicalLeafPlan =
    copy(argumentIds = argumentIds ++ argsToAdd)(SameId(this.id))
}

case class PartitionedUndirectedRelationshipIndexSeek(
  idName: Option[LogicalVariable],
  leftNode: Option[LogicalVariable],
  rightNode: Option[LogicalVariable],
  override val typeToken: RelationshipTypeToken,
  properties: Seq[IndexedProperty],
  valueExpr: QueryExpression[Expression],
  argumentIds: Set[LogicalVariable],
  override val indexType: IndexType
)(implicit idGen: IdGen) extends RelationshipSingleTypeIndexSeekLeafPlan(idGen) with StableLeafPlan
    with PartitionedScanPlan {

  override def indexOrder: IndexOrder = IndexOrderNone

  override def usedVariables: Set[LogicalVariable] = valueExpr.expressions.flatMap(_.dependencies).toSet

  override def withoutArgumentIds(argsToExclude: Set[LogicalVariable]): PartitionedUndirectedRelationshipIndexSeek =
    copy(argumentIds = argumentIds -- argsToExclude)(SameId(this.id))

  override def removeArgumentIds(): PartitionedUndirectedRelationshipIndexSeek =
    copy(argumentIds = Set.empty)(SameId(this.id))

  override def copyWithoutGettingValues: PartitionedUndirectedRelationshipIndexSeek =
    copy(properties = properties.map(_.copy(getValueFromIndex = DoNotGetValue)))(SameId(this.id))

  override def withMappedProperties(f: IndexedProperty => IndexedProperty): PartitionedUndirectedRelationshipIndexSeek =
    copy(properties = properties.map(f))(SameId(this.id))

  override def unique: Boolean = false

  override def directed: Boolean = false

  override def updateVariables(
    idName: Option[LogicalVariable],
    leftNode: Option[LogicalVariable],
    rightNode: Option[LogicalVariable]
  ): PartitionedUndirectedRelationshipIndexSeek =
    copy(idName = idName, leftNode = leftNode, rightNode = rightNode)(SameId(this.id))

  override def addArgumentIds(argsToAdd: Set[LogicalVariable]): LogicalLeafPlan =
    copy(argumentIds = argumentIds ++ argsToAdd)(SameId(this.id))
}

object UndirectedRelationshipIndexSeek extends IndexSeekNames {
  override val PLAN_DESCRIPTION_INDEX_SCAN_NAME = "UndirectedRelationshipIndexScan"
  override val PLAN_DESCRIPTION_INDEX_SEEK_NAME = "UndirectedRelationshipIndexSeek"
  override val PLAN_DESCRIPTION_INDEX_SEEK_RANGE_NAME = "UndirectedRelationshipIndexSeekByRange"
  override val PLAN_DESCRIPTION_UNIQUE_INDEX_SEEK_NAME = "UndirectedRelationshipUniqueIndexSeek"
  override val PLAN_DESCRIPTION_UNIQUE_INDEX_SEEK_RANGE_NAME = "UndirectedRelationshipUniqueIndexSeekByRange"
  override val PLAN_DESCRIPTION_UNIQUE_LOCKING_INDEX_SEEK_NAME = "UndirectedRelationshipUniqueIndexSeek(Locking)"

  def apply(
    idName: LogicalVariable,
    leftNode: LogicalVariable,
    rightNode: LogicalVariable,
    typeToken: RelationshipTypeToken,
    properties: Seq[IndexedProperty],
    valueExpr: QueryExpression[Expression],
    argumentIds: Set[LogicalVariable],
    indexOrder: IndexOrder,
    indexType: IndexType,
    supportPartitionedScan: Boolean
  )(implicit idGen: IdGen): UndirectedRelationshipIndexSeek =
    new UndirectedRelationshipIndexSeek(
      Some(idName),
      Some(leftNode),
      Some(rightNode),
      typeToken,
      properties,
      valueExpr,
      argumentIds,
      indexOrder,
      indexType,
      supportPartitionedScan
    )(idGen)

}

/**
 * Scans the relationship by type and produces two rows for each relationship it finds.
 *
 * Given each found `relationship`, the rows will have the following structure:
 *
 *  - `{idName: relationship, leftNode: relationship.startNode, relationship.endNode}`
 *  - `{idName: relationship, leftNode: relationship.endNode, relationship.startNode}`
 */
case class UndirectedRelationshipTypeScan(
  idName: Option[LogicalVariable],
  leftNode: Option[LogicalVariable],
  relType: RelTypeName,
  rightNode: Option[LogicalVariable],
  argumentIds: Set[LogicalVariable],
  indexOrder: IndexOrder
)(implicit idGen: IdGen)
    extends RelationshipLogicalLeafPlan(idGen) with RelationshipTypeScan with StableLeafPlan {

  override def usedVariables: Set[LogicalVariable] = Set.empty

  override def withoutArgumentIds(argsToExclude: Set[LogicalVariable]): UndirectedRelationshipTypeScan =
    copy(argumentIds = argumentIds -- argsToExclude)(SameId(this.id))

  override def removeArgumentIds(): UndirectedRelationshipTypeScan =
    copy(argumentIds = Set.empty)(SameId(this.id))

  override def directed: Boolean = false

  override def addArgumentIds(argsToAdd: Set[LogicalVariable]): LogicalLeafPlan =
    copy(argumentIds = argumentIds ++ argsToAdd)(SameId(this.id))

  override def updateVariables(
    idName: Option[LogicalVariable],
    leftNode: Option[LogicalVariable],
    rightNode: Option[LogicalVariable]
  ): RelationshipLogicalLeafPlan =
    copy(idName = idName, leftNode = leftNode, rightNode = rightNode)(SameId(this.id))
}

object UndirectedRelationshipTypeScan {

  def apply(
    idName: LogicalVariable,
    startNode: LogicalVariable,
    relType: RelTypeName,
    endNode: LogicalVariable,
    argumentIds: Set[LogicalVariable],
    indexOrder: IndexOrder
  )(implicit idGen: IdGen): UndirectedRelationshipTypeScan =
    new UndirectedRelationshipTypeScan(Some(idName), Some(startNode), relType, Some(endNode), argumentIds, indexOrder)
}

case class DynamicUndirectedRelationshipTypeLookup(
  idName: Option[LogicalVariable],
  leftNode: Option[LogicalVariable],
  relType: DynamicElement,
  rightNode: Option[LogicalVariable],
  argumentIds: Set[LogicalVariable],
  indexOrder: IndexOrder,
  propertyPredicates: Map[PropertyKeyToken, Expression]
)(implicit idGen: IdGen)
    extends RelationshipLogicalLeafPlan(idGen) with RelationshipTypeScan with StableLeafPlan {

  override def usedVariables: Set[LogicalVariable] = relType.dependencies

  override def withoutArgumentIds(argsToExclude: Set[LogicalVariable]): DynamicUndirectedRelationshipTypeLookup =
    copy(argumentIds = argumentIds -- argsToExclude)(SameId(this.id))

  override def removeArgumentIds(): DynamicUndirectedRelationshipTypeLookup =
    copy(argumentIds = Set.empty)(SameId(this.id))

  override def directed: Boolean = false

  override def addArgumentIds(argsToAdd: Set[LogicalVariable]): LogicalLeafPlan =
    copy(argumentIds = argumentIds ++ argsToAdd)(SameId(this.id))

  override def updateVariables(
    idName: Option[LogicalVariable],
    leftNode: Option[LogicalVariable],
    rightNode: Option[LogicalVariable]
  ): RelationshipLogicalLeafPlan =
    copy(idName = idName, leftNode = leftNode, rightNode = rightNode)(SameId(this.id))
}

case class PartitionedUndirectedRelationshipTypeScan(
  idName: Option[LogicalVariable],
  leftNode: Option[LogicalVariable],
  relType: RelTypeName,
  rightNode: Option[LogicalVariable],
  argumentIds: Set[LogicalVariable]
)(implicit idGen: IdGen)
    extends RelationshipLogicalLeafPlan(idGen) with RelationshipTypeScan with StableLeafPlan with PartitionedScanPlan {

  override def usedVariables: Set[LogicalVariable] = Set.empty

  override def withoutArgumentIds(argsToExclude: Set[LogicalVariable]): PartitionedUndirectedRelationshipTypeScan =
    copy(argumentIds = argumentIds -- argsToExclude)(SameId(this.id))

  override def removeArgumentIds(): PartitionedUndirectedRelationshipTypeScan =
    copy(argumentIds = Set.empty)(SameId(this.id))

  override def directed: Boolean = false

  override def addArgumentIds(argsToAdd: Set[LogicalVariable]): LogicalLeafPlan =
    copy(argumentIds = argumentIds ++ argsToAdd)(SameId(this.id))

  override def updateVariables(
    idName: Option[LogicalVariable],
    leftNode: Option[LogicalVariable],
    rightNode: Option[LogicalVariable]
  ): RelationshipLogicalLeafPlan =
    copy(idName = idName, leftNode = leftNode, rightNode = rightNode)(SameId(this.id))
}

/**
 * Produces two or zero rows containing relationship with the given type and property values.
 *
 * This operator is used on type/property combinations under uniqueness constraint.
 *
 * Given each found relationship, the rows will have the following structure:
 *
 *  - `{idName: relationship, leftNode: relationship.startNode, relationship.endNode}`
 *  - `{idName: relationship, leftNode: relationship.endNode, relationship.startNode}`
 */
case class UndirectedRelationshipUniqueIndexSeek(
  idName: Option[LogicalVariable],
  leftNode: Option[LogicalVariable],
  rightNode: Option[LogicalVariable],
  override val typeToken: RelationshipTypeToken,
  properties: Seq[IndexedProperty],
  valueExpr: QueryExpression[Expression],
  argumentIds: Set[LogicalVariable],
  indexOrder: IndexOrder,
  override val indexType: IndexType
)(implicit idGen: IdGen) extends RelationshipSingleTypeIndexSeekLeafPlan(idGen) with StableLeafPlan {

  override def usedVariables: Set[LogicalVariable] = valueExpr.expressions.flatMap(_.dependencies).toSet

  override def withoutArgumentIds(argsToExclude: Set[LogicalVariable]): UndirectedRelationshipUniqueIndexSeek =
    copy(argumentIds = argumentIds -- argsToExclude)(SameId(this.id))

  override def removeArgumentIds(): UndirectedRelationshipUniqueIndexSeek =
    copy(argumentIds = Set.empty)(SameId(this.id))

  override def copyWithoutGettingValues: UndirectedRelationshipUniqueIndexSeek =
    copy(properties = properties.map(_.copy(getValueFromIndex = DoNotGetValue)))(SameId(this.id))

  override def withMappedProperties(f: IndexedProperty => IndexedProperty): UndirectedRelationshipUniqueIndexSeek =
    copy(properties = properties.map(f))(SameId(this.id))

  override def unique: Boolean = true

  override def directed: Boolean = false

  override def updateVariables(
    idName: Option[LogicalVariable],
    leftNode: Option[LogicalVariable],
    rightNode: Option[LogicalVariable]
  ): UndirectedRelationshipUniqueIndexSeek =
    copy(idName = idName, leftNode = leftNode, rightNode = rightNode)(SameId(this.id))

  override def addArgumentIds(argsToAdd: Set[LogicalVariable]): LogicalLeafPlan =
    copy(argumentIds = argumentIds ++ argsToAdd)(SameId(this.id))
}

object UndirectedRelationshipUniqueIndexSeek {

  def apply(
    idName: LogicalVariable,
    leftNode: LogicalVariable,
    rightNode: LogicalVariable,
    typeToken: RelationshipTypeToken,
    properties: Seq[IndexedProperty],
    valueExpr: QueryExpression[Expression],
    argumentIds: Set[LogicalVariable],
    indexOrder: IndexOrder,
    indexType: IndexType
  )(implicit idGen: IdGen): UndirectedRelationshipUniqueIndexSeek =
    new UndirectedRelationshipUniqueIndexSeek(
      Some(idName),
      Some(leftNode),
      Some(rightNode),
      typeToken,
      properties,
      valueExpr,
      argumentIds,
      indexOrder,
      indexType
    )(idGen)
}

/**
 * Produce one row for every relationship in the graph that has at least one of the provided types.
 * This row contains the relationship (assigned to 'idName') and the contents of argument.
 */
case class UndirectedUnionRelationshipTypesScan(
  idName: Option[LogicalVariable],
  startNode: Option[LogicalVariable],
  types: Seq[RelTypeName],
  endNode: Option[LogicalVariable],
  argumentIds: Set[LogicalVariable],
  indexOrder: IndexOrder
)(implicit idGen: IdGen)
    extends RelationshipLogicalLeafPlan(idGen) with StableLeafPlan {

  override def usedVariables: Set[LogicalVariable] = Set.empty

  override def withoutArgumentIds(argsToExclude: Set[LogicalVariable]): UndirectedUnionRelationshipTypesScan =
    copy(argumentIds = argumentIds -- argsToExclude)(SameId(this.id))

  override def removeArgumentIds(): UndirectedUnionRelationshipTypesScan =
    copy(argumentIds = Set.empty)(SameId(this.id))

  override def leftNode: Option[LogicalVariable] = startNode

  override def rightNode: Option[LogicalVariable] = endNode

  override def directed: Boolean = false

  override def addArgumentIds(argsToAdd: Set[LogicalVariable]): LogicalLeafPlan =
    copy(argumentIds = argumentIds ++ argsToAdd)(SameId(this.id))

  override def updateVariables(
    idName: Option[LogicalVariable],
    leftNode: Option[LogicalVariable],
    rightNode: Option[LogicalVariable]
  ): RelationshipLogicalLeafPlan =
    copy(idName = idName, startNode = leftNode, endNode = rightNode)(SameId(this.id))
}

object UndirectedUnionRelationshipTypesScan {

  def apply(
    idName: LogicalVariable,
    startNode: LogicalVariable,
    types: Seq[RelTypeName],
    endNode: LogicalVariable,
    argumentIds: Set[LogicalVariable],
    indexOrder: IndexOrder
  )(implicit idGen: IdGen) =
    new UndirectedUnionRelationshipTypesScan(
      Some(idName),
      Some(startNode),
      types,
      Some(endNode),
      argumentIds,
      indexOrder
    )(idGen)
}

case class PartitionedUndirectedUnionRelationshipTypesScan(
  idName: Option[LogicalVariable],
  startNode: Option[LogicalVariable],
  types: Seq[RelTypeName],
  endNode: Option[LogicalVariable],
  argumentIds: Set[LogicalVariable]
)(implicit idGen: IdGen)
    extends RelationshipLogicalLeafPlan(idGen) with StableLeafPlan with PartitionedScanPlan {

  override def usedVariables: Set[LogicalVariable] = Set.empty

  override def withoutArgumentIds(argsToExclude: Set[LogicalVariable])
    : PartitionedUndirectedUnionRelationshipTypesScan =
    copy(argumentIds = argumentIds -- argsToExclude)(SameId(this.id))

  override def removeArgumentIds(): PartitionedUndirectedUnionRelationshipTypesScan =
    copy(argumentIds = Set.empty)(SameId(this.id))

  override def leftNode: Option[LogicalVariable] = startNode

  override def rightNode: Option[LogicalVariable] = endNode

  override def directed: Boolean = false

  override def addArgumentIds(argsToAdd: Set[LogicalVariable]): LogicalLeafPlan =
    copy(argumentIds = argumentIds ++ argsToAdd)(SameId(this.id))

  override def updateVariables(
    idName: Option[LogicalVariable],
    leftNode: Option[LogicalVariable],
    rightNode: Option[LogicalVariable]
  ): RelationshipLogicalLeafPlan =
    copy(idName = idName, startNode = leftNode, endNode = rightNode)(SameId(this.id))
}

/**
 * Produce first the 'left' rows, and then the 'right' rows. This operator does not guarantee row uniqueness.
 */
case class Union(override val left: LogicalPlan, override val right: LogicalPlan)(implicit idGen: IdGen)
    extends LogicalBinaryPlan(idGen) {

  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalBinaryPlan = copy(left = newLHS)(idGen)
  override def withRhs(newRHS: LogicalPlan)(idGen: IdGen): LogicalBinaryPlan = copy(right = newRHS)(idGen)

  override lazy val localAvailableSymbols: Set[LogicalVariable] = {
    // a hack to perform set intersection by name (ignoring other data like offset)
    val names = left.localAvailableSymbols.map(_.name) intersect right.localAvailableSymbols.map(_.name)
    left.availableSymbols.filter(v => names.contains(v.name)) ++ right.availableSymbols.filter(v =>
      names.contains(v.name)
    )
  }
  override val distinctness: Distinctness = NotDistinct
}

/**
 * Produce one row for every node in the graph that has at least one of the provided labels. This row contains the node (assigned to 'idName')
 * and the contents of argument.
 */
case class UnionNodeByLabelsScan(
  idName: LogicalVariable,
  labels: Seq[LabelName],
  argumentIds: Set[LogicalVariable],
  indexOrder: IndexOrder
)(implicit idGen: IdGen)
    extends NodeLogicalLeafPlan(idGen) with StableLeafPlan {

  override val localAvailableSymbols: Set[LogicalVariable] = argumentIds + idName

  override def usedVariables: Set[LogicalVariable] = Set.empty

  override def withoutArgumentIds(argsToExclude: Set[LogicalVariable]): UnionNodeByLabelsScan =
    copy(argumentIds = argumentIds -- argsToExclude)(SameId(this.id))

  override def removeArgumentIds(): UnionNodeByLabelsScan =
    copy(argumentIds = Set.empty)(SameId(this.id))

  override def addArgumentIds(argsToAdd: Set[LogicalVariable]): LogicalLeafPlan =
    copy(argumentIds = argumentIds ++ argsToAdd)(SameId(this.id))
}

case class PartitionedUnionNodeByLabelsScan(
  idName: LogicalVariable,
  labels: Seq[LabelName],
  argumentIds: Set[LogicalVariable]
)(implicit idGen: IdGen)
    extends NodeLogicalLeafPlan(idGen) with StableLeafPlan with PartitionedScanPlan {

  override val localAvailableSymbols: Set[LogicalVariable] = argumentIds + idName

  override def usedVariables: Set[LogicalVariable] = Set.empty

  override def withoutArgumentIds(argsToExclude: Set[LogicalVariable]): PartitionedUnionNodeByLabelsScan =
    copy(argumentIds = argumentIds -- argsToExclude)(SameId(this.id))

  override def removeArgumentIds(): PartitionedUnionNodeByLabelsScan =
    copy(argumentIds = Set.empty)(SameId(this.id))

  override def addArgumentIds(argsToAdd: Set[LogicalVariable]): LogicalLeafPlan =
    copy(argumentIds = argumentIds ++ argsToAdd)(SameId(this.id))
}

/**
* Produce one row for every node in the graph that has all of the provided "positive" labels and none of the provided
 *"negative" labels. This row contains the node (assigned to 'idName') and the contents of argument.
*/
case class SubtractionNodeByLabelsScan(
  idName: LogicalVariable,
  positiveLabels: Seq[LabelName],
  negativeLabels: Seq[LabelName],
  argumentIds: Set[LogicalVariable],
  indexOrder: IndexOrder
)(implicit idGen: IdGen)
    extends NodeLogicalLeafPlan(idGen) with StableLeafPlan with PhysicalPlanningPlan {

  override val localAvailableSymbols: Set[LogicalVariable] = argumentIds + idName

  override def usedVariables: Set[LogicalVariable] = Set.empty

  override def withoutArgumentIds(argsToExclude: Set[LogicalVariable]): SubtractionNodeByLabelsScan =
    copy(argumentIds = argumentIds -- argsToExclude)(SameId(this.id))

  override def removeArgumentIds(): SubtractionNodeByLabelsScan =
    copy(argumentIds = Set.empty)(SameId(this.id))

  override def addArgumentIds(argsToAdd: Set[LogicalVariable]): LogicalLeafPlan =
    copy(argumentIds = argumentIds ++ argsToAdd)(SameId(this.id))
}

case class PartitionedSubtractionNodeByLabelsScan(
  idName: LogicalVariable,
  positiveLabels: Seq[LabelName],
  negativeLabels: Seq[LabelName],
  argumentIds: Set[LogicalVariable]
)(implicit idGen: IdGen)
    extends NodeLogicalLeafPlan(idGen) with StableLeafPlan with PartitionedScanPlan {

  override val localAvailableSymbols: Set[LogicalVariable] = argumentIds + idName

  override def usedVariables: Set[LogicalVariable] = Set.empty

  override def withoutArgumentIds(argsToExclude: Set[LogicalVariable]): PartitionedSubtractionNodeByLabelsScan =
    copy(argumentIds = argumentIds -- argsToExclude)(SameId(this.id))

  override def removeArgumentIds(): PartitionedSubtractionNodeByLabelsScan =
    copy(argumentIds = Set.empty)(SameId(this.id))

  override def addArgumentIds(argsToAdd: Set[LogicalVariable]): LogicalLeafPlan =
    copy(argumentIds = argumentIds ++ argsToAdd)(SameId(this.id))
}

/**
 * For each source row, evaluate 'expression'. If 'expression' evaluates to a list, produce one row per list
 * element, containing the source row and the element assigned to 'variable'.
 * If 'expression' does evaluate to null, produce nothing.
 * If 'expression' does not evaluate to a list, produce a single row with the value.
 */
case class UnwindCollection(
  override val source: LogicalPlan,
  maybeVariable: Option[LogicalVariable],
  expression: Expression
)(
  implicit idGen: IdGen
) extends LogicalUnaryPlan(idGen) {
  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalUnaryPlan = copy(source = newLHS)(idGen)

  override val localAvailableSymbols: Set[LogicalVariable] = source.localAvailableSymbols ++ maybeVariable

  override val distinctness: Distinctness = NotDistinct
}

object UnwindCollection {

  def apply(source: LogicalPlan, variable: LogicalVariable, expression: Expression)(implicit
    idGen: IdGen): UnwindCollection =
    new UnwindCollection(source, Some(variable), expression)(idGen)
}

/**
 * Partitioned version of the Unwind operator, should only be used for parallel runtime.
 */
case class PartitionedUnwindCollection(
  override val source: LogicalPlan,
  maybeVariable: Option[LogicalVariable],
  expression: Expression
)(
  implicit idGen: IdGen
) extends LogicalUnaryPlan(idGen) with PartitionedScanPlan {
  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalUnaryPlan = copy(source = newLHS)(idGen)

  override val localAvailableSymbols: Set[LogicalVariable] = source.localAvailableSymbols ++ maybeVariable

  override val distinctness: Distinctness = NotDistinct
}

/**
 * The definition of a value join is an equality predicate between two expressions that
 * have different, non-empty variable-dependency sets.
 */
case class ValueHashJoin(override val left: LogicalPlan, override val right: LogicalPlan, join: Equals)(implicit
  idGen: IdGen) extends LogicalBinaryPlan(idGen) with EagerLogicalPlan {
  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalBinaryPlan = copy(left = newLHS)(idGen)
  override def withRhs(newRHS: LogicalPlan)(idGen: IdGen): LogicalBinaryPlan = copy(right = newRHS)(idGen)

  override val localAvailableSymbols: Set[LogicalVariable] = left.localAvailableSymbols ++ right.localAvailableSymbols

  override val distinctness: Distinctness = Distinctness.distinctColumnsOfBinaryPlan(left, right)
}

case class ValueMergeJoin(override val left: LogicalPlan, override val right: LogicalPlan, join: Equals)(implicit
  idGen: IdGen) extends LogicalBinaryPlan(idGen) {
  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalBinaryPlan = copy(left = newLHS)(idGen)
  override def withRhs(newRHS: LogicalPlan)(idGen: IdGen): LogicalBinaryPlan = copy(right = newRHS)(idGen)

  override val localAvailableSymbols: Set[LogicalVariable] = left.availableSymbols ++ right.availableSymbols

  override val distinctness: Distinctness = Distinctness.distinctColumnsOfBinaryPlan(left, right)
}

/**
 * Plan used to indicate the start / ingress of a transaction lane group
 *
 * NOTE: Only introduced by physical plan rewriter in parallel runtime
 */
case class LaneSplitter(
  override val source: LogicalPlan,
  batchSize: Expression,
  concurrency: TransactionConcurrency,
  strategy: LaneSplitter.Strategy = LaneSplitter.SharedPull
)(implicit idGen: IdGen) extends LogicalUnaryPlan(idGen)
    with PhysicalPlanningPlan {
  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalUnaryPlan = copy(source = newLHS)(idGen)

  override val localAvailableSymbols: Set[LogicalVariable] = source.localAvailableSymbols

  override val distinctness: Distinctness = source.distinctness
}

object LaneSplitter {

  /**
   * How rows are distributed across the transaction lanes of a lane group.
   *
   * Two push strategies were evaluated and rejected in favor of [[SharedPull]]: RoundRobinPush
   * (scatter incoming morsels to lanes round-robin) and FillPush (fill one lane's transaction
   * batch completely before moving on to the next lane). The reasons, kept here because this
   * trait is the extension point for any future strategy:
   *
   *   - Inner transaction durations are high-variance (lock waits, deadlock-prevention backoff,
   *     retries). A shared queue drained by whichever lane is idle absorbs that variance, while
   *     static assignment queues work behind a slow lane unless work stealing is added on top,
   *     which reintroduces the shared coordination push was meant to remove.
   *   - Per-lane ingress buffers multiply the flow-control surface. Every bounded buffer needs
   *     backpressure and wake edges, and a failed or wedged lane strands its pushed rows. With
   *     pull, unclaimed rows stay in the shared buffer for any lane to claim.
   *
   * If the shared structure ever becomes a contention bottleneck (many lanes, small batches,
   * cheap inner transactions), prefer sharding or striping the shared buffer over resurrecting
   * a push topology.
   */
  sealed trait Strategy

  /**
   * Lane workers pull morsels on demand from their lane group's single shared ingress buffer,
   * first come first served:
   *
   * {{{
   *        upstream pipeline (outer rows)
   *                    |
   *                    | put(morsel)
   *                    v
   *      +---------------------------+
   *      |   shared ingress buffer   |  one FIFO shared by all lanes
   *      +---------------------------+
   *         ^          ^          ^
   *    take |     take |     take |    whichever lane is idle
   *         |          |          |    pulls the next morsel
   *      +------+   +------+   +------+
   *      | lane |   | lane |   | lane |
   *      |  0   |   |  1   |   |  2   |
   *      +------+   +------+   +------+
   * }}}
   *
   * Each lane groups the rows it pulls into batches of batchSize rows and runs one inner
   * transaction per batch, committing independently of the other lanes. In the parallel runtime
   * the shared buffer is the LaneSplitterBuffer, read through one storageless LaneIngressBuffer
   * per lane inside the lane scope.
   */
  case object SharedPull extends Strategy
}

/**
 * Plan used to indicate the end / egress of a transaction lane group
 *
 * NOTE: Only introduced by physical plan rewriter in parallel runtime
 */
case class LaneMerger(override val source: LogicalPlan)(implicit idGen: IdGen) extends LogicalUnaryPlan(idGen)
    with PhysicalPlanningPlan {
  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalUnaryPlan = copy(source = newLHS)(idGen)

  override val localAvailableSymbols: Set[LogicalVariable] = source.localAvailableSymbols

  override val distinctness: Distinctness = source.distinctness
}

/**
 * Marker trait of light-weight simulations of a basic plans that can be used to test or benchmark runtime frameworks
 * in isolation from the database.
 */
sealed trait SimulatedPlan extends TestOnlyPlan

/**
 * Produce the given number of nodes
 */
case class SimulatedNodeScan(idName: LogicalVariable, numberOfRows: Long)(implicit idGen: IdGen)
    extends NodeLogicalLeafPlan(idGen) with StableLeafPlan with SimulatedPlan {

  override val localAvailableSymbols: Set[LogicalVariable] = Set(idName)

  override def usedVariables: Set[LogicalVariable] = Set.empty

  override def argumentIds: Set[LogicalVariable] = Set.empty

  override def withoutArgumentIds(argsToExclude: Set[LogicalVariable]): SimulatedNodeScan = this

  override def addArgumentIds(argsToAdd: Set[LogicalVariable]): LogicalLeafPlan = this

  override def removeArgumentIds(): LogicalLeafPlan = this
}

/**
 * Expand incoming rows by the given factor
 */
case class SimulatedExpand(
  override val source: LogicalPlan,
  fromNode: LogicalVariable,
  relName: LogicalVariable,
  toNode: LogicalVariable,
  factor: Double
)(implicit idGen: IdGen)
    extends LogicalUnaryPlan(idGen) with SimulatedPlan {
  assert(factor >= 0.0d, "Factor must be greater or equal to 0")

  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalUnaryPlan = copy(source = newLHS)(idGen)

  override val localAvailableSymbols: Set[LogicalVariable] = source.localAvailableSymbols + relName + toNode

  override val distinctness: Distinctness = NotDistinct
}

/**
 * Filter incoming rows by the given selectivity.
 */
case class SimulatedSelection(override val source: LogicalPlan, selectivity: Double)(implicit idGen: IdGen)
    extends LogicalUnaryPlan(idGen) with SimulatedPlan {
  assert(selectivity >= 0.0d && selectivity <= 1.0d, "Selectivity must be a fraction between 0 and 1")

  override def withLhs(newLHS: LogicalPlan)(idGen: IdGen): LogicalUnaryPlan = copy(source = newLHS)(idGen)

  override val localAvailableSymbols: Set[LogicalVariable] = source.localAvailableSymbols

  override val distinctness: Distinctness = source.distinctness
}

/** Component of a [[ForeignLeafPlan]] that is not implemented as part of the regular Cypher stack. */
trait ExternalLogicalPlan {
  def planDescriptionDetails: String
}

/** Generic plan for reading data from an external (foreign) data source. */
case class ForeignLeafPlan(
  projections: Seq[LogicalVariable],
  externalPlan: ExternalLogicalPlan,
  override val argumentIds: Set[LogicalVariable]
)(implicit idGen: IdGen) extends LogicalLeafPlan(idGen) {
  override def usedVariables: Set[LogicalVariable] = Set.empty // TODO ?
  override def localAvailableSymbols: Set[LogicalVariable] = argumentIds ++ projections

  override def addArgumentIds(argsToAdd: Set[LogicalVariable]): LogicalLeafPlan =
    copy(argumentIds = argumentIds ++ argsToAdd)

  override def withoutArgumentIds(argsToExclude: Set[LogicalVariable]): LogicalLeafPlan =
    copy(argumentIds = argumentIds -- argsToExclude)
  override def removeArgumentIds(): LogicalLeafPlan = copy(argumentIds = Set.empty)
  override val distinctness: Distinctness = NotDistinct
}
