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
package org.neo4j.cypher.internal.compiler.planner.logical.plans.rewriter

import org.neo4j.cypher.internal.compiler.planner.logical.ExpressionEvaluator
import org.neo4j.cypher.internal.expressions.Ands
import org.neo4j.cypher.internal.expressions.Equals
import org.neo4j.cypher.internal.expressions.Expression
import org.neo4j.cypher.internal.expressions.LogicalVariable
import org.neo4j.cypher.internal.expressions.Variable
import org.neo4j.cypher.internal.ir.SinglePlannerQuery
import org.neo4j.cypher.internal.ir.UnionQuery
import org.neo4j.cypher.internal.logical.plans.Apply
import org.neo4j.cypher.internal.logical.plans.CartesianProduct
import org.neo4j.cypher.internal.logical.plans.DirectedRelationshipVectorIndexSearch
import org.neo4j.cypher.internal.logical.plans.LogicalLeafPlan
import org.neo4j.cypher.internal.logical.plans.LogicalPlan
import org.neo4j.cypher.internal.logical.plans.NodeHashJoin
import org.neo4j.cypher.internal.logical.plans.NodeVectorIndexSearch
import org.neo4j.cypher.internal.logical.plans.RelationshipIndexLeafPlan
import org.neo4j.cypher.internal.logical.plans.Selection
import org.neo4j.cypher.internal.logical.plans.UndirectedRelationshipVectorIndexSearch
import org.neo4j.cypher.internal.planner.spi.PlanningAttributes.ProvidedOrders
import org.neo4j.cypher.internal.planner.spi.PlanningAttributes.Solveds
import org.neo4j.cypher.internal.util.Rewriter
import org.neo4j.cypher.internal.util.attribution.SameId
import org.neo4j.cypher.internal.util.bottomUp
import org.neo4j.cypher.internal.util.topDown

case class VectorSearchApplyRewriter(
  solveds: Solveds,
  providedOrders: ProvidedOrders,
  expressionEvaluator: ExpressionEvaluator
) extends Rewriter {

  override def apply(input: AnyRef): AnyRef = input match {
    case plan: LogicalPlan => rewriter(plan).apply(plan)
    case other             => other
  }

  private def rewriter(wholePlan: LogicalPlan): Rewriter = {
    lazy val wholePlanVariableNames = wholePlan.folder.findAllByClass[Variable].map(_.name)

    topDown(Rewriter.lift {
      case selection @ Selection(Ands(predicates), apply @ Apply(lhs, search: NodeVectorIndexSearch)) =>
        rewriteToNodeHashJoin(selection, predicates, apply, lhs, search, wholePlanVariableNames)

      case apply @ Apply(lhs, search: NodeVectorIndexSearch) =>
        toCartesianProductIfPossible(apply, lhs, search)

      case apply @ Apply(lhs, RelationshipVectorSearch(search)) =>
        if (hasBoundEndpoint(search)) apply
        else toCartesianProductIfPossible(apply, lhs, search)
    })
  }

  private def rewriteToNodeHashJoin(
    selection: Selection,
    predicates: Set[Expression],
    apply: Apply,
    lhs: LogicalPlan,
    search: NodeVectorIndexSearch,
    wholePlanVariableNames: => Seq[String]
  ): LogicalPlan =
    findNodeJoins(predicates, lhs, search).toSeq match {
      case Seq(nodeJoin)
        if searchCanRunOnce(
          apply,
          search
        ) && safeToRenameSearchVar(nodeJoin.searchVar, selection, wholePlanVariableNames) =>
        buildNodeHashJoin(selection, apply, lhs, search, nodeJoin, predicates)
      case _ => selection
    }

  private case class NodeJoin(searchVar: Variable, lhsVar: Variable, identifyingEquals: Equals)

  private def findNodeJoins(
    predicates: Set[Expression],
    lhs: LogicalPlan,
    nodeSearch: NodeVectorIndexSearch
  ): Set[NodeJoin] = {
    predicates.collect {
      case e @ Equals(l: Variable, r: Variable) if nodeSearch.idName == l && isNodeInPlan(r, lhs) =>
        NodeJoin(l, r, e)
      case e @ Equals(l: Variable, r: Variable) if nodeSearch.idName == r && isNodeInPlan(l, lhs) =>
        NodeJoin(r, l, e)
    }
  }

  private def isNodeInPlan(v: LogicalVariable, plan: LogicalPlan): Boolean =
    solveds.get(plan.id) match {
      case query: SinglePlannerQuery => query.queryGraph.patternNodes.contains(v)
      case _: UnionQuery             => false
    }

  private def safeToRenameSearchVar(
    searchVar: Variable,
    selection: Selection,
    wholePlanVariableNames: => Seq[String]
  ): Boolean =
    wholePlanVariableNames.count(_ == searchVar.name) <=
      selection.folder.treeCount { case v: Variable if v.name == searchVar.name => () }

  private def buildNodeHashJoin(
    selection: Selection,
    apply: Apply,
    lhs: LogicalPlan,
    nodeSearch: NodeVectorIndexSearch,
    nodeJoin: NodeJoin,
    predicates: Set[Expression]
  ): LogicalPlan = {
    val renameSearchVar = bottomUp(Rewriter.lift {
      case v: Variable if v == nodeJoin.searchVar => nodeJoin.lhsVar
    })

    val newRhs = nodeSearch.endoRewrite(renameSearchVar).removeArgumentIds()

    // We already made sure there would be no dangling references to the search variable outside the Selection.
    // This renames the variable in the surviving predicates, so that no reference to the search variable remains.
    val newPredicates =
      predicates.filterNot(_ == nodeJoin.identifyingEquals).map(_.endoRewrite(renameSearchVar))

    val nodeHashJoin = NodeHashJoin(Set(nodeJoin.lhsVar), lhs, newRhs)(SameId(apply.id))

    if (newPredicates.nonEmpty) Selection(newPredicates.toSeq, nodeHashJoin)(SameId(selection.id))
    else nodeHashJoin
  }

  private object RelationshipVectorSearch {

    def unapply(plan: LogicalPlan): Option[RelationshipIndexLeafPlan] = plan match {
      case search: DirectedRelationshipVectorIndexSearch   => Some(search)
      case search: UndirectedRelationshipVectorIndexSearch => Some(search)
      case _                                               => None
    }
  }

  private def hasBoundEndpoint(search: RelationshipIndexLeafPlan): Boolean =
    (search.leftNode ++ search.rightNode).exists(search.argumentIds.contains)

  private def toCartesianProductIfPossible(apply: Apply, lhs: LogicalPlan, search: LogicalLeafPlan): LogicalPlan =
    // Volcano runtimes run the RHS per LHS, and pipelined rejects an updating RHS
    if (lhs.readOnly && searchCanRunOnce(apply, search))
      CartesianProduct(search.removeArgumentIds(), lhs)(SameId(apply.id))
    else apply

  private def searchCanRunOnce(apply: Apply, search: LogicalLeafPlan): Boolean =
    providedOrders.get(apply.id).isEmpty && hasNoArgumentDependencies(search) && isDeterministic(search)

  private def hasNoArgumentDependencies(search: LogicalLeafPlan): Boolean =
    search.usedVariables.intersect(search.argumentIds).isEmpty

  private def isDeterministic(search: LogicalLeafPlan): Boolean =
    search.folder.findAllByClass[Expression].forall(expressionEvaluator.isDeterministic)
}
