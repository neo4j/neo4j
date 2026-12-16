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
package org.neo4j.cypher.internal.compiler.planner.logical

import org.neo4j.cypher.internal.compiler.planner.logical.ordering.InterestingOrderConfig
import org.neo4j.cypher.internal.compiler.planner.logical.steps.LogicalPlanProducer
import org.neo4j.cypher.internal.compiler.planner.logical.steps.index.RelationshipIndexSeekPlanProvider
import org.neo4j.cypher.internal.compiler.planner.logical.steps.leafplanner.LeafPlanner
import org.neo4j.cypher.internal.compiler.planner.logical.steps.leafplanner.index.RelationshipIndexLeafPlanner
import org.neo4j.cypher.internal.compiler.planner.logical.steps.leafplanner.index.mergeNodeUniqueIndexSeekLeafPlanner
import org.neo4j.cypher.internal.compiler.planner.logical.steps.leafplanner.index.mergeRelationshipUniqueIndexSeekLeafPlanner
import org.neo4j.cypher.internal.expressions.ContainerIndex
import org.neo4j.cypher.internal.expressions.PathExpression
import org.neo4j.cypher.internal.expressions.Variable
import org.neo4j.cypher.internal.ir.CreateNode
import org.neo4j.cypher.internal.ir.CreatePattern
import org.neo4j.cypher.internal.ir.CreateRelationship
import org.neo4j.cypher.internal.ir.DeleteExpression
import org.neo4j.cypher.internal.ir.ForeachPattern
import org.neo4j.cypher.internal.ir.MergeNodePattern
import org.neo4j.cypher.internal.ir.MergeRelationshipPattern
import org.neo4j.cypher.internal.ir.MutatingPattern
import org.neo4j.cypher.internal.ir.QueryGraph
import org.neo4j.cypher.internal.ir.RemoveLabelPattern
import org.neo4j.cypher.internal.ir.SetDynamicPropertyPattern
import org.neo4j.cypher.internal.ir.SetLabelPattern
import org.neo4j.cypher.internal.ir.SetMutatingPattern
import org.neo4j.cypher.internal.ir.SetNodePropertiesFromMapPattern
import org.neo4j.cypher.internal.ir.SetNodePropertiesPattern
import org.neo4j.cypher.internal.ir.SetNodePropertyPattern
import org.neo4j.cypher.internal.ir.SetPropertiesFromMapPattern
import org.neo4j.cypher.internal.ir.SetPropertiesPattern
import org.neo4j.cypher.internal.ir.SetPropertyPattern
import org.neo4j.cypher.internal.ir.SetRelationshipPropertiesFromMapPattern
import org.neo4j.cypher.internal.ir.SetRelationshipPropertiesPattern
import org.neo4j.cypher.internal.ir.SetRelationshipPropertyPattern
import org.neo4j.cypher.internal.ir.SimpleMutatingPattern
import org.neo4j.cypher.internal.ir.SinglePlannerQuery
import org.neo4j.cypher.internal.ir.ast.IRExpression
import org.neo4j.cypher.internal.logical.plans.DirectedRelationshipIndexSeek
import org.neo4j.cypher.internal.logical.plans.LogicalPlan
import org.neo4j.cypher.internal.logical.plans.NodeUniqueIndexSeek
import org.neo4j.cypher.internal.util.Cardinality
import org.neo4j.cypher.internal.util.Foldable.FoldableAny
import org.neo4j.cypher.internal.util.symbols.CTList
import org.neo4j.cypher.internal.util.symbols.CTNode
import org.neo4j.cypher.internal.util.symbols.CTRelationship
import org.neo4j.exceptions.InternalException

/*
 * This coordinates PlannerQuery planning of updates.
 */
case object PlanUpdates extends UpdatesPlanner {

  override def plan(
    query: SinglePlannerQuery,
    plan: LogicalPlan,
    firstPlannerQuery: Boolean,
    context: LogicalPlanningContext
  ): LogicalPlan = {
    if (query.queryGraph.mutatingPatterns.isEmpty)
      return plan

    context.staticComponents.planningStepsLogger.log(
      s"""Planning UPDATES for ${query.queryGraph.mutatingPatterns}
         |  on top of Plan #${plan.debugId}
         |    ${plan.toString.replace("\n", "\n    ")}
         |""".stripMargin
    )

    val orderForPlanning = InterestingOrderConfig(query.interestingOrder)

    val updatePlan =
      query.queryGraph.mutatingPatterns.foldLeft(plan) {
        case (updatePlan, nextPatternToPlan) =>
          planUpdate(updatePlan, nextPatternToPlan, orderForPlanning, context)
      }

    context.staticComponents.planningStepsLogger.log(
      s"""  Resulted in:
         |    Plan #${updatePlan.debugId}
         |    ${updatePlan.toString.replace("\n", "\n    ")}
         |""".stripMargin
    )
    updatePlan
  }

  private def planUpdate(
    source: LogicalPlan,
    pattern: MutatingPattern,
    interestingOrderConfig: InterestingOrderConfig,
    context: LogicalPlanningContext
  ) = {

    def planAllUpdatesRecursively(
      query: SinglePlannerQuery,
      plan: LogicalPlan,
      updatedContext: LogicalPlanningContext
    ): LogicalPlan = {
      query.allPlannerQueries.foldLeft((plan, true)) {
        case ((accPlan, innerFirst), plannerQuery) =>
          val newPlan = this.plan(plannerQuery, accPlan, innerFirst, updatedContext)
          (newPlan, false)
      }._1
    }

    def containsIrExpression(a: Any): Boolean = a.folder.treeExists { case _: IRExpression => true }

    pattern match {
      // FOREACH
      case foreach: ForeachPattern =>
        val allPatterns = foreach.innerUpdates.allPlannerQueries.flatMap(_.queryGraph.mutatingPatterns)
        val sideEffects = allPatterns.collect {
          case s: SimpleMutatingPattern if !containsIrExpression(s) => s
        }
        if (allPatterns.length == sideEffects.length) {
          context.staticComponents.logicalPlanProducer.planForeach(
            source,
            foreach,
            context,
            foreach.expression
          )
        } else {
          val innerLeaf = context.staticComponents.logicalPlanProducer.planArgument(
            Set.empty,
            Set.empty,
            foreach.innerUpdates.queryGraph.argumentIds,
            context,
            context.plannerState.previouslyCachedProperties
          )
          val updatedContext = context.withModifiedPlannerState(
            _.withPreviouslyCachedProperties(
              context.staticComponents.planningAttributes.cachedPropertiesPerPlan.get(source.id)
            )
          )
          val innerUpdatePlan = planAllUpdatesRecursively(foreach.innerUpdates, innerLeaf, updatedContext)
          context.staticComponents.logicalPlanProducer.planForeachApply(
            source,
            innerUpdatePlan,
            foreach,
            updatedContext,
            foreach.expression
          )
        }

      // CREATE ()
      // CREATE (a)-[:R]->(b)
      // CREATE (), (a)-[:R]->(b), (x)-[:X]->(y)-[:Y]->(z {prop:2})
      case p: CreatePattern => context.staticComponents.logicalPlanProducer.planCreate(source, p, context)

      // MERGE ()
      case p: MergeNodePattern =>
        planMerge(
          source,
          p.matchGraph,
          Seq(p.createNode),
          Seq.empty,
          p.onCreate,
          p.onMatch,
          interestingOrderConfig,
          context
        )

      // MERGE (a)-[:T]->(b)
      case p: MergeRelationshipPattern =>
        planMerge(
          source,
          p.matchGraph,
          p.createNodes,
          p.createRelationships,
          p.onCreate,
          p.onMatch,
          interestingOrderConfig,
          context
        )

      // SET n:Foo:Bar
      case pattern: SetLabelPattern =>
        context.staticComponents.logicalPlanProducer.planSetLabel(source, pattern, context)

      // SET n.prop = 42
      case pattern: SetNodePropertyPattern =>
        context.staticComponents.logicalPlanProducer.planSetNodeProperty(source, pattern, context)

      // SET n.prop1 = 42, n.prop2 = 42
      case pattern: SetNodePropertiesPattern =>
        context.staticComponents.logicalPlanProducer.planSetNodeProperties(source, pattern, context)

      // SET r.prop = 42
      case pattern: SetRelationshipPropertyPattern =>
        context.staticComponents.logicalPlanProducer.planSetRelationshipProperty(source, pattern, context)

      // SET r.prop1 = 42, r.prop2 = 42
      case pattern: SetRelationshipPropertiesPattern =>
        context.staticComponents.logicalPlanProducer.planSetRelationshipProperties(source, pattern, context)

      // SET x.prop = 42
      case pattern: SetPropertyPattern =>
        context.staticComponents.logicalPlanProducer.planSetProperty(source, pattern, context)

      // SET x.prop1 = 42, x.prop2 = 42
      case pattern: SetPropertiesPattern =>
        context.staticComponents.logicalPlanProducer.planSetProperties(source, pattern, context)

      // SET n += {p1: ..., p2: ...}
      case pattern: SetNodePropertiesFromMapPattern =>
        context.staticComponents.logicalPlanProducer.planSetNodePropertiesFromMap(source, pattern, context)

      // SET r += {p1: ..., p2: ...}
      case pattern: SetRelationshipPropertiesFromMapPattern =>
        context.staticComponents.logicalPlanProducer.planSetRelationshipPropertiesFromMap(source, pattern, context)

      // SET x += {p1: ..., p2: ...}
      case pattern: SetPropertiesFromMapPattern =>
        context.staticComponents.logicalPlanProducer.planSetPropertiesFromMap(source, pattern, context)

      // SET x[<expr1>] = <expr2>
      case pattern: SetDynamicPropertyPattern =>
        context.staticComponents.logicalPlanProducer.planSetDynamicProperty(source, pattern, context)

      // REMOVE n:Foo:Bar
      case pattern: RemoveLabelPattern =>
        context.staticComponents.logicalPlanProducer.planRemoveLabel(source, pattern, context)

      // DELETE a
      case p: DeleteExpression =>
        val delete = p.expression match {
          // DELETE node
          case expression if context.semanticTable.typeFor(expression).is(CTNode) =>
            context.staticComponents.logicalPlanProducer.planDeleteNode(source, p, context)

          // DELETE rel
          case expression if context.semanticTable.typeFor(expression).is(CTRelationship) =>
            context.staticComponents.logicalPlanProducer.planDeleteRelationship(source, p, context)

          // DELETE path
          case PathExpression(_) =>
            context.staticComponents.logicalPlanProducer.planDeletePath(source, p, context)

          // These 2 cases are not really needed, but sometimes we have semantic info for the variable
          // But not the ContainerIndex, so they don't hurt either.
          // DELETE nodes[{i}]
          case ContainerIndex(Variable(n), _) if context.semanticTable.typeFor(n).is(CTList(CTNode)) =>
            context.staticComponents.logicalPlanProducer.planDeleteNode(source, p, context)

          // DELETE rels[{i}]
          case ContainerIndex(Variable(r), _) if context.semanticTable.typeFor(r).is(CTList(CTRelationship)) =>
            context.staticComponents.logicalPlanProducer.planDeleteRelationship(source, p, context)

          // DELETE expr
          case _ =>
            context.staticComponents.logicalPlanProducer.planDeleteExpression(source, p, context)
        }
        delete
    }
  }

  /**
   * Merge either matches the pattern or creates the pattern.
   *
   * For a query like:
   *
   * `MATCH (a:A) MERGE (b:B) ON MATCH SET b.prop = 1 ON CREATE SET b.prop = 2`
   *
   * we will plan it like
   *
   * {{{
   *        apply
   *         /\
   * scan(a)   merge(create(b), set(b.prop=1), set(b.prop=2))
   *             |
   *           scan(b)
   * }}}
   *
   * When merging on a relationship we take node locks to prevent the creation of multiple relationships,
   * so for something like `MATCH (a:A) MERGE (a)-[r:R]->(b)`
   *
   * we will plan something like:
   *
   * {{{
   *        apply
   *         /\
   * scan(a)  lockingMerge(create(b), create(r), lock(a))
   *            \
   *          expand(a->b) 
   * }}}
   */
  def planMerge(
    source: LogicalPlan,
    matchGraph: QueryGraph,
    createNodePatterns: Seq[CreateNode],
    createRelationshipPatterns: Seq[CreateRelationship],
    onCreatePatterns: Seq[SetMutatingPattern],
    onMatchPatterns: Seq[SetMutatingPattern],
    interestingOrderConfig: InterestingOrderConfig,
    context: LogicalPlanningContext
  ): LogicalPlan = {
    def mergeRead(ctx: LogicalPlanningContext) = {
      val mergeReadPart = ctx.staticComponents.queryGraphSolver.plan(matchGraph, interestingOrderConfig, ctx).result
      val solvedGraph =
        context.staticComponents.planningAttributes.solveds.get(mergeReadPart.id).asSinglePlannerQuery.queryGraph
      if (solvedGraph != matchGraph)
        throw InternalException.internalError(
          this.getClass.getSimpleName,
          s"The planner was unable to successfully plan the MERGE read:\n$solvedGraph\n not equal to \n$matchGraph"
        )
      mergeReadPart
    }
    val producer: LogicalPlanProducer = context.staticComponents.logicalPlanProducer

    // Merge needs to make sure that found nodes have all the expected properties, so we use AssertSame operators here
    val mergeLeaves: LeafPlanner = (qg, order, ctx) => {
      val nodes = mergeNodeUniqueIndexSeekLeafPlanner(qg, order, ctx)
      val relationships = mergeRelationshipUniqueIndexSeekLeafPlanner(qg, order, ctx)
      val endpoints = nodes.collect { case n: NodeUniqueIndexSeek => n.idName -> n.label.nameId }.toMap
      // Preserve AssertSame and unique relationship plans. For two unique endpoints,
      // compare a selective lookup with the estimated number of parallel relationships.
      if (qg.patternRelationships.size == 1 && nodes.size == 2 && endpoints.size == 2 && relationships.isEmpty) {
        val seeks = RelationshipIndexLeafPlanner(Seq(RelationshipIndexSeekPlanProvider))(qg, order, ctx)
        val selective = seeks.filter {
          case seek: DirectedRelationshipIndexSeek if seek.valueExpr.exact =>
            val stats = ctx.statistics
            val start = seek.startNode.flatMap(endpoints.get)
            val end = seek.endNode.flatMap(endpoints.get)
            val typ = Some(seek.typeToken.nameId)
            val pairs = stats.nodesWithLabelCardinality(start) * stats.nodesWithLabelCardinality(end)
            val rows = ctx.staticComponents.planningAttributes.cardinalities.get(seek.id)
            start.isDefined && end.isDefined && rows <= Cardinality.SINGLE &&
            stats.patternStepCardinality(start, typ, None) > pairs &&
            stats.patternStepCardinality(None, typ, end) > pairs
          case _ => false
        }
        if (selective.nonEmpty) selective else nodes
      } else nodes ++ relationships
    }
    val leafPlannerList = LeafPlannerList(IndexedSeq(mergeLeaves))
    val leafPlanners = PriorityLeafPlannerList(leafPlannerList, context.plannerState.config.leafPlanners)

    val innerContext: LogicalPlanningContext =
      context
        .withModifiedPlannerState(_
          .withUpdatedLabelInfo(source, context.staticComponents.planningAttributes.solveds)
          .withPreviouslyCachedProperties(
            context.staticComponents.planningAttributes.cachedPropertiesPerPlan.get(source.id)
          )
          .copy(config = context.plannerState.config.withLeafPlanners(leafPlanners)))

    val read = mergeRead(innerContext)
    // If we are MERGEing on relationships, we need to lock nodes before matching again. Otherwise, we are done
    val nodesToLock = matchGraph.patternNodes intersect matchGraph.argumentIds
    producer.planMergeApply(
      source,
      producer.planMerge(
        read,
        createNodePatterns,
        createRelationshipPatterns,
        onMatchPatterns,
        onCreatePatterns,
        nodesToLock,
        context
      ),
      context
    )
  }
}
