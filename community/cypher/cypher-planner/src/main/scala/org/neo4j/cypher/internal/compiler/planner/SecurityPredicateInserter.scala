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
package org.neo4j.cypher.internal.compiler.planner

import org.neo4j.cypher.internal.ast.Match
import org.neo4j.cypher.internal.compiler.phases.PlannerContext
import org.neo4j.cypher.internal.expressions.Ands
import org.neo4j.cypher.internal.expressions.AnonymousPatternPart
import org.neo4j.cypher.internal.expressions.Expression
import org.neo4j.cypher.internal.expressions.HasLabels
import org.neo4j.cypher.internal.expressions.HasTypes
import org.neo4j.cypher.internal.expressions.LabelName
import org.neo4j.cypher.internal.expressions.LogicalVariable
import org.neo4j.cypher.internal.expressions.NamedPatternPart
import org.neo4j.cypher.internal.expressions.NodePattern
import org.neo4j.cypher.internal.expressions.NonPrefixedPatternPart
import org.neo4j.cypher.internal.expressions.QuantifiedPath
import org.neo4j.cypher.internal.expressions.RelTypeName
import org.neo4j.cypher.internal.expressions.RelationshipChain
import org.neo4j.cypher.internal.expressions.RelationshipPattern
import org.neo4j.cypher.internal.frontend.phases.BaseContext
import org.neo4j.cypher.internal.frontend.phases.BaseState
import org.neo4j.cypher.internal.frontend.phases.CompilationPhaseTracer
import org.neo4j.cypher.internal.frontend.phases.CompilationPhaseTracer.CompilationPhase.AST_REWRITE
import org.neo4j.cypher.internal.frontend.phases.Namespacer
import org.neo4j.cypher.internal.frontend.phases.Phase
import org.neo4j.cypher.internal.frontend.phases.Transformer
import org.neo4j.cypher.internal.frontend.phases.factories.PlanPipelineTransformerConfig
import org.neo4j.cypher.internal.frontend.phases.factories.PlanPipelineTransformerFactory
import org.neo4j.cypher.internal.planner.spi.DatabaseMode
import org.neo4j.cypher.internal.planner.spi.TraverseAccessSnapshot
import org.neo4j.cypher.internal.rewriting.conditions.SemanticInfoAvailable
import org.neo4j.cypher.internal.rewriting.rewriters.ProjectNamedPaths
import org.neo4j.cypher.internal.util.InputPosition
import org.neo4j.cypher.internal.util.StepSequencer
import org.neo4j.cypher.internal.util.StepSequencer.DefaultPostCondition

/**
 * Insert predicates in to AST to ensure RBAC and PBAC security rules
 *
 * For example, a user with the following RBAC and PBAC rules:
 *  - GRANT READ {*} ON GRAPH ... NODES * TO ...
 *  - GRANT READ {*} ON GRAPH ... RELATIONSHIPS * TO ...
 *  - GRANT TRAVERSE ON GRAPH ... NODES A, B TO ...
 *  - DENY TRAVERSE ON GRAPH ... NODES C TO ...
 *  - GRANT TRAVERSE ON GRAPH ... FOR (n:D|E) WHERE n.prop > 2 TO ...
 *  - DENY TRAVERSE ON GRAPH ... FOR (n:F) WHERE n.prop = 1 TO ...
 *  - GRANT TRAVERSE ON GRAPH ... FOR ()-[r:R]-() WHERE r.prop <= 10
 *  - DENY TRAVERSE ON GRAPH ... FOR ()-[r:R]-() WHERE r.prop < 0
 *
 * The query
 *
 *    MATCH (n)-[r]->(m) RETURN n, r, m
 *
 * Is translated into
 *
 *    MATCH (n)-[r]->(m)
 *    WHERE
 *      // Granted for node n
 *      (n:A OR n:B OR (n:D AND n.prop > 2) OR (n:E AND n.prop > 2))
 *      // Denied RBAC for node n
 *      AND NOT n:C
 *      // Denied PBAC for node n
 *      AND ((n.prop = 1) IS NULL OR NOT (n:F AND n.prop = 1))
 *      // Granted for node m
 *      AND (m:A OR m:B OR (m:D AND m.prop > 2) OR (m:E AND m.prop > 2))
 *      // Denied RBAC for node m
 *      AND NOT m:C
 *      // Denied PBAC for node m
 *      AND ((m.prop = 1) IS NULL OR NOT (m:F AND m.prop = 1))
 *      // Granted for relationship r
 *      AND (r:R AND r.prop <= 10)
 *      // Denied PBAC for relationship r
 *      AND ((r.prop < 0) IS NULL OR NOT (r:R AND r.prop < 0))
 *    RETURN n, r, m
 */
case object SecurityPredicateInserter extends Phase[PlannerContext, BaseState, BaseState] with StepSequencer.Step
    with PlanPipelineTransformerFactory with DefaultPostCondition {

  def phase: CompilationPhaseTracer.CompilationPhase = AST_REWRITE

  private def getNodeVariablesFromAnonPatternPart(anonPatternPart: AnonymousPatternPart): Seq[LogicalVariable] = {
    anonPatternPart.folder.treeCollect {
      case nodePattern @ NodePattern(Some(v), _, _, _) => v
    }
  }

  private def getNodeVariables(patternPart: NonPrefixedPatternPart): Seq[LogicalVariable] = {
    patternPart match {
      case named: NamedPatternPart    => getNodeVariablesFromAnonPatternPart(named.patternPart)
      case anon: AnonymousPatternPart => getNodeVariablesFromAnonPatternPart(anon)
    }
  }

  private def getRelVariablesFromAnonPatternPart(anonPatternPart: AnonymousPatternPart): Seq[LogicalVariable] = {
    anonPatternPart.folder.treeCollect {
      // security predicates for variable-length relationships are not included in MVP1
      case chain @ RelationshipChain(_, RelationshipPattern(Some(v), _, None, _, _, _), _) => v
    }
  }

  private def getRelationshipVariables(patternPart: NonPrefixedPatternPart): Seq[LogicalVariable] = {
    patternPart match {
      case named: NamedPatternPart    => getRelVariablesFromAnonPatternPart(named.patternPart)
      case anon: AnonymousPatternPart => getRelVariablesFromAnonPatternPart(anon)
    }
  }

  private def getLabelPredicateConjunctions(
    variable: Expression,
    maybeWhereExpression: Option[Expression]
  ): Seq[String] = {
    maybeWhereExpression match {
      case None                  => Seq.empty
      case Some(whereExpression) => getLabelPredicateConjunctionsHelper(variable, whereExpression)
    }
  }

  private def getLabelPredicateConjunctionsHelper(variable: Expression, whereExpression: Expression): Seq[String] = {
    whereExpression match {
      case _ @HasLabels(`variable`, labels) => labels.map(_.name)
      case _ @Ands(lst)                     => lst.flatMap(e => getLabelPredicateConjunctionsHelper(variable, e)).toSeq
      case _                                => Seq.empty
    }
  }

  /**
   * This helperContext contains everything that is specific for adding predicates to node variables
   */
  private def buildSecurityAwarePlannerHelperContextForNodes(
    context: PlannerContext,
    traverseAccessSnapshot: TraverseAccessSnapshot
  ): SapContext = {
    SapContext(
      forNodes = true,
      allowedToTraverseRBAC = traverseAccessSnapshot.grantedLabelsToTraverse.map(context.planContext.getLabelName(_)),
      deniedToTraverseRBAC = traverseAccessSnapshot.deniedLabelsToTraverse.map(context.planContext.getLabelName(_)),
      allowedToTraversePBAC = traverseAccessSnapshot.grantedLabelsToTraversePBAC,
      deniedToTraversePBAC = traverseAccessSnapshot.deniedLabelsToTraversePBAC,
      getVariables = (clause: Match) => clause.pattern.patternParts.flatMap(pp => getNodeVariables(pp.part)),
      labelsOnVariable =
        (v: Expression, clauseWhere: Option[Expression]) => getLabelPredicateConjunctions(v, clauseWhere),
      getInnerQppVariables = (qpp: QuantifiedPath) => getNodeVariables(qpp.part),
      constructLabelOrTypePred =
        (nodeVariable: Expression, label: String) =>
          HasLabels(nodeVariable, Seq(LabelName(label)(InputPosition.NONE)))(InputPosition.NONE),
      labelOrRelTypeIdToName = labelId => context.planContext.getLabelName(labelId),
      allNodesOrRelationshipsAreGrantedMaybeSomeDenied =
        traverseAccessSnapshot.grantedTraverseAllLabelsButMaybeDeniedSome,
      allNodesOrRelationshipsAreDenied = traverseAccessSnapshot.deniedTraverseAllLabels,
      isReadableNodeOrRelProperty =
        (propertyId: Int) => traverseAccessSnapshot.readablePbacNodeProperties.contains(propertyId),
      plannerContext = context
    )
  }

  /**
   * This helperContext contains everything that is specific for adding predicates to relationship variables
   */
  private def buildSecurityAwarePlannerHelperContextForRelationships(
    context: PlannerContext,
    traverseAccessSnapshot: TraverseAccessSnapshot
  ): SapContext = {
    SapContext(
      forNodes = false,
      allowedToTraverseRBAC =
        traverseAccessSnapshot.grantedRelTypesToTraverse.map(context.planContext.getRelTypeName(_)),
      deniedToTraverseRBAC =
        traverseAccessSnapshot.deniedRelTypesToTraverse.map(context.planContext.getRelTypeName(_)),
      allowedToTraversePBAC = traverseAccessSnapshot.grantedRelTypesToTraversePBAC,
      deniedToTraversePBAC = traverseAccessSnapshot.deniedRelTypesToTraversePBAC,
      getVariables =
        (clause: Match) => clause.pattern.patternParts.flatMap(pp => getRelationshipVariables(pp.part)),
      getInnerQppVariables = (qpp: QuantifiedPath) => getRelationshipVariables(qpp.part),
      constructLabelOrTypePred =
        (relVariable: Expression, label: String) =>
          HasTypes(relVariable, Seq(RelTypeName(label)(InputPosition.NONE)))(InputPosition.NONE),
      labelOrRelTypeIdToName = relTypeId => context.planContext.getRelTypeName(relTypeId),
      allNodesOrRelationshipsAreGrantedMaybeSomeDenied =
        traverseAccessSnapshot.grantedTraverseAllRelTypesButMaybeDeniedSome,
      allNodesOrRelationshipsAreDenied = traverseAccessSnapshot.deniedTraverseAllRelTypes,
      isReadableNodeOrRelProperty =
        (propertyId: Int) => traverseAccessSnapshot.readablePbacRelProperties.contains(propertyId),
      plannerContext = context
    )
  }

  private def doNotRunSecurityAwarePlanner(from: BaseState, context: PlannerContext): Boolean = {
    // queries on the system db should never get any security predicates added to the plan
    context.databaseId.isSystemDatabase ||
    // todo: can we enable security-aware planning for COMPOSITE and SHARDED?
    context.planContext.databaseMode == DatabaseMode.COMPOSITE || context.planContext.databaseMode == DatabaseMode.SHARDED ||
    // For the non-MVCC case: the user is allowed to traverse all nodes it created.
    // This cannot be handled by the security-aware planner.
    // See tests:
    // - writeQuery: CountNodeWithPrivilegesAcceptanceTest."specific label, change in query, user with traverse on other label"
    // - readQuery where txHasChanges: CountRelationshipWithPrivilegesAcceptanceTest."should get correct count for relationship within transaction with traversal privilege"
    from.statement().containsUpdates || context.planContext.txStateHasChanges()
  }

  def process(from: BaseState, context: PlannerContext): BaseState = {
    context.maybeTraverseAccessSnapshot match {
      case Some(traverseAccessSnapshot) if context.config.securityAwarePlannerAstPredicateInserterEnabled() =>
        if (doNotRunSecurityAwarePlanner(from, context)) {
          // Security-Aware Planner is not applied
          from
        } else if (
          traverseAccessSnapshot.allowsTraverseAllLabels && traverseAccessSnapshot.allowsTraverseAllRelTypes &&
          !traverseAccessSnapshot.deniedTraverseAllLabels && !traverseAccessSnapshot.deniedTraverseAllRelTypes
        ) {
          // when a user is allowed to traverse all nodes and relationships then there is no need for adding security predicates to the plan
          from
        } else {
          val fromWithSecurityPredicatesForNodes =
            if (!traverseAccessSnapshot.allowsTraverseAllLabels || traverseAccessSnapshot.deniedTraverseAllLabels) {
              val scNodes = buildSecurityAwarePlannerHelperContextForNodes(context, traverseAccessSnapshot)
              SecurityPredicateInserterHelper(scNodes).addSecurityPredicatesForVariablesRewriter(from)
            } else {
              from
            }

          val fromWithSecurityPredicatesForNodesAndRels =
            if (!traverseAccessSnapshot.allowsTraverseAllRelTypes || traverseAccessSnapshot.deniedTraverseAllRelTypes) {
              val scRels = buildSecurityAwarePlannerHelperContextForRelationships(context, traverseAccessSnapshot)
              SecurityPredicateInserterHelper(scRels)
                .addSecurityPredicatesForVariablesRewriter(fromWithSecurityPredicatesForNodes)
            } else {
              fromWithSecurityPredicatesForNodes
            }

          fromWithSecurityPredicatesForNodesAndRels
        }
      case _ => from
    }
  }

  override def preConditions: Set[StepSequencer.Condition] =
    ProjectNamedPaths.preConditions ++ Set(Namespacer.completed)

  override def invalidatedConditions: Set[StepSequencer.Condition] = {
    // This rewriter can add new labels, types and properties to the query
    SemanticInfoAvailable ++ Set(ResolveTokens.completed)
  }

  override def getTransformer(planPipelineConfig: PlanPipelineTransformerConfig)
    : Transformer[_ <: BaseContext, _ <: BaseState, BaseState] = this
}
