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

import org.neo4j.cypher.internal.compiler.planner.logical.idp.extractShortestPathPredicates
import org.neo4j.cypher.internal.expressions.AllReducePredicate
import org.neo4j.cypher.internal.expressions.AllReduceSingletonPredicate
import org.neo4j.cypher.internal.expressions.AndedPropertyInequalities
import org.neo4j.cypher.internal.expressions.Ands
import org.neo4j.cypher.internal.expressions.Expression
import org.neo4j.cypher.internal.expressions.LogicalVariable
import org.neo4j.cypher.internal.expressions.RelTypeName
import org.neo4j.cypher.internal.expressions.RelationshipUniquenessPredicate
import org.neo4j.cypher.internal.expressions.SemanticDirection
import org.neo4j.cypher.internal.expressions.SemanticDirection.BOTH
import org.neo4j.cypher.internal.expressions.UnPositionedVariable.varFor
import org.neo4j.cypher.internal.expressions.VarLengthLowerBound
import org.neo4j.cypher.internal.expressions.VarLengthUpperBound
import org.neo4j.cypher.internal.expressions.functions.EndNode
import org.neo4j.cypher.internal.expressions.functions.StartNode
import org.neo4j.cypher.internal.ir.ExhaustiveNodeConnection
import org.neo4j.cypher.internal.ir.PatternRelationship
import org.neo4j.cypher.internal.ir.QuantifiedPathPattern
import org.neo4j.cypher.internal.ir.Selections
import org.neo4j.cypher.internal.ir.SelectivePathPattern
import org.neo4j.cypher.internal.ir.SimplePatternLength
import org.neo4j.cypher.internal.ir.VarPatternLength
import org.neo4j.cypher.internal.ir.ast.ForAllRepetitions
import org.neo4j.cypher.internal.ir.ast.IRExpression
import org.neo4j.cypher.internal.logical.plans.Expand.VariablePredicate
import org.neo4j.cypher.internal.logical.plans.NFA
import org.neo4j.cypher.internal.logical.plans.NFA.State
import org.neo4j.cypher.internal.logical.plans.NFABuilder
import org.neo4j.cypher.internal.util.AnonymousVariableNameGenerator
import org.neo4j.cypher.internal.util.InputPosition
import org.neo4j.cypher.internal.util.NonEmptyList
import org.neo4j.cypher.internal.util.Rewriter
import org.neo4j.cypher.internal.util.UpperBound
import org.neo4j.cypher.internal.util.collection.immutable.ListSet
import org.neo4j.cypher.internal.util.topDown
import org.neo4j.exceptions.InternalException

object ConvertToNFA {

  /**
   * @return (
   *           the NFA representing the selective path pattern,
   *           the selections from the spp that could not be inlined,
   *           map for each var-length relationship the synthetic singleton relationship
   *         )
   */
  def convertToNfa(
    spp: SelectivePathPattern,
    fromLeft: Boolean,
    availableSymbols: Set[LogicalVariable],
    predicatesOnTargetNode: Seq[Expression],
    anonymousVariableNameGenerator: AnonymousVariableNameGenerator
  ): (NFA, Selections, Map[LogicalVariable, LogicalVariable]) = {
    val firstNode = if (fromLeft) spp.left else spp.right

    val builder = new NFABuilder(firstNode)
    val connections = spp.pathPattern.connections
    val directedConnections = if (fromLeft) connections else connections.reverse

    val syntheticVarLengthSingletons = spp.varLengthRelationships.map { rel =>
      val singletonRelName = AnonymousVariableNameGenerator.genName(
        anonymousVariableNameGenerator,
        rel.name
      )
      rel -> varFor(singletonRelName)
    }.toMap

    val nonInlinedSelections =
      convertToNfa(
        builder,
        directedConnections,
        spp.selections ++ predicatesOnTargetNode,
        fromLeft,
        availableSymbols,
        anonymousVariableNameGenerator,
        syntheticVarLengthSingletons
      )

    val lastNode = builder.getLastState
    builder.setFinalState(lastNode)
    (builder.build(), nonInlinedSelections, syntheticVarLengthSingletons)
  }

  /**
   * AlLReduce cannot be inlined in the NFA.
   */
  private def isAllReduceExpression(expression: Expression): Boolean =
    expression match {
      case _: AllReducePredicate | _: AllReduceSingletonPredicate => true
      case _                                                      => false
    }

  /**
   * Return True if the given expression
   * - does depend on at least one of the given entities
   */
  def canBeInlined(expression: Expression, entities: Set[LogicalVariable]): Boolean =
    (expression.dependencies intersect entities).nonEmpty && !isAllReduceExpression(expression)

  /**
   * Return True if the given expression
   * - does depend on at least one of the given entities
   * - does not contain any IR expressions.
   */
  def canBeInlinedAndVariablesRewritten(expression: Expression, entities: Set[LogicalVariable]): Boolean =
    expression.folder.treeFindByClass[IRExpression].isEmpty && canBeInlined(expression, entities)

  /**
   *
   * @return the selections that could not be inlined
   */
  private def convertToNfa(
    builder: NFABuilder,
    connections: NonEmptyList[ExhaustiveNodeConnection],
    selections: Selections,
    fromLeft: Boolean,
    availableSymbols: Set[LogicalVariable],
    anonymousVariableNameGenerator: AnonymousVariableNameGenerator,
    syntheticVarLengthSingleton: Map[LogicalVariable, LogicalVariable]
  ): Selections = {
    // Relationship uniqueness predicates cannot be inlined, but any such predicate makes the inferred
    // traversal path mode at least Trail (see TraversalPathMode.getFromPredicates), which enforces it at runtime.
    val selectionsWithoutUniquenessPredicates = selections.filter(_.expr match {
      case far: ForAllRepetitions =>
        far.originalInnerPredicate match {
          case _: RelationshipUniquenessPredicate => false
          case _                                  => true
        }
      case _: RelationshipUniquenessPredicate => false
      case _                                  => true
    })

    /**
     * Return the top level predicates that only depend on availableSymbols and entities, but also use
     * at least one entity.
     */
    def getTopLevelPredicates(entities: Set[LogicalVariable]): ListSet[Expression] =
      getPredicates(selectionsWithoutUniquenessPredicates, entities)

    /**
     * Return the subset of the given predicates that only depend on availableSymbols and entities, but also use
     * at least one entity.
     */
    def getPredicates(selections: Selections, entities: Set[LogicalVariable]): ListSet[Expression] =
      selections.predicatesGiven(availableSymbols ++ entities)
        .filter(canBeInlined(_, entities))
        .to(ListSet)

    def getVariablePredicates(entity: LogicalVariable): (ListSet[Expression], Option[VariablePredicate]) = {
      val entityPredicates = getTopLevelPredicates(Set(entity))
      val entityVariablePredicates = toVariablePredicates(entity, entityPredicates)
      (entityPredicates, entityVariablePredicates)
    }

    /**
     * Get predicates that only depend on the relationship, its start and end node.
     * Rewrite these predicates to use `startNode` and `endNode`, so that they only
     * depend on the relationship.
     * 
     * @param dir the direction of the relationship.
     *            We cannot inline extra predicates for relationships with direction BOTH
     * @param sourceVariable the variable of the source NFA state
     * @param relationshipVariable the relationship variable
     * @param targetVariable the variable of the target NFA state
     * @param alreadySolvedPredicates predicates that are already solved otherwise.
     * @return a set of all extra predicates, in tuples: (original predicate, rewritten predicate)
     */
    def getExtraRelationshipPredicates(
      dir: SemanticDirection,
      sourceVariable: LogicalVariable,
      relationshipVariable: LogicalVariable,
      targetVariable: LogicalVariable,
      alreadySolvedPredicates: ListSet[Expression],
      maybeQppPredicates: Seq[Expression]
    ): ListSet[(Expression, Expression)] = {
      val (maybeStartNode, maybeEndNode) = (dir, fromLeft) match {
        case (SemanticDirection.BOTH, _)         => (None, None)
        case (SemanticDirection.OUTGOING, true)  => (Some(sourceVariable), Some(targetVariable))
        case (SemanticDirection.OUTGOING, false) => (Some(targetVariable), Some(sourceVariable))
        case (SemanticDirection.INCOMING, true)  => (Some(targetVariable), Some(sourceVariable))
        case (SemanticDirection.INCOMING, false) => (Some(sourceVariable), Some(targetVariable))
      }

      def rewrite(expression: Expression): Expression =
        expression.endoRewrite(topDown(Rewriter.lift {
          case startNode if maybeStartNode.contains(startNode) => StartNode(relationshipVariable)(InputPosition.NONE)
          case endNode if maybeEndNode.contains(endNode)       => EndNode(relationshipVariable)(InputPosition.NONE)
          case AndedPropertyInequalities(v, _, inequalities)
            if maybeStartNode.contains(v) || maybeEndNode.contains(v) =>
            Ands.create(inequalities.map(rewrite).toListSet)
        }))

      def rewriteToRelationshipPredicate(nodePredicate: Expression): Option[Expression] = {
        dir match {
          case BOTH =>
            // Replace the innerStartNode by TraversalEndpoint(newAnonymousVariable, From)
            // Replace the innerEndNode by TraversalEndpoint(newAnonymousVariable, To)
            Some(nodePredicate.endoRewrite(NodeToRelationshipExpressionRewriter(
              startNode = sourceVariable,
              globalRelationshipVariable = relationshipVariable,
              endNode = targetVariable,
              perIterationRelationshipVariable = relationshipVariable,
              nameGenerator = anonymousVariableNameGenerator,
              isDirected = false
            )))
          case _ => None
        }
      }

      val allPredicatesGiven = (getTopLevelPredicates(Set(
        sourceVariable,
        relationshipVariable,
        targetVariable
      )) ++ maybeQppPredicates)
        // We cannot rewrite IRExpressions, since in QueryGraphs Variables cannot be replaced by Expressions.
        .filter(_.folder.treeFindByClass[IRExpression].isEmpty)

      val allApplicablePredicates = allPredicatesGiven -- alreadySolvedPredicates
      allApplicablePredicates.map(p => p -> rewriteToRelationshipPredicate(p).getOrElse(rewrite(p)))
    }

    // go over the node connections and keep track of selections we could inline
    val (_, inlinedSelections) = connections.foldLeft((builder, Selections.empty)) {
      case ((builder, inlinedSelections), nodeConnection) =>
        def addRelationshipBetweenStates(
          relationshipVariable: LogicalVariable,
          dir: SemanticDirection,
          types: Seq[RelTypeName],
          sourceState: State,
          targetState: State,
          extraRelationshipPredicates: ListSet[Expression]
        ): ListSet[Expression] = {
          val directionToPlan = if (fromLeft) dir else dir.reversed

          val target = targetState.variable

          val relPredicates = getTopLevelPredicates(Set(relationshipVariable)) ++ extraRelationshipPredicates
          val nodePredicates = getTopLevelPredicates(Set(target))

          val extraRelPredicates = getExtraRelationshipPredicates(
            dir,
            sourceState.variable,
            relationshipVariable,
            targetState.variable,
            inlinedSelections.flatPredicates.to(ListSet) ++ relPredicates ++ nodePredicates,
            Seq.empty
          )

          val relVariablePredicates =
            toVariablePredicates(relationshipVariable, relPredicates ++ extraRelPredicates.map(_._2))

          builder.addTransition(
            sourceState,
            NFA.RelationshipExpansionTransition(
              NFA.RelationshipExpansionPredicate(
                relationshipVariable = relationshipVariable,
                relPred = relVariablePredicates,
                types = types,
                dir = directionToPlan
              ),
              targetState.id
            )
          )
          relPredicates ++ extraRelPredicates.map(_._1)
        }

        def addRelationship(
          relationship: LogicalVariable,
          target: LogicalVariable,
          dir: SemanticDirection,
          types: Seq[RelTypeName],
          inlinedRelationshipPredicates: ListSet[Expression] = ListSet.empty
        ): Selections = {
          val nodePredicates = getTopLevelPredicates(Set(target))
          val nodeVariablePredicates = toVariablePredicates(target, nodePredicates)
          val sourceState = builder.getLastState
          val targetState = builder.addAndGetState(target, nodeVariablePredicates)
          Selections.from(nodePredicates ++ addRelationshipBetweenStates(
            relationship,
            dir,
            types,
            sourceState,
            targetState,
            inlinedRelationshipPredicates
          ))
        }

        val newlyInlinedSelections = nodeConnection match {
          case PatternRelationship(relationship, (left, right), dir, types, SimplePatternLength) =>
            val target = if (fromLeft) right else left
            addRelationship(relationship, target, dir, types)

          case PatternRelationship(relationship, (left, right), dir, types, VarPatternLength(lowerBound, max)) =>
            /*
             * We introduce anonymous nodes for the nodes that we traverse while evaluating a var-length relationship.
             * Furthermore, we try to use a similar logic to that from QPPs also for var-length relationships.
             * That is, we
             * 1. Jump to the first node that is part of the var-length relationship via juxtaposing sourceState to innerState
             * 2. Reiterate the var-length relationship as many times as the lower bound needs us to.
             * Now we could potentially exit the var-length relationship. But we also need to make sure that the upper bound is observed by
             * 3. a) Either reiterating the pattern until we reach the upper bound or
             *    b) adding a relationship to the state itself, so that we can re-iterate the relationship indefinitely
             * 4. For all states which could potentially exit the var-length relationship, we juxtapose exitableState to targetState.
             *
             * E.g. For the pattern `(start)-[r*2..3]->(end)`
             *
             *
             *
             *                                                                                ┌───────────────────────────────────────────┐
             *                                                                                |                                   [4]────>|
             *                                                                                |                                    |      v
             * ┌──────────┐     ┌───────────┐  ()-[r]->()   ┌───────────┐  ()-[r]->()   ┌───────────┐  ()-[r]->()   ┌───────────┐  v  ╔════════╗
             * │ 0, start │ ──> │ 1, anon_1 │ ────────────> │ 2, anon_2 │ ────────────> │ 3, anon_3 │ ────────────> │ 4, anon_4 │ ──> ║ 5, end ║
             * └──────────┘     └───────────┘               └───────────┘               └───────────┘               └───────────┘     ╚════════╝
             *               ^  \__________________________________________________________________/ \__________________________/
             *               |                                   |                                               |
             *              [1]                                 [2]                                            [3.a]
             *
             *
             * (kudos to https://github.com/ggerganov/dot-to-ascii)
             */
            val singletonRelationship = syntheticVarLengthSingleton(relationship)
            // Prevent inlining predicates that have dependencies on parts of the query that have not been traversed yet
            val predicatesOnlyOverAvailableSymbols = getTopLevelPredicates(Set(relationship))
            val (_, extraRelVariablePredicates, solvedAllNonePredicates) =
              extractShortestPathPredicates(
                predicatesOnlyOverAvailableSymbols,
                path = None,
                rels = Some(relationship)
              )
            val inlinableRelPredicatesOnSingleton: ListSet[Expression] =
              extraRelVariablePredicates.map(vp =>
                vp.predicate.replaceAllOccurrencesBy(vp.variable, singletonRelationship)
              )

            val sourceState = builder.getLastState

            val innerState = builder.addAndGetState(varFor(anonymousVariableNameGenerator.nextName), None)
            builder.addTransition(
              sourceState,
              NFA.NodeJuxtapositionTransition(innerState.id)
            )

            for (_ <- 1 to lowerBound) {
              addRelationship(
                singletonRelationship,
                varFor(anonymousVariableNameGenerator.nextName),
                dir,
                types,
                inlinableRelPredicatesOnSingleton
              )
            }

            val exitableState = builder.getLastState
            val furtherExitableStates = max match {
              case Some(upperBound) =>
                for (_ <- lowerBound until upperBound) yield {
                  addRelationship(
                    singletonRelationship,
                    varFor(anonymousVariableNameGenerator.nextName),
                    dir,
                    types,
                    inlinableRelPredicatesOnSingleton
                  )
                  builder.getLastState
                }
              case None =>
                val targetState = exitableState
                addRelationshipBetweenStates(
                  singletonRelationship,
                  dir,
                  types,
                  exitableState,
                  targetState,
                  inlinableRelPredicatesOnSingleton
                )
                Seq.empty
            }

            val target = if (fromLeft) right else left
            val (predicatesOnTargetNode, variablePredicateOnTargetNode) = getVariablePredicates(target)
            val targetState = builder.addAndGetState(target, variablePredicateOnTargetNode)
            (exitableState +: furtherExitableStates).foreach { exitableState =>
              builder.addTransition(
                exitableState,
                NFA.NodeJuxtapositionTransition(targetState.id)
              )
            }

            // The part of the automaton that we created should make sure that we observe the lower and upper bound
            // of the var-length relationship. We therefore can claim to have solved these predicates.
            val varLengthPredicates = selections.flatPredicates.filter {
              case VarLengthLowerBound(`relationship`, `lowerBound`) => true
              case VarLengthUpperBound(`relationship`, upperBound) if max.contains(upperBound.intValue) =>
                true
              case _ => false
            }
            Selections.from(predicatesOnTargetNode ++ varLengthPredicates ++ solvedAllNonePredicates)

          case QuantifiedPathPattern(
              leftBinding,
              rightBinding,
              patternRelationships,
              qppSelections,
              repetition,
              _,
              _
            ) =>
            /*
             * When adding a QPP, we need to
             * 1. Jump into the pattern via juxtaposing sourceOuter to sourceInner
             * 2. Reiterate the pattern within the QPP as many times as the lower bound needs us to.
             * Now we could potentially exit the QPP. But we also need to make sure that the upper bound is observed by
             * 3. a) Either reiterating the pattern until we reach the UpperBound or
             *    b) adding a transition back, so that we can run the last iteration of the QPP again.
             * 4. For all states which could potentially exit the QPP, we juxtapose targetInner to targetOuter.
             * 5. If there is a lower bound of 0, we need to add an extra transition, skipping the whole inner pattern of the QPP.
             *
             * E.g. For the pattern `(start) ((a)-[r]->(b)) {2, 3} (end)`
             *
             *
             *
             *                                                                                ┌─────────────────────────────────────────────────┐
             *                                                                                |                                         [4]────>|
             *                                                                                |                                          |      v
             * ┌──────────┐     ┌──────┐  ()-[r]->()   ┌──────┐     ┌──────┐  ()-[r]->()   ┌──────┐     ┌──────┐  ()-[r]->()   ┌──────┐  v  ╔════════╗
             * │ 0, start │ ──> │ 1, a │ ────────────> │ 2, b │ ──> │ 3, a │ ────────────> │ 4, b │ ──> │ 5, a │ ────────────> │ 6, b │ ──> ║ 7, end ║
             * └──────────┘     └──────┘               └──────┘     └──────┘               └──────┘     └──────┘               └──────┘     ╚════════╝
             *               ^  \_________________________________________________________________/ \________________________________/
             *               |                                   |                                                  |
             *              [1]                                 [2]                                               [3.a]
             *
             *
             * (kudos to https://github.com/ggerganov/dot-to-ascii)
             */

            // === 1. Add entry juxtaposition ===
            val sourceBinding = if (fromLeft) leftBinding else rightBinding
            val sourceOuterState = builder.getLastState
            val sourceInner = sourceBinding.inner
            val predicatesOnSourceInner =
              getPredicates(qppSelections, availableSymbols + sourceInner)
            val variablePredicateOnSourceInner =
              toVariablePredicates(sourceInner, predicatesOnSourceInner.to(ListSet))
            var lastSourceInnerState = builder.addAndGetState(sourceInner, variablePredicateOnSourceInner)
            builder.addTransition(
              sourceOuterState,
              NFA.NodeJuxtapositionTransition(lastSourceInnerState.id)
            )

            // === 2.a) Add inner transitions ===
            val relsInOrder = if (fromLeft) patternRelationships else patternRelationships.reverse

            def addQppInnerTransitions(): Selections =
              convertToNfa(
                builder,
                relsInOrder,
                qppSelections -- predicatesOnSourceInner,
                fromLeft,
                availableSymbols,
                anonymousVariableNameGenerator,
                syntheticVarLengthSingleton
              )

            val nonInlinedQppSelections = addQppInnerTransitions()
            if (nonInlinedQppSelections.nonEmpty) {
              throw InternalException.internalError(
                this.getClass.getSimpleName,
                s"$nonInlinedQppSelections could not be inlined into NFA"
              )
            }

            // === 2.b) Unrolling for lower bound ===
            // If the lower bound is larger than 1, repeat the inner steps of the QPP (min - 1) times.
            for (_ <- 1L to (repetition.min - 1)) {
              val newTargetInnerState = builder.getLastState
              lastSourceInnerState = builder.addAndGetState(sourceInner, variablePredicateOnSourceInner)
              builder.addTransition(
                newTargetInnerState,
                NFA.NodeJuxtapositionTransition(lastSourceInnerState.id)
              )
              addQppInnerTransitions()
            }

            // 3. By unrolling, we have reached the first target inner state from which we can exit the QPP.
            val exitableTargetInnerState = builder.getLastState
            val furtherExitableTargetInnerStates = repetition.max match {
              case UpperBound.Unlimited =>
                builder.addTransition(
                  exitableTargetInnerState,
                  NFA.NodeJuxtapositionTransition(lastSourceInnerState.id)
                )
                Seq.empty
              case UpperBound.Limited(max) =>
                for (_ <- Math.max(repetition.min, 1) until max) yield {
                  val targetInnerState = builder.getLastState
                  val sourceInnerState = builder.addAndGetState(sourceInner, variablePredicateOnSourceInner)
                  builder.addTransition(
                    targetInnerState,
                    NFA.NodeJuxtapositionTransition(sourceInnerState.id)
                  )
                  addQppInnerTransitions()

                  builder.getLastState
                }
            }
            val exitableTargetInnerStates = exitableTargetInnerState +: furtherExitableTargetInnerStates

            // === 4. Add exit juxtapositions ===
            // Connect all exitableTargetInnerStates with the targetOuterState
            val targetBinding = if (fromLeft) rightBinding else leftBinding
            val targetOuter = targetBinding.outer
            val predicatesOnTargetOuter = getTopLevelPredicates(Set(targetOuter))
            val variablePredicateOnTargetOuter =
              toVariablePredicates(targetOuter, predicatesOnTargetOuter.to(ListSet))
            val targetOuterState = builder.addAndGetState(targetOuter, variablePredicateOnTargetOuter)

            exitableTargetInnerStates.foreach { targetInnerState =>
              builder.addTransition(
                targetInnerState,
                NFA.NodeJuxtapositionTransition(targetOuterState.id)
              )
            }

            // 5. For a repetition lower bound of 0, we need to add this shortcut around the QPP pattern
            if (repetition.min == 0) {
              builder.addTransition(
                sourceOuterState,
                NFA.NodeJuxtapositionTransition(targetOuterState.id)
              )
            }

            Selections.from(predicatesOnSourceInner ++ predicatesOnTargetOuter)
        }
        (builder, inlinedSelections ++ newlyInlinedSelections)
    }
    selectionsWithoutUniquenessPredicates -- inlinedSelections
  }

  private def toVariablePredicates(
    variable: LogicalVariable,
    predicates: ListSet[Expression]
  ): Option[VariablePredicate] = {
    Option.when(predicates.nonEmpty)(VariablePredicate(variable, Ands.create(predicates)))
  }
}
