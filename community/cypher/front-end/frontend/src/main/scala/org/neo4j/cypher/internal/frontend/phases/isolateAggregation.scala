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
package org.neo4j.cypher.internal.frontend.phases

import org.neo4j.cypher.internal.ast.AddedInRewriteGeneral
import org.neo4j.cypher.internal.ast.AliasedReturnItem
import org.neo4j.cypher.internal.ast.Clause
import org.neo4j.cypher.internal.ast.FreeProjection
import org.neo4j.cypher.internal.ast.FullSubqueryExpression
import org.neo4j.cypher.internal.ast.ProjectionClause
import org.neo4j.cypher.internal.ast.ReturnItem
import org.neo4j.cypher.internal.ast.ReturnItems
import org.neo4j.cypher.internal.ast.SingleQuery
import org.neo4j.cypher.internal.ast.UnaliasedReturnItem
import org.neo4j.cypher.internal.ast.With
import org.neo4j.cypher.internal.ast.semantics.scoping.StatementScope
import org.neo4j.cypher.internal.expressions.DesugaredMapProjection
import org.neo4j.cypher.internal.expressions.Expression
import org.neo4j.cypher.internal.expressions.FunctionInvocation
import org.neo4j.cypher.internal.expressions.IsAggregate
import org.neo4j.cypher.internal.expressions.IterablePredicateExpression
import org.neo4j.cypher.internal.expressions.ListComprehension
import org.neo4j.cypher.internal.expressions.LogicalVariable
import org.neo4j.cypher.internal.expressions.MapComprehension
import org.neo4j.cypher.internal.expressions.MapEntriesComprehension
import org.neo4j.cypher.internal.expressions.ReduceExpression
import org.neo4j.cypher.internal.expressions.Variable
import org.neo4j.cypher.internal.expressions.functions.DeterministicFunction.isInvocationDeterministic
import org.neo4j.cypher.internal.frontend.phases.factories.PlanPipelineTransformerConfig
import org.neo4j.cypher.internal.frontend.phases.factories.PlanPipelineTransformerFactory
import org.neo4j.cypher.internal.frontend.phases.parserTransformers.scoping.UpToDateScopes
import org.neo4j.cypher.internal.rewriting.conditions.AggregationsAreIsolated
import org.neo4j.cypher.internal.rewriting.conditions.HasAggregateButIsNotAggregate
import org.neo4j.cypher.internal.rewriting.conditions.SemanticInfoAvailable
import org.neo4j.cypher.internal.util.CancellationChecker
import org.neo4j.cypher.internal.util.Ref
import org.neo4j.cypher.internal.util.Rewriter
import org.neo4j.cypher.internal.util.RewriterStopper
import org.neo4j.cypher.internal.util.StepSequencer
import org.neo4j.cypher.internal.util.helpers.fixedPoint
import org.neo4j.cypher.internal.util.topDown

/**
 * This rewriter makes sure that aggregations are on their own in RETURN/WITH clauses, so
 * the planner can have an easy time
 *
 * Example:
 *
 * MATCH (n)
 * RETURN { name: n.name, count: count(*) }, n.foo
 *
 * This query has a RETURN clause where the single expression contains both the aggregate key and
 * the aggregation expression. To make the job easier on the planner, this rewrite will change the query to:
 *
 * MATCH (n)
 * WITH n.name AS x1, count(*) AS x2, n.foo AS x3
 * RETURN { name: x1, count: x2 }, x3
 */
case object isolateAggregation extends StatementRewriter with StepSequencer.Step with PlanPipelineTransformerFactory {

  override def instance(from: BaseState, context: BaseContext): Rewriter =
    topDown(rewriter(from)(context.cancellationChecker), cancellation = context.cancellationChecker)

  private def rewriter(from: BaseState)(cancellationChecker: CancellationChecker): Rewriter =
    Rewriter.lift {
      case q @ SingleQuery(clauses) =>
        val newClauses = clauses.flatMap(rewriteClause(from, cancellationChecker))
        q.copy(clauses = newClauses)(q.position)
    }

  private def rewriteClause(
    from: BaseState,
    cancellationChecker: CancellationChecker
  )(clause: Clause): Seq[Clause] =
    clause match {
      case projectionClause: ProjectionClause =>
        projectionItems(from, projectionClause, cancellationChecker) match {
          case Some(items) if items.aggregating.exists(e => !isDeterministic(e)) =>
            // A non-deterministic operand must run once per group after grouping aggregation.
            rewriteKeepingOperandsAbove(from, projectionClause, items, cancellationChecker)
          case Some(items) =>
            // Deterministic operands are functions of the grouping keys, so extraction keeps its plan shape.
            rewriteExtractingOperands(from, projectionClause, items, cancellationChecker)
          case None =>
            Seq(projectionClause)
        }

      case other => Seq(other)
    }

  private case class ProjectionItems(
    aggregating: Set[Expression],
    other: Seq[ReturnItem],
    constants: Set[String]
  )

  private def projectionItems(
    from: BaseState,
    clause: ProjectionClause,
    cancellationChecker: CancellationChecker
  ): Option[ProjectionItems] = {
    val all = clause.returnItems.items
    val (aggregatingItems, otherItems) =
      all.partition(r => HasAggregateButIsNotAggregate(r.expression)(cancellationChecker))
    Option.when(aggregatingItems.nonEmpty) {
      // A symbol imported by an importing WITH is a constant in every clause that sees it, so it
      // must not be published as a grouping item.
      val constants: Set[String] =
        from.scopeState().scopeOfOpt(clause) match {
          case Some(scope: StatementScope) => scope.incoming.constants.map(_.name)
          case _                           => Set.empty
        }
      ProjectionItems(aggregatingItems.map(_.expression).toSet, otherItems, constants)
    }
  }

  private def rewriteExtractingOperands(
    from: BaseState,
    clause: ProjectionClause,
    items: ProjectionItems,
    cancellationChecker: CancellationChecker
  ): Seq[Clause] = {
    val groupingClauseItems = items.other.toSet
    val extractedItems = extractedReturnItems(
      from,
      items.aggregating,
      e => dependsOnNonConstant(e, items.constants),
      cancellationChecker
    )
    val withReturnItems = extractedItems ++ groupingClauseItems
    buildClauses(
      clause,
      withReturnItems,
      substitutionFor(withReturnItems, items.constants, cancellationChecker)
    )
  }

  private def rewriteKeepingOperandsAbove(
    from: BaseState,
    clause: ProjectionClause,
    items: ProjectionItems,
    cancellationChecker: CancellationChecker
  ): Seq[Clause] = {
    // Variable items keep their own name so a correlated subquery can still import them.
    val groupingClauseItems = aliasVariablesToTheirOwnName(items.other)
    // AggregationChecker guarantees that every free variable of a candidate is a grouping key or a
    // constant, so only expressions containing an aggregate still need to be extracted.
    val extractedItems = extractedReturnItems(
      from,
      items.aggregating,
      _.containsAggregate,
      cancellationChecker
    )
    buildClauses(
      clause,
      extractedItems ++ groupingClauseItems,
      groupingThenExtractedSubstitution(extractedItems, groupingClauseItems, items.constants, cancellationChecker)
    )
  }

  private def buildClauses(
    clauseToRewrite: ProjectionClause,
    groupingClauseItems: Set[ReturnItem],
    replaceWithAliases: Expression => Expression
  ): Seq[Clause] = {
    val position = clauseToRewrite.position
    val groupingClause =
      With(ReturnItems(FreeProjection, groupingClauseItems.toSeq)(position), AddedInRewriteGeneral())(position)
    val projectingClause = clauseToRewrite.withReturnItems(
      rewriteReturnItems(clauseToRewrite.returnItems.items, replaceWithAliases)
    )
    Seq(groupingClause, projectingClause)
  }

  private def aliasVariablesToTheirOwnName(items: Seq[ReturnItem]): Set[ReturnItem] =
    items.map {
      case ri @ AliasedReturnItem(v: LogicalVariable, _) =>
        ri.copy(variable = v.copyId)(ri.position, ri.wasAutoAliased)
      case ri => ri
    }.toSet

  private def extractedReturnItems(
    from: BaseState,
    aggregatingExpressions: Set[Expression],
    shouldBeExtracted: Expression => Boolean,
    cancellationChecker: CancellationChecker
  ): Set[ReturnItem] =
    extractExpressionsToInclude(aggregatingExpressions, shouldBeExtracted)(cancellationChecker).map { e =>
      AliasedReturnItem(
        e,
        Variable(from.anonymousVariableNameGenerator.nextName)(e.position, Variable.isIsolatedDefault)
      )(e.position)
    }.toSet

  private def substitutionFor(
    items: Set[ReturnItem],
    scopeConstantNames: Set[String],
    cancellationChecker: CancellationChecker
  ): Expression => Expression = {
    val substitution = new AliasSubstitution(items, scopeConstantNames, cancellationChecker)
    e => substitution(e)
  }

  private def rewriteReturnItems(items: Seq[ReturnItem], rewrite: Expression => Expression): Seq[ReturnItem] =
    items.map {
      case ri @ AliasedReturnItem(expression, _) =>
        ri.copy(expression = rewrite(expression))(ri.position, AliasedReturnItem.wasAutoAliasedDefault)
      case _: UnaliasedReturnItem =>
        throw new IllegalStateException("Unaliased return items should have been normalized")
    }

  private def groupingThenExtractedSubstitution(
    extractedItems: Set[ReturnItem],
    groupingClauseItems: Set[ReturnItem],
    scopeConstantNames: Set[String],
    cancellationChecker: CancellationChecker
  ): Expression => Expression = {
    val groupingClauseSubstitution =
      substitutionFor(groupingClauseItems, scopeConstantNames, cancellationChecker)
    val extractedSubstitution =
      substitutionFor(extractedItems, scopeConstantNames, cancellationChecker)

    // Grouping substitution first: when a node matches both maps, the alias visible in the projecting clause wins.
    expression => extractedSubstitution(groupingClauseSubstitution(expression))
  }

  // A resolved function has no determinism flag, so it can only be assumed non-deterministic.
  private[phases] def isDeterministic(expression: Expression): Boolean =
    expression.folder.treeForall {
      case function: FunctionInvocation  => isInvocationDeterministic(function)
      case _: ResolvedFunctionInvocation => false
      case _                             => true
    }

  /**
   * Replaces the expressions the generated `WITH` provides by their aliases. Namespacer guarantees
   * unique variable names, so scopes can be entered safely. A full subquery is still a boundary:
   * it is a separate query with its own imports.
   */
  final private class AliasSubstitution(
    items: Set[ReturnItem],
    scopeConstantNames: Set[String],
    cancellationChecker: CancellationChecker
  ) {

    private val aliasedExpressionRefs: Map[Ref[Expression], LogicalVariable] =
      items.map(ri => Ref(ri.expression) -> ri.alias.get).toMap

    lazy val aliasedExpressions: Map[Expression, LogicalVariable] =
      items.map(ri => ri.expression -> ri.alias.get).toMap

    private def aliasFor(expression: Expression): Option[LogicalVariable] =
      aliasedExpressionRefs.get(Ref(expression)).orElse {
        // Don't rewrite constant expressions, unless they were explicitly aliased.
        Option.when(dependsOnNonConstant(expression, scopeConstantNames)) {
          aliasedExpressions.get(expression)
        }.flatten
      }

    // Stop before descent only when there is no alias to replace the subquery with.
    private val stop: RewriterStopper = {
      case expression: FullSubqueryExpression => aliasFor(expression).isEmpty
      case _                                  => false
    }

    private val rewriter: Rewriter = topDown.onRewriter(
      Rewriter.lift { case expression: Expression => aliasFor(expression).map(_.copyId).getOrElse(expression) },
      stopper = stop,
      cancellation = cancellationChecker
    )

    def apply(expression: Expression): Expression = rewriter(expression).asInstanceOf[Expression]
  }

  private def extractExpressionsToInclude(
    originalExpressions: Set[Expression],
    shouldBeExtracted: Expression => Boolean
  )(
    cancellationChecker: CancellationChecker
  ): Set[Expression] =
    fixedPoint(cancellationChecker) {
      (expressions: Set[Expression]) =>
        expressions.flatMap {
          case e if HasAggregateButIsNotAggregate(e)(cancellationChecker) =>
            e match {
              case e @ ReduceExpression(scope, init, coll) =>
                Seq(init, coll) ++ scope.expression.dependencies.diff(Set(e.accumulator) ++ Set(e.variable))

              case e @ ListComprehension(scope, expr) =>
                scope.extractExpression match {
                  case None => Seq(expr)
                  case Some(extract) =>
                    Seq(expr) ++ extract.dependencies.diff(Set(e.variable))
                }

              case DesugaredMapProjection(entity, items, _) =>
                items.map(_.exp) :+ entity

              case e @ MapComprehension(scope, expr) =>
                val boundVariables = Set(e.variable)
                Seq(expr) ++
                  scope.extractKeyExpression.dependencies.diff(boundVariables) ++
                  scope.extractValueExpression.dependencies.diff(boundVariables)

              case e @ MapEntriesComprehension(scope, expr) =>
                val boundVariables = Set(e.keyVariable, e.valueVariable)
                Seq(expr) ++
                  scope.extractKeyExpression.dependencies.diff(boundVariables) ++
                  scope.extractValueExpression.dependencies.diff(boundVariables)

              case e: IterablePredicateExpression =>
                val predicate: Expression =
                  e.innerPredicate.getOrElse(throw new IllegalStateException("Should never be empty"))
                // Weird way of doing it to make scalac happy
                Set(e.expression) ++ predicate.dependencies - e.variable

              case e => e.arguments
            }

          case e => Seq(e)
        }
    }(originalExpressions).filter(shouldBeExtracted)

  // Aggregates always need extraction; other expressions do unless they only depend on constants.
  private def dependsOnNonConstant(expr: Expression, scopeConstantNames: Set[String]): Boolean =
    IsAggregate(expr) ||
      (expr.dependencies.nonEmpty && !expr.dependencies.forall(v => scopeConstantNames.contains(v.name)))

  override def preConditions: Set[StepSequencer.Condition] = Set(
    // Otherwise it might rewrite ambiguous symbols incorrectly, e.g. when a grouping variable is shadowed in for-comprehension.
    Namespacer.completed,
    UpToDateScopes
  )

  override def postConditions: Set[StepSequencer.Condition] = Set(AggregationsAreIsolated)

  override def invalidatedConditions: Set[StepSequencer.Condition] = Set(
    // Can introduce new ambiguous variable names itself.
    Namespacer.completed,
    UpToDateScopes
  ) ++ SemanticInfoAvailable // Adds a WITH clause with no SemanticInfo

  override def getTransformer(planPipelineConfig: PlanPipelineTransformerConfig)
    : Transformer[BaseContext, BaseState, BaseState] = this

}
