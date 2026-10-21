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
import org.neo4j.cypher.internal.ast.Where
import org.neo4j.cypher.internal.compiler.phases.PlannerContext
import org.neo4j.cypher.internal.expressions.Ands
import org.neo4j.cypher.internal.expressions.DecimalDoubleLiteral
import org.neo4j.cypher.internal.expressions.Equals
import org.neo4j.cypher.internal.expressions.Expression
import org.neo4j.cypher.internal.expressions.False
import org.neo4j.cypher.internal.expressions.FunctionInvocation
import org.neo4j.cypher.internal.expressions.GreaterThan
import org.neo4j.cypher.internal.expressions.GreaterThanOrEqual
import org.neo4j.cypher.internal.expressions.In
import org.neo4j.cypher.internal.expressions.IsNotNull
import org.neo4j.cypher.internal.expressions.IsNull
import org.neo4j.cypher.internal.expressions.LessThan
import org.neo4j.cypher.internal.expressions.LessThanOrEqual
import org.neo4j.cypher.internal.expressions.ListLiteral
import org.neo4j.cypher.internal.expressions.LogicalVariable
import org.neo4j.cypher.internal.expressions.Not
import org.neo4j.cypher.internal.expressions.NotEquals
import org.neo4j.cypher.internal.expressions.Ors
import org.neo4j.cypher.internal.expressions.Property
import org.neo4j.cypher.internal.expressions.PropertyKeyName
import org.neo4j.cypher.internal.expressions.QuantifiedPath
import org.neo4j.cypher.internal.expressions.SignedDecimalIntegerLiteral
import org.neo4j.cypher.internal.expressions.StringLiteral
import org.neo4j.cypher.internal.expressions.True
import org.neo4j.cypher.internal.expressions.Variable
import org.neo4j.cypher.internal.frontend.phases.BaseState
import org.neo4j.cypher.internal.frontend.phases.ResolvedFunctionInvocation
import org.neo4j.cypher.internal.util.FunctionName
import org.neo4j.cypher.internal.util.InputPosition
import org.neo4j.cypher.internal.util.NonEmptyList
import org.neo4j.cypher.internal.util.Rewriter
import org.neo4j.cypher.internal.util.topDown
import org.neo4j.internal.kernel.api.security.PropertyRule
import org.neo4j.internal.kernel.api.security.PropertyRule.ComparisonOperator
import org.neo4j.internal.kernel.api.security.PropertyRule.NullOperator
import org.neo4j.internal.kernel.api.security.PropertyRule.NullPropertyRule
import org.neo4j.internal.kernel.api.security.PropertyRule.PropertyValueRule
import org.neo4j.token.api.TokenConstants
import org.neo4j.values.AnyValue
import org.neo4j.values.storable.ArrayValue
import org.neo4j.values.storable.BooleanValue
import org.neo4j.values.storable.DateTimeValue
import org.neo4j.values.storable.DateValue
import org.neo4j.values.storable.DurationValue
import org.neo4j.values.storable.FloatingPointValue
import org.neo4j.values.storable.IntegralValue
import org.neo4j.values.storable.LocalDateTimeValue
import org.neo4j.values.storable.LocalTimeValue
import org.neo4j.values.storable.PointValue
import org.neo4j.values.storable.TextValue
import org.neo4j.values.storable.TimeValue
import org.neo4j.values.storable.Value

import scala.util.Try

/**
 * This context contains the things specific to node labels and relationship types.
 * This allows us to reuse the code for adding all security predicates for nodes and relationship.
 */
case class SapContext(
  forNodes: Boolean,
  allowedToTraverseRBAC: Iterable[String],
  deniedToTraverseRBAC: Iterable[String],
  allowedToTraversePBAC: Map[Int, Set[PropertyRule]],
  deniedToTraversePBAC: Map[Int, Set[PropertyRule]],
  getVariables: Match => Seq[LogicalVariable],
  labelsOnVariable: (v: Expression, maybeWhereExpression: Option[Expression]) => Seq[String] =
    (v: Expression, clauseWhere: Option[Expression]) => Seq.empty,
  getInnerQppVariables: QuantifiedPath => Seq[LogicalVariable],
  constructLabelOrTypePred: (Expression, String) => Expression,
  labelOrRelTypeIdToName: Int => String,
  allNodesOrRelationshipsAreGrantedMaybeSomeDenied: Boolean,
  allNodesOrRelationshipsAreDenied: Boolean,
  isReadableNodeOrRelProperty: Int => Boolean,
  plannerContext: PlannerContext
) {}

object SecurityPredicateInserterHelper {
  private val p = InputPosition.NONE

  // <fn>('<prettyPrint>'), e.g. date('2024-08-23'); None if the value can't be rendered
  //
  // This phase runs after the frontend's function resolution (ResolveCallables), which is the only place
  // that normally turns a FunctionInvocation for a built-in function like `date` into a ResolvedFunctionInvocation.
  // A plain FunctionInvocation constructed here would never go through that step and would be treated as
  // UnresolvedFunction at runtime, so we resolve it ourselves using the same PlanContext-backed signature lookup.
  private def temporalCall(fn: String, value: Value, context: PlannerContext): Option[Expression] =
    Try(value.prettyPrint()).toOption.map { iso =>
      val unresolved = FunctionInvocation(FunctionName(fn)(p), StringLiteral(iso)(p))(p)
      ResolvedFunctionInvocation.fromUnresolved(context.planContext.functionSignature)(unresolved)
    }

  // storable Value -> literal expression; None for types with no simple literal
  private def valueToLiteral(value: AnyValue, context: PlannerContext): Option[Expression] = value match {
    // Literal values
    case i: IntegralValue => Some(SignedDecimalIntegerLiteral(i.longValue().toString)(p))
    case f: FloatingPointValue =>
      val d = f.doubleValue()
      if (d.isNaN || d.isInfinite) None else Some(DecimalDoubleLiteral(d.toString)(p))
    case s: TextValue    => Some(StringLiteral(s.stringValue())(p))
    case b: BooleanValue => Some(if (b.booleanValue()) True()(p) else False()(p))
    // Temporal values
    case d: DateValue           => temporalCall("date", d, context)
    case t: LocalTimeValue      => temporalCall("localtime", t, context)
    case t: TimeValue           => temporalCall("time", t, context)
    case dt: LocalDateTimeValue => temporalCall("localdatetime", dt, context)
    case dt: DateTimeValue      => temporalCall("datetime", dt, context)
    case dur: DurationValue     => temporalCall("duration", dur, context)
    // Spatial values (not yet supported)
    case pt: PointValue => None
    // Array values
    case arr: ArrayValue =>
      val elems = (0L until arr.actualSize()).map(i =>
        arr.value(i) match {
          case v: Value => valueToLiteral(v, context)
          case _        => None
        }
      )
      if (elems.forall(_.isDefined)) Some(ListLiteral(elems.flatten)(p)) else None

    case _ => None // NaN/Inf -> fall back to kernel security checks
  }

  private def comparison(op: ComparisonOperator, lhs: Expression, rhs: Expression): Option[Expression] = op match {
    case ComparisonOperator.EQUAL                 => Some(Equals(lhs, rhs)(p))
    case ComparisonOperator.NOT_EQUAL             => Some(NotEquals(lhs, rhs)(p))
    case ComparisonOperator.GREATER_THAN          => Some(GreaterThan(lhs, rhs)(p))
    case ComparisonOperator.GREATER_THAN_OR_EQUAL => Some(GreaterThanOrEqual(lhs, rhs)(p))
    case ComparisonOperator.LESS_THAN             => Some(LessThan(lhs, rhs)(p))
    case ComparisonOperator.LESS_THAN_OR_EQUAL    => Some(LessThanOrEqual(lhs, rhs)(p))
    case ComparisonOperator.IN                    => Some(In(lhs, rhs)(p))
    case ComparisonOperator.NOT_IN                => Some(Not(In(lhs, rhs)(p))(p))
    case _                                        => None
  }

  private def propertyRuleToExpression(
    rule: PropertyRule,
    context: PlannerContext,
    v: Expression
  ): Option[Expression] = {
    val prop = Property(v, PropertyKeyName(context.planContext.getPropertyKeyName(rule.property()))(p))(p)
    rule match {
      case r: PropertyValueRule =>
        valueToLiteral(r.value(), context).flatMap(lit => comparison(r.operator(), prop, lit))
      case r: NullPropertyRule => r.operator() match {
          case NullOperator.IS_NULL     => Some(IsNull(prop)(p))
          case NullOperator.IS_NOT_NULL => Some(IsNotNull(prop)(p))
        }
    }
  }

  def propertyRuleExpressible(rule: PropertyRule, context: PlannerContext): Boolean = {
    propertyRuleToExpression(rule, context, Variable("dummy", InputPosition.NONE)).nonEmpty
  }
}

case class SecurityPredicateInserterHelper(sc: SapContext) {
  private val p = InputPosition.NONE

  private def constructLabelOrTypeExpression(v: Expression, labelOrRelTypeId: Int): Expression = {
    if (labelOrRelTypeId == TokenConstants.NO_TOKEN) {
      // PBAC rule without a label
      True()(p)
    } else {
      val labelOrRelTypeName = sc.labelOrRelTypeIdToName(labelOrRelTypeId)
      sc.constructLabelOrTypePred(v, labelOrRelTypeName)
    }
  }

  private def getGrantedPbacSecurityExpression(
    v: Expression,
    labelOrRelTypeId: Int,
    propRules: Set[PropertyRule]
  ) = {
    val hasLabelOrTypeExpr = constructLabelOrTypeExpression(v, labelOrRelTypeId)

    val propertyRuleExpressions =
      propRules.map(propRule => {
        SecurityPredicateInserterHelper.propertyRuleToExpression(propRule, sc.plannerContext, v) match {
          case Some(propRuleExpr) if sc.isReadableNodeOrRelProperty(propRule.property()) =>
            Ands(Seq(propRuleExpr, hasLabelOrTypeExpr))(p)
          case _ =>
            // The PropertyRule cannot (yet) be translated into a Cypher Expression
            // OR
            // The user is not allowed to read the property that is used in the PBAC rule.
            // When we include that property predicate as a predicate in the AST, then that
            // will always be evaluated as NULL, leading to wrong results.
            // Instead, we do not add it and rely on the security checks at the kernel level
            // to filter out result that the user is not allowed to see.
            hasLabelOrTypeExpr
        }
      }).toSeq
    propertyRuleExpressions
  }

  private def getDeniedPbacSecurityExpression(
    v: Expression,
    labelOrRelTypeId: Int,
    propRules: Set[PropertyRule]
  ): Seq[Expression] = {
    val hasLabelOrTypeExpr = constructLabelOrTypeExpression(v, labelOrRelTypeId)

    propRules.map(propRule => {
      SecurityPredicateInserterHelper.propertyRuleToExpression(propRule, sc.plannerContext, v) match {
        case Some(propRuleExpr) if sc.isReadableNodeOrRelProperty(propRule.property()) =>
          propRule match {
            case _: NullPropertyRule => Not(Ands(Seq(propRuleExpr, hasLabelOrTypeExpr))(p))(p)
            case _: PropertyValueRule =>
              Ors(Seq(
                // When the property expression of a DENY PBAC PropertyValueRule evaluates to NULL, then it does not apply,
                // so that should not deny access.
                IsNull(propRuleExpr)(p),
                Not(Ands(Seq(propRuleExpr, hasLabelOrTypeExpr))(p))(p)
              ))(p)
          }
        case _ =>
          // The PropertyRule cannot (yet) be translated into a Cypher Expression
          // OR
          // The user is not allowed to read the property that is used in the PBAC rule.
          // When we include that property predicate as a predicate in the AST, then that
          // will always be evaluated as NULL, leading to wrong results.
          // Instead, we do not add it and rely on the security checks at the kernel level
          // to filter out result that the user is not allowed to see.
          True()(p)
      }
    }).toSeq
  }

  /**
   *
   * Variable `v` must satisfy at least one of the granted PBAC or RBAC rules.
   * This function translates the granted RBAC and PBAC rules into a list of expressions, 
   * given a variable from the query, such that at least one of these expressions must be true.
   *
   * Note: `Some(emptyList)` means that none of the expressions can be satisfied and 
   *                         is used when all nodes or relationships are denied
   *       `None` means that no security predicates needs to be added and 
   *              is be used when all nodes or relationships are granted by default (some labels 
   *              and types can be overridden through deny rules)
   *
   * @param v node or relationship variable from the query, for which security predicates need to be added
   * @return None when no security predicates need to be added (all nodes/relationships are granted by default);
   *         Some(list of Cypher Expressions over v) indicating that at least one of the expression in the list must be true;
   */
  private def getMaybeSecurityPredicatesForGrantedRbacAndPbacRulesForVariable(
    v: Expression,
    labelsOnVariable: Seq[String]
  )
    : Option[Seq[Expression]] = {
    if (sc.allNodesOrRelationshipsAreDenied) {
      // Nothing is allowed
      Some(Seq.empty)
    } else if (sc.allNodesOrRelationshipsAreGrantedMaybeSomeDenied) {
      // Everything is granted (maybe some things are explicitly denied, but that will be handled by
      // the security predicates that will be created for the denied RBAC and PBAC rules).
      None
    } else {
      val grantedPbacExpressions = sc.allowedToTraversePBAC.flatMap {
        (labelOrRelTypeId, propRules) => getGrantedPbacSecurityExpression(v, labelOrRelTypeId, propRules)
      }

      if (sc.allowedToTraverseRBAC.toSeq.intersect(labelsOnVariable).nonEmpty) {
        // One of the granted labels/types by a RBAC rule is already specified on the variable in the query.
        // This means that there is no need to add the disjunction of predicates obtained from the granted permissions
        None
      } else {
        Some(grantedPbacExpressions.toSeq ++
          sc.allowedToTraverseRBAC.map(labelOrRelType => sc.constructLabelOrTypePred(v, labelOrRelType)).toSeq)
      }
    }
  }

  /**
   *
   * Variable `v` should not satisfy any of the denied RBAC or PBAC rules.
   * This function translates the RBAC and PBAC rules into a list of expressions, given a variable from the query,
   * such that all of them should be true.
   * For example, DENY n:A and DENY n:B is translated the list of expression [NOT n:A, NOT n:B].
   *
   * @param v node or relationship variable from the query, for which security predicates need to be added
   * @return list of Cypher Expressions over `v` indicating all the Expressions in the list must be true;
   */
  private def getSecurityPredicatesFromDeniedRbacAndPbacRulesForVariable(v: Expression): Seq[Expression] = {
    val deniedPbacExpressions = sc.deniedToTraversePBAC.flatMap {
      (labelOrRelTypeId, propRules) => getDeniedPbacSecurityExpression(v, labelOrRelTypeId, propRules)
    }
    deniedPbacExpressions.toSeq ++
      sc.deniedToTraverseRBAC.map(labelOrRelType => Not(sc.constructLabelOrTypePred(v, labelOrRelType))(p)).toSeq
  }

  private def getMaybeSecurityPredicateExpressionForVariable(
    v: Expression,
    maybeWhereExpression: Option[Expression]
  ): Option[Expression] = {
    val labelsOnVariable = if (sc.forNodes) sc.labelsOnVariable(v, maybeWhereExpression) else Seq.empty
    val grantedSecurityPredicates = getMaybeSecurityPredicatesForGrantedRbacAndPbacRulesForVariable(v, labelsOnVariable)

    val (grantedSecurityPredicatesExpression, nothingGrantedOrEverythingDenied) = grantedSecurityPredicates match {
      // Everything was granted
      case None => (None, false)
      // No traversal was granted or everything was denied
      case Some(Seq()) => (Some(False()(p)), true)
      // No need to wrap a single element in an 'Ors'
      case Some(Seq(singleElement)) => (Some(singleElement), false)
      // Wrap all granted expressions in an 'Ors'
      case Some(multipleElements) => (Some(Ors(multipleElements)(p)), false)
    }

    val deniedSecurityPredicates =
      if (nothingGrantedOrEverythingDenied) {
        // This is just a shortcut to not create the security predicates for the deny rules
        // grantedSecurityPredicatesExpression already contains the predicate 'False'
        Set()
      } else
        getSecurityPredicatesFromDeniedRbacAndPbacRulesForVariable(v)

    val securityPredicates = grantedSecurityPredicatesExpression.toSeq ++ deniedSecurityPredicates

    securityPredicates match {
      // Everything was granted and nothing was denied
      case Seq() => None
      // No need to wrap a single element in an 'Ands'
      case Seq(singleElement) => Some(singleElement)
      // Wrap all expressions in an 'Ands'
      case multipleElements => Some(Ands(multipleElements)(p))
    }
  }

  def addSecurityPredicatesForVariablesRewriter(from: BaseState): BaseState = {
    def securityPredicatesFor(variables: Seq[Expression], maybeWhereExpression: Option[Expression]): Seq[Expression] =
      variables.flatMap(variable => getMaybeSecurityPredicateExpressionForVariable(variable, maybeWhereExpression))

    def combinePredicates(
      securityPredicates: NonEmptyList[Expression],
      originalPredicates: Option[Expression]
    ): Expression = {
      originalPredicates match {
        case Some(w) => Ands(securityPredicates :+ w)(p)
        case None =>
          securityPredicates match {
            case NonEmptyList(singleValue) => singleValue
            case multipleValues            => Ands(multipleValues)(p)
          }
      }
    }

    val fromWithSecurityPredicates = from.statement().endoRewrite(
      topDown(Rewriter.lift {
        case clause: Match =>
          // The QPP's own inner variables are handled below, scoped to the QuantifiedPath itself
          val qppOwnedVariables = clause.pattern.folder.treeCollect {
            case qpp: QuantifiedPath => qpp.part.allVariables ++ qpp.variableGroupings.map(_.group)
          }.flatten.toSet

          // All variables that are not part of a variable-length pattern (QPP or var-length relationship) still need
          // their own security predicates.
          val variablesOutsideOfVarLengthPatterns =
            (sc.getVariables(clause).toSet -- qppOwnedVariables).toSeq
          val securityPredicatesFixedLengthPatterns =
            securityPredicatesFor(variablesOutsideOfVarLengthPatterns, clause.where.map(_.expression))

          if (securityPredicatesFixedLengthPatterns.nonEmpty) {
            val newWhere = combinePredicates(
              NonEmptyList.from(securityPredicatesFixedLengthPatterns),
              clause.where.map(_.expression)
            )
            Match(
              clause.optional,
              clause.matchMode,
              clause.pattern,
              clause.hints,
              Some(Where(newWhere)(p)),
              clause.search
            )(p)
          } else {
            clause
          }
        case qpp: QuantifiedPath =>
          val securityPredicates = securityPredicatesFor(sc.getInnerQppVariables(qpp), qpp.optionalWhereExpression)
          if (securityPredicates.nonEmpty) {
            val newWhere = combinePredicates(NonEmptyList.from(securityPredicates), qpp.optionalWhereExpression)
            qpp.copy(optionalWhereExpression = Some(newWhere))(qpp.position)
          } else {
            qpp
          }
      })
    )
    from.withStatement(fromWithSecurityPredicates)
  }
}
