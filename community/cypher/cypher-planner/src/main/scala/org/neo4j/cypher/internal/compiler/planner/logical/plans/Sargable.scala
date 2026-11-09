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
package org.neo4j.cypher.internal.compiler.planner.logical.plans

import org.neo4j.cypher.internal.ast.ChronologicalComparison
import org.neo4j.cypher.internal.ast.IsAfter
import org.neo4j.cypher.internal.ast.IsBefore
import org.neo4j.cypher.internal.ast.IsNormalized
import org.neo4j.cypher.internal.ast.IsSameInstant
import org.neo4j.cypher.internal.ast.IsTyped
import org.neo4j.cypher.internal.ast.semantics.SemanticTable
import org.neo4j.cypher.internal.compiler.planner.logical.plans.AsValueRangeSeekable.AsVariableProperty
import org.neo4j.cypher.internal.expressions.AndedPropertyInequalities
import org.neo4j.cypher.internal.expressions.BinaryOperatorExpression
import org.neo4j.cypher.internal.expressions.CachedProperty
import org.neo4j.cypher.internal.expressions.Contains
import org.neo4j.cypher.internal.expressions.EndsWith
import org.neo4j.cypher.internal.expressions.Equals
import org.neo4j.cypher.internal.expressions.Expression
import org.neo4j.cypher.internal.expressions.FunctionInvocation
import org.neo4j.cypher.internal.expressions.GreaterThan
import org.neo4j.cypher.internal.expressions.GreaterThanOrEqual
import org.neo4j.cypher.internal.expressions.In
import org.neo4j.cypher.internal.expressions.InequalityExpression
import org.neo4j.cypher.internal.expressions.IsNotNull
import org.neo4j.cypher.internal.expressions.LessThan
import org.neo4j.cypher.internal.expressions.LessThanOrEqual
import org.neo4j.cypher.internal.expressions.ListLiteral
import org.neo4j.cypher.internal.expressions.LogicalProperty
import org.neo4j.cypher.internal.expressions.LogicalVariable
import org.neo4j.cypher.internal.expressions.Not
import org.neo4j.cypher.internal.expressions.Parameter
import org.neo4j.cypher.internal.expressions.PartialPredicate
import org.neo4j.cypher.internal.expressions.Property
import org.neo4j.cypher.internal.expressions.PropertyKeyName
import org.neo4j.cypher.internal.expressions.RegexMatch
import org.neo4j.cypher.internal.expressions.StartsWith
import org.neo4j.cypher.internal.expressions.StringLiteral
import org.neo4j.cypher.internal.expressions.TemporalInstantBound
import org.neo4j.cypher.internal.expressions.TemporalInstantBound.Lower
import org.neo4j.cypher.internal.expressions.TemporalInstantBound.Upper
import org.neo4j.cypher.internal.expressions.Variable
import org.neo4j.cypher.internal.expressions.functions
import org.neo4j.cypher.internal.logical.plans.ExclusiveBound
import org.neo4j.cypher.internal.logical.plans.InclusiveBound
import org.neo4j.cypher.internal.logical.plans.InequalitySeekRange
import org.neo4j.cypher.internal.logical.plans.InequalitySeekRangeWrapper
import org.neo4j.cypher.internal.logical.plans.ManySeekableArgs
import org.neo4j.cypher.internal.logical.plans.PointBoundingBoxRange
import org.neo4j.cypher.internal.logical.plans.PointBoundingBoxSeekRangeWrapper
import org.neo4j.cypher.internal.logical.plans.PointDistanceRange
import org.neo4j.cypher.internal.logical.plans.PointDistanceSeekRangeWrapper
import org.neo4j.cypher.internal.logical.plans.PrefixRange
import org.neo4j.cypher.internal.logical.plans.PrefixSeekRangeWrapper
import org.neo4j.cypher.internal.logical.plans.QueryExpression
import org.neo4j.cypher.internal.logical.plans.RangeQueryExpression
import org.neo4j.cypher.internal.logical.plans.SeekRange
import org.neo4j.cypher.internal.logical.plans.SeekableArgs
import org.neo4j.cypher.internal.logical.plans.SingleSeekableArg
import org.neo4j.cypher.internal.util.BucketSize
import org.neo4j.cypher.internal.util.ExactSize
import org.neo4j.cypher.internal.util.FunctionName
import org.neo4j.cypher.internal.util.Last
import org.neo4j.cypher.internal.util.Namespace
import org.neo4j.cypher.internal.util.NonEmptyList
import org.neo4j.cypher.internal.util.NonEmptyList.IterableConverter
import org.neo4j.cypher.internal.util.symbols.CTAny
import org.neo4j.cypher.internal.util.symbols.CTPoint
import org.neo4j.cypher.internal.util.symbols.CTString
import org.neo4j.cypher.internal.util.symbols.CypherType
import org.neo4j.cypher.internal.util.symbols.ListType
import org.neo4j.cypher.internal.util.symbols.PointType
import org.neo4j.cypher.internal.util.symbols.StringType
import org.neo4j.cypher.internal.util.symbols.TypeSpec

object WithSeekableArgs {

  def unapply(v: Any): Option[(Expression, SeekableArgs)] = v match {
    case In(lhs, rhs)     => Some(lhs -> ManySeekableArgs(rhs))
    case Equals(lhs, rhs) => Some(lhs -> SingleSeekableArg(rhs))
    case _                => None
  }
}

object AsIdSeekable {

  def unapply(v: Any): Option[IdSeekable] = v match {
    case WithSeekableArgs(func @ FunctionInvocation(_, _, IndexedSeq(ident: LogicalVariable), _, _, _, _), rhs)
      if func.function == functions.Id && !rhs.dependencies(ident) =>
      Some(IdSeekable(func, ident, rhs))
    case _ =>
      None
  }
}

object AsElementIdSeekable {

  def unapply(v: Any): Option[IdSeekable] = v match {
    case WithSeekableArgs(func @ FunctionInvocation(_, _, IndexedSeq(ident: LogicalVariable), _, _, _, _), rhs)
      if func.function == functions.ElementId && !rhs.dependencies(ident) =>
      Some(IdSeekable(func, ident, rhs))
    case _ =>
      None
  }
}

object AsPropertySeekable {

  def unapply(v: Any): Option[PropertySeekable] = v match {
    case WithSeekableArgs(prop @ Property(ident: LogicalVariable, _), rhs) if !rhs.dependencies(ident) =>
      Some(PropertySeekable(prop, ident, rhs))
    case WithSeekableArgs(prop @ CachedProperty(_, ident: LogicalVariable, _, _, _, _), rhs)
      if !rhs.dependencies(ident) =>
      Some(PropertySeekable(prop, ident, rhs))
    case _ =>
      None
  }
}

object AsExplicitlyPropertyScannable {

  def unapply(v: Any): Option[ExplicitlyPropertyScannable] = v match {
    case expr @ IsNotNull(property @ Property(ident: LogicalVariable, _)) =>
      Some(ExplicitlyPropertyScannable(expr, ident, property))
    case expr @ IsNotNull(property @ CachedProperty(_, ident: LogicalVariable, _, _, _, _)) =>
      Some(ExplicitlyPropertyScannable(expr, ident, property))

    case _ =>
      None
  }
}

object AsPropertyScannable {

  def unapply(v: Any): Option[NonEmptyList[Scannable[Expression]]] = v match {
    case AsExplicitlyPropertyScannable(scannable) =>
      Some(NonEmptyList.singleton(scannable))

    case AsBoundingBoxSeekable(seekable) =>
      partialPropertyPredicate(seekable.expr, seekable.property, cypherType = CTPoint).map(NonEmptyList(_))

    case PropertyScannablesFromDistanceComparison(scannables) =>
      scannables.iterator.flatMap(scannableProperty =>
        partialPropertyPredicate(
          scannableProperty.partialSolvedExpression,
          scannableProperty.property,
          scannableProperty.cypherType
        )
      ).toSeq.toNonEmptyListOption

    case expr: Equals =>
      partialPropertySymmetricalBinaryPredicate(expr, expr)

    case expr @ In(lhs, rhs) =>
      // Because `NOT NULL IN []` is `TRUE`, then null property values can only be safely
      // excluded when the rhs of IN is known to be a non-empty list
      partialPropertyPredicate(expr, lhs, safelyScannableWhenNegated = isKnownNonEmptyList(rhs))
        .map(NonEmptyList(_))

    case expr: InequalityExpression =>
      partialPropertySymmetricalBinaryPredicate(expr, expr)

    case outerExpr @ AndedPropertyInequalities(_, _, NonEmptyList(expr: InequalityExpression)) =>
      partialPropertySymmetricalBinaryPredicate(outerExpr, expr)

    case startsWith: StartsWith =>
      partialPropertySymmetricalBinaryPredicate(startsWith, startsWith, cypherType = CTString)

    case contains: Contains =>
      partialPropertySymmetricalBinaryPredicate(contains, contains, cypherType = CTString)

    case endsWith: EndsWith =>
      partialPropertySymmetricalBinaryPredicate(endsWith, endsWith, cypherType = CTString)

    case regex: RegexMatch =>
      partialPropertySymmetricalBinaryPredicate(regex, regex, cypherType = CTString)

    case isTyped @ IsTyped(lhs, cypherType) if !cypherType.isNullable =>
      partialPropertyPredicate(isTyped, lhs, cypherType = cypherType, safelyScannableWhenNegated = false)
        .map(NonEmptyList(_))

    case isNormalized: IsNormalized =>
      partialPropertyPredicate(isNormalized, isNormalized.lhs, cypherType = CTString).map(NonEmptyList(_))

    case comparison: ChronologicalComparison =>
      partialPropertySymmetricalBinaryPredicate(comparison, comparison)

    case not @ Not(AsPropertyScannable(scannables)) =>
      scannables.iterator.flatMap {
        case ips: ImplicitlyPropertyScannable[Expression] if !ips.safelyScannableWhenNegated =>
          None
        case scannable =>
          partialPropertyPredicate(not, scannable.property, cypherType = scannable.cypherType)
      }.toSeq.toNonEmptyListOption

    case _ =>
      None
  }

  private def isKnownNonEmptyList(expr: Expression): Boolean = expr match {
    case Parameter(_, ListType(_, _), sizeHint: BucketSize) if sizeHint != ExactSize(0) => true
    case ListLiteral(expressions) if expressions.nonEmpty                               => true
    case _                                                                              => false
  }

  private def partialPropertyPredicate[P <: Expression](
    predicate: P,
    predicateArgumentExpr: Expression,
    cypherType: CypherType = CTAny,
    safelyScannableWhenNegated: Boolean = true
  ): Option[ImplicitlyPropertyScannable[IsNotNull]] = {
    predicateArgumentExpr match {
      case property @ Property(ident: LogicalVariable, _) =>
        PartialPredicate.ifNotEqual(
          IsNotNull(property)(predicate.position),
          predicate
        ).map(
          ImplicitlyPropertyScannable(
            _,
            ident,
            property,
            solvesPredicate = false,
            cypherType = cypherType,
            safelyScannableWhenNegated = safelyScannableWhenNegated
          )
        )

      case _ =>
        None
    }
  }

  private def partialPropertySymmetricalBinaryPredicate[P <: Expression](
    predicate: P,
    predicateArgumentExpr: BinaryOperatorExpression,
    cypherType: CypherType = CTAny,
    safelyScannableWhenNegated: Boolean = true
  ): Option[NonEmptyList[ImplicitlyPropertyScannable[IsNotNull]]] = {
    (partialPropertyPredicate(predicate, predicateArgumentExpr.lhs, cypherType, safelyScannableWhenNegated) ++
      partialPropertyPredicate(predicate, predicateArgumentExpr.rhs, cypherType, safelyScannableWhenNegated))
      .toNonEmptyListOption
  }
}

object AsStringRangeSeekable {

  def unapply(v: Any): Option[PrefixRangeSeekable] = v match {
    case startsWith @ StartsWith(prop @ Property(ident: LogicalVariable, _), lit @ StringLiteral(prefix))
      if prefix.nonEmpty =>
      Some(PrefixRangeSeekable(PrefixRange(lit), startsWith, ident, prop))
    case startsWith @ StartsWith(prop @ Property(ident: LogicalVariable, _), rhs) =>
      Some(PrefixRangeSeekable(PrefixRange(rhs), startsWith, ident, prop))
    case _ =>
      None
  }
}

object AsValueRangeSeekable {

  object AsVariableProperty {

    def unapply(v: Any): Option[(LogicalVariable, LogicalProperty)] = v match {
      case property @ Property(v: LogicalVariable, _) => Some(v -> property)
      case cachedProperty: CachedProperty             => Some(cachedProperty.entityVariable -> cachedProperty)
      case _                                          => None
    }
  }

  def unapply(v: Any): Option[NonEmptyList[InequalityRangeSeekable]] = v match {
    // Wrapper over n.prop < <= > >= expr
    // We will unwrap this to support range seeks on both properties in the case that `expr` is a property access too.
    case AndedPropertyInequalities(_, _, NonEmptyList(inequality)) =>
      inequality match {
        case AsValueRangeSeekable(seekables) => Some(seekables)
        case _                               => None
      }
    // A range specified by two inequality predicates (using the same variable and property): n.prop > 5 AND n.prop <= 12
    case inequalities: AndedPropertyInequalities =>
      Some(NonEmptyList.singleton(InequalityRangeSeekable(inequalities.variable, inequalities.property, inequalities)))
    // A single inequality predicate: n.prop < <= > >= expr
    // `expr` might be a property too. In that case we return two possible value range seekables.
    case inequality: InequalityExpression => inequalityRangeSeekables(inequality)
    case _                                => None
  }

  /**
   * @param inequality A single inequality expression like: n.prop (< | <= | > | >= ) expr
   * @return Possible range seeks over properties on the lhs and rhs of the inequality expression
   */
  private def inequalityRangeSeekables(inequality: InequalityExpression)
    : Option[NonEmptyList[InequalityRangeSeekable]] = {
    Vector(
      rangeSeekableOverLhsProperty(inequality),
      rangeSeekableOverLhsProperty(inequality.swapped)
    ).flatten.toNonEmptyListOption
  }

  /**
   * @param inequality A single inequality expression like: n.prop (< | <= | > | >= ) expr
   * @return Possible range seek only over properties on the lhs of the inequality expression
   */
  private def rangeSeekableOverLhsProperty(inequality: InequalityExpression): Option[InequalityRangeSeekable] = {
    inequality.lhs match {
      case AsVariableProperty(variable, property) =>
        Some(
          InequalityRangeSeekable(variable, property, AndedPropertyInequalities(variable, property, Last(inequality)))
        )
      case _ => None
    }
  }
}

case class ChronologicalRangeSeekable(
  seekable: InequalityRangeSeekable,
  bound: Expression,
  sameInstant: Boolean
)

object AsChronologicalRangeSeekable {

  def unapply(v: Any): Option[NonEmptyList[ChronologicalRangeSeekable]] = v match {
    case IsBefore(lhs, rhs) =>
      Vector(
        seekableOverProperty(lhs, rhs, Lower, (property, bound) => LessThan(property, bound)(property.position)),
        seekableOverProperty(
          rhs,
          lhs,
          Upper,
          (property, bound) => GreaterThan(property, bound)(property.position)
        )
      ).flatten.toNonEmptyListOption
    case IsAfter(lhs, rhs) =>
      Vector(
        seekableOverProperty(
          lhs,
          rhs,
          Upper,
          (property, bound) => GreaterThan(property, bound)(property.position)
        ),
        seekableOverProperty(rhs, lhs, Lower, (property, bound) => LessThan(property, bound)(property.position))
      ).flatten.toNonEmptyListOption
    case Not(IsBefore(lhs, rhs)) =>
      Vector(
        seekableOverProperty(
          lhs,
          rhs,
          Lower,
          (property, bound) => GreaterThanOrEqual(property, bound)(property.position)
        ),
        seekableOverProperty(
          rhs,
          lhs,
          Upper,
          (property, bound) => LessThanOrEqual(property, bound)(property.position)
        )
      ).flatten.toNonEmptyListOption
    case Not(IsAfter(lhs, rhs)) =>
      Vector(
        seekableOverProperty(
          lhs,
          rhs,
          Upper,
          (property, bound) => LessThanOrEqual(property, bound)(property.position)
        ),
        seekableOverProperty(
          rhs,
          lhs,
          Lower,
          (property, bound) => GreaterThanOrEqual(property, bound)(property.position)
        )
      ).flatten.toNonEmptyListOption
    case IsSameInstant(lhs, rhs) =>
      Vector(sameInstantSeekable(lhs, rhs), sameInstantSeekable(rhs, lhs)).flatten.toNonEmptyListOption
    case _ => None
  }

  private def seekableOverProperty(
    candidate: Expression,
    bound: Expression,
    edge: TemporalInstantBound.Edge,
    inequality: (LogicalProperty, Expression) => InequalityExpression
  ): Option[ChronologicalRangeSeekable] =
    seekableProperty(candidate, bound).map { case (variable, property) =>
      val instantBound = TemporalInstantBound(bound, edge)(bound.position)
      val rangeBound = inequality(property, instantBound)
      ChronologicalRangeSeekable(
        InequalityRangeSeekable(
          variable,
          property,
          AndedPropertyInequalities(variable, property, Last(rangeBound))
        ),
        bound,
        sameInstant = false
      )
    }

  private def sameInstantSeekable(
    candidate: Expression,
    bound: Expression
  ): Option[ChronologicalRangeSeekable] =
    seekableProperty(candidate, bound).map { case (variable, property) =>
      val lower = GreaterThanOrEqual(property, TemporalInstantBound(bound, Lower)(bound.position))(property.position)
      val upper = LessThanOrEqual(property, TemporalInstantBound(bound, Upper)(bound.position))(property.position)
      ChronologicalRangeSeekable(
        InequalityRangeSeekable(
          variable,
          property,
          AndedPropertyInequalities(variable, property, NonEmptyList(lower, upper))
        ),
        bound,
        sameInstant = true
      )
    }

  private def seekableProperty(
    candidate: Expression,
    bound: Expression
  ): Option[(LogicalVariable, LogicalProperty)] =
    candidate match {
      case AsVariableProperty(variable, property) if boundIsIndependent(variable, bound) => Some(variable -> property)
      case _                                                                             => None
    }

  // Determinism is checked by the provider: it only matters when the predicate is kept as a filter.
  private def boundIsIndependent(variable: LogicalVariable, bound: Expression): Boolean =
    !bound.dependencies(variable)

}

// WHERE point.distance(p.prop, otherPoint) < number
// and the like
object AsDistanceSeekable {

  def unapply(v: Any): Option[NonEmptyList[PointDistanceSeekable]] = v match {
    case inequality: InequalityExpression                          => lessThanOrEqualToDistance(inequality)
    case AndedPropertyInequalities(_, _, NonEmptyList(inequality)) => lessThanOrEqualToDistance(inequality)
    case _                                                         => None
  }

  private def lessThanOrEqualToDistance(inequality: InequalityExpression): Option[NonEmptyList[PointDistanceSeekable]] =
    inequality match {
      case LessThan(DistanceFunction(from, to), maxDistance) =>
        asPointDistanceSeekables(inequality, from, to, maxDistance)

      case LessThanOrEqual(DistanceFunction(from, to), maxDistance) =>
        asPointDistanceSeekables(inequality, from, to, maxDistance)

      // maxDistance > point.distance(from, to) <=> point.distance(from, to) < maxDistance
      case GreaterThan(maxDistance, DistanceFunction(from, to)) =>
        asPointDistanceSeekables(inequality, from, to, maxDistance)

      // maxDistance >= point.distance(from, to) <=> point.distance(from, to) <= maxDistance
      case GreaterThanOrEqual(maxDistance, DistanceFunction(from, to)) =>
        asPointDistanceSeekables(inequality, from, to, maxDistance)

      case _ => None
    }

  // Possible point distance seekables over both the distanceFrom point property (when available) and the distanceTo point property (when available)
  private def asPointDistanceSeekables(
    inequality: InequalityExpression,
    distanceFrom: Expression,
    distanceTo: Expression,
    maxDistance: Expression
  ): Option[NonEmptyList[PointDistanceSeekable]] =
    Vector(
      asPointDistanceSeekable(distanceFrom, distanceTo, maxDistance, inequality),
      // We can swap the points, calculating the distance from either end
      asPointDistanceSeekable(distanceTo, distanceFrom, maxDistance, inequality)
    ).flatten.toNonEmptyListOption

  // Possible point distance seekable over only the distanceFrom point property (when available)
  private def asPointDistanceSeekable(
    distanceFrom: Expression,
    distanceTo: Expression,
    maxDistance: Expression,
    inequality: InequalityExpression
  ): Option[PointDistanceSeekable] =
    distanceFrom match {
      case AsVariableProperty(variable: Variable, property) =>
        val range = PointDistanceRange(distanceTo, maxDistance, inclusive = inequality.includeEquality)
        Some(PointDistanceSeekable(variable, property, range, inequality))
      case _ =>
        None
    }
}

case class PropertyScannable(
  variable: LogicalVariable,
  property: LogicalProperty,
  partialSolvedExpression: Expression,
  cypherType: CypherType
)

object PropertyScannablesFromDistanceComparison {

  def unapply(v: Any): Option[NonEmptyList[PropertyScannable]] = v match {
    // Possible point index scans can be planned over the point properties in the distance function.
    // A possible range index scan can be planned over the property to which the distance function is compared.
    // If the distance is compared to a property, then the property appears on the lhs.
    case inequalityExpr: InequalityExpression => propertyScannablesFromDistanceComparison(inequalityExpr)
    case AndedPropertyInequalities(_, _, NonEmptyList(inequality)) =>
      inequality match {
        case PropertyScannablesFromDistanceComparison(seekable) => Some(seekable)
        case _                                                  => None
      }
    case _ => None
  }

  private def propertyScannablesFromDistanceComparison(inequality: InequalityExpression)
    : Option[NonEmptyList[PropertyScannable]] = {
    (inequality.lhs, inequality.rhs) match {
      // point.distance(possibleProperty, possibleProperty) (< | <= | > | >= ) nonProperty
      case (DistanceFunction(point1, point2), _) =>
        Vector(
          asPointPropertyScannable(point1, inequality),
          asPointPropertyScannable(point2, inequality)
        ).flatten.toNonEmptyListOption
      // possibleProperty (< | <= | > | >= ) point.distance(possibleProperty, possibleProperty)
      case (possibleProperty, DistanceFunction(point1, point2)) =>
        Vector(
          asPointPropertyScannable(point1, inequality),
          asPointPropertyScannable(point2, inequality),
          asRangePropertyScannable(possibleProperty, inequality)
        ).flatten.toNonEmptyListOption
      case _ => None
    }
  }

  private def asPointPropertyScannable(
    possiblePointProperty: Expression,
    inequalityExpr: InequalityExpression
  ): Option[PropertyScannable] = {
    possiblePointProperty match {
      case AsVariableProperty(variable, prop) => Some(PropertyScannable(variable, prop, inequalityExpr, CTPoint))
      case _                                  => None
    }
  }

  private def asRangePropertyScannable(
    possiblePointProperty: Expression,
    inequalityExpr: InequalityExpression
  ): Option[PropertyScannable] = {
    possiblePointProperty match {
      case AsVariableProperty(variable, prop) => Some(PropertyScannable(variable, prop, inequalityExpr, CTAny))
      case _                                  => None
    }
  }
}

object DistanceFunction {

  def unapply(v: Expression): Option[(Expression, Expression)] = v match {
    case FunctionInvocation(FunctionName(Namespace(List(namespace)), functionName), _, args, _, _, _, _)
      if namespace.equalsIgnoreCase("point") && functionName.equalsIgnoreCase("distance") => Some((args.head, args(1)))
    case _ => None
  }
}

object AsBoundingBoxSeekable {

  def unapply(v: Any): Option[PointBoundingBoxSeekable] = v match {
    case f @ FunctionInvocation(
        FunctionName(Namespace(List(namespace)), functionName),
        _,
        Seq(prop @ Property(ident: LogicalVariable, PropertyKeyName(_)), lowerLeft, upperRight),
        _,
        _,
        _,
        _
      ) if namespace.equalsIgnoreCase("point") && functionName.equalsIgnoreCase("withinbbox") =>
      Some(PointBoundingBoxSeekable(ident, prop, f, PointBoundingBoxRange(lowerLeft, upperRight)))
    case _ =>
      None
  }
}

/**
 * Predicate - or parts of it - the execution of which may be expedited with the use of an index.
 * @see [[https://en.wikipedia.org/wiki/Sargable]]
 */
sealed trait Sargable[+T <: Expression] {
  def expr: T
  def ident: LogicalVariable
}

/**
 * Sargable which enables us to skip parts of the index and therefore _seek_ the first element to return.
 */
sealed trait Seekable[T <: Expression] extends Sargable[T] {
  def dependencies: Set[LogicalVariable]

  /**
   * Return the type of the property that this seekable refers to.
   * E.g., for "n.prop = 5" this would return CTInt
   */
  def propertyValueType(semanticTable: SemanticTable): CypherType
}

sealed trait EqualitySeekable[T <: Expression] extends Seekable[T] {
  def args: SeekableArgs
}

case class IdSeekable(expr: FunctionInvocation, ident: LogicalVariable, args: SeekableArgs)
    extends EqualitySeekable[FunctionInvocation] {

  def dependencies: Set[LogicalVariable] = args.dependencies

  override def propertyValueType(semanticTable: SemanticTable): CypherType = CTAny
}

case class PropertySeekable(expr: LogicalProperty, ident: LogicalVariable, args: SeekableArgs)
    extends EqualitySeekable[LogicalProperty] {

  def propertyKey: PropertyKeyName = expr.propertyKey
  def dependencies: Set[LogicalVariable] = args.dependencies

  override def propertyValueType(semanticTable: SemanticTable): CypherType = {

    def getTypeSpec(expr: Expression): TypeSpec =
      semanticTable.typeFor(expr).typeInfo.getOrElse(TypeSpec.exact(CTAny))

    // TypeSpec.unwrapLists does not cope with Any, so we use this ugly solution. Can be removed on updated front-end.
    def unwrapLists(x: TypeSpec): TypeSpec =
      try {
        x.unwrapLists
      } catch {
        case _: MatchError =>
          TypeSpec.exact(CTAny)
      }

    args match {
      case SingleSeekableArg(seekableExpr) =>
        TypeSpec.cypherTypeForTypeSpec(getTypeSpec(seekableExpr))
      case ManySeekableArgs(seekableExpr) =>
        seekableExpr match {
          // Equality is rewritten to IN AFTER semantic check. Thus, we are lacking type information for the ListLiteral
          case ListLiteral(expressions) =>
            TypeSpec.combineMultipleTypeSpecs(expressions.map(exp => getTypeSpec(exp)))
          // When the query actually contained an IN, the list could be autoparameterized
          case _ =>
            TypeSpec.cypherTypeForTypeSpec(unwrapLists(getTypeSpec(args.expr)))
        }
    }
  }
}

sealed trait RangeSeekable[T <: Expression, V] extends Seekable[T] {
  def range: SeekRange[V]
}

case class PrefixRangeSeekable(
  override val range: PrefixRange[Expression],
  expr: StartsWith,
  ident: LogicalVariable,
  property: Property
) extends RangeSeekable[StartsWith, Expression] {

  def dependencies: Set[LogicalVariable] = expr.rhs.dependencies

  def asQueryExpression: QueryExpression[Expression] =
    RangeQueryExpression(PrefixSeekRangeWrapper(range)(expr.rhs.position))

  override def propertyValueType(semanticTable: SemanticTable): CypherType = CTString

  def propertyKeyName: PropertyKeyName = property.propertyKey
}

case class PointDistanceSeekable(
  ident: LogicalVariable,
  property: LogicalProperty,
  range: PointDistanceRange[Expression],
  expr: Expression
  // `expr` is never used
) extends RangeSeekable[Expression, Expression] {

  override def dependencies: Set[LogicalVariable] = range.point.dependencies ++ range.distance.dependencies

  def asQueryExpression: QueryExpression[Expression] =
    RangeQueryExpression(PointDistanceSeekRangeWrapper(range)(range.point.position))

  override def propertyValueType(semanticTable: SemanticTable): CypherType = CTPoint

  def propertyKeyName: PropertyKeyName = property.propertyKey
}

case class PointBoundingBoxSeekable(
  ident: LogicalVariable,
  property: LogicalProperty,
  expr: Expression,
  range: PointBoundingBoxRange[Expression]
) extends RangeSeekable[Expression, Expression] {

  override def dependencies: Set[LogicalVariable] = range.lowerLeft.dependencies ++ range.upperRight.dependencies

  def asQueryExpression: QueryExpression[Expression] =
    RangeQueryExpression(PointBoundingBoxSeekRangeWrapper(range)(expr.position))

  override def propertyValueType(semanticTable: SemanticTable): CypherType = CTPoint

  def propertyKeyName: PropertyKeyName = property.propertyKey
}

case class InequalityRangeSeekable(ident: LogicalVariable, property: LogicalProperty, expr: AndedPropertyInequalities)
    extends RangeSeekable[AndedPropertyInequalities, Expression] {

  def dependencies: Set[LogicalVariable] = expr.inequalities.map(_.rhs.dependencies).toSet.flatten

  def range: InequalitySeekRange[Expression] =
    InequalitySeekRange.fromPartitionedBounds(expr.inequalities.partition {
      case GreaterThan(_, value)        => Left(ExclusiveBound(value))
      case GreaterThanOrEqual(_, value) => Left(InclusiveBound(value))
      case LessThan(_, value)           => Right(ExclusiveBound(value))
      case LessThanOrEqual(_, value)    => Right(InclusiveBound(value))
    })

  def hasEquality: Boolean = expr.inequalities.map(_.includeEquality).reduceLeft(_ || _)

  def asQueryExpression: QueryExpression[Expression] =
    RangeQueryExpression(InequalitySeekRangeWrapper(range)(ident.position))

  override def propertyValueType(semanticTable: SemanticTable): CypherType = {
    TypeSpec.combineMultipleTypeSpecs(expr.inequalities.map(ineq =>
      semanticTable.types.get(ineq.rhs)
        .map(_.actual).getOrElse(TypeSpec.exact(CTAny))
    ).toIndexedSeq)
  }

  def propertyKeyName: PropertyKeyName = property.propertyKey
}

/**
 * Sargable which requires us to return the entirety of all values in an index, as all values fulfill this predicate.
 */
sealed trait Scannable[+T <: Expression] extends Sargable[T] {
  def ident: LogicalVariable
  def property: LogicalProperty
  def solvesPredicate: Boolean
  def cypherType: CypherType

  def propertyKey: PropertyKeyName = property.propertyKey
}

object Scannable {

  def isEquivalentScannable(predicate1: Expression, predicate2: Expression): Boolean = {
    def explicitlyScannableProperty(predicate: Expression) = predicate match {
      case AsExplicitlyPropertyScannable(scannable)              => Some(scannable.property)
      case IsTyped(property: LogicalProperty, StringType(false)) => Some(property)
      case IsTyped(property: LogicalProperty, PointType(false))  => Some(property)
      case _                                                     => None
    }

    val scannableProperty = explicitlyScannableProperty(predicate1)
    scannableProperty.isDefined && scannableProperty == explicitlyScannableProperty(predicate2)
  }
}

object ExplicitlyPropertyScannable {

  def apply(expr: FunctionInvocation, ident: LogicalVariable, property: LogicalProperty) =
    new ExplicitlyPropertyScannable(expr, ident, property)

  def apply(expr: IsNotNull, ident: LogicalVariable, property: LogicalProperty) =
    new ExplicitlyPropertyScannable(expr, ident, property)
}

case class ExplicitlyPropertyScannable private (expr: Expression, ident: LogicalVariable, property: LogicalProperty)
    extends Scannable[Expression] {
  override def solvesPredicate = true
  override def cypherType: CypherType = CTAny
}

case class ImplicitlyPropertyScannable[+T <: Expression](
  expr: PartialPredicate[T],
  ident: LogicalVariable,
  property: LogicalProperty,
  solvesPredicate: Boolean,
  cypherType: CypherType,
  safelyScannableWhenNegated: Boolean
) extends Scannable[PartialPredicate[T]]
