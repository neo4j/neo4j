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
package org.neo4j.cypher.internal.compiler.planner.logical.steps.index

import org.neo4j.cypher.internal.ast.IsSameRepresentation
import org.neo4j.cypher.internal.ast.semantics.SemanticTable
import org.neo4j.cypher.internal.compiler.helpers.PropertyAccessHelper.PropertyAccess
import org.neo4j.cypher.internal.compiler.planner.logical.plans.AsBoundingBoxSeekable
import org.neo4j.cypher.internal.compiler.planner.logical.plans.AsChronologicalRangeSeekable
import org.neo4j.cypher.internal.compiler.planner.logical.plans.AsDistanceSeekable
import org.neo4j.cypher.internal.compiler.planner.logical.plans.AsPropertyScannable
import org.neo4j.cypher.internal.compiler.planner.logical.plans.AsPropertySeekable
import org.neo4j.cypher.internal.compiler.planner.logical.plans.AsStringRangeSeekable
import org.neo4j.cypher.internal.compiler.planner.logical.plans.AsValueRangeSeekable
import org.neo4j.cypher.internal.compiler.planner.logical.plans.AsValueRangeSeekable.AsVariableProperty
import org.neo4j.cypher.internal.compiler.planner.logical.plans.PropertySeekable
import org.neo4j.cypher.internal.compiler.planner.logical.steps.index.IndexCompatiblePredicatesProvider.allPossibleRangeIndexRequirements
import org.neo4j.cypher.internal.compiler.planner.logical.steps.index.IndexCompatiblePredicatesProvider.findExplicitCompatiblePredicates
import org.neo4j.cypher.internal.expressions.Contains
import org.neo4j.cypher.internal.expressions.EndsWith
import org.neo4j.cypher.internal.expressions.Equals
import org.neo4j.cypher.internal.expressions.Expression
import org.neo4j.cypher.internal.expressions.LogicalProperty
import org.neo4j.cypher.internal.expressions.LogicalVariable
import org.neo4j.cypher.internal.expressions.PartialPredicate.PartialDistanceSeekWrapper
import org.neo4j.cypher.internal.expressions.Property
import org.neo4j.cypher.internal.expressions.Variable
import org.neo4j.cypher.internal.frontend.phases.ResolvedFunctionInvocation
import org.neo4j.cypher.internal.logical.plans.ExistenceQueryExpression
import org.neo4j.cypher.internal.logical.plans.SingleQueryExpression
import org.neo4j.cypher.internal.logical.plans.SingleSeekableArg
import org.neo4j.cypher.internal.planner.spi.IndexDescriptor.IndexType
import org.neo4j.cypher.internal.planner.spi.PlanContext
import org.neo4j.cypher.internal.util.symbols.CTAny
import org.neo4j.cypher.internal.util.symbols.CTDate
import org.neo4j.cypher.internal.util.symbols.CTDateTime
import org.neo4j.cypher.internal.util.symbols.CTLocalDateTime
import org.neo4j.cypher.internal.util.symbols.CTLocalTime
import org.neo4j.cypher.internal.util.symbols.CTPoint
import org.neo4j.cypher.internal.util.symbols.CTString
import org.neo4j.cypher.internal.util.symbols.CTTime
import org.neo4j.cypher.internal.util.symbols.CypherType
import org.neo4j.cypher.internal.util.symbols.PointType
import org.neo4j.cypher.internal.util.symbols.StringType
import org.neo4j.cypher.internal.util.symbols.TypeSpec
import org.neo4j.index.nativeimpl.NativeIndexCapability
import org.neo4j.internal.schema.IndexCapability
import org.neo4j.internal.schema.IndexQuery.IndexQueryType
import org.neo4j.values.storable.ValueCategory

trait IndexCompatiblePredicatesProvider {

  /**
   * Collects predicates which could be used to justify the use of an index. Some may be collected from the predicates provided here. Others might be
   * implicitly inferred (e.g. through constraints, see implicitIndexCompatiblePredicates)
   *
   * @param predicates            selection predicates from the where clause
   * @param arguments           arguments provided to this sub-plan
   * @param semanticTable         semantic table
   * @param planContext           planContext to ask for indexes
   */
  def findIndexCompatiblePredicates(
    predicates: Set[Expression],
    arguments: Set[LogicalVariable],
    semanticTable: SemanticTable,
    planContext: PlanContext,
    indexPredicateProviderContext: IndexCompatiblePredicatesProviderContext
  ): Set[IndexCompatiblePredicate] = {

    val explicitCompatiblePredicates = findExplicitCompatiblePredicates(arguments, predicates, semanticTable)

    def valid(ident: LogicalVariable, dependencies: Set[LogicalVariable]): Boolean =
      !arguments.contains(ident) && dependencies.subsetOf(arguments)
    val implicitCompatiblePredicates = implicitIndexCompatiblePredicates(
      planContext,
      indexPredicateProviderContext,
      predicates,
      explicitCompatiblePredicates,
      valid
    )

    // Any predicate may be solved partially (i.e. n.prop IS NOT NULL) by a RANGE index scan.
    val partialCompatiblePredicates = {

      // These are non-RANGE compatible predicates downgraded to a RANGE-scannable predicates.
      val downgradedToRangeScannable = explicitCompatiblePredicates.collect {
        case predicate if !predicate.indexRequirements.subsetOf(allPossibleRangeIndexRequirements) =>
          predicate.convertToRangeScannable
      }

      // These partial RANGE predicates are already covered by an equivalent or better RANGE-compatible predicate.
      val alreadyCovered = explicitCompatiblePredicates.collect {
        case predicate if predicate.indexRequirements.subsetOf(allPossibleRangeIndexRequirements) =>
          predicate.convertToRangeScannable
      }

      // `downgradedToRangeScannable` and `alreadyCovered` might overlap.
      // For a predicate like n.prop < 'hello', we find two explicit compatible predicates, one RANGE-seekable and one TEXT-scannable.
      // Downgrading TEXT-scannable to RANGE-scannable produces a predicate that is already covered by our RANGE-seekable predicate.
      // To avoid considering these redundant predicates - exclude them.
      downgradedToRangeScannable -- alreadyCovered
    }

    explicitCompatiblePredicates ++ implicitCompatiblePredicates ++ partialCompatiblePredicates
  }

  /**
   * Find any implicit index compatible predicates.
   *
   * @param planContext                  planContext to ask for indexes
   * @param predicates                   the predicates in the query
   * @param explicitCompatiblePredicates the explicit index compatible predicates that were extracted from predicates
   * @param valid                        a test that can be applied to check if an implicit predicate is valid
   *                                     based on its variable and dependencies as arguments to the lambda function.
   */
  protected def implicitIndexCompatiblePredicates(
    planContext: PlanContext,
    indexPredicateProviderContext: IndexCompatiblePredicatesProviderContext,
    predicates: Set[Expression],
    explicitCompatiblePredicates: Set[IndexCompatiblePredicate],
    valid: (LogicalVariable, Set[LogicalVariable]) => Boolean
  ): Set[IndexCompatiblePredicate]
}

object IndexCompatiblePredicatesProvider {

  def cypherTypeForBound(bound: Expression)(implicit semanticTable: SemanticTable): CypherType =
    TypeSpec.cypherTypeForTypeSpec(semanticTable.typeFor(bound).typeInfo.getOrElse(TypeSpec.exact(CTAny)))

  def findExplicitCompatiblePredicates(
    arguments: Set[LogicalVariable],
    predicates: Set[Expression],
    semanticTable: SemanticTable
  ): Set[IndexCompatiblePredicate] = {
    def valid(ident: LogicalVariable, dependencies: Set[LogicalVariable]): Boolean =
      !arguments.contains(ident) && dependencies.subsetOf(arguments)

    predicates.flatMap {
      // n.prop IN [ ... ]
      case predicate @ AsPropertySeekable(seekable: PropertySeekable) if valid(seekable.ident, seekable.dependencies) =>
        val queryExpression = seekable.args.asQueryExpression
        val exactness = queryExpression match {
          case _: SingleQueryExpression[_] => SingleExactPredicate
          case _                           => MultipleExactPredicate
        }
        Set(IndexCompatiblePredicate(
          seekable.ident,
          seekable.expr,
          predicate,
          queryExpression,
          predicateExactness = exactness,
          solvedPredicate = Some(predicate),
          dependencies = seekable.dependencies,
          indexRequirements = Set(IndexRequirement.SupportsIndexQuery(IndexQueryType.EXACT)),
          cypherType = seekable.propertyValueType(semanticTable)
        ))

      // ... = n.prop
      // In some rare cases, we can't rewrite these predicates cleanly,
      // and so planning needs to search for these cases explicitly
      case predicate @ Equals(lhs, prop @ Property(variable: LogicalVariable, _))
        if valid(variable, lhs.dependencies) =>
        val expr = SingleQueryExpression(lhs)
        val seekable = PropertySeekable(prop, variable, SingleSeekableArg(lhs))
        Set(IndexCompatiblePredicate(
          variable,
          prop,
          predicate,
          expr,
          predicateExactness = SingleExactPredicate,
          solvedPredicate = Some(predicate),
          dependencies = lhs.dependencies,
          indexRequirements = Set(IndexRequirement.SupportsIndexQuery(IndexQueryType.EXACT)),
          cypherType = seekable.propertyValueType(semanticTable)
        ))

      // n.prop IS SAME REPRESENTATION value
      case predicate @ IsSameRepresentation(AsVariableProperty(variable, prop), bound)
        if valid(variable, bound.dependencies) && isProvablyTemporal(semanticTable.typeFor(bound)) =>
        sameRepresentationPredicate(predicate, prop, variable, bound, semanticTable)

      // ... value IS SAME REPRESENTATION n.prop
      case predicate @ IsSameRepresentation(bound, AsVariableProperty(variable, prop))
        if valid(variable, bound.dependencies) && isProvablyTemporal(semanticTable.typeFor(bound)) =>
        sameRepresentationPredicate(predicate, prop, variable, bound, semanticTable)

      // n.prop STARTS WITH "prefix%..."
      case predicate @ AsStringRangeSeekable(seekable) if valid(seekable.ident, seekable.dependencies) =>
        val queryExpression = seekable.asQueryExpression
        Set(IndexCompatiblePredicate(
          seekable.ident,
          seekable.property,
          predicate,
          queryExpression,
          predicateExactness = NotExactPredicate,
          solvedPredicate = Some(predicate),
          dependencies = seekable.dependencies,
          indexRequirements = Set(IndexRequirement.SupportsIndexQuery(IndexQueryType.STRING_PREFIX)),
          cypherType = seekable.propertyValueType(semanticTable)
        ))

      // n.prop < |<=| >| >= value
      case predicate @ AsValueRangeSeekable(seekables)
        if seekables.exists(seekable => valid(seekable.ident, seekable.dependencies)) =>
        // When both the LHS and the RHS are property accesses, then there will be two seekables.
        // If at least one of them is valid, we consider range-index scans on the valid ones.
        seekables.filter(seekable => valid(seekable.ident, seekable.dependencies)).flatMap {
          seekable =>
            val queryExpression = seekable.asQueryExpression
            val cypherType = seekable.propertyValueType(semanticTable)
            val rangePredicate = IndexCompatiblePredicate(
              seekable.ident,
              seekable.property,
              predicate,
              queryExpression,
              predicateExactness = NotExactPredicate,
              solvedPredicate = Some(predicate),
              dependencies = seekable.dependencies,
              indexRequirements = Set(IndexRequirement.SupportsIndexQuery(IndexQueryType.RANGE)),
              cypherType = cypherType
            )

            Set(rangePredicate) ++
              Option.when(cypherType.isSubtypeOf(CTString))(rangePredicate.convertToTextScannable) ++
              Option.when(cypherType.isSubtypeOf(CTPoint))(rangePredicate.convertToPointScannable)
        }

      case predicate @ AsChronologicalRangeSeekable(chronologicalSeekables)
        if chronologicalSeekables.exists(chronological =>
          valid(chronological.seekable.ident, chronological.seekable.dependencies)
        ) =>
        chronologicalSeekables
          .filter(chronological => valid(chronological.seekable.ident, chronological.seekable.dependencies))
          .flatMap { chronological =>
            val bound = chronological.bound
            val boundType = semanticTable.typeFor(bound)
            val temporal = isProvablyTemporal(boundType)
            val deterministic = isDeterministic(bound)
            // A temporal bound is solved; any other keeps a filtered superset. The filter is
            // only safe when the bound is deterministic, since it is evaluated again.
            // IS SAME INSTANT evaluates the bound twice, so it must also be deterministic.
            // A non-temporal bound is never true; its seek only keeps USING INDEX fulfilable.
            val solved = temporal && (deterministic || !chronological.sameInstant)
            if (deterministic || (temporal && !chronological.sameInstant))
              Some(IndexCompatiblePredicate(
                chronological.seekable.ident,
                chronological.seekable.property,
                predicate,
                chronological.seekable.asQueryExpression,
                predicateExactness = NotExactPredicate,
                solvedPredicate = Option.when(solved)(predicate),
                dependencies = chronological.seekable.dependencies,
                indexRequirements = Set(IndexRequirement.SupportsIndexQuery(IndexQueryType.RANGE)),
                cypherType = cypherTypeForBound(bound)(semanticTable)
              ))
            else None
          }

      case predicate @ AsBoundingBoxSeekable(seekable) if valid(seekable.ident, seekable.dependencies) =>
        val queryExpression = seekable.asQueryExpression
        Set(IndexCompatiblePredicate(
          seekable.ident,
          seekable.property,
          predicate,
          queryExpression,
          predicateExactness = NotExactPredicate,
          solvedPredicate = Some(predicate),
          dependencies = seekable.dependencies,
          indexRequirements = Set(IndexRequirement.SupportsIndexQuery(IndexQueryType.BOUNDING_BOX)),
          cypherType = seekable.propertyValueType(semanticTable)
        ))

      // An index seek for this will almost satisfy the predicate, but with the possibility of some false positives.
      // Since it reduces the cardinality to almost the level of the predicate, we can use the predicate to calculate cardinality,
      // but not mark it as solved, since the planner will still need to solve it with a Filter.
      case predicate @ AsDistanceSeekable(seekables)
        if seekables.exists(seekable => valid(seekable.ident, seekable.dependencies)) =>
        seekables.filter(seekable => valid(seekable.ident, seekable.dependencies))
          .map {
            seekable =>
              val queryExpression = seekable.asQueryExpression
              IndexCompatiblePredicate(
                seekable.ident,
                seekable.property,
                predicate,
                queryExpression,
                predicateExactness = NotExactPredicate,
                solvedPredicate = Some(PartialDistanceSeekWrapper(predicate)),
                dependencies = seekable.dependencies,
                // Distance on an index level uses IndexQueryType.BOUNDING_BOX
                indexRequirements = Set(IndexRequirement.SupportsIndexQuery(IndexQueryType.BOUNDING_BOX)),
                cypherType = seekable.propertyValueType(semanticTable)
              )
          }

      // n.prop ENDS WITH 'substring'
      case predicate @ EndsWith(prop @ Property(variable: Variable, _), expr) if valid(variable, expr.dependencies) =>
        Set(IndexCompatiblePredicate(
          variable,
          prop,
          predicate,
          ExistenceQueryExpression,
          predicateExactness = NonSeekablePredicate,
          solvedPredicate = Some(predicate),
          dependencies = expr.dependencies,
          indexRequirements = Set(IndexRequirement.SupportsIndexQuery(IndexQueryType.STRING_SUFFIX)),
          cypherType = CTString
        ))

      // n.prop CONTAINS 'substring'
      case predicate @ Contains(prop @ Property(variable: Variable, _), expr) if valid(variable, expr.dependencies) =>
        Set(IndexCompatiblePredicate(
          variable,
          prop,
          predicate,
          ExistenceQueryExpression,
          predicateExactness = NonSeekablePredicate,
          solvedPredicate = Some(predicate),
          dependencies = expr.dependencies,
          indexRequirements = Set(IndexRequirement.SupportsIndexQuery(IndexQueryType.STRING_CONTAINS)),
          cypherType = CTString
        ))

      // MATCH (n:User) WHERE n.prop IS NOT NULL RETURN n
      case predicate @ AsPropertyScannable(scannables)
        // A predicate like `a.prop < point.distance(a.location, b.point)` leads to three scannables:
        // - range index scan on a.prop
        // - point index scan on a.location
        // - point index scan on b.point
        if scannables.exists(scannable => valid(scannable.ident, Set.empty)) =>
        scannables.filter(scannable => valid(scannable.ident, Set.empty))
          .map(scannable => {
            val explicitlyScannableRangePredicate = IndexCompatiblePredicate(
              scannable.ident,
              scannable.property,
              predicate,
              ExistenceQueryExpression,
              predicateExactness = NotExactPredicate,
              solvedPredicate = Some(predicate),
              dependencies = Set.empty,
              indexRequirements = Set(IndexRequirement.SupportsIndexQuery(IndexQueryType.EXISTS)),
              cypherType = scannable.cypherType
            )
            scannable.cypherType match {
              case StringType(_) => explicitlyScannableRangePredicate.convertToTextScannable
              case PointType(_)  => explicitlyScannableRangePredicate.convertToPointScannable
              case _             => explicitlyScannableRangePredicate.convertToRangeScannable
            }
          })

      case _ => Set.empty[IndexCompatiblePredicate]
    }
  }

  /** The TemporalValue-backed types. Duration is deliberately excluded. */
  private val temporalTypes: TypeSpec =
    CTDate.covariant | CTLocalTime.covariant | CTTime.covariant | CTLocalDateTime.covariant | CTDateTime.covariant

  /** True when every possible non-null value is temporal. A broader or missing type (e.g. CTAny) is not enough. */
  private def isProvablyTemporal(typeGetter: SemanticTable.TypeGetter): Boolean =
    typeGetter.typeInfo.exists(spec => temporalTypes.containsAll(spec))

  /**
   * `Expression.isDeterministic` deliberately ignores `ResolvedFunctionInvocation`; a UDF has no
   * determinism flag, so the planner convention is to assume it can be non-deterministic.
   */
  private def isDeterministic(bound: Expression): Boolean =
    bound.isDeterministic && !bound.folder.treeExists {
      case function: ResolvedFunctionInvocation => function.isUserDefined
      case _                                    => false
    }

  /**
   * An exact seek mirrors `=`: a value that is representation-equal but an hour away in epoch seconds
   * (DST overlap) is intentionally not returned. The property type is deliberately not checked: a
   * non-temporal property value falls outside the bound's value group, which drops the same rows the
   * predicate rejects.
   */
  private def sameRepresentationPredicate(
    predicate: Expression,
    property: LogicalProperty,
    variable: LogicalVariable,
    bound: Expression,
    semanticTable: SemanticTable
  ): Set[IndexCompatiblePredicate] =
    Set(IndexCompatiblePredicate(
      variable,
      property,
      predicate,
      SingleQueryExpression(bound),
      predicateExactness = SingleExactPredicate,
      solvedPredicate = Some(predicate),
      dependencies = bound.dependencies,
      indexRequirements = Set(IndexRequirement.SupportsIndexQuery(IndexQueryType.EXACT)),
      cypherType = TypeSpec.cypherTypeForTypeSpec(
        semanticTable.typeFor(bound).typeInfo.getOrElse(TypeSpec.exact(CTAny))
      )
    ))

  private val allPossibleRangeIndexRequirements: Set[IndexRequirement] = {
    val rangeIndexCapability: IndexCapability = NativeIndexCapability.RANGE
    val supportedQueryTypes = IndexQueryType.values().collect {
      case queryType if rangeIndexCapability.isQuerySupported(queryType, ValueCategory.ANYTHING) =>
        IndexRequirement.SupportsIndexQuery(queryType)
    }

    Set(IndexRequirement.HasType(IndexType.Range)) ++ supportedQueryTypes
  }
}

/**
 * @param aggregatingProperties A set of all properties over which aggregation is performed,
 *                              where we potentially could use an IndexScan.
 *                              E.g. WITH n.prop1 AS prop RETURN min(prop), count(m.prop2) => Set(PropertyAccess("n", "prop1"), PropertyAccess("m", "prop2"))
 * @param outerPlanHasUpdates   A flag indicating whether we have planned updates earlier in the query
 */
final case class IndexCompatiblePredicatesProviderContext(
  aggregatingProperties: Set[PropertyAccess],
  outerPlanHasUpdates: Boolean
)

object IndexCompatiblePredicatesProviderContext {

  val default: IndexCompatiblePredicatesProviderContext =
    IndexCompatiblePredicatesProviderContext(aggregatingProperties = Set.empty, outerPlanHasUpdates = false)
}
