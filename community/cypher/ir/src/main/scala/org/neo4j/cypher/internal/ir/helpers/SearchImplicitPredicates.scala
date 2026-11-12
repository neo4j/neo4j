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
package org.neo4j.cypher.internal.ir.helpers

import org.neo4j.cypher.internal.expressions.And
import org.neo4j.cypher.internal.expressions.Ands
import org.neo4j.cypher.internal.expressions.Expression
import org.neo4j.cypher.internal.expressions.HasALabel
import org.neo4j.cypher.internal.expressions.HasAnyLabel
import org.neo4j.cypher.internal.expressions.HasLabels
import org.neo4j.cypher.internal.expressions.HasTypes
import org.neo4j.cypher.internal.expressions.IsNotNull
import org.neo4j.cypher.internal.expressions.LabelToken
import org.neo4j.cypher.internal.expressions.LogicalVariable
import org.neo4j.cypher.internal.expressions.Not
import org.neo4j.cypher.internal.expressions.Or
import org.neo4j.cypher.internal.expressions.Ors
import org.neo4j.cypher.internal.expressions.Property
import org.neo4j.cypher.internal.expressions.PropertyKeyToken
import org.neo4j.cypher.internal.expressions.RelationshipTypeToken
import org.neo4j.cypher.internal.expressions.True
import org.neo4j.cypher.internal.expressions.Xor
import org.neo4j.cypher.internal.label_expressions.SolvableLabelExpression
import org.neo4j.cypher.internal.util.tailrec.TailRecOption

/**
 * Determines which query graph predicates are implicitly solved by a SEARCH index leaf plan.
 *
 * Shared by `VectorSearchLeafPlanner` and `FulltextSearchLeafPlanner`.
 * Each caller supplies the indexed properties of which at least one is guaranteed to be non-null.
 *
 * Also used during AST-to-IR conversion to identify MATCH predicates guaranteed by a SEARCH index.
 */
object SearchImplicitPredicates {

  def solvedNodePredicates(
    searchVariable: LogicalVariable,
    nonNullProperties: Seq[PropertyKeyToken],
    labelTokens: Seq[LabelToken],
    predicates: Set[Expression]
  ): Set[Expression] =
    solvedPredicates(
      searchVariable,
      nonNullProperties,
      predicates,
      new NodeIndexPredicates(searchVariable, labelTokens.map(_.name))
    )

  def solvedRelationshipPredicates(
    searchVariable: LogicalVariable,
    nonNullProperties: Seq[PropertyKeyToken],
    relationshipTokens: Seq[RelationshipTypeToken],
    predicates: Set[Expression]
  ): Set[Expression] =
    solvedPredicates(
      searchVariable,
      nonNullProperties,
      predicates,
      new RelationshipIndexPredicates(searchVariable, relationshipTokens.map(_.name))
    )

  private def solvedPredicates(
    searchVariable: LogicalVariable,
    nonNullProperties: Seq[PropertyKeyToken],
    predicates: Set[Expression],
    indexPredicates: IndexPredicates
  ): Set[Expression] = {
    val nonNullPropertyNames = nonNullProperties.map(_.name)

    def nonNullPropertiesInDisjunction(expression: Expression): Set[String] = expression match {
      case IsNotNull(Property(`searchVariable`, property)) => Set(property.name)
      case Or(lhs, rhs)     => nonNullPropertiesInDisjunction(lhs) ++ nonNullPropertiesInDisjunction(rhs)
      case Ors(expressions) => expressions.flatMap(nonNullPropertiesInDisjunction).toSet
      case _                => Set.empty
    }

    def coversNonNullProperties(expression: Expression): Boolean = {
      val names = nonNullPropertiesInDisjunction(expression)
      nonNullPropertyNames.nonEmpty && nonNullPropertyNames.forall(names.contains)
    }

    def isImplied(expression: Expression): Boolean =
      indexPredicates.implies(expression) || coversNonNullProperties(expression) || (expression match {
        case True()            => true
        case And(lhs, rhs)     => isImplied(lhs) && isImplied(rhs)
        case Ands(expressions) => expressions.forall(isImplied)
        case Or(lhs, rhs)      => isImplied(lhs) || isImplied(rhs)
        case Ors(expressions)  => expressions.exists(isImplied)
        case _                 => false
      })

    predicates.filter(isImplied)
  }

  abstract private class IndexPredicates(
    protected val searchVariable: LogicalVariable,
    protected val indexedNames: Seq[String]
  ) {

    protected lazy val indexCoverage: SolvableLabelExpression =
      indexedNames.map(SolvableLabelExpression.label).reduceLeft(_.or(_))

    def implies(expression: Expression): Boolean = coversIndex(expression) || impliesLabelExpression(expression)

    protected def namesInPredicate(expression: Expression): Set[String]

    protected def hasNoCounterexample(predicate: SolvableLabelExpression): Boolean

    protected def extractAtom(expression: Expression): TailRecOption[SolvableLabelExpression] = {
      val names = namesInPredicate(expression)
      if (names.nonEmpty) TailRecOption.some(names.toSeq.map(SolvableLabelExpression.label).reduceLeft(_.or(_)))
      else TailRecOption.none
    }

    private def namesInDisjunction(expression: Expression): Set[String] = expression match {
      case Ors(expressions) => expressions.flatMap(namesInDisjunction).toSet
      case other            => namesInPredicate(other)
    }

    private def coversIndex(expression: Expression): Boolean = {
      val names = namesInDisjunction(expression)
      indexedNames.nonEmpty && indexedNames.forall(names.contains)
    }

    private def impliesLabelExpression(expression: Expression): Boolean =
      indexedNames.nonEmpty && extractLabelExpression(expression).result.exists(hasNoCounterexample)

    private def extractLabelExpression(expression: Expression): TailRecOption[SolvableLabelExpression] =
      expression match {
        case Not(inner) =>
          TailRecOption.tailcall(extractLabelExpression(inner)).map(_.not)
        case And(lhs, rhs) =>
          TailRecOption.map2(extractLabelExpression(lhs), extractLabelExpression(rhs))(_.and(_))
        case Ands(expressions) if expressions.nonEmpty =>
          TailRecOption.traverse(expressions.toList)(extractLabelExpression).map(_.reduceLeft(_.and(_)))
        case Or(lhs, rhs) =>
          TailRecOption.map2(extractLabelExpression(lhs), extractLabelExpression(rhs))(_.or(_))
        case Ors(expressions) if expressions.nonEmpty =>
          TailRecOption.traverse(expressions.toList)(extractLabelExpression).map(_.reduceLeft(_.or(_)))
        case Xor(lhs, rhs) =>
          TailRecOption.map2(extractLabelExpression(lhs), extractLabelExpression(rhs))(_.xor(_))
        case other => extractAtom(other)
      }
  }

  private class NodeIndexPredicates(searchVariable: LogicalVariable, indexedNames: Seq[String])
      extends IndexPredicates(searchVariable, indexedNames) {

    override def implies(expression: Expression): Boolean = expression match {
      case HasALabel(`searchVariable`) => indexedNames.nonEmpty
      case other                       => super.implies(other)
    }

    override protected def namesInPredicate(expression: Expression): Set[String] = expression match {
      case HasLabels(`searchVariable`, Seq(label)) => Set(label.name)
      case HasAnyLabel(`searchVariable`, labels)   => labels.map(_.name).toSet
      case _                                       => Set.empty
    }

    override protected def extractAtom(expression: Expression): TailRecOption[SolvableLabelExpression] =
      expression match {
        case HasALabel(`searchVariable`) => TailRecOption.some(SolvableLabelExpression.wildcard)
        case other                       => super.extractAtom(other)
      }

    override protected def hasNoCounterexample(predicate: SolvableLabelExpression): Boolean = {
      val counterexample = indexCoverage.and(predicate.not)
      // If there are too many node label combinations to check, we will just plan with match-filter.
      counterexample.allLabels.size <= 12 &&
      SolvableLabelExpression.allSolutions(Seq(indexCoverage, predicate.not)).isEmpty
    }
  }

  private class RelationshipIndexPredicates(searchVariable: LogicalVariable, indexedNames: Seq[String])
      extends IndexPredicates(searchVariable, indexedNames) {

    override def implies(expression: Expression): Boolean = expression match {
      case Not(HasTypes(`searchVariable`, Seq(relType))) =>
        indexedNames.nonEmpty && !indexedNames.contains(relType.name)
      case other => super.implies(other)
    }

    override protected def namesInPredicate(expression: Expression): Set[String] = expression match {
      case HasTypes(`searchVariable`, Seq(relType)) => Set(relType.name)
      case _                                        => Set.empty
    }

    override protected def hasNoCounterexample(predicate: SolvableLabelExpression): Boolean =
      !indexCoverage.and(predicate.not).containsSolutionsForRelationship
  }
}
