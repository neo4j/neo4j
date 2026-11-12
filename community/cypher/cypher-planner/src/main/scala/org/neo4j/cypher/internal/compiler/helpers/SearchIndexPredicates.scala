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
package org.neo4j.cypher.internal.compiler.helpers

import org.neo4j.cypher.internal.expressions.Expression
import org.neo4j.cypher.internal.expressions.LabelToken
import org.neo4j.cypher.internal.expressions.PropertyKeyToken
import org.neo4j.cypher.internal.expressions.RelationshipTypeToken
import org.neo4j.cypher.internal.ir.FulltextSearchClause
import org.neo4j.cypher.internal.ir.QueryGraph
import org.neo4j.cypher.internal.ir.SearchClause
import org.neo4j.cypher.internal.ir.VectorSearchClause
import org.neo4j.cypher.internal.ir.helpers.SearchImplicitPredicates
import org.neo4j.cypher.internal.planner.spi.IndexLookupError
import org.neo4j.cypher.internal.planner.spi.PlanContext
import org.neo4j.cypher.internal.util.LabelId
import org.neo4j.cypher.internal.util.PropertyKeyId
import org.neo4j.cypher.internal.util.RelTypeId

object SearchIndexPredicates {

  def solvedPredicates(queryGraph: QueryGraph, planContext: PlanContext): Set[Expression] =
    queryGraph.searchClause.fold(Set.empty[Expression]) { search =>
      val resolver = SearchIndexResolver(search, planContext)
      val predicates = queryGraph.selections.flatPredicatesSet
      if (queryGraph.patternNodes.contains(search.resultVariable)) {
        resolver.solvedNodePredicates(predicates)
      } else {
        resolver.solvedRelationshipPredicates(predicates)
      }
    }

  private case class SearchIndexResolver(search: SearchClause, planContext: PlanContext) {

    def solvedNodePredicates(predicates: Set[Expression]): Set[Expression] = {
      val (labelIds, nonNullProperties) = nodeIndexSchema
      SearchImplicitPredicates.solvedNodePredicates(
        search.resultVariable,
        nonNullProperties.map(propertyToken),
        labelIds.map(labelToken),
        predicates
      )
    }

    def solvedRelationshipPredicates(predicates: Set[Expression]): Set[Expression] = {
      val (relTypeIds, nonNullProperties) = relationshipIndexSchema
      SearchImplicitPredicates.solvedRelationshipPredicates(
        search.resultVariable,
        nonNullProperties.map(propertyToken),
        relTypeIds.map(relTypeToken),
        predicates
      )
    }

    private def nodeIndexSchema: (Seq[LabelId], Seq[PropertyKeyId]) = search match {
      case _: VectorSearchClause =>
        planContext.nodeVectorIndexByName(search.indexName).fold(
          handleError,
          descriptor => (descriptor.labelIds, Seq(descriptor.property))
        )
      case _: FulltextSearchClause =>
        planContext.nodeFulltextIndexByName(search.indexName).fold(
          handleError,
          descriptor => (descriptor.labelIds, descriptor.properties)
        )
    }

    private def relationshipIndexSchema: (Seq[RelTypeId], Seq[PropertyKeyId]) = search match {
      case _: VectorSearchClause =>
        planContext.relationshipVectorIndexByName(search.indexName).fold(
          handleError,
          descriptor => (descriptor.relTypeIds, Seq(descriptor.property))
        )
      case _: FulltextSearchClause =>
        planContext.relationshipFulltextIndexByName(search.indexName).fold(
          handleError,
          descriptor => (descriptor.relTypeIds, descriptor.properties)
        )
    }

    private def handleError(error: IndexLookupError): Nothing =
      SearchExceptionHandler.handleErrors(error, search.indexName, search.resultVariable.name)

    private def propertyToken(id: PropertyKeyId): PropertyKeyToken =
      PropertyKeyToken(planContext.getPropertyKeyName(id.id), id)

    private def labelToken(id: LabelId): LabelToken =
      LabelToken(planContext.getLabelName(id.id), id)

    private def relTypeToken(id: RelTypeId): RelationshipTypeToken =
      RelationshipTypeToken(planContext.getRelTypeName(id.id), id)
  }
}
