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
package org.neo4j.cypher.internal.ir

import org.neo4j.cypher.internal.ast.IndexSource
import org.neo4j.cypher.internal.ast.Search
import org.neo4j.cypher.internal.ast.SearchSource
import org.neo4j.cypher.internal.ast.Where
import org.neo4j.cypher.internal.ast.prettifier.ExpressionStringifier
import org.neo4j.cypher.internal.expressions.Ands
import org.neo4j.cypher.internal.expressions.Equals
import org.neo4j.cypher.internal.expressions.Expression
import org.neo4j.cypher.internal.expressions.LogicalVariable
import org.neo4j.cypher.internal.expressions.Parameter
import org.neo4j.cypher.internal.expressions.StringLiteral
import org.neo4j.cypher.internal.util.collection.immutable.ListSet
import org.neo4j.exceptions.InvalidArgumentException

sealed trait SearchClause {
  def resultVariable: LogicalVariable
  def dependencies: Set[LogicalVariable]
  def inlinedPredicatesSet: ListSet[Expression]
  def availableSymbols: Set[LogicalVariable]
  def indexName: String
  def scoreVariable: Option[LogicalVariable]
  def matchFilterConfig: Option[SearchClause.MatchFilterConfig]
  def withMatchFilterConfig(mfc: SearchClause.MatchFilterConfig): SearchClause

  def isSolvableGivenSymbols(symbols: Set[LogicalVariable]): Boolean = dependencies.subsetOf(symbols)
}

case class VectorSearchClause(
  resultVariable: LogicalVariable,
  indexName: String,
  embedding: Expression,
  where: Option[Where],
  limit: Expression,
  scoreVariable: Option[LogicalVariable],
  matchFilterConfig: Option[SearchClause.MatchFilterConfig]
) extends SearchClause {

  override def dependencies: Set[LogicalVariable] =
    embedding.dependencies ++
      limit.dependencies ++
      where.fold(Set.empty[LogicalVariable])(_.dependencies - resultVariable) ++
      matchFilterConfig.fold(Set.empty[LogicalVariable])(_.dependencies)

  override def inlinedPredicatesSet: ListSet[Expression] = {
    where.fold(ListSet.empty[Expression])(w => Ands.unwrap(w.expression))
  }

  override def availableSymbols: Set[LogicalVariable] = Set(resultVariable) ++ scoreVariable

  override def toString: String = {
    val embeddingStr = SearchClause.stringifier(embedding)
    val whereStr = where.map(w => s"WHERE ${SearchClause.stringifier(w.expression)}").getOrElse("")
    val limitStr = SearchClause.stringifier(limit)
    val scoreStr = scoreVariable.map(v => s" SCORE AS ${v.name}").getOrElse("")
    s"SEARCH ${resultVariable.name} IN (VECTOR INDEX $indexName FOR $embeddingStr $whereStr LIMIT $limitStr)$scoreStr"
  }

  override def withMatchFilterConfig(mfc: SearchClause.MatchFilterConfig): VectorSearchClause = {
    copy(matchFilterConfig = Some(mfc))
  }
}

case class FulltextSearchClause(
  resultVariable: LogicalVariable,
  indexName: String,
  queryString: Expression,
  analyzer: Option[Expression],
  skip: Option[Expression],
  limit: Expression,
  scoreVariable: Option[LogicalVariable],
  matchFilterConfig: Option[SearchClause.MatchFilterConfig]
) extends SearchClause {

  override def dependencies: Set[LogicalVariable] =
    queryString.dependencies ++
      analyzer.fold(Set.empty[LogicalVariable])(_.dependencies) ++
      skip.fold(Set.empty[LogicalVariable])(_.dependencies) ++
      limit.dependencies ++
      matchFilterConfig.fold(Set.empty[LogicalVariable])(_.dependencies)

  // A WHERE clause is not allowed together with FULLTEXT INDEX, so there are no predicates to inline.
  override def inlinedPredicatesSet: ListSet[Expression] = ListSet.empty

  override def availableSymbols: Set[LogicalVariable] = Set(resultVariable) ++ scoreVariable

  override def toString: String = {
    val queryStringStr = SearchClause.stringifier(queryString)
    val analyzerStr = analyzer.map(a => s"WITH ANALYZER ${SearchClause.stringifier(a)}").getOrElse("")
    val skipStr = skip.map(s => s"SKIP ${SearchClause.stringifier(s)}").getOrElse("")
    val limitStr = SearchClause.stringifier(limit)
    val scoreStr = scoreVariable.map(v => s" SCORE AS ${v.name}").getOrElse("")
    s"SEARCH ${resultVariable.name} IN (FULLTEXT INDEX $indexName FOR $queryStringStr $analyzerStr $skipStr LIMIT $limitStr)$scoreStr"
  }

  override def withMatchFilterConfig(mfc: SearchClause.MatchFilterConfig): FulltextSearchClause = {
    copy(matchFilterConfig = Some(mfc))
  }
}

object SearchClause {

  case class MatchFilterConfig(
    candidateIds: LogicalVariable,
    groupsCollection: LogicalVariable,
    group: LogicalVariable,
    joinPredicate: Equals,
    /*
     * Records how `candidateIds` was aggregated. `collect_distinct_ids` yields a materialized set of entity ids,
     * which can be intersected with an explicit entity filter at plan time. `compile_match_filter` yields a prepared
     * filter instead, which is opaque and cannot be intersected.
     */
    usesCollectDistinctIds: Boolean
  ) {
    def dependencies: Set[LogicalVariable] = Set(candidateIds, groupsCollection)
  }

  val stringifier: ExpressionStringifier = ExpressionStringifier(
    extensionStringifier = new ExpressionStringifier.Extension {
      override def apply(ctx: ExpressionStringifier)(expression: Expression): String = expression.asCanonicalStringVal
    },
    alwaysParens = false,
    alwaysBacktick = false,
    preferSingleQuotes = false,
    sensitiveParamsAsParams = false,
    javaCompatible = false
  )

  def fromAst(ast: Search): SearchClause = {
    val source = ast.source match {
      case indexSource: IndexSource => indexSource
      case other: SearchSource      =>
        // COMBINE is not yet supported by the planner/runtime.
        throw new IllegalArgumentException(
          s"${other.getClass.getSimpleName} is not supported in the expression form of SEARCH at position ${ast.position}"
        )
    }

    source.indexName match {
      case _: Parameter =>
        // We currently only support String, update this when we allow Parameter.
        throw new IllegalArgumentException(
          s"Index name as Parameter is not supported in the expression form of SEARCH at position ${ast.position}"
        )
      case indexName: StringLiteral =>
        source.indexType match {
          case SearchSource.Vector =>
            VectorSearchClause(
              resultVariable = ast.bindingVariable,
              indexName = indexName.value,
              embedding = source.embedding,
              where = source.where,
              limit = source.limit.expression,
              scoreVariable = ast.score,
              matchFilterConfig = None
            )
          case SearchSource.Fulltext =>
            FulltextSearchClause(
              resultVariable = ast.bindingVariable,
              indexName = indexName.value,
              queryString = source.embedding,
              analyzer = source.analyzer,
              skip = source.skip.map(_.expression),
              limit = source.limit.expression,
              scoreVariable = ast.score,
              matchFilterConfig = None
            )
        }
      case exp =>
        // We only parse the index name as an identifier (saved as StringLiteral) or string Parameter
        // Should have thrown in semantic checking already and not get here
        // This is the same exception as for create index for this case
        throw InvalidArgumentException.internalError(
          this.getClass.getSimpleName,
          s"Invalid input ${ExpressionStringifier.apply().apply(exp)} for name. Expected to be STRING NOT NULL."
        )
    }
  }

  def fromAstOption(search: Option[Search]): Option[SearchClause] = search.map(fromAst)
}
