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
package org.neo4j.cypher.internal.runtime.interpreted.commands.expressions

import org.neo4j.cypher.internal.runtime.ReadableRow
import org.neo4j.cypher.internal.runtime.interpreted.commands.AstNode
import org.neo4j.cypher.internal.runtime.interpreted.pipes.QueryState
import org.neo4j.values.AnyValue
import org.neo4j.values.storable.Values

abstract class TransactionConcurrency extends Expression {
  def rewrite(f: Expression => Expression): Expression = f(this)
  def arguments: collection.Seq[Expression] = Seq.empty
  def children: collection.Seq[AstNode[_]] = Seq.empty
}

object TransactionConcurrency {

  case object Serial extends TransactionConcurrency {

    override def apply(row: ReadableRow, state: QueryState): AnyValue = Values.longValue(Long.MinValue)
  }

  case class Concurrent(concurrency: Option[Expression]) extends TransactionConcurrency {

    override def apply(row: ReadableRow, state: QueryState): AnyValue = {
      concurrency match {
        case Some(expr) => expr(row, state)
        case None       => Values.longValue(0L)
      }
    }

    override def rewrite(f: Expression => Expression): Expression = concurrency match {
      case Some(expr) => f(Concurrent(Some(expr.rewrite(f))))
      case None       => f(this)
    }
    override def arguments: collection.Seq[Expression] = concurrency.toSeq
    override def children: collection.Seq[AstNode[_]] = concurrency.toSeq
  }
}
