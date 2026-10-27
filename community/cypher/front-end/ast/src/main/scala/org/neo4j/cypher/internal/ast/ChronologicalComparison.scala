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
package org.neo4j.cypher.internal.ast

import org.neo4j.cypher.internal.expressions.BinaryPredicateExpression
import org.neo4j.cypher.internal.expressions.Expression
import org.neo4j.cypher.internal.expressions.ExpressionTypeSignature
import org.neo4j.cypher.internal.expressions.TypeSignature
import org.neo4j.cypher.internal.util.InputPosition
import org.neo4j.cypher.internal.util.symbols.CTAny
import org.neo4j.cypher.internal.util.symbols.CTBoolean

trait ChronologicalComparison extends BinaryPredicateExpression {

  def negated: Boolean
  protected def operatorSymbol: String

  def expressionName: String = s"IS $operatorSymbol"

  final override def canonicalOperatorSymbol: String =
    if (negated) s"IS NOT $operatorSymbol" else s"IS $operatorSymbol"

  override val signatures: Vector[ExpressionTypeSignature] = Vector(
    TypeSignature(argumentTypes = Vector(CTAny, CTAny), outputType = CTBoolean)
  )
}

case class IsBefore(lhs: Expression, rhs: Expression)(val position: InputPosition)
    extends ChronologicalComparison {
  override def negated: Boolean = false
  override protected def operatorSymbol: String = "BEFORE"
}

case class IsNotBefore(lhs: Expression, rhs: Expression)(val position: InputPosition)
    extends ChronologicalComparison {
  override def negated: Boolean = true
  override protected def operatorSymbol: String = "BEFORE"
}

case class IsAfter(lhs: Expression, rhs: Expression)(val position: InputPosition)
    extends ChronologicalComparison {
  override def negated: Boolean = false
  override protected def operatorSymbol: String = "AFTER"
}

case class IsNotAfter(lhs: Expression, rhs: Expression)(val position: InputPosition)
    extends ChronologicalComparison {
  override def negated: Boolean = true
  override protected def operatorSymbol: String = "AFTER"
}

case class IsSameInstant(lhs: Expression, rhs: Expression)(val position: InputPosition)
    extends ChronologicalComparison {
  override def negated: Boolean = false
  override protected def operatorSymbol: String = "SAME INSTANT"
}

case class IsNotSameInstant(lhs: Expression, rhs: Expression)(val position: InputPosition)
    extends ChronologicalComparison {
  override def negated: Boolean = true
  override protected def operatorSymbol: String = "SAME INSTANT"
}

case class IsSameRepresentation(lhs: Expression, rhs: Expression)(val position: InputPosition)
    extends ChronologicalComparison {
  override def negated: Boolean = false
  override protected def operatorSymbol: String = "SAME REPRESENTATION"
}

case class IsNotSameRepresentation(lhs: Expression, rhs: Expression)(val position: InputPosition)
    extends ChronologicalComparison {
  override def negated: Boolean = true
  override protected def operatorSymbol: String = "SAME REPRESENTATION"
}
