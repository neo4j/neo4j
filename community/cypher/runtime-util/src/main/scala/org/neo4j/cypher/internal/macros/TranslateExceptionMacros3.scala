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
package org.neo4j.cypher.internal.macros

object TranslateExceptionMacros3 {

  /**
   * Wraps an expression in a try-catch block. The catch block rethrows kernel exceptions as cypher exceptions, plus some other mapping rules.
   *
   * @param f the function to wrap in try catch
   * @param tokenNameLookup this should be of type `TokenNameLookup`, which will also be checked by the compiler during macro expansion.
   *                        We avoid declaring this here to avoid circular dependencies.
   */
  inline def translateException[A](inline tokenNameLookup: org.neo4j.common.TokenNameLookup, inline f: A): A = {
    try {
      f
    } catch {
      case e: org.neo4j.exceptions.KernelException =>
        throw org.neo4j.exceptions.CypherExecutionException.wrapKernelException(e.getUserMessage(tokenNameLookup), e)

      case e: org.neo4j.graphdb.ConstraintViolationException =>
        throw new org.neo4j.exceptions.ConstraintViolationException(e.getMessage, e)

      case e: org.neo4j.kernel.api.exceptions.ResourceCloseFailureException =>
        throw new org.neo4j.exceptions.CypherExecutionException(e.getMessage, e)

      case e: java.lang.ArithmeticException =>
        throw org.neo4j.exceptions.ArithmeticException.wrappedArithmeticException("", "", e)
    }
  }
}
