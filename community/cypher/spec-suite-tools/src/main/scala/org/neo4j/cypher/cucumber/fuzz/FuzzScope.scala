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
package org.neo4j.cypher.cucumber.fuzz

import org.neo4j.cypher.internal.CypherVersion
import org.neo4j.cypher.internal.expressions.Variable
import org.neo4j.cypher.internal.frontend.phases.parserTransformers.scoping.ScopeSurveyor
import org.neo4j.cypher.internal.parser.AstParserFactory
import org.neo4j.cypher.internal.util.Neo4jCypherExceptionFactory

/**
 * The variables a generated expression may refer to, found by standing a marker variable in for each
 * placeholder and asking the scope survey what is available where the marker landed.
 *
 * Scope is read from the survey rather than from semantic analysis, and the survey needs only a parsed
 * statement, so nothing here depends on a compilation pipeline.
 */
object FuzzScope {

  private val MarkerPrefix = "__fzscope_"

  /**
   * Variables in scope at every occurrence of each name. A name used in several places yields the
   * intersection, so one generated expression stays valid at all of them. Names absent from the result
   * have no usable scope, which is also what a query that does not parse yields for every name.
   */
  def survey(cypher: String, names: Seq[String], version: CypherVersion): Map[String, Seq[String]] =
    try {
      val text = names.foldLeft(cypher) { (current, name) =>
        current
          .replace(s"**$name.expr**", marker(name))
          .replace(s"**$name**", marker(name))
      }
      val statement = AstParserFactory(version)(
        text,
        Neo4jCypherExceptionFactory(text, None),
        None,
        Seq.empty
      ).singleStatement()
      val scopeState = ScopeSurveyor.run(statement, None, version, Seq.empty)

      names.flatMap { name =>
        val occurrences = statement.folder.treeCollect[Variable] {
          case variable: Variable if variable.name == marker(name) => variable
        }
        val perOccurrence = occurrences.map(occurrence =>
          scopeState.getAllIncoming(occurrence).map(_.name).filterNot(_.startsWith(MarkerPrefix))
        )
        if (perOccurrence.isEmpty) None
        else Some(name -> perOccurrence.reduce(_ intersect _).toSeq.sorted)
      }.toMap
    } catch {
      case _: Exception => Map.empty
    }

  private def marker(name: String): String = MarkerPrefix + name
}
