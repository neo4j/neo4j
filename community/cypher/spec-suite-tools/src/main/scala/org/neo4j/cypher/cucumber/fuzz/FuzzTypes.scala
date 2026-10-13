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
import org.neo4j.cypher.internal.ast.IsTyped
import org.neo4j.cypher.internal.parser.AstParserFactory
import org.neo4j.cypher.internal.util.Neo4jCypherExceptionFactory
import org.neo4j.cypher.internal.util.symbols

import scala.jdk.CollectionConverters.ListHasAsScala
import scala.jdk.CollectionConverters.MapHasAsScala

sealed abstract class FuzzType(val name: String) {
  final override def toString: String = name
}

object FuzzType {
  case object StringType extends FuzzType("STRING")
  case object IntegerType extends FuzzType("INTEGER")
  case object FloatType extends FuzzType("FLOAT")
  case object BooleanType extends FuzzType("BOOLEAN")
  case object ListType extends FuzzType("LIST")
  case object MapType extends FuzzType("MAP")
  case object AnyType extends FuzzType("ANY")

  val supported: Seq[String] =
    Seq("STRING", "INTEGER", "FLOAT", "BOOLEAN", "LIST<...>", "MAP", "ANY", "each optionally NOT NULL")

  def of(value: AnyRef): Option[FuzzType] = value match {
    case null                   => None
    case _: java.lang.String    => Some(StringType)
    case _: java.lang.Long      => Some(IntegerType)
    case _: java.lang.Double    => Some(FloatType)
    case _: java.lang.Boolean   => Some(BooleanType)
    case _: java.util.List[_]   => Some(ListType)
    case _: java.util.Map[_, _] => Some(MapType)
    case _                      => None
  }
}

/**
 * Reads Cypher's own type notation, for example `STRING`, `STRING NOT NULL`, `LIST<STRING>` or `ANY`,
 * using the real grammar rather than a bespoke one so a feature file never has to learn a second notation.
 *
 * Inner types are parsed and then discarded: the generator's rules are driven by the seed value, not by
 * the element type of a list or map.
 */
object FuzzTypeNotation {

  /** The notation for the types below is identical in both versions, so one parser covers both. */
  private val NotationVersion = CypherVersion.Cypher25

  def parse(notation: String): (FuzzType, Boolean) = {
    val cypherType = parseCypherType(notation)
    (fuzzType(cypherType, notation), !cypherType.isNullable)
  }

  private def parseCypherType(notation: String): symbols.CypherType = {
    val query = s"null IS :: $notation"
    val parsed =
      try {
        AstParserFactory(NotationVersion)(query, Neo4jCypherExceptionFactory(query, None), None, Seq.empty).expression()
      } catch {
        case e: RuntimeException =>
          throw new IllegalArgumentException(s"'$notation' is not a Cypher type: ${e.getMessage}", e)
      }
    parsed match {
      case IsTyped(_, cypherType) => cypherType
      case _                      => throw new IllegalArgumentException(s"'$notation' is not a Cypher type")
    }
  }

  private def fuzzType(cypherType: symbols.CypherType, notation: String): FuzzType = cypherType match {
    case _: symbols.StringType  => FuzzType.StringType
    case _: symbols.IntegerType => FuzzType.IntegerType
    case _: symbols.FloatType   => FuzzType.FloatType
    case _: symbols.BooleanType => FuzzType.BooleanType
    case _: symbols.ListType    => FuzzType.ListType
    case _: symbols.MapType     => FuzzType.MapType
    case _: symbols.AnyType     => FuzzType.AnyType
    case other => throw new IllegalArgumentException(
        s"'$notation' is a Cypher type the fuzzed expression generator does not support" +
          s" (${other.description}), expected one of ${FuzzType.supported.mkString(", ")}"
      )
  }
}

/**
 * The Cypher source text of a value, used both for leaves of a generated expression and to keep
 * generated text independent of the notation the feature file happened to use.
 */
object FuzzLiteral {

  private val SymbolicName = "[a-zA-Z_][a-zA-Z0-9_]*".r

  def print(value: AnyRef): String = value match {
    case null                 => "null"
    case s: java.lang.String  => quote(s)
    case l: java.lang.Long    => l.toString
    case b: java.lang.Boolean => b.toString
    case d: java.lang.Double  => printDouble(d)
    case l: java.util.List[_] => l.asScala.map(v => print(v.asInstanceOf[AnyRef])).mkString("[", ", ", "]")
    case m: java.util.Map[_, _] => m.asScala
        .map { case (k, v) => s"${mapKey(String.valueOf(k))}: ${print(v.asInstanceOf[AnyRef])}" }
        .mkString("{", ", ", "}")
    case other => throw new IllegalArgumentException(
        s"Values of type ${other.getClass.getSimpleName} cannot be used to seed a fuzzed expression"
      )
  }

  def quote(s: String): String = "'" + s.replace("\\", "\\\\").replace("'", "\\'") + "'"

  def mapKey(key: String): String = key match {
    case SymbolicName() => key
    case _              => "`" + key.replace("`", "``") + "`"
  }

  private def printDouble(d: java.lang.Double): String = {
    if (d.isNaN) "NaN"
    else if (d == java.lang.Double.POSITIVE_INFINITY) "Infinity"
    else if (d == java.lang.Double.NEGATIVE_INFINITY) "-Infinity"
    else if (java.lang.Double.doubleToRawLongBits(d) == java.lang.Double.doubleToRawLongBits(-0.0d)) {
      throw new IllegalArgumentException(
        "-0.0 cannot seed a fuzzed expression, no Cypher source text evaluates to negative zero"
      )
    } else {
      d.toString
    }
  }

  /** Rejects values that have no Cypher literal at all, so that leaves are always expressible. */
  def validate(value: AnyRef): Unit = {
    print(value)
    ()
  }
}
