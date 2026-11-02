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

import org.neo4j.cypher.internal.ast.AstConstructionTestSupport
import org.neo4j.cypher.internal.expressions.Expression
import org.neo4j.cypher.internal.expressions.LabelToken
import org.neo4j.cypher.internal.expressions.PropertyKeyToken
import org.neo4j.cypher.internal.expressions.RelationshipTypeToken
import org.neo4j.cypher.internal.util.LabelId
import org.neo4j.cypher.internal.util.PropertyKeyId
import org.neo4j.cypher.internal.util.RelTypeId
import org.neo4j.cypher.internal.util.symbols.CTAny
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

class SearchImplicitPredicatesTest extends AnyFunSuite with Matchers with AstConstructionTestSupport {
  private val embedding = PropertyKeyToken("embedding", PropertyKeyId(0))
  private val movie = LabelToken("Movie", LabelId(0))
  private val other = LabelToken("Other", LabelId(1))
  private val acted = RelationshipTypeToken("ACTED_IN", RelTypeId(1))
  private val directed = RelationshipTypeToken("DIRECTED", RelTypeId(0))

  Seq[(String, Expression, Option[PropertyKeyToken], Seq[LabelToken], Boolean)](
    ("single indexed label", hasLabels("n", "Movie"), Some(embedding), Seq(movie), true),
    ("index label subset", hasLabels("n", "Movie"), Some(embedding), Seq(movie, other), false),
    ("another binding", hasLabels("m", "Movie"), Some(embedding), Seq(movie), false),
    ("embedding existence", isNotNull(prop("n", "embedding")), Some(embedding), Seq(movie), true),
    ("another property", isNotNull(prop("n", "other")), Some(embedding), Seq(movie), false),
    ("no guaranteed property", isNotNull(prop("n", "embedding")), None, Seq(movie), false),
    ("a guaranteed OR branch", ors(hasLabels("n", "Movie"), isNotNull(prop("n", "other"))), None, Seq(movie), true),
    (
      "complete label disjunction",
      ors(hasLabels("n", "Movie"), hasLabels("n", "Other")),
      None,
      Seq(movie, other),
      true
    ),
    (
      "superset label disjunction",
      ors(hasLabels("n", "Movie"), hasLabels("n", "Other"), hasLabels("n", "Book")),
      None,
      Seq(movie, other),
      true
    ),
    ("combined label disjunction", hasAnyLabel("n", "Movie", "Other"), None, Seq(movie, other), true),
    ("wildcard label", hasALabel("n"), None, Seq(movie, other), true),
    ("label conjunction", ands(hasLabels("n", "Movie"), hasLabels("n", "Other")), None, Seq(movie, other), false),
    ("additional excluded label", not(hasLabels("n", "Book")), None, Seq(movie), false),
    ("dynamic label", hasDynamicLabels(varFor("n"), parameter("labels", CTAny)), None, Seq(movie), false)
  ).foreach { case (name, predicate, property, labels, implied) =>
    test(s"node SEARCH implication: $name") {
      SearchImplicitPredicates.solvedNodePredicates(varFor("n"), property, labels, Set(predicate)) shouldEqual
        (if (implied) Set(predicate) else Set.empty)
    }
  }

  test("relationship SEARCH guarantees its single type and embedding, but not other properties") {
    val predicates =
      Set[Expression](hasTypes("r", "DIRECTED"), isNotNull(prop("r", "embedding")), isNotNull(prop("r", "other")))
    SearchImplicitPredicates.solvedRelationshipPredicates(
      varFor("r"),
      Some(embedding),
      Seq(directed),
      predicates
    ) shouldEqual
      Set(hasTypes("r", "DIRECTED"), isNotNull(prop("r", "embedding")))
  }

  Seq[(String, Expression, Boolean)](
    ("complete type disjunction", ors(hasTypes("r", "DIRECTED"), hasTypes("r", "ACTED_IN")), true),
    (
      "superset type disjunction",
      ors(hasTypes("r", "DIRECTED"), hasTypes("r", "ACTED_IN"), hasTypes("r", "OTHER")),
      true
    ),
    ("type subset", hasTypes("r", "DIRECTED"), false),
    ("excluded non-index type", not(hasTypes("r", "OTHER")), true),
    ("excluded index type", not(hasTypes("r", "DIRECTED")), false),
    ("another binding", hasTypes("s", "DIRECTED"), false),
    ("type conjunction", ands(hasTypes("r", "DIRECTED"), hasTypes("r", "ACTED_IN")), false),
    ("dynamic type", hasDynamicType(varFor("r"), parameter("types", CTAny)), false)
  ).foreach { case (name, predicate, implied) =>
    test(s"relationship SEARCH implication: $name") {
      SearchImplicitPredicates.solvedRelationshipPredicates(
        varFor("r"),
        None,
        Seq(directed, acted),
        Set(predicate)
      ) shouldEqual
        (if (implied) Set(predicate) else Set.empty)
    }
  }

  Seq[(String, Expression, Boolean)](
    ("nested label tautology", not(ands(hasLabels("n", "Book"), not(hasLabels("n", "Book")))), true),
    ("negated index-coverage conjunction", not(ands(not(hasLabels("n", "Movie")), not(hasLabels("n", "Other")))), true),
    ("label XOR tautology", xor(hasLabels("n", "Movie"), not(hasLabels("n", "Movie"))), true),
    ("tautology on another binding", not(ands(hasLabels("m", "Book"), not(hasLabels("m", "Book")))), false),
    ("negated property predicate", not(isNotNull(prop("n", "other"))), false)
  ).foreach { case (name, predicate, implied) =>
    test(s"compound node SEARCH implication: $name") {
      SearchImplicitPredicates.solvedNodePredicates(varFor("n"), None, Seq(movie, other), Set(predicate)) shouldEqual
        (if (implied) Set(predicate) else Set.empty)
    }
  }

  Seq(Seq(movie) -> true, Seq(movie, other) -> false).foreach { case (labels, implied) =>
    test(s"compound wildcard SEARCH implication for index labels ${labels.map(_.name).mkString("|")}") {
      val predicate = not(ands(hasALabel("n"), not(hasLabels("n", "Movie"))))

      SearchImplicitPredicates.solvedNodePredicates(varFor("n"), None, labels, Set(predicate)) shouldEqual
        (if (implied) Set(predicate) else Set.empty)
    }

    test(s"combined label and property SEARCH implication for index labels ${labels.map(_.name).mkString("|")}") {
      val predicate = ors(
        ands(hasLabels("n", "Movie"), isNotNull(prop("n", "embedding"))),
        equals(prop("n", "other"), literalInt(1))
      )

      SearchImplicitPredicates.solvedNodePredicates(varFor("n"), Some(embedding), labels, Set(predicate)) shouldEqual
        (if (implied) Set(predicate) else Set.empty)
    }
  }

  Seq(9 -> true, 10 -> false).foreach { case (additionalNames, implied) =>
    test(s"node proof limit with ${additionalNames + 3} distinct names") {
      val labels = (0 until additionalNames).map(i => hasLabels("n", s"Label$i"))
      val tautology = not(ands((Seq(hasLabels("n", "Book"), not(hasLabels("n", "Book"))) ++ labels)*))
      SearchImplicitPredicates.solvedNodePredicates(varFor("n"), None, Seq(movie, other), Set(tautology)) shouldEqual
        (if (implied) Set(tautology) else Set.empty)
    }
  }

  test("the relationship index implies a compound exclusion of impossible types") {
    val predicate = not(ors(hasTypes("r", "OTHER"), hasTypes("r", "UNRELATED")))
    SearchImplicitPredicates.solvedRelationshipPredicates(
      varFor("r"),
      None,
      Seq(directed, acted),
      Set(predicate)
    ) shouldEqual
      Set(predicate)
  }

}
