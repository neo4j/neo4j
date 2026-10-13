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

import org.neo4j.cypher.cucumber.fuzz.FuzzExpressions.Candidate
import org.neo4j.cypher.cucumber.fuzz.FuzzExpressions.Known
import org.neo4j.cypher.cucumber.fuzz.FuzzExpressions.MaxDepth
import org.neo4j.cypher.cucumber.fuzz.FuzzExpressions.Opaque
import org.neo4j.cypher.cucumber.fuzz.FuzzExpressions.Term
import org.neo4j.cypher.cucumber.fuzz.FuzzType.AnyType
import org.neo4j.cypher.cucumber.fuzz.FuzzType.BooleanType
import org.neo4j.cypher.cucumber.fuzz.FuzzType.FloatType
import org.neo4j.cypher.cucumber.fuzz.FuzzType.IntegerType
import org.neo4j.cypher.cucumber.fuzz.FuzzType.ListType
import org.neo4j.cypher.cucumber.fuzz.FuzzType.MapType
import org.neo4j.cypher.cucumber.fuzz.FuzzType.StringType
import org.neo4j.cypher.internal.CypherVersion

import scala.jdk.CollectionConverters.ListHasAsScala
import scala.jdk.CollectionConverters.MapHasAsScala
import scala.util.Random

/**
 * Generates Cypher expression source text that is equal, by construction, to a seed.
 *
 * Every rewrite here preserves the value of the term it replaces, so the framework never has to
 * evaluate Cypher to know what a generated expression yields. Rules that only hold for some values
 * are offered only when the value is known and the condition checked; rules that only hold in some
 * Cypher versions carry the versions they are valid in.
 *
 * `scope` names variables the expression may refer to. Their types are unknown, so they are only ever
 * placed where the value is discarded and never evaluated.
 */
final class FuzzExpressions(versions: Set[CypherVersion], random: Random, scope: Seq[String] = Seq.empty) {

  /** `notNull` is only consulted for an `ExpressionSeed`: a `ValueSeed`'s nullity is instead read
   * straight off `value`, since a literal value's nullity is always already known.
   */
  def generate(declaredType: FuzzType, seed: FuzzSeed, notNull: Boolean, budget: Int): String = seed match {
    case ValueSeed(value) =>
      FuzzLiteral.validate(value)
      generate(declaredType, Known(value), budget, 0)
    case ExpressionSeed(text) =>
      generate(declaredType, Opaque(text, notNull), budget, 0)
  }

  private def generate(t: FuzzType, term: Term, budget: Int, depth: Int): String = {
    val candidates =
      if (budget <= 0 || depth >= MaxDepth) Seq.empty
      else (universal(t, term, budget - 1, depth) ++ specific(t, term, budget - 1, depth))
        .filter(c => versions.subsetOf(c.versions))

    paren(pick(candidates) match {
      case Some(candidate) => candidate.build()
      case None            => leaf(term)
    })
  }

  private def leaf(term: Term): String = term match {
    case Known(value)    => FuzzLiteral.print(value)
    case Opaque(text, _) => text
  }

  private def universal(t: FuzzType, term: Term, budget: Int, depth: Int): Seq[Candidate] = {
    def e = generate(t, term, budget, depth + 1)
    def junk = junkOf(t, junkBudget(budget), depth + 1)
    def junk2 = junkOf(t, junkBudget(budget), depth + 1)
    def taut = generate(BooleanType, Known(java.lang.Boolean.TRUE), junkBudget(budget), depth + 1)
    def contra = generate(BooleanType, Known(java.lang.Boolean.FALSE), junkBudget(budget), depth + 1)
    val v = s"__fz$depth"
    val acc = s"__fzacc$depth"

    val always = Seq(
      candidate(2)(s"head([$e])"),
      candidate(2)(s"[$e][0]"),
      candidate(2)(s"last([$e])"),
      candidate(1)(s"[$junk, $e][1]"),
      candidate(1)(s"last([$junk, $e])"),
      candidate(2)(s"{$v: $e}.$v"),
      candidate(1)(s"[$v IN [$e] | $v][0]"),
      candidate(1)(s"coalesce(null, $e)"),
      candidate(2)(s"CASE WHEN $taut THEN $e ELSE $junk END"),
      candidate(2)(s"CASE WHEN $contra THEN $junk ELSE $e END"),
      // Low weight: a subquery is much more expensive to plan than a function call, so this should fire
      // rarely, not often. Round-trips through real subquery planning rather than a list literal, which a
      // one-row, one-column COLLECT preserves for any type.
      candidate(1)(s"head(COLLECT { RETURN $e })"),
      // reduce() over an empty list never evaluates its update expression, so it returns the initial
      // accumulator unchanged -- true for any type of e, not just lists.
      candidate(1)(s"reduce($acc = $e, $v IN [] | $acc)"),
      // The WHEN always fires, so the ELSE this searched form would otherwise need (yielding NULL if
      // omitted) is never reached.
      candidate(2)(s"CASE WHEN $taut THEN $e END"),
      // Simple-form CASE on a fixed discriminant of our own choosing: it never touches e's actual value
      // or type, so unlike comparing e to itself there is no reflexive-equality risk (e.g. float NaN).
      candidate(2)(s"CASE 0 WHEN 0 THEN $e END"),
      candidate(2)(s"CASE 0 WHEN 1 THEN $junk ELSE $e END"),
      // Wider searched forms: a dead branch flanking the live one on either side, reusing the same
      // taut/contra soundness as the two-branch forms above.
      candidate(1)(s"CASE WHEN $contra THEN $junk WHEN $taut THEN $e ELSE $junk2 END"),
      candidate(1)(s"CASE WHEN $taut THEN $e WHEN $contra THEN $junk ELSE $junk2 END")
    )

    always ++
      when(isNonNull(term))(candidate(2)(s"coalesce($e, $junk)")) ++
      woven(t, term, budget, depth)
  }

  /**
   * Rewrites that reach out to a variable from the query the expression is spliced into, so that the
   * expression depends on the row rather than only on literals.
   *
   * A surveyed variable has no known type and may be null, a node, or a list, so each site below leaves
   * it unevaluated: it fills a branch that is not taken, or a list element that is not selected. A site
   * that inspected the variable would be unsound for a null OPTIONAL MATCH variable and for a
   * quantified path pattern group variable, and neither shows up in ordinary testing.
   */
  private def woven(t: FuzzType, term: Term, budget: Int, depth: Int): Seq[Candidate] = {
    if (scope.isEmpty) Seq.empty
    else {
      def e = generate(t, term, budget, depth + 1)
      def variable = scope(random.nextInt(scope.size))
      def taut = generate(BooleanType, Known(java.lang.Boolean.TRUE), junkBudget(budget), depth + 1)

      Seq(
        candidate(2)(s"CASE WHEN $taut THEN $e ELSE $variable END"),
        candidate(2)(s"head([$e, $variable])"),
        candidate(1)(s"[$e, $variable][0]"),
        candidate(1)(s"last([$variable, $e])"),
        candidate(1)(s"[$variable, $e][1]"),
        // COUNT/EXISTS of a one-row subquery only depend on row cardinality, never on the projected
        // value, so both conditions below are true regardless of what variable actually is -- unlike the
        // other sites here, the variable is genuinely evaluated (projected), just never inspected.
        candidate(1)(s"CASE WHEN COUNT { RETURN $variable } = 1 THEN $e ELSE $variable END"),
        candidate(1)(s"CASE WHEN EXISTS { RETURN $variable } THEN $e ELSE $variable END")
      ) ++ when(isNonNull(term))(candidate(2)(s"coalesce($e, $variable)"))
    }
  }

  private def specific(t: FuzzType, term: Term, budget: Int, depth: Int): Seq[Candidate] = t match {
    case StringType  => string(term, budget, depth)
    case IntegerType => integer(term, budget, depth)
    case FloatType   => float(term, budget, depth)
    case BooleanType => boolean(term, budget, depth)
    case ListType    => list(term, budget, depth)
    case MapType     => map(term, budget, depth)
    case AnyType     => Seq.empty
  }

  private def string(term: Term, budget: Int, depth: Int): Seq[Candidate] = {
    def e = generate(StringType, term, budget, depth + 1)
    def empty = generate(StringType, Known(""), junkBudget(budget), depth + 1)
    def junkStr = junkOf(StringType, junkBudget(budget), depth + 1)

    val valueIndependent = Seq(
      candidate(3)(s"$empty + $e"),
      candidate(3)(s"$e + $empty"),
      candidate(3)(s"reverse(reverse($e))"),
      candidate(2)(s"toString($e)"),
      candidate(2)(s"substring($e, 0)")
    )

    val valueDependent = known[String](term).toSeq.flatMap { s =>
      val ascii = s.forall(_ < 128)
      val untrimmed = s.nonEmpty &&
        (Character.isWhitespace(s.codePointAt(0)) || Character.isWhitespace(s.codePointBefore(s.length)))
      val separator = separatorNotIn(s)

      when(ascii)(candidate(3)(s"left($e + $junkStr, ${s.length})")) ++
        when(ascii)(candidate(3)(s"substring($e + $junkStr, 0, ${s.length})")) ++
        when(!untrimmed)(candidate(2)(s"trim($e)")) ++
        when(!untrimmed)(candidate(1)(s"ltrim($e)")) ++
        when(!untrimmed)(candidate(1)(s"rtrim($e)")) ++
        when(ascii && s == s.toLowerCase)(candidate(2)(s"toLower($e)")) ++
        when(ascii && s == s.toUpperCase)(candidate(2)(s"toUpper($e)")) ++
        separator.toSeq.flatMap { sep =>
          Seq(
            candidate(2)(s"replace($e, ${FuzzLiteral.quote(sep)}, $junkStr)"),
            candidate(2)(s"split($e, ${FuzzLiteral.quote(sep)})[0]"),
            candidate(2, Set(CypherVersion.Cypher25))(
              s"replace($e, ${FuzzLiteral.quote(sep)}, $junkStr, ${random.nextInt(3) + 1})"
            )
          )
        }
    }

    valueIndependent ++ valueDependent
  }

  private def integer(term: Term, budget: Int, depth: Int): Seq[Candidate] = {
    def e = generate(IntegerType, term, budget, depth + 1)

    val valueIndependent = Seq(
      candidate(3)(s"$e + 0"),
      candidate(2)(s"0 + $e"),
      candidate(2)(s"$e - 0"),
      candidate(3)(s"$e * 1"),
      candidate(2)(s"1 * $e"),
      candidate(2)(s"$e / 1"),
      candidate(2)(s"toInteger($e)")
    )

    val valueDependent = known[java.lang.Long](term).toSeq.flatMap { boxed =>
      val n = boxed.longValue()
      val split = splitSum(n).map { case (a, b) =>
        val left = generate(IntegerType, Known(java.lang.Long.valueOf(a)), budget / 2, depth + 1)
        val right = generate(IntegerType, Known(java.lang.Long.valueOf(b)), budget / 2, depth + 1)
        candidate(5)(s"$left + $right")
      }
      val scaled = scaleFactor(n).map(k => candidate(2)(s"($e * $k) / $k"))
      val r = 1 + random.nextInt(8)
      val modulus = if (n >= 0 && n < Long.MaxValue - r) Some(n + r) else None

      split.toSeq ++
        scaled.toSeq ++
        when(n != Long.MinValue)(candidate(2)(s"-(-$e)")) ++
        when(n >= 0)(candidate(2)(s"abs($e)")) ++
        modulus.toSeq.map(m => candidate(2)(s"$e % $m"))
    }

    valueIndependent ++ valueDependent
  }

  private def float(term: Term, budget: Int, depth: Int): Seq[Candidate] = {
    def e = generate(FloatType, term, budget, depth + 1)

    val valueIndependent = Seq(
      candidate(3)(s"$e * 1.0"),
      candidate(2)(s"$e / 1.0"),
      candidate(3)(s"-(-$e)"),
      candidate(2)(s"toFloat($e)")
    )

    val valueDependent = known[java.lang.Double](term).toSeq.flatMap { boxed =>
      val d = boxed.doubleValue()
      when(d != 0.0d)(candidate(2)(s"$e + 0.0")) ++ when(d > 0.0d)(candidate(2)(s"abs($e)"))
    }

    valueIndependent ++ valueDependent
  }

  private def boolean(term: Term, budget: Int, depth: Int): Seq[Candidate] = {
    def e = generate(BooleanType, term, budget, depth + 1)
    val v = s"__fz$depth"

    val valueIndependent = Seq(
      candidate(3)(s"NOT (NOT $e)"),
      candidate(2)(s"$e AND true"),
      candidate(2)(s"true AND $e"),
      candidate(2)(s"$e OR false"),
      candidate(2)(s"false OR $e"),
      candidate(2)(s"$e XOR false"),
      candidate(2)(s"$e = true"),
      candidate(1)(s"toBoolean($e)")
    )

    // Unlike the rules above, these discard e entirely rather than wrapping it, so they are sound only
    // when the boolean value is known to already be true (or false) -- never for an Opaque term, where
    // the real value might be the other one.
    val valueDependent = known[java.lang.Boolean](term).toSeq.flatMap { value =>
      if (value.booleanValue()) FuzzExpressions.tautologies else FuzzExpressions.contradictions
    }.map(candidate(2)(_))

    // A single-element list makes all/any/single reduce to that element's own truth value, and none to
    // its negation (no element satisfies NOT x iff x is true) -- null differs from false, so these need
    // the same non-null guard as the CASE form above.
    val nonNullOnly =
      if (isNonNull(term))
        Seq(
          candidate(2)(s"CASE WHEN $e THEN true ELSE false END"),
          candidate(1)(s"all($v IN [$e] WHERE $v)"),
          candidate(1)(s"any($v IN [$e] WHERE $v)"),
          candidate(1)(s"single($v IN [$e] WHERE $v)"),
          candidate(1)(s"none($v IN [$e] WHERE NOT $v)")
        )
      else Seq.empty

    valueIndependent ++ valueDependent ++ nonNullOnly
  }

  private def list(term: Term, budget: Int, depth: Int): Seq[Candidate] = {
    def e = generate(ListType, term, budget, depth + 1)
    def junk = junkOf(AnyType, junkBudget(budget), depth + 1)
    val v = s"__fz$depth"
    val acc = s"__fzacc$depth"

    val valueIndependent = Seq(
      candidate(3)(s"$e + []"),
      candidate(2)(s"[] + $e"),
      candidate(3)(s"reverse(reverse($e))"),
      candidate(3)(s"[$v IN $e | $v]"),
      candidate(2)(s"[$v IN $e WHERE true | $v]"),
      candidate(2)(s"$e[0..]"),
      candidate(2)(s"tail([$junk] + $e)"),
      // Rebuilds the list one element at a time, in order, via reduce -- the result equals e regardless
      // of its contents.
      candidate(2)(s"reduce($acc = [], $v IN $e | $acc + [$v])")
    )

    val valueDependent = known[java.util.List[_]](term).toSeq.flatMap { elements =>
      val values = elements.asScala.map(_.asInstanceOf[AnyRef]).toSeq
      val rebuilt = candidate(4) {
        val perElement = math.max(0, budget / math.max(1, values.size))
        values
          .map(value => generate(FuzzType.of(value).getOrElse(AnyType), Known(value), perElement, depth + 1))
          .mkString("[", ", ", "]")
      }
      Seq(rebuilt, candidate(2)(s"$e[0..${values.size}]"))
    }

    valueIndependent ++ valueDependent
  }

  private def map(term: Term, budget: Int, depth: Int): Seq[Candidate] = {
    known[java.util.Map[_, _]](term).toSeq.map { entries =>
      candidate(4) {
        val pairs = entries.asScala.toSeq
        val perEntry = math.max(0, budget / math.max(1, pairs.size))
        pairs
          .map { case (key, value) =>
            val v = value.asInstanceOf[AnyRef]
            val name = FuzzLiteral.mapKey(String.valueOf(key))
            s"$name: ${generate(FuzzType.of(v).getOrElse(AnyType), Known(v), perEntry, depth + 1)}"
          }
          .mkString("{", ", ", "}")
      }
    }
  }

  private def junkOf(t: FuzzType, budget: Int, depth: Int): String = {
    val concrete = if (t == AnyType) oneOf(Seq(StringType, IntegerType, FloatType, BooleanType, ListType)) else t
    generate(concrete, Known(oneOf(FuzzExpressions.junkValues(concrete))), budget, depth)
  }

  private def separatorNotIn(s: String): Option[String] =
    FuzzExpressions.Separators.filterNot(s.contains) match {
      case Nil        => None
      case candidates => Some(oneOf(candidates))
    }

  private def splitSum(n: Long): Option[(Long, Long)] = {
    val a = (random.nextInt(21) - 10).toLong
    try Some((a, Math.subtractExact(n, a)))
    catch { case _: ArithmeticException => None }
  }

  private def scaleFactor(n: Long): Option[Int] = {
    val k = random.nextInt(7) + 2
    try {
      Math.multiplyExact(n, k.toLong)
      Some(k)
    } catch { case _: ArithmeticException => None }
  }

  private def known[A](term: Term)(implicit tag: scala.reflect.ClassTag[A]): Option[A] = term match {
    case Known(value) if value != null && tag.runtimeClass.isInstance(value) => Some(value.asInstanceOf[A])
    case _                                                                   => None
  }

  private def isNonNull(term: Term): Boolean = term match {
    case Known(value)       => value != null
    case Opaque(_, nonNull) => nonNull
  }

  private def junkBudget(budget: Int): Int = math.min(budget / 2, 2)

  private def candidate(weight: Int, versions: Set[CypherVersion] = CypherVersion.values().toSet)(
    build: => String
  ): Candidate = Candidate(weight, versions, () => build)

  private def when(condition: Boolean)(candidate: => Candidate): Seq[Candidate] =
    if (condition) Seq(candidate) else Seq.empty

  private def pick(candidates: Seq[Candidate]): Option[Candidate] = {
    val total = candidates.map(_.weight).sum
    if (total <= 0) None
    else {
      var remaining = random.nextInt(total)
      candidates.find { c =>
        remaining -= c.weight
        remaining < 0
      }
    }
  }

  private def oneOf[A](values: Seq[A]): A = values(random.nextInt(values.size))

  private def paren(text: String): String = "(" + text + ")"
}

object FuzzExpressions {

  val MaxDepth = 6

  private val Separators = List("~", "|", "#", "@", "^")

  /**
   * A bound name for a subquery-internal UNWIND, never a real author variable: every other synthetic
   * name in this file (`__fz$depth`, `FuzzScope`'s `__fzscope_`) relies on the same assumption. It never
   * needs per-depth uniqueness -- it lives inside its own private subquery scope, isolated by Cypher's
   * block scoping from sibling subqueries and from whatever surrounds them.
   */
  private val UnwindVariable = "__fzsub"

  /** Constant text that always evaluates to true, independent of any hole. Consumed by every CASE rule
   * and every weaving site, so widening this list widens the syntactic variety of generated output
   * everywhere without touching the rest of the rule table.
   *
   * The subquery-expression forms are update-clause-free and touch no graph state (FINISH is rejected
   * inside all three of EXISTS/COUNT/COLLECT, so an empty result is built with `UNWIND []` instead),
   * matching the same "never side-effecting, never data-dependent" bar as everything else here.
   */
  private val tautologies: Seq[String] =
    Seq(
      "1 = 1",
      "[] = []",
      "NOT false",
      "size([]) = 0",
      "isEmpty([])",
      "EXISTS { RETURN 1 }",
      "COUNT { RETURN 1 } = 1",
      "1 IN COLLECT { RETURN 1 }",
      // A list predicate never evaluates its WHERE clause for an empty list, so the predicate text is
      // irrelevant -- all/none are vacuously true (there is no element to fail either check).
      s"all($UnwindVariable IN [] WHERE true)",
      s"none($UnwindVariable IN [] WHERE true)",
      // Pure literal comparisons, independent of any hole, exercising the ordering and null-check
      // operators that no other rule here reaches.
      "0 < 1",
      "1 > 0",
      "0 <= 0",
      "1 >= 1",
      "0 <> 1",
      "1 IS NOT NULL",
      // Pure literal numeric-function results, independent of any hole.
      "round(1.0) = 1.0",
      "floor(1.5) = 1.0",
      "ceil(1.5) = 2.0",
      "sign(1) = 1"
    )

  /** The false-evaluating counterpart of [[tautologies]], used where a hole is known to be false. */
  private val contradictions: Seq[String] =
    Seq(
      "1 = 2",
      "[] = [1]",
      "NOT true",
      "size([1]) = 0",
      "isEmpty([1])",
      s"EXISTS { UNWIND [] AS $UnwindVariable RETURN $UnwindVariable }",
      "COUNT { RETURN 1 } = 0",
      s"1 IN COLLECT { UNWIND [] AS $UnwindVariable RETURN $UnwindVariable }",
      // Vacuously false: any() has no element to satisfy, single() has zero matches, not exactly one.
      s"any($UnwindVariable IN [] WHERE true)",
      s"single($UnwindVariable IN [] WHERE true)",
      "1 < 0",
      "0 > 1",
      "1 <= 0",
      "0 >= 1",
      "0 <> 0",
      "1 IS NULL",
      "round(1.0) = 2.0",
      "floor(1.5) = 2.0",
      "ceil(1.5) = 1.0",
      "sign(1) = -1"
    )

  sealed private trait Term
  private case class Known(value: AnyRef) extends Term
  private case class Opaque(text: String, nonNull: Boolean) extends Term

  private case class Candidate(weight: Int, versions: Set[CypherVersion], build: () => String)

  private def junkValues(t: FuzzType): Seq[AnyRef] = t match {
    case StringType  => Seq("", "x", "junk", "abc")
    case IntegerType => Seq(0L, 1L, 7L, -3L, 42L).map(java.lang.Long.valueOf)
    case FloatType   => Seq(1.0d, 2.5d, -1.5d).map(java.lang.Double.valueOf)
    case BooleanType => Seq(java.lang.Boolean.TRUE, java.lang.Boolean.FALSE)
    case ListType    => Seq(java.util.List.of(), java.util.List.of(java.lang.Long.valueOf(1L)), java.util.List.of("a"))
    case MapType     => Seq(java.util.Map.of(), java.util.Map.of("a", java.lang.Long.valueOf(1L)))
    case AnyType     => Seq("junk")
  }
}
