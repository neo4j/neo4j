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

import io.cucumber.datatable.DataTable
import io.cucumber.scala.Scenario
import org.neo4j.cypher.cucumber.fuzz.FuzzScenario.DefaultShape
import org.neo4j.cypher.cucumber.fuzz.FuzzScenario.GlobalSeed
import org.neo4j.cypher.cucumber.fuzz.FuzzScenario.Placeholder
import org.neo4j.cypher.cucumber.fuzz.FuzzScenario.SeedProperty
import org.neo4j.cypher.cucumber.fuzz.FuzzScenario.ValidName
import org.neo4j.cypher.cucumber.value.CypherCucumberValueParser
import org.neo4j.cypher.internal.CypherVersion

import scala.jdk.CollectionConverters.CollectionHasAsScala
import scala.jdk.CollectionConverters.ListHasAsScala
import scala.jdk.CollectionConverters.SeqHasAsJava
import scala.util.Random

sealed trait FuzzSeed
case class ValueSeed(value: AnyRef) extends FuzzSeed
case class ExpressionSeed(text: String) extends FuzzSeed

object FuzzSeed {

  /**
   * Reads the text after `equivalent to`. Anything the data table notation can express is taken as a
   * known value, so exact result assertions keep working; anything else stays opaque Cypher.
   */
  def of(text: String): FuzzSeed =
    try ValueSeed(CypherCucumberValueParser.parse(text))
    catch { case _: IllegalArgumentException => ExpressionSeed(text) }
}

/** The `[simple|deep] <CYPHER TYPE>` part of a declaration, for example `deep STRING NOT NULL`. */
case class FuzzSpec(shape: String, declaredType: FuzzType, notNull: Boolean)

object FuzzSpec {

  private val Shapes = Set("simple", "deep")

  def apply(text: String): FuzzSpec = {
    val (shape, notation) = text.trim.split("\\s+", 2).toSeq match {
      case Seq(first, rest) if Shapes.contains(first) => (first, rest)
      case _                                          => (DefaultShape, text.trim)
    }
    if (notation.isEmpty) {
      throw new IllegalArgumentException(
        "A fuzzed expression must state a Cypher type, for example '**x** is any STRING expression'"
      )
    }
    val (declaredType, notNull) = FuzzTypeNotation.parse(notation)
    FuzzSpec(shape, declaredType, notNull)
  }
}

case class FuzzDeclaration(
  name: String,
  declaredType: FuzzType,
  seed: FuzzSeed,
  literalSource: Option[String],
  notNull: Boolean,
  budget: Int,
  versions: Set[CypherVersion],
  ordinal: Int
)

/**
 * Per-scenario state for fuzzed expressions: what was declared, and the substitution of `**name**`
 * placeholders into query text and data tables.
 *
 * The delimiters are deliberately not `<name>`: Cucumber substitutes anything in that form that matches
 * an Examples column before the glue runs, so a fuzzed name and an outline column could not share a word.
 */
final class FuzzScenario {

  private[this] var scenarioId: String = ""
  private[this] var tags: Set[String] = Set.empty
  private[this] var declarations = Seq.empty[FuzzDeclaration]
  private[this] var generated = Seq.empty[(String, String)]
  private[this] var taggedSweep = Option.empty[Int]

  def reset(scenario: Scenario): Unit = {
    scenarioId = s"${scenario.getUri}:${scenario.getLine}"
    tags = scenario.getSourceTagNames.asScala.toSet
    taggedSweep = FuzzScenario.sweepTagOf(tags)
    declarations = Seq.empty
    generated = Seq.empty
  }

  /** A `@sweep:<n>` tag beats the system property, so one scenario can be swept without touching the run. */
  private def sweepCount: Int = taggedSweep.getOrElse(FuzzScenario.SweepCount)

  def id: String = scenarioId

  def isEmpty: Boolean = declarations.isEmpty

  def declare(
    name: String,
    declaredType: FuzzType,
    seed: FuzzSeed,
    literalSource: Option[String],
    notNull: Boolean,
    budget: Int,
    versions: Set[CypherVersion]
  ): Unit = {
    val unsafeFailTags = tags.filter(_.startsWith("@fails")) -- FuzzScenario.QueryShapeFailTags
    if (unsafeFailTags.nonEmpty) {
      throw new IllegalStateException(
        s"Scenario is tagged $unsafeFailTags and cannot declare a fuzzed expression:" +
          " whether it fails would depend on the seed"
      )
    }
    if (!ValidName.matches(name)) {
      throw new IllegalArgumentException(
        s"'$name' is not a usable fuzzed expression name, expected ${ValidName.regex};" +
          " a lower case name keeps a reference distinguishable from the type notation it may sit next to"
      )
    }
    if (declarations.exists(_.name == name)) {
      throw new IllegalArgumentException(
        s"**$name** is declared twice in this scenario. Redeclaration is rejected rather than resolved," +
          " because either meaning would silently change what an earlier reference expanded to"
      )
    }

    declarations = declarations :+
      FuzzDeclaration(name, declaredType, seed, literalSource, notNull, budget, versions, declarations.size)
  }

  def randomValueOf(declaredType: FuzzType, name: String): AnyRef = {
    val random = new Random(seedFor(name, declarations.size) * 31)
    FuzzScenario.arbitraryValue(declaredType, random)
  }

  /**
   * Substitutes the generated expression text into query source.
   *
   * Generation happens here rather than at the declaration step because the variables an expression may
   * refer to are only known once there is a query to survey, and it happens per query because two
   * queries need not offer the same variables. The seed does not depend on the query, so a name whose
   * scope is the same in two queries still expands to the same text in both.
   */
  def query(cypher: String): String = {
    if (declarations.isEmpty) cypher
    else {
      val used = declarations.filter(declaration => mentions(cypher, declaration.name))
      val scopes = scopeIn(cypher, used)
      val expressions = expressionsFor(used, scopes, iteration = 0)
      generated ++= expressions.toSeq
      substitute(cypher, expressions)
    }
  }

  /**
   * Like `query`, but for sweep mode: the same template query rendered with `FuzzScenario.SweepCount`
   * independently generated expressions instead of one, for expression-shape coverage in a single run.
   *
   * Iteration 0 uses the unmixed seed, so it is byte-identical to what `query` produces today; iterations
   * 1..N-1 mix the seed with the iteration index (splitmix64, not xor/add - see FuzzScenario.mix64) and,
   * for a declaration with no author-chosen value, redraw that value too, so the sweep doesn't just fuzz
   * rewrite shapes around one fixed value.
   */
  def queryVariants(cypher: String): Seq[String] = {
    if (declarations.isEmpty || sweepCount <= 1) Seq(query(cypher))
    else {
      val used = declarations.filter(declaration => mentions(cypher, declaration.name))
      val scopes = scopeIn(cypher, used)
      (0 until sweepCount).map { iteration =>
        val expressions = expressionsFor(used, scopes, iteration)
        generated ++= expressions.toSeq
        substitute(cypher, expressions)
      }
    }
  }

  private def expressionsFor(
    used: Seq[FuzzDeclaration],
    scopes: Map[String, Seq[String]],
    iteration: Int
  ): Map[String, String] =
    used.map { declaration =>
      val baseSeed = seedFor(declaration.name, declaration.ordinal)
      val iterationSeed =
        if (iteration == 0) baseSeed
        else FuzzScenario.mix64(baseSeed ^ (iteration * 0x9e3779b97f4a7c15L))
      val seed =
        if (iteration != 0 && isUnseeded(declaration)) {
          val random = new Random(iterationSeed * 31)
          ValueSeed(FuzzScenario.arbitraryValue(declaration.declaredType, random))
        } else declaration.seed
      val random = new Random(iterationSeed)
      val scope = scopes.getOrElse(declaration.name, Seq.empty)
      declaration.name -> new FuzzExpressions(declaration.versions, random, scope)
        .generate(declaration.declaredType, seed, declaration.notNull, declaration.budget)
    }.toMap

  /** An author-written literal seed has a `literalSource`; an opaque seed is an `ExpressionSeed`. */
  private def isUnseeded(declaration: FuzzDeclaration): Boolean =
    declaration.literalSource.isEmpty && declaration.seed.isInstanceOf[ValueSeed]

  private def substitute(cypher: String, expressions: Map[String, String]): String = {
    val substituted = declarations.foldLeft(cypher) { (text, declaration) =>
      val withValue = declaration.literalSource match {
        case Some(source) => text.replace(s"**${declaration.name}.value**", source)
        case None         => text
      }
      expressions.get(declaration.name).fold(withValue) { expression =>
        withValue
          .replace(s"**${declaration.name}.expr**", expression)
          .replace(s"**${declaration.name}**", expression)
      }
    }
    checkResolved(substituted)
  }

  private def mentions(cypher: String, name: String): Boolean =
    cypher.contains(s"**$name**") || cypher.contains(s"**$name.expr**")

  /** Only a run pinned to one Cypher version can weave, since scope is version specific. */
  private def scopeIn(cypher: String, pending: Seq[FuzzDeclaration]): Map[String, Seq[String]] = {
    val versions = pending.flatMap(_.versions).toSet
    if (pending.forall(_.budget == 0) || versions.sizeIs != 1) Map.empty
    else FuzzScope.survey(cypher, pending.map(_.name), versions.head)
  }

  /** Substitutes the seed literal, as the author wrote it, into an expected-result or side-effect table. */
  def table(dataTable: DataTable): DataTable = {
    if (declarations.isEmpty || dataTable.isEmpty) dataTable
    else {
      val cells = dataTable.cells().asScala.map(row => row.asScala.map(cell).toSeq.asJava).toSeq.asJava
      cells.asScala.foreach(_.asScala.foreach(checkResolved(_, "data table")))
      DataTable.create(cells, dataTable.getTableConverter)
    }
  }

  def describe: String =
    if (generated.isEmpty) ""
    else generated.distinct
      .map { case (name, expression) => s"  **$name** = $expression" }
      .mkString(
        s"Fuzzed expressions in $scenarioId, reproduce with -D$SeedProperty=$GlobalSeed :\n",
        "\n",
        ""
      )

  private def cell(text: String): String = declarations.foldLeft(text) { (current, declaration) =>
    val references = Seq(s"**${declaration.name}**", s"**${declaration.name}.value**")
    if (!references.exists(current.contains)) current
    else declaration.literalSource match {
      case Some(source) => references.foldLeft(current)((t, reference) => t.replace(reference, source))
      case None => throw new IllegalStateException(
          s"**${declaration.name}** cannot be used in a data table: its value is not known to the scenario"
        )
    }
  }

  private def checkResolved(cypher: String, context: String = "query"): String = {
    Placeholder.findFirstIn(cypher) match {
      case Some(unresolved) => throw new IllegalStateException(
          s"Unresolved placeholder $unresolved in a $context that also uses fuzzed expressions." +
            s" Declared: ${declarations.map(_.name).mkString(", ")}"
        )
      case None => cypher
    }
  }

  private def seedFor(name: String, ordinal: Int): Long =
    s"$scenarioId#$name#$ordinal".hashCode.toLong ^ GlobalSeed
}

object FuzzScenario {

  val SeedProperty = "cucumber.cypher.fuzz.seed"

  val SweepProperty = "cucumber.cypher.fuzz.sweep"

  val SweepTagPrefix = "@sweep"

  /**
   * `@fails:` tags whose outcome is decided by the author's hand-written query shape alone -- whether it
   * contains an update clause -- never by which candidate rule the generator happened to pick. Safe to
   * combine with a fuzzed declaration, unlike every other `@fails:` tag.
   */
  val QueryShapeFailTags: Set[String] = Set("@fails:parallel-runtime", "@fails:read-only-user")

  /**
   * Flip locally to see what a run actually executed. Off in the committed source: a passing run says
   * nothing about how many variants ran, which is only a problem while you are still trusting the sweep.
   */
  object Debug {
    val LogSweepQueries = false
  }

  private val SweepTag = """@sweep:(\d+)""".r

  /**
   * Reads `@sweep:<n>`. A tag that starts with the prefix but does not parse is rejected rather than
   * ignored: a sweep that silently did not happen looks exactly like a sweep that found nothing.
   */
  def sweepTagOf(tags: Set[String]): Option[Int] =
    tags.filter(_.startsWith(SweepTagPrefix)).toSeq.sorted match {
      case Nil                                      => None
      case Seq(SweepTag(count)) if count.toInt >= 1 => Some(count.toInt)
      case unusable => throw new IllegalArgumentException(
          s"${unusable.mkString(", ")} is not a usable sweep tag, expected a single @sweep:<n> with n >= 1"
        )
    }

  val DefaultShape = "default"

  /** Random per JVM unless pinned, so repeated runs explore different expressions. */
  val GlobalSeed: Long = Option(java.lang.Long.getLong(SeedProperty)).fold(Random.nextLong())(_.longValue())

  /**
   * How many independently generated expressions `queryVariants` renders per declaration. Opt-in, off by
   * default. Read fresh (not cached like `GlobalSeed`) so a test can flip it with `System.setProperty`.
   */
  def SweepCount: Int = math.max(1, Option(java.lang.Integer.getInteger(SweepProperty)).fold(1)(_.intValue()))

  private val Placeholder = """\*\*[a-zA-Z_][a-zA-Z0-9_.]*\*\*""".r

  val ValidName = "[a-z][A-Za-z0-9_]*".r

  def budgetOf(shape: String): Int = shape match {
    case "simple" => 3
    case "deep"   => 20
    case _        => 8
  }

  /**
   * splitmix64 finalizer, used to derive an iteration's seed in `FuzzScenario.expressionsFor`. A small
   * index xored or added into an LCG seed produces a strided walk over `Random.nextInt`'s low bits -
   * exactly what `pick()` consumes - and collapses the rule choices a sweep is meant to spread over.
   */
  private def mix64(x: Long): Long = {
    var z = x
    z ^= z >>> 30
    z *= 0xbf58476d1ce4e5b9L
    z ^= z >>> 27
    z *= 0x94d049bb133111ebL
    z ^= z >>> 31
    z
  }

  private def arbitraryValue(declaredType: FuzzType, random: Random): AnyRef = declaredType match {
    case FuzzType.StringType  => Seq("hello", "fuzz", "a b c")(random.nextInt(3))
    case FuzzType.IntegerType => java.lang.Long.valueOf(random.nextInt(200) - 100)
    case FuzzType.FloatType   => java.lang.Double.valueOf(random.nextInt(2000) / 8.0d)
    case FuzzType.BooleanType => java.lang.Boolean.valueOf(random.nextBoolean())
    case FuzzType.ListType    => java.util.List.of(java.lang.Long.valueOf(1L), java.lang.Long.valueOf(2L))
    case FuzzType.MapType     => java.util.Map.of("a", java.lang.Long.valueOf(1L))
    case FuzzType.AnyType     => "hello"
  }
}
