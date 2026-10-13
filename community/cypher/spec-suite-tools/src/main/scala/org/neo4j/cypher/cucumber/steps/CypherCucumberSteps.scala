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
package org.neo4j.cypher.cucumber.steps

import io.cucumber.datatable.DataTable
import io.cucumber.scala.EN
import io.cucumber.scala.ScalaDsl
import io.cucumber.scala.Scenario
import org.apache.commons.io.IOUtils
import org.neo4j.cypher.cucumber.fuzz.ExpressionSeed
import org.neo4j.cypher.cucumber.fuzz.FuzzScenario
import org.neo4j.cypher.cucumber.fuzz.FuzzSeed
import org.neo4j.cypher.cucumber.fuzz.FuzzSpec
import org.neo4j.cypher.cucumber.fuzz.ValueSeed
import org.neo4j.cypher.cucumber.steps.CypherCucumberSteps.ExpectedGqlError
import org.neo4j.cypher.cucumber.steps.CypherCucumberSteps.ExpectedGqlNotification
import org.neo4j.cypher.cucumber.steps.InOpenTxCypherCucumberSteps.FuzzColumns
import org.neo4j.cypher.cucumber.steps.InOpenTxCypherCucumberSteps.FuzzNameToken
import org.neo4j.cypher.cucumber.steps.Result.DoublePrecision.Exact
import org.neo4j.cypher.cucumber.steps.Result.DoublePrecision.Within
import org.neo4j.cypher.cucumber.steps.Result.Order.Ordered
import org.neo4j.cypher.cucumber.steps.Result.Order.Unordered
import org.neo4j.cypher.cucumber.steps.Result.Single
import org.neo4j.cypher.internal.CypherVersion
import org.neo4j.kernel.api.QueryLanguage

import java.nio.charset.StandardCharsets

import scala.jdk.CollectionConverters.ListHasAsScala
import scala.jdk.CollectionConverters.MapHasAsScala
import scala.jdk.CollectionConverters.SetHasAsScala

/**
 * Step definitions of all Cypher Cucumber steps (from the .feature test files).
 */
trait CypherCucumberSteps extends InOpenTxCypherCucumberSteps {

  // Given
  // =====

  Given("an empty graph") {}

  Given("any graph") {
    loadNamedGraph("binary-tree-1")
  }

  Given("""the {word} graph""") { (graphName: String) =>
    loadNamedGraph(graphName)
  }

  Given("""parameters are:""") { (params: DataTable) =>
    parametersAre(params.asMap().asScala.toMap)
  }

  Given("^there exists a procedure (?!.*? only in Cypher \\d)(.+):$") { (signature: String, results: DataTable) =>
    registerProcedure(signature, results, QueryLanguage.ALL.asScala.toSet)
  }

  Given("^there exists a procedure (.+?) only in Cypher (\\d+):$") {
    (signature: String, version: Int, results: DataTable) =>
      registerProcedure(signature, results, versionToQueryLanguage(version))
  }

  Given("there exists a CSV file with URL as ${word}, with rows:") { (param: String, content: DataTable) =>
    givenCsvFile(param, content)
  }

  Given("the {word} function is registered") { (func: String) =>
    registerUserFunction(func)
  }

  // **name** is any [simple|deep] <CYPHER TYPE> expression [equivalent to <seed>]
  // Without simple or deep the generated expression takes the default size, between the two.
  // The name is matched loosely so that a malformed one is reported as such, rather than surfacing
  // as an undefined step.
  Given("""^(.*?) is any (.+?) expression equivalent to (.+)$""") {
    (token: String, spec: String, seed: String) =>
      declareFuzzExpression(fuzzNameOf(token, s"$token is any $spec expression equivalent to $seed"), spec, Some(seed))
  }

  Given("""^(?!.* expression equivalent to )(.*?) is any (.+?) expression$""") { (token: String, spec: String) =>
    declareFuzzExpression(fuzzNameOf(token, s"$token is any $spec expression"), spec, None)
  }

  Given("these fuzzed expressions:") { (declarations: DataTable) =>
    declareFuzzExpressions(declarations)
  }

  // And
  // ===

  And("having executed:") { (query: String) => havingExecuted(fuzz.query(query)) }

  // When
  // ====

  When("executing query:") { (query: String) => executingQueryVariants(fuzz.queryVariants(query)) }

  When("""executing control query:""") { (query: String) =>
    executingControlQuery(fuzz.query(query))
  }

  // Then
  // ====

  Then("the result should be, in order:") { (expected: DataTable) =>
    resultShouldBe(expected, Result.InOrder)
  }

  Then("the approximate result should be {int} rows, in order:") { (nbrOfResults: Int, expected: DataTable) =>
    approximateResultShouldBe(fuzz.table(expected), nbrOfResults)
  }

  Then("the result should be, in order, to within {double}:") { (epsilon: Double, expected: DataTable) =>
    resultShouldBe(expected, Result.Assertion(Ordered, Ordered, Within(epsilon)))
  }

  Then("""the result should be, in order \(or any order if executed in parallel):""") { (expected: DataTable) =>
    resultShouldBe(fuzz.table(expected), Result.ParallelOverride(Result.InOrder, Result.InAnyOrder))
  }

  Then("""the result should be, in order \(or any order ignoring element order for lists if executed in parallel):""") {
    (expected: DataTable) =>
      resultShouldBe(
        fuzz.table(expected),
        Result.ParallelOverride(Result.InAnyOrder, Result.InAnyOrderWithUnorderedLists)
      )
  }

  Then(
    """the result should be, in order \(or any order if executed in parallel) \(ignoring element order for lists):"""
  ) { (expected: DataTable) =>
    resultShouldBe(
      fuzz.table(expected),
      Result.ParallelOverride(Result.InOrderWithUnorderedLists, Result.InAnyOrderWithUnorderedLists)
    )
  }

  Then(
    """the result should be, in any order \(and ignoring element order for lists if executed in parallel):"""
  ) {
    (expected: DataTable) =>
      resultShouldBe(
        fuzz.table(expected),
        Result.ParallelOverride(Result.InAnyOrder, Result.InAnyOrderWithUnorderedLists)
      )
  }

  Then("the result should be, in any order:") { (expected: DataTable) =>
    resultShouldBe(expected, Result.InAnyOrder)
  }

  Then("the result should be, in any order, to within {double}:") { (epsilon: Double, expected: DataTable) =>
    resultShouldBe(expected, Result.InAnyOrder.copy(doublePrecision = Within(epsilon)))
  }

  Then("""the result should be, in order \(ignoring element order for lists):""") { (expected: DataTable) =>
    resultShouldBe(expected, Result.InOrderWithUnorderedLists)
  }

  Then("""the result should be \(ignoring element order for lists):""") { (expected: DataTable) =>
    resultShouldBe(expected, Result.InAnyOrderWithUnorderedLists)
  }

  Then("the result should be empty") {
    resultShouldBe(DataTable.emptyDataTable(), Result.InOrder)
  }

  Then("the query should not fail") {
    queryShouldNotFail()
  }

  Then("no side effects") {
    sideEffectsShouldBe(DataTable.emptyDataTable())
  }

  Then("the side effects should be:") { (expected: DataTable) =>
    sideEffectsShouldBe(fuzz.table(expected))
  }

  // Needs table including headers:
  // - code, the expected GQL code, comma separated to allow a set of codes.
  // - classification, the expected error classification.
  // - description, error status description, supports in-lining regex: ${regex:.*}.
  //
  Then("an error should be raised:") { (table: DataTable) =>
    errorShouldBeRaised(ExpectedGqlError(table))
  }

  Then("no notifications should be raised") {
    notificationsShouldBeRaised(ExpectedGqlNotification.empty)
  }

  Then("notifications should be raised:") { (table: DataTable) =>
    notificationsShouldBeRaised(ExpectedGqlNotification(table))
  }

  // Supports JsonUnit syntax. For example:
  // {
  //   "a": "${json-unit.regex}[A-Z]+}",
  //   "b": "${json-unit.any-string}"
  // }
  // See https://github.com/lukas-krecan/JsonUnit
  Then("query log should contain:") { (log: String) =>
    queryLogShouldContain(log)
  }

  private def readNamedGraphCypher(name: String): String = {
    IOUtils.resourceToString(s"graphs/$name/$name.cypher", StandardCharsets.UTF_8, getClass.getClassLoader)
  }
  def loadNamedGraph(name: String): Unit = havingExecuted(readNamedGraphCypher(name))
  def parametersAre(params: Map[String, String]): Unit
  def registerProcedure(signature: String, results: DataTable, supportedLanguages: Set[QueryLanguage]): Unit

  def registerUserFunction(name: String): Unit

  private def versionToQueryLanguage(version: Int): Set[QueryLanguage] = version match {
    case 5  => Set(QueryLanguage.CYPHER_5)
    case 25 => Set(QueryLanguage.CYPHER_25)
    case _  => throw new IllegalArgumentException(s"Unsupported Cypher version: $version")
  }
  def givenCsvFile(urlParam: String, content: DataTable): Unit
  def havingExecuted(cypher: String): Unit
  def executingQuery(cypher: String): Unit

  /**
   * Defaulted, rather than abstract, so that a JVM-wide sweep property cannot leak into the glues that do
   * not want it. Only the regular glue overrides this; the obfuscator, prettifier, scenario recording and
   * graph engine glues inherit the default and so stay at one variant by construction.
   */
  def executingQueryVariants(variants: Seq[String]): Unit = executingQuery(variants.head)
  def executingControlQuery(cypher: String): Unit

  private def resultShouldBe(expected: DataTable, a: Result.Assertion): Unit =
    resultShouldBe(fuzz.table(expected), Single(a))
  def resultShouldBe(expected: DataTable, assert: Result.Assertions): Unit
  def queryShouldNotFail(): Unit
  def approximateResultShouldBe(expected: DataTable, rowCount: Int): Unit
  def sideEffectsShouldBe(expected: DataTable): Unit
  def errorShouldBeRaised(hierarchy: ExpectedGqlError): Unit
  def notificationsShouldBeRaised(expectedWarnings: ExpectedGqlNotification): Unit
  def queryLogShouldContain(expectedJsonLog: String): Unit
}

object CypherCucumberSteps {

  case class ErrorDescription(code: Seq[String], classification: Seq[String], descriptionTemplate: String)
  case class ExpectedGqlError(table: DataTable, errors: Seq[ErrorDescription])
  case class NotificationDescription(code: String, descriptionTemplate: String, optional: Boolean)
  case class ExpectedGqlNotification(table: DataTable, warnings: Seq[NotificationDescription])

  object ExpectedGqlError {
    private val Headers = java.util.List.of("code", "classification", "description")

    def apply(table: DataTable): ExpectedGqlError = table.row(0) match {
      case Headers => ExpectedGqlError(
          table = table,
          errors = table.cells().asScala.view
            .drop(1) // Headers
            .map(row => ErrorDescription(row.get(0).split(','), row.get(1).split(','), row.get(2)))
            .toSeq
        )
      case headers => throw new IllegalArgumentException(s"Unrecognized headers: " + headers)
    }
  }

  object ExpectedGqlNotification {
    private val Headers = java.util.List.of("code", "description")

    def empty: ExpectedGqlNotification = ExpectedGqlNotification(DataTable.create(java.util.List.of(Headers)))

    def apply(table: DataTable): ExpectedGqlNotification = table.row(0) match {
      case Headers => ExpectedGqlNotification(
          table = table,
          warnings = table.cells().asScala.view
            .drop(1) // Headers
            .map { row =>
              val rawCode = row.get(0)
              val isOptional = rawCode.endsWith("?")
              val code = if (isOptional) rawCode.substring(0, rawCode.length - 1) else rawCode
              val desc = row.get(1)
              NotificationDescription(code, desc, isOptional)
            }
            .toSeq
        )
      case headers => throw new IllegalArgumentException(s"Unrecognized headers: " + headers)
    }
  }
}

trait InOpenTxCypherCucumberSteps extends ScalaDsl with EN {

  protected val fuzz: FuzzScenario = new FuzzScenario

  Before { (scenario: Scenario) => fuzz.reset(scenario) }

  /** The Cypher versions a generated expression must be valid in; rules outside them are not offered. */
  def fuzzCypherVersions: Set[CypherVersion] = CypherVersion.values().toSet

  /** When false, a declared expression stays at its seed, for glue that cannot treat generated text as an oracle. */
  def fuzzGenerates: Boolean = true

  protected def declareFuzzExpression(name: String, spec: String, seedText: Option[String]): Unit = {
    val parsed = FuzzSpec(spec)
    val seed = seedText.map(FuzzSeed.of).getOrElse(ValueSeed(fuzz.randomValueOf(parsed.declaredType, name)))
    if (parsed.notNull && !seed.isInstanceOf[ExpressionSeed]) {
      throw new IllegalArgumentException(
        s"NOT NULL is redundant for **$name**: the value is known, so whether it is null is not in question"
      )
    }
    fuzz.declare(
      name = name,
      declaredType = parsed.declaredType,
      seed = seed,
      literalSource = if (seed.isInstanceOf[ValueSeed]) seedText else None,
      notNull = parsed.notNull,
      budget = if (fuzzGenerates) FuzzScenario.budgetOf(parsed.shape) else 0,
      versions = fuzzCypherVersions
    )
  }

  protected def declareFuzzExpressions(declarations: DataTable): Unit = {
    val columns = declarations.row(0).asScala.toSeq
    columns.filterNot(FuzzColumns.contains) match {
      case Nil => ()
      case unknown =>
        throw new IllegalArgumentException(
          s"Unrecognised fuzzed expression columns: ${unknown.mkString(", ")}, expected ${FuzzColumns.mkString(", ")}"
        )
    }
    Seq("name", "type").filterNot(columns.contains).foreach(missing =>
      throw new IllegalArgumentException(s"A fuzzed expression table needs a '$missing' column")
    )
    declarations.asMaps().asScala.foreach { row =>
      def cell(column: String) = Option(row.get(column)).map(_.trim).filter(_.nonEmpty)
      val name = cell("name").getOrElse(throw new IllegalArgumentException("A fuzzed expression needs a name"))
      val declaredType = cell("type").getOrElse(
        throw new IllegalArgumentException(s"Fuzzed expression '$name' needs a type")
      )
      declareFuzzExpression(name, s"${cell("shape").getOrElse("")} $declaredType".trim, cell("equivalent to"))
    }
  }

  protected def fuzzNameOf(token: String, step: String): String = token match {
    case FuzzNameToken(name) => name
    case _ =>
      throw new IllegalArgumentException(
        s"A fuzzed expression must be declared as **name**, but the step reads: $step." +
          s" The name itself must match ${FuzzScenario.ValidName.regex}."
      )
  }

  // Given
  // =====

  Given("an open transaction") { openTransaction() }

  // And
  // ===

  And("having executed, in open tx:") { (query: String) => havingExecutedInOpenTx(fuzz.query(query)) }

  // When
  // ====

  When("executing query, in open tx:") { (query: String) => executingQueryInOpenTx(fuzz.query(query)) }
  When("executing control query, in open tx:") { (query: String) => executingControlQueryInOpenTx(fuzz.query(query)) }

  When("open transaction is commited and re-opened") {
    commitOpenTx()
    openTransaction()
  }

  // Then
  // ====

  Then("open transaction should commit without errors") {
    commitOpenTx()
  }

  def openTransaction(): Unit
  def havingExecutedInOpenTx(cypher: String): Unit
  def executingQueryInOpenTx(cypher: String): Unit
  def executingControlQueryInOpenTx(cypher: String): Unit
  def commitOpenTx(): Unit
}

object InOpenTxCypherCucumberSteps {
  val FuzzNameToken = s"""\\*\\*(${FuzzScenario.ValidName.regex})\\*\\*""".r
  val FuzzColumns = Seq("name", "type", "shape", "equivalent to")
}

object Result {
  sealed trait Order

  object Order {
    case object Ordered extends Order
    case object Unordered extends Order
  }

  sealed trait DoublePrecision

  object DoublePrecision {
    case object Exact extends DoublePrecision
    case class Within(epsilon: Double) extends DoublePrecision
  }

  case class Assertion(rowOrder: Order, listOrder: Order, doublePrecision: DoublePrecision)
  val InOrder = Assertion(Ordered, Ordered, Exact)
  val InOrderWithUnorderedLists = Assertion(Ordered, Unordered, Exact)
  val InAnyOrder = Assertion(Unordered, Ordered, Exact)
  val InAnyOrderWithUnorderedLists = Assertion(Unordered, Unordered, Exact)

  sealed trait Assertions {
    def configure(runtime: String): Assertion
  }

  case class Single(assertion: Assertion) extends Assertions {
    final override def configure(runtime: String): Assertion = assertion
  }

  case class ParallelOverride(default: Assertion, parallel: Assertion) extends Assertions {

    final override def configure(runtime: String): Assertion = runtime match {
      case "parallel" => parallel
      case _          => default
    }
  }
}
