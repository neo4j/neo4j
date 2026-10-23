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
package org.neo4j.cypher.internal.runtime.spec

import org.neo4j.cypher.internal.CommunityInterpretedRuntime
import org.neo4j.cypher.internal.CommunityRuntimeContext
import org.neo4j.cypher.internal.runtime.spec.RandomValuesTestSupportTest.SeedProbeSuite
import org.neo4j.cypher.internal.util.test_helpers.CypherFunSuite
import org.scalatest.Args
import org.scalatest.DoNotDiscover
import org.scalatest.Reporter
import org.scalatest.events.Event
import org.scalatest.events.TestFailed

import scala.collection.mutable.ArrayBuffer

class RandomValuesTestSupportTest extends CypherFunSuite {

  test("reproduction clue always contains the seed repro line") {
    val clue = RandomValuesTestSupport.reproductionClue(123L, None)
    clue should include("setInitialSeed(123L)")
  }

  test("reproduction clue includes effective batch sizes when present") {
    val clue = RandomValuesTestSupport.reproductionClue(123L, Some((3, 7)))
    clue should include("effective pipelined batch size: small=3, big=7")
  }

  test("reproduction clue omits batch size line when absent") {
    val clue = RandomValuesTestSupport.reproductionClue(123L, None)
    clue should not include "pipelined batch size"
  }

  test("the seed reported on a failure reproduces the values that test drew") {
    val firstRun = runProbeSuite(pinnedSeed = None)
    val firstTestValues = valuesIn(firstRun(SeedProbeSuite.firstTestName))
    val failingTestValues = valuesIn(firstRun(SeedProbeSuite.failingTestName))

    withClue("each test must draw from its own seed, otherwise replaying one seed proves nothing: ") {
      firstTestValues should not be failingTestValues
    }

    val reportedSeed = seedIn(firstRun(SeedProbeSuite.failingTestName))
    val replayRun = runProbeSuite(pinnedSeed = Some(reportedSeed))

    seedIn(replayRun(SeedProbeSuite.failingTestName)) shouldBe reportedSeed
    valuesIn(replayRun(SeedProbeSuite.failingTestName)) shouldBe failingTestValues
  }

  test("an exception that cannot carry a clue fails with the seed clue and keeps the exception as cause") {
    val failure = runProbeSuite(pinnedSeed = None)(SeedProbeSuite.throwingTestName)

    failure.message should include(s"java.lang.RuntimeException: ${SeedProbeSuite.thrownMessage}")
    failure.message should include regex RandomValuesTestSupportTest.seedPattern
    val cause = failure.throwable.flatMap(thrown => Option(thrown.getCause))
    cause.map(_.getClass) shouldBe Some(classOf[RuntimeException])
    cause.map(_.getMessage) shouldBe Some(SeedProbeSuite.thrownMessage)
  }

  private def runProbeSuite(pinnedSeed: Option[Long]): Map[String, TestFailed] = {
    val failures = ArrayBuffer.empty[TestFailed]
    val reporter = new Reporter {
      override def apply(event: Event): Unit = event match {
        case failed: TestFailed => failures += failed
        case _                  =>
      }
    }
    new SeedProbeSuite(pinnedSeed).run(None, Args(reporter)).waitUntilCompleted()

    failures.map(_.testName).toSet shouldBe Set(
      SeedProbeSuite.firstTestName,
      SeedProbeSuite.failingTestName,
      SeedProbeSuite.throwingTestName
    )
    failures.map(failed => failed.testName -> failed).toMap
  }

  private def seedIn(failure: TestFailed): Long =
    RandomValuesTestSupportTest.seedPattern
      .findFirstMatchIn(failure.message)
      .getOrElse(fail(s"no reported seed in failure message: ${failure.message}"))
      .group(1)
      .toLong

  private def valuesIn(failure: TestFailed): String =
    RandomValuesTestSupportTest.drawnValuesPattern
      .findFirstMatchIn(failure.message)
      .getOrElse(fail(s"no drawn values in failure message: ${failure.message}"))
      .group(1)
}

object RandomValuesTestSupportTest {

  private val seedPattern = """setInitialSeed\((-?\d+)L\)""".r
  private val drawnValuesPattern = """DREW\[([^\]]+)\]""".r

  /**
   * The suite under test, run by the meta tests above rather than by the test runner. All its tests fail on purpose.
   * The first two report the values they drew, so that a meta test can replay the seed a failure reports and compare.
   *
   * The constructor parameter is what keeps this out of test discovery, which only picks up suites that can be
   * instantiated without arguments. [[DoNotDiscover]] says the same thing to any runner that looks for it.
   */
  @DoNotDiscover
  class SeedProbeSuite(pinnedSeed: Option[Long])
      extends RuntimeTestSuite[CommunityRuntimeContext](COMMUNITY.EDITION, CommunityInterpretedRuntime)
      with RandomValuesTestSupport[CommunityRuntimeContext] {

    test(SeedProbeSuite.firstTestName) {
      fail(drawnValues())
    }

    test(SeedProbeSuite.failingTestName) {
      pinnedSeed.foreach(setInitialSeed)
      fail(drawnValues())
    }

    test(SeedProbeSuite.throwingTestName) {
      throw new RuntimeException(SeedProbeSuite.thrownMessage)
    }

    // Both fixtures are seeded from initialSeed, so draw different types to keep the two halves distinguishable.
    private def drawnValues(): String = s"DREW[${random.nextLong()},${randomValues.nextInt()}]"
  }

  object SeedProbeSuite {
    val firstTestName = "draws random values before the failing test"
    val failingTestName = "fails after another test has already drawn random values"
    val throwingTestName = "throws an exception that cannot carry a clue"
    val thrownMessage = "not a ScalaTest exception"
  }
}
