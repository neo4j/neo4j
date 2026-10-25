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
package org.neo4j.cypher.internal.util.test_helpers

import org.scalatest.Failed
import org.scalatest.Outcome
import org.scalatest.TestSuite
import org.scalatest.TestSuiteMixin
import org.scalatest.exceptions.ModifiableMessage
import org.scalatest.exceptions.TestFailedException

import scala.util.control.NonFatal

/**
 * A [[TestSuiteMixin]] that includes [[testFailureClue]] in the message of every test failure. A failure that cannot
 * carry a clue is wrapped in a [[TestFailedException]] with the original as its cause.
 */
trait WithFixtureClue extends TestSuiteMixin with TestSuite {

  /**
   * The clue to include in test failures. Evaluated before each test runs; defer any computation that is only
   * available while the test runs to the returned object's `toString`.
   */
  protected def testFailureClue: AnyRef

  abstract override def withFixture(test: NoArgTest): Outcome = {
    withClue(testFailureClue) {
      try {
        super.withFixture(test) match {
          case Failed(e) => Failed(WithFixtureClue.asModifiableMessage(e))
          case outcome   => outcome
        }
      } catch {
        case NonFatal(e) => throw WithFixtureClue.asModifiableMessage(e)
      }
    }
  }
}

object WithFixtureClue {

  /**
   * Returns `e` if `withClue` can add to its message, otherwise a [[TestFailedException]] whose message starts with
   * `e.toString` and whose cause is `e`.
   */
  def asModifiableMessage(e: Throwable): Throwable & ModifiableMessage[_] = e match {
    case m: ModifiableMessage[_] => m
    case _                       => new TestFailedException(e.toString, e, 0)
  }
}
