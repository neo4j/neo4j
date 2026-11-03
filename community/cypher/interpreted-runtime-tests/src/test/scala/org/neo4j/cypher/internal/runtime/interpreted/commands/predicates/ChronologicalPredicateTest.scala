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
package org.neo4j.cypher.internal.runtime.interpreted.commands.predicates

import org.neo4j.cypher.internal.runtime.CypherRow
import org.neo4j.cypher.internal.runtime.interpreted.InterpretedRuntimeTestSuite
import org.neo4j.cypher.internal.runtime.interpreted.QueryStateHelper
import org.neo4j.cypher.internal.runtime.interpreted.commands.expressions.Literal
import org.neo4j.cypher.internal.runtime.interpreted.commands.predicates.ChronologicalOperator.IsAfter
import org.neo4j.cypher.internal.runtime.interpreted.commands.predicates.ChronologicalOperator.IsBefore
import org.neo4j.cypher.internal.runtime.interpreted.commands.predicates.ChronologicalOperator.IsSameInstant
import org.neo4j.cypher.internal.runtime.interpreted.commands.predicates.ChronologicalOperator.IsSameRepresentation
import org.neo4j.values.AnyValue
import org.neo4j.values.storable.DateTimeValue
import org.neo4j.values.storable.DateValue
import org.neo4j.values.storable.LocalTimeValue
import org.neo4j.values.storable.TimeValue
import org.neo4j.values.storable.Values

import java.time.ZoneId

class ChronologicalPredicateTest extends InterpretedRuntimeTestSuite {

  private val state = QueryStateHelper.empty
  private val row = CypherRow.empty
  private val utc = ZoneId.of("UTC")

  test("IS BEFORE and IS AFTER compare instants") {
    val earlier = datetime("2020-01-01T10:00Z")
    val later = datetime("2020-01-01T12:00+01:00")

    predicate(IsBefore, earlier, later).isMatch(row, state) should equal(IsTrue)
    predicate(IsAfter, earlier, later).isMatch(row, state) should equal(IsFalse)
    predicate(IsBefore, later, earlier).isMatch(row, state) should equal(IsFalse)
    predicate(IsAfter, later, earlier).isMatch(row, state) should equal(IsTrue)
  }

  test("IS SAME INSTANT ignores offset and zone") {
    val overlap = datetime("2020-10-25T02:30+02:00[Europe/Stockholm]")
    val laterOverlap = datetime("2020-10-25T02:30+01:00[Europe/Stockholm]")
    val offset = datetime("2020-01-01T12:00+01:00")
    val sameInstant = datetime("2020-01-01T11:00Z")

    predicate(IsSameInstant, overlap, laterOverlap).isMatch(row, state) should equal(IsFalse)
    predicate(IsSameInstant, offset, sameInstant).isMatch(row, state) should equal(IsTrue)
  }

  test("IS SAME REPRESENTATION uses value equality") {
    val overlap = datetime("2020-10-25T02:30+02:00[Europe/Stockholm]")
    val laterOverlap = datetime("2020-10-25T02:30+01:00[Europe/Stockholm]")
    val offset = datetime("2020-01-01T12:00+01:00")
    val sameInstant = datetime("2020-01-01T11:00Z")
    val sameRepresentation = datetime("2020-01-01T12:00+01:00")

    predicate(IsSameRepresentation, overlap, laterOverlap).isMatch(row, state) should equal(IsTrue)
    predicate(IsSameRepresentation, offset, sameInstant).isMatch(row, state) should equal(IsFalse)
    predicate(IsSameRepresentation, offset, sameRepresentation).isMatch(row, state) should equal(IsTrue)
  }

  test("zoned time uses unwrapped nanos of day UTC") {
    predicate(IsSameInstant, time("02:30+02:00"), time("00:30Z")).isMatch(row, state) should equal(IsTrue)
    predicate(IsBefore, time("00:30+02:00"), time("22:30Z")).isMatch(row, state) should equal(IsTrue)
    predicate(IsAfter, time("23:30-02:00"), time("01:30Z")).isMatch(row, state) should equal(IsTrue)
  }

  test("non-zoned temporals reduce to ordinary comparison") {
    val earlier = DateValue.parse("2020-01-01")
    val later = DateValue.parse("2020-01-02")
    val localTime = LocalTimeValue.localTime(12, 0, 0, 0)

    predicate(IsBefore, earlier, later).isMatch(row, state) should equal(IsTrue)
    predicate(IsSameInstant, earlier, earlier).isMatch(row, state) should equal(IsTrue)
    predicate(IsSameRepresentation, localTime, localTime).isMatch(row, state) should equal(IsTrue)
  }

  test("IS NOT is a Not around the positive predicate") {
    val earlier = DateValue.parse("2020-01-01")
    val later = DateValue.parse("2020-01-02")

    Not(predicate(IsBefore, earlier, later)).isMatch(row, state) should equal(IsFalse)
    Not(predicate(IsBefore, later, earlier)).isMatch(row, state) should equal(IsTrue)
    Not(predicate(IsAfter, earlier, later)).isMatch(row, state) should equal(IsTrue)
  }

  test("null operand is unknown") {
    val date = DateValue.parse("2020-01-01")

    predicate(IsBefore, Values.NO_VALUE, date).isMatch(row, state) should equal(IsUnknown)
    predicate(IsBefore, date, Values.NO_VALUE).isMatch(row, state) should equal(IsUnknown)
    predicate(IsAfter, Values.NO_VALUE, date).isMatch(row, state) should equal(IsUnknown)
    predicate(IsSameInstant, date, Values.NO_VALUE).isMatch(row, state) should equal(IsUnknown)
    predicate(IsSameRepresentation, Values.NO_VALUE, date).isMatch(row, state) should equal(IsUnknown)
    Not(predicate(IsBefore, Values.NO_VALUE, date)).isMatch(row, state) should equal(IsUnknown)
  }

  test("non-temporal operands are unknown for ordering and false for equality") {
    val date = DateValue.parse("2020-01-01")
    val string = Values.stringValue("not a temporal")

    predicate(IsBefore, string, date).isMatch(row, state) should equal(IsUnknown)
    predicate(IsBefore, date, string).isMatch(row, state) should equal(IsUnknown)
    predicate(IsAfter, string, date).isMatch(row, state) should equal(IsUnknown)
    predicate(IsAfter, date, string).isMatch(row, state) should equal(IsUnknown)
    predicate(IsSameInstant, string, date).isMatch(row, state) should equal(IsFalse)
    predicate(IsSameInstant, date, string).isMatch(row, state) should equal(IsFalse)
    predicate(IsSameRepresentation, string, date).isMatch(row, state) should equal(IsFalse)
    predicate(IsSameRepresentation, date, string).isMatch(row, state) should equal(IsFalse)
    Not(predicate(IsBefore, string, date)).isMatch(row, state) should equal(IsUnknown)
    Not(predicate(IsSameRepresentation, string, date)).isMatch(row, state) should equal(IsTrue)
  }

  test("mixed temporal types are unknown for ordering and false for equality") {
    val date = DateValue.parse("2020-01-01")
    val dateTime = datetime("2020-01-01T00:00Z")

    predicate(IsBefore, date, dateTime).isMatch(row, state) should equal(IsUnknown)
    predicate(IsBefore, dateTime, date).isMatch(row, state) should equal(IsUnknown)
    predicate(IsAfter, date, dateTime).isMatch(row, state) should equal(IsUnknown)
    predicate(IsAfter, dateTime, date).isMatch(row, state) should equal(IsUnknown)
    predicate(IsSameInstant, date, dateTime).isMatch(row, state) should equal(IsFalse)
    predicate(IsSameInstant, dateTime, date).isMatch(row, state) should equal(IsFalse)
    predicate(IsSameRepresentation, date, dateTime).isMatch(row, state) should equal(IsFalse)
    predicate(IsSameRepresentation, dateTime, date).isMatch(row, state) should equal(IsFalse)
    Not(predicate(IsBefore, dateTime, date)).isMatch(row, state) should equal(IsUnknown)
    Not(predicate(IsSameInstant, dateTime, date)).isMatch(row, state) should equal(IsTrue)
  }

  private def predicate(
    op: ChronologicalOperator,
    lhs: AnyValue,
    rhs: AnyValue
  ): ChronologicalPredicate =
    ChronologicalPredicate(op, Literal(lhs), Literal(rhs))

  private def datetime(value: String): DateTimeValue =
    DateTimeValue.parse(value, () => utc)

  private def time(value: String): TimeValue =
    TimeValue.parse(value, () => utc)
}
