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
package org.neo4j.cypher.operations;

import static org.assertj.core.api.Assertions.assertThat;
import static org.neo4j.cypher.operations.CypherFunctions.isAfter;
import static org.neo4j.cypher.operations.CypherFunctions.isBefore;
import static org.neo4j.cypher.operations.CypherFunctions.isSameInstant;
import static org.neo4j.cypher.operations.CypherFunctions.isSameRepresentation;
import static org.neo4j.values.storable.Values.FALSE;
import static org.neo4j.values.storable.Values.NO_VALUE;
import static org.neo4j.values.storable.Values.TRUE;
import static org.neo4j.values.storable.Values.longValue;
import static org.neo4j.values.storable.Values.stringValue;

import java.time.ZoneId;
import org.junit.jupiter.api.Test;
import org.neo4j.values.storable.DateTimeValue;
import org.neo4j.values.storable.DateValue;
import org.neo4j.values.storable.DurationValue;
import org.neo4j.values.storable.LocalDateTimeValue;
import org.neo4j.values.storable.LocalTimeValue;
import org.neo4j.values.storable.TimeValue;

class CypherFunctionsChronologicalTest {
    private static final ZoneId UTC = ZoneId.of("UTC");

    @Test
    void zonedDateTimeUsesInstantForComparisonAndRepresentationForEquality() {
        var a = datetime("2020-10-25T02:30+02:00[Europe/Stockholm]");
        var b = datetime("2020-10-25T02:30+01:00[Europe/Stockholm]");

        assertThat(isSameInstant(a, b)).isEqualTo(FALSE);
        assertThat(isSameRepresentation(a, b)).isEqualTo(TRUE);
        assertThat(isBefore(a, b)).isEqualTo(TRUE);
        assertThat(isAfter(a, b)).isEqualTo(FALSE);

        var sameInstant = datetime("2020-01-01T11:00Z");
        var differentOffset = datetime("2020-01-01T12:00+01:00");

        assertThat(isSameInstant(sameInstant, differentOffset)).isEqualTo(TRUE);
        assertThat(isSameRepresentation(sameInstant, differentOffset)).isEqualTo(FALSE);
        assertThat(isBefore(sameInstant, differentOffset)).isEqualTo(FALSE);
        assertThat(isAfter(sameInstant, differentOffset)).isEqualTo(FALSE);

        assertThat(isSameInstant(datetime("2020-01-01T12:00Z"), datetime("2020-01-01T12:00+00:00")))
                .isEqualTo(TRUE);
        assertThat(isSameRepresentation(datetime("2020-01-01T12:00Z"), datetime("2020-01-01T12:00+00:00")))
                .isEqualTo(TRUE);
    }

    @Test
    void zonedDateTimeOrdersByInstantAcrossDifferentOffsets() {
        var earlier = datetime("2020-01-01T10:00Z");
        var later = datetime("2020-01-01T12:00+01:00");

        assertThat(isBefore(earlier, later)).isEqualTo(TRUE);
        assertThat(isAfter(earlier, later)).isEqualTo(FALSE);
        assertThat(isBefore(later, earlier)).isEqualTo(FALSE);
        assertThat(isAfter(later, earlier)).isEqualTo(TRUE);
    }

    @Test
    void zonedTimeUsesUnwrappedNanosOfDayUTC() {
        assertThat(isSameInstant(time("02:30+02:00"), time("00:30Z"))).isEqualTo(TRUE);
        assertThat(isSameRepresentation(time("02:30+02:00"), time("00:30Z"))).isEqualTo(FALSE);

        assertThat(isBefore(time("00:30+02:00"), time("22:30Z"))).isEqualTo(TRUE);
        assertThat(isSameInstant(time("00:30-01:00"), time("01:30Z"))).isEqualTo(TRUE);
        assertThat(isBefore(time("00:30-01:00"), time("02:30Z"))).isEqualTo(TRUE);
        assertThat(isAfter(time("23:30-02:00"), time("01:30Z"))).isEqualTo(TRUE);

        assertThat(isSameInstant(time("12:00Z"), time("12:00+00:00"))).isEqualTo(TRUE);
        assertThat(isSameRepresentation(time("12:00Z"), time("12:00+00:00"))).isEqualTo(TRUE);
    }

    @Test
    void nonZonedTemporalsReduceToOrdinaryComparison() {
        var earlierDate = DateValue.parse("2020-01-01");
        var laterDate = DateValue.parse("2020-01-02");

        assertThat(isBefore(earlierDate, laterDate)).isEqualTo(TRUE);
        assertThat(isAfter(earlierDate, laterDate)).isEqualTo(FALSE);
        assertThat(isSameInstant(earlierDate, earlierDate)).isEqualTo(TRUE);
        assertThat(isSameRepresentation(earlierDate, earlierDate)).isEqualTo(TRUE);

        var time = LocalTimeValue.localTime(10, 0, 0, 0);
        assertThat(isSameInstant(time, time)).isEqualTo(TRUE);
        assertThat(isSameRepresentation(time, time)).isEqualTo(TRUE);

        var earlierDateTime = LocalDateTimeValue.parse("2020-01-01T10:00");
        var laterDateTime = LocalDateTimeValue.parse("2020-01-01T11:00");
        assertThat(isBefore(earlierDateTime, laterDateTime)).isEqualTo(TRUE);
        assertThat(isAfter(earlierDateTime, laterDateTime)).isEqualTo(FALSE);
    }

    @Test
    void nullOperandsReturnNullForEveryOperatorAndPosition() {
        var date = DateValue.parse("2020-01-01");

        assertThat(isBefore(NO_VALUE, date)).isEqualTo(NO_VALUE);
        assertThat(isBefore(date, NO_VALUE)).isEqualTo(NO_VALUE);
        assertThat(isAfter(NO_VALUE, date)).isEqualTo(NO_VALUE);
        assertThat(isAfter(date, NO_VALUE)).isEqualTo(NO_VALUE);
        assertThat(isSameInstant(NO_VALUE, date)).isEqualTo(NO_VALUE);
        assertThat(isSameInstant(date, NO_VALUE)).isEqualTo(NO_VALUE);
        assertThat(isSameRepresentation(NO_VALUE, date)).isEqualTo(NO_VALUE);
        assertThat(isSameRepresentation(date, NO_VALUE)).isEqualTo(NO_VALUE);
        assertThat(isBefore(NO_VALUE, date)).isEqualTo(NO_VALUE);
    }

    @Test
    void nonTemporalOperandsReturnNullForOrderingAndFalseForEquality() {
        var date = DateValue.parse("2020-01-01");
        var string = stringValue("not a temporal");
        var duration = DurationValue.parse("PT1H");

        assertThat(isBefore(string, date)).isEqualTo(NO_VALUE);
        assertThat(isBefore(date, string)).isEqualTo(NO_VALUE);
        assertThat(isAfter(string, date)).isEqualTo(NO_VALUE);
        assertThat(isAfter(date, string)).isEqualTo(NO_VALUE);
        assertThat(isSameInstant(duration, date)).isEqualTo(FALSE);
        assertThat(isSameInstant(date, duration)).isEqualTo(FALSE);
        assertThat(isSameRepresentation(string, date)).isEqualTo(FALSE);
        assertThat(isSameRepresentation(date, string)).isEqualTo(FALSE);

        assertThat(isBefore(string, string)).isEqualTo(NO_VALUE);
        assertThat(isSameInstant(duration, duration)).isEqualTo(FALSE);
        assertThat(isSameRepresentation(longValue(1), longValue(1))).isEqualTo(FALSE);
    }

    @Test
    void mixedTemporalTypesReturnNullForOrderingAndFalseForEquality() {
        var date = DateValue.parse("2020-01-01");
        var dateTime = datetime("2020-01-01T00:00Z");
        var zonedTime = time("12:00Z");
        var localTime = LocalTimeValue.localTime(12, 0, 0, 0);

        assertThat(isSameInstant(date, dateTime)).isEqualTo(FALSE);
        assertThat(isSameInstant(dateTime, date)).isEqualTo(FALSE);
        assertThat(isSameRepresentation(date, dateTime)).isEqualTo(FALSE);
        assertThat(isSameRepresentation(dateTime, date)).isEqualTo(FALSE);
        assertThat(isBefore(zonedTime, localTime)).isEqualTo(NO_VALUE);
        assertThat(isBefore(localTime, zonedTime)).isEqualTo(NO_VALUE);
        assertThat(isAfter(zonedTime, localTime)).isEqualTo(NO_VALUE);
        assertThat(isAfter(localTime, zonedTime)).isEqualTo(NO_VALUE);
    }

    private static DateTimeValue datetime(String value) {
        return DateTimeValue.parse(value, () -> UTC);
    }

    private static TimeValue time(String value) {
        return TimeValue.parse(value, () -> UTC);
    }
}
