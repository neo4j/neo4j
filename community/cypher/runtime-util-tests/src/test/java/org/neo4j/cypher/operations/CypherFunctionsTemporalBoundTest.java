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
import static org.neo4j.cypher.operations.CypherFunctions.lowerInstantBound;
import static org.neo4j.cypher.operations.CypherFunctions.upperInstantBound;
import static org.neo4j.values.storable.Values.NO_VALUE;
import static org.neo4j.values.storable.Values.longValue;
import static org.neo4j.values.storable.Values.stringValue;

import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import org.junit.jupiter.api.Test;
import org.neo4j.values.AnyValue;
import org.neo4j.values.storable.DateTimeValue;
import org.neo4j.values.storable.DateValue;
import org.neo4j.values.storable.DurationValue;
import org.neo4j.values.storable.LocalDateTimeValue;
import org.neo4j.values.storable.LocalTimeValue;
import org.neo4j.values.storable.TimeValue;
import org.neo4j.values.storable.Value;
import org.neo4j.values.storable.Values;

class CypherFunctionsTemporalBoundTest {
    private static final ZoneId UTC = ZoneId.of("UTC");
    private static final long NOON_NANOS = 12L * 60 * 60 * 1_000_000_000;

    @Test
    void zonedDateTimeLowerBoundUsesTheEarliestOffset() {
        var value = DateTimeValue.parse("2020-01-01T13:00+01:00", () -> UTC);

        assertThat(lowerInstantBound(value)).isEqualTo(DateTimeValue.parse("2019-12-31T18:00-18:00", () -> UTC));
    }

    @Test
    void zonedDateTimeUpperBoundUsesTheGreatestStorableOffset() {
        var value = DateTimeValue.parse("2020-01-01T13:00+01:00", () -> UTC);

        assertThat(upperInstantBound(value)).isEqualTo(DateTimeValue.parse("2020-01-02T06:00+18:00", () -> UTC));
    }

    @Test
    void zonedDateTimeUpperBoundIsTheGreatestStorableRepresentation() {
        var value = DateTimeValue.parse("2020-01-01T12:00Z", () -> UTC);
        var offsetOnly = DateTimeValue.parse("2020-01-02T06:00+18:00", () -> UTC);
        var namedMaxOffset = DateTimeValue.datetime(
                ZonedDateTime.ofInstant(Instant.parse("2020-01-01T12:00:00Z"), ZoneId.of("UTC+18:00")));

        assertThat(Values.COMPARATOR.compare((Value) upperInstantBound(value), offsetOnly))
                .isZero();
        // The named fixed-offset zone sorts after the plain offset but cannot be stored.
        assertThat(Values.COMPARATOR.compare((Value) upperInstantBound(value), namedMaxOffset))
                .isNegative();
    }

    @Test
    void zonedTimeLowerBoundIsTheSmallestRepresentation() {
        var noonUtc = TimeValue.time(NOON_NANOS, ZoneOffset.UTC);

        assertThat(lowerInstantBound(noonUtc)).isEqualTo(TimeValue.time(NOON_NANOS, ZoneOffset.ofHours(-12)));
    }

    @Test
    void zonedTimeUpperBoundUsesTheGreatestOffset() {
        var noonUtc = TimeValue.time(NOON_NANOS, ZoneOffset.UTC);
        var greatest = TimeValue.time(NOON_NANOS, ZoneOffset.ofTotalSeconds(43_199));

        assertThat(upperInstantBound(noonUtc)).isEqualTo(greatest);
        assertThat(((TimeValue) upperInstantBound(noonUtc)).compareInstant(noonUtc))
                .isZero();
    }

    @Test
    void zonedTimeBoundsAtTheEndOfTheRangeHaveOneRepresentation() {
        var lastInstant = TimeValue.time(42L * 60 * 60 * 1_000_000_000 - 1, ZoneOffset.ofHours(-18));

        assertThat(lowerInstantBound(lastInstant)).isEqualTo(lastInstant);
        assertThat(upperInstantBound(lastInstant)).isEqualTo(lastInstant);
    }

    @Test
    void nonZonedTemporalsAreTheirOwnUpperBound() {
        AnyValue[] values = {
            DateValue.parse("2020-01-01"),
            LocalTimeValue.localTime(12, 0, 0, 0),
            LocalDateTimeValue.parse("2020-01-01T12:00")
        };

        for (AnyValue value : values) {
            assertThat(lowerInstantBound(value)).isSameAs(value);
            assertThat(upperInstantBound(value)).isSameAs(value);
        }
    }

    @Test
    void durationIsNotATemporalOperand() {
        var duration = DurationValue.parse("PT1H");

        assertThat(lowerInstantBound(duration)).isSameAs(duration);
        assertThat(upperInstantBound(duration)).isSameAs(duration);
    }

    @Test
    void nonTemporalOperandsAreUnchanged() {
        var string = stringValue("not a temporal");
        var number = longValue(1);

        assertThat(lowerInstantBound(string)).isSameAs(string);
        assertThat(upperInstantBound(string)).isSameAs(string);
        assertThat(lowerInstantBound(number)).isSameAs(number);
        assertThat(upperInstantBound(number)).isSameAs(number);
    }

    @Test
    void nullIsPropagated() {
        assertThat(lowerInstantBound(NO_VALUE)).isSameAs(NO_VALUE);
        assertThat(upperInstantBound(NO_VALUE)).isSameAs(NO_VALUE);
    }
}
