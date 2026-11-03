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
package org.neo4j.values.storable;

import static org.assertj.core.api.Assertions.assertThat;
import static org.neo4j.values.storable.TimeValue.time;

import java.time.LocalTime;
import java.time.ZoneOffset;
import org.junit.jupiter.api.Test;
import org.neo4j.values.Comparison;
import org.neo4j.values.utils.TemporalUtil;

/**
 * {@link TimeValue#lowerInstantBound()} returns the lowest representation of the value's instant and
 * {@link TimeValue#upperInstantBound()} the representation at the greatest offset that keeps the local time
 * inside one day, so that {@code [lower, upper]} contains exactly the representations of the instant.
 * Ordering of {@link TimeValue} is UTC nanos-of-day, then offset.
 */
class TimeValueInstantBoundTest {
    private static final long SECOND = 1_000_000_000L;
    private static final long HOUR = 60 * 60 * SECOND;
    private static final long DAY = 24 * HOUR;

    private static final int MIN_OFFSET_SECONDS = -18 * 3600;
    private static final int MAX_OFFSET_SECONDS = 18 * 3600;

    @Test
    void midnight() {
        TimeValue lower = bound(0, true);
        TimeValue upper = bound(0, false);

        assertThat(lower).isEqualTo(time(0, ZoneOffset.UTC));
        assertThat(lower.temporal().getOffset()).isEqualTo(ZoneOffset.UTC);
        assertThat(lower.temporal().toLocalTime()).isEqualTo(LocalTime.MIDNIGHT);

        assertThat(upper).isEqualTo(time(0, ZoneOffset.ofTotalSeconds(MAX_OFFSET_SECONDS)));
        assertThat(upper.temporal().toLocalTime()).isEqualTo(LocalTime.of(18, 0));
    }

    @Test
    void tenHundredZulu() {
        long instant = 10 * HOUR;

        TimeValue lower = bound(instant, true);
        TimeValue upper = bound(instant, false);

        assertThat(lower).isEqualTo(time(instant, ZoneOffset.ofHours(-10)));
        assertThat(lower.temporal().toLocalTime()).isEqualTo(LocalTime.MIDNIGHT);

        assertThat(upper).isEqualTo(time(instant, ZoneOffset.ofTotalSeconds(50_399)));
        assertThat(upper.temporal().toLocalTime()).isEqualTo(LocalTime.of(23, 59, 59));
    }

    @Test
    void twentyTwoHundredZulu() {
        long instant = 22 * HOUR;

        TimeValue lower = bound(instant, true);
        TimeValue upper = bound(instant, false);

        assertThat(lower).isEqualTo(time(instant, ZoneOffset.ofTotalSeconds(MIN_OFFSET_SECONDS)));
        assertThat(lower.temporal().toLocalTime()).isEqualTo(LocalTime.of(4, 0));

        assertThat(upper).isEqualTo(time(instant, ZoneOffset.ofTotalSeconds(7_199)));
        assertThat(upper.temporal().toLocalTime()).isEqualTo(LocalTime.of(23, 59, 59));
    }

    @Test
    void fortyTwoHoursMinusOneNanoHasOneRepresentation() {
        long instant = 42 * HOUR - 1;

        TimeValue lower = bound(instant, true);
        TimeValue upper = bound(instant, false);

        assertThat(lower).isEqualTo(upper);
        assertThat(lower).isEqualTo(time(instant, ZoneOffset.ofTotalSeconds(MIN_OFFSET_SECONDS)));
        assertThat(lower.temporal().toLocalTime()).isEqualTo(LocalTime.of(23, 59, 59, 999_999_999));
        assertThat(TemporalUtil.getNanosOfDayUTC(lower.temporal())).isEqualTo(instant);
    }

    @Test
    void minusEighteenHoursHasOneRepresentation() {
        long instant = -18 * HOUR;

        TimeValue lower = bound(instant, true);
        TimeValue upper = bound(instant, false);

        assertThat(lower).isEqualTo(upper);
        assertThat(lower).isEqualTo(time(instant, ZoneOffset.ofTotalSeconds(MAX_OFFSET_SECONDS)));
        assertThat(lower.temporal().toLocalTime()).isEqualTo(LocalTime.MIDNIGHT);
        assertThat(TemporalUtil.getNanosOfDayUTC(lower.temporal())).isEqualTo(instant);
    }

    @Test
    void lastNanoBelowDay() {
        long instant = DAY - 1;

        TimeValue lower = bound(instant, true);
        TimeValue upper = bound(instant, false);

        assertThat(lower).isEqualTo(time(instant, ZoneOffset.ofTotalSeconds(MIN_OFFSET_SECONDS)));
        assertThat(lower.temporal().toLocalTime()).isEqualTo(LocalTime.of(5, 59, 59, 999_999_999));

        assertThat(upper).isEqualTo(time(instant, ZoneOffset.UTC));
        assertThat(upper.temporal().toLocalTime()).isEqualTo(LocalTime.of(23, 59, 59, 999_999_999));
    }

    @Test
    void lowerBoundKeepsNanosOfDayUtc() {
        long[] instants = {0, 10 * HOUR, 22 * HOUR, 42 * HOUR - 1, -18 * HOUR, DAY - 1};

        for (long instant : instants) {
            assertThat(TemporalUtil.getNanosOfDayUTC(bound(instant, true).temporal()))
                    .isEqualTo(instant);
        }
    }

    @Test
    void upperBoundKeepsNanosOfDayUtc() {
        long[] instants = {0, 10 * HOUR, 22 * HOUR, 42 * HOUR - 1, -18 * HOUR, DAY - 1};

        for (long instant : instants) {
            assertThat(TemporalUtil.getNanosOfDayUTC(bound(instant, false).temporal()))
                    .isEqualTo(instant);
        }
    }

    @Test
    void everyRepresentationFallsWithinBounds() {
        long instant = 10 * HOUR;
        TimeValue lower = bound(instant, true);
        TimeValue upper = bound(instant, false);

        for (int offsetSeconds : new int[] {-10 * 3600, 0, 5 * 3600, 50_399}) {
            TimeValue representation = time(instant, ZoneOffset.ofTotalSeconds(offsetSeconds));
            assertThat(lower.unsafeTernaryCompareTo(representation)).isNotEqualTo(Comparison.GREATER_THAN);
            assertThat(representation.unsafeTernaryCompareTo(upper)).isNotEqualTo(Comparison.GREATER_THAN);
        }

        assertThat(lower.unsafeTernaryCompareTo(time(instant, ZoneOffset.ofHours(-10))))
                .isEqualTo(Comparison.EQUAL);
        assertThat(upper.unsafeTernaryCompareTo(time(instant, ZoneOffset.ofTotalSeconds(50_399))))
                .isEqualTo(Comparison.EQUAL);
    }

    @Test
    void upperBoundUsesTheGreatestOffset() {
        assertThat(bound(10 * HOUR, false)).isEqualTo(time(10 * HOUR, ZoneOffset.ofTotalSeconds(50_399)));
        assertThat(bound(22 * HOUR, false)).isEqualTo(time(22 * HOUR, ZoneOffset.ofTotalSeconds(7_199)));
        assertThat(bound(42 * HOUR - 1, false))
                .isEqualTo(time(42 * HOUR - 1, ZoneOffset.ofTotalSeconds(MIN_OFFSET_SECONDS)));
    }

    private static TimeValue bound(long nanosOfDayUTC, boolean lower) {
        TimeValue value = valueAt(nanosOfDayUTC);
        return lower ? value.lowerInstantBound() : value.upperInstantBound();
    }

    // Any representation of the instant works as the receiver; the offset only has to keep the local time
    // inside one day, which this clamps to the same window the bound uses.
    private static TimeValue valueAt(long nanosOfDayUTC) {
        long offsetSeconds = Math.max(-18 * 3600, Math.min(18 * 3600, -Math.floorDiv(nanosOfDayUTC, SECOND)));
        return time(nanosOfDayUTC, ZoneOffset.ofTotalSeconds((int) offsetSeconds));
    }
}
