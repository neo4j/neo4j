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

import java.time.OffsetTime;
import org.junit.jupiter.api.Test;
import org.neo4j.values.Comparison;
import org.neo4j.values.Equality;

/**
 * Equality ({@code equals}) compares local time + offset; ordering ({@code unsafeCompareTo}) compares UTC nanos-of-day,
 * then offset; {@code hashCode} follows UTC nanos-of-day. UTC nanos-of-day is not wrapped at midnight, so it can be
 * negative, and the order of two values showing the same UTC clock time depends on which side of UTC midnight the
 * local time falls.
 *
 * <pre>
 * | # | Test                                            | A                   | B           | same UTC clock time | =     | order | hash  |
 * |---|-------------------------------------------------|---------------------|-------------|---------------------|-------|-------|-------|
 * | 1 | identicalValuesAreEqual                         | 12:00+01:00         | same        | yes                 | TRUE  | EQUAL | same  |
 * | 2 | sameUtcTimeDifferentOffsetsAreNotEqual          | 12:00+01:00         | 11:00Z      | yes                 | FALSE | A > B | same  |
 * | 3 | earlierUtcTimeOrdersFirst                       | 11:00Z              | 12:00Z      | no                  | FALSE | A < B | differ|
 * | 4 | nanosecondsBreakTie                             | 12:00:00.000000001Z | 12:00Z      | no                  | FALSE | A > B | differ|
 * | 5 | sameUtcClockTimeAwayFromMidnightOrdersByOffset  | 02:30+02:00         | 00:30Z      | yes                 | FALSE | A > B | same  |
 * | 6 | sameUtcClockTimeAcrossMidnightOrdersByUtcNanos  | 00:30+02:00         | 22:30Z      | yes                 | FALSE | A < B | differ|
 * | 7 | sameUtcTimeNegativeOffsetStaysWithinDay         | 00:30-01:00         | 01:30Z      | yes                 | FALSE | A < B | same  |
 * | 8 | sameUtcClockTimePastMidnightOrdersByUtcNanos    | 23:30-02:00         | 01:30Z      | yes                 | FALSE | A > B | differ|
 * | 9 | zuluAndZeroOffsetAreIdentical                   | 12:00Z              | 12:00+00:00 | yes                 | TRUE  | EQUAL | same  |
 * </pre>
 */
class TimeValueComparisonTest {

    @Test
    void identicalValuesAreEqual() {
        assertBehaviour(offset("12:00+01:00"), offset("12:00+01:00"), true, Comparison.EQUAL, true);
    }

    @Test
    void sameUtcTimeDifferentOffsetsAreNotEqual() {
        assertBehaviour(offset("12:00+01:00"), offset("11:00Z"), false, Comparison.GREATER_THAN, true);
    }

    @Test
    void earlierUtcTimeOrdersFirst() {
        assertBehaviour(offset("11:00Z"), offset("12:00Z"), false, Comparison.SMALLER_THAN, false);
    }

    @Test
    void nanosecondsBreakTie() {
        assertBehaviour(offset("12:00:00.000000001Z"), offset("12:00Z"), false, Comparison.GREATER_THAN, false);
    }

    @Test
    void sameUtcClockTimeAwayFromMidnightOrdersByOffset() {
        assertBehaviour(offset("02:30+02:00"), offset("00:30Z"), false, Comparison.GREATER_THAN, true);
    }

    @Test
    void sameUtcClockTimeAcrossMidnightOrdersByUtcNanos() {
        assertBehaviour(offset("00:30+02:00"), offset("22:30Z"), false, Comparison.SMALLER_THAN, false);
    }

    @Test
    void sameUtcTimeNegativeOffsetStaysWithinDay() {
        assertBehaviour(offset("00:30-01:00"), offset("01:30Z"), false, Comparison.SMALLER_THAN, true);
    }

    @Test
    void sameUtcClockTimePastMidnightOrdersByUtcNanos() {
        assertBehaviour(offset("23:30-02:00"), offset("01:30Z"), false, Comparison.GREATER_THAN, false);
    }

    @Test
    void zuluAndZeroOffsetAreIdentical() {
        assertBehaviour(offset("12:00Z"), offset("12:00+00:00"), true, Comparison.EQUAL, true);
    }

    private static void assertBehaviour(
            TimeValue a, TimeValue b, boolean expectedEquals, Comparison expectedOrder, boolean expectedSameHash) {
        Equality expectedEquality = expectedEquals ? Equality.TRUE : Equality.FALSE;
        assertThat(a.equals((Value) b)).isEqualTo(expectedEquals);
        assertThat(b.equals((Value) a)).isEqualTo(expectedEquals);
        assertThat(a.ternaryEquals(b)).isEqualTo(expectedEquality);
        assertThat(a.unsafeTernaryCompareTo(b)).isEqualTo(expectedOrder);
        assertThat(b.unsafeTernaryCompareTo(a)).isEqualTo(reverse(expectedOrder));
        assertThat(a.hashCode() == b.hashCode()).isEqualTo(expectedSameHash);
    }

    private static Comparison reverse(Comparison comparison) {
        return switch (comparison) {
            case GREATER_THAN -> Comparison.SMALLER_THAN;
            case SMALLER_THAN -> Comparison.GREATER_THAN;
            default -> comparison;
        };
    }

    private static TimeValue offset(String text) {
        return time(OffsetTime.parse(text));
    }
}
