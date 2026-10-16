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
import static org.neo4j.values.storable.DateTimeValue.datetime;

import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.neo4j.values.Comparison;
import org.neo4j.values.Equality;

/**
 * Equality ({@code equals}) compares local date-time + zone id; ordering ({@code unsafeCompareTo}) compares
 * instant, nanos, offset, offset-vs-named zone, zone name, chronology; {@code hashCode} follows the instant. In a DST
 * overlap the values are equal yet order differently and hash differently.
 *
 * <pre>
 * | #  | Test                                                | A                                   | B                                   | same instant | =     | order |
 * |----|-----------------------------------------------------|-------------------------------------|-------------------------------------|--------------|-------|-------|
 * | 1  | identicalOffsetValuesAreEqual                       | 2020-01-01T12:00+01:00              | same                                | yes          | TRUE  | EQUAL |
 * | 2  | identicalNamedZoneValuesAreEqual                    | 2020-01-01T12:00 Europe/Stockholm   | same                                | yes          | TRUE  | EQUAL |
 * | 3  | sameInstantDifferentOffsetsAreNotEqual              | 2020-01-01T12:00+01:00              | 2020-01-01T11:00Z                   | yes          | FALSE | A > B |
 * | 4  | sameInstantOffsetVsNamedZoneAreNotEqual             | 2020-01-01T12:00+01:00              | 2020-01-01T12:00 Europe/Stockholm   | yes          | FALSE | A < B |
 * | 5  | sameInstantDifferentNamedZonesOrderAlphabetically   | 2020-01-01T12:00 Europe/Berlin      | 2020-01-01T12:00 Europe/Stockholm   | yes          | FALSE | A < B |
 * | 6  | legacyAndCurrentZoneNamesAreNotEqual                | 2020-01-01T12:00 Europe/Kiev        | 2020-01-01T12:00 Europe/Kyiv        | yes          | FALSE | A < B |
 * | 7  | earlierInstantOrdersFirst                           | 2020-01-01T11:00Z                   | 2020-01-01T12:00Z                   | no           | FALSE | A < B |
 * | 8  | nanosecondsBreakTie                                 | 2020-01-01T12:00:00.000000001Z      | 2020-01-01T12:00Z                   | no           | FALSE | A > B |
 * | 9  | dstOverlapIsEqualButOrdersDifferently               | 2020-10-25T02:30 Stockholm (+02:00) | 2020-10-25T02:30 Stockholm (+01:00) | no           | TRUE  | A < B |
 * | 10 | dstOverlapIsEqualButHashCodesDiffer                 | as #9                               | as #9                               | no           | TRUE  | A < B | hash differs
 * | 11 | sameInstantAcrossDateBoundaryAreNotEqual            | 2000-01-01T00:30+01:00              | 1999-12-31T23:30Z                   | yes          | FALSE | A > B |
 * | 12 | zuluAndZeroOffsetAreIdentical                       | 2020-01-01T12:00Z                   | 2020-01-01T12:00+00:00              | yes          | TRUE  | EQUAL |
 *
 * Every value of an instant orders between that instant at {@link ZoneOffset#MIN} and at {@link ZoneOffset#MAX}, and
 * neighbouring instants order outside those bounds (#13, #14).
 *
 * </pre>
 */
class DateTimeValueComparisonTest {
    private static final ZoneId STOCKHOLM = ZoneId.of("Europe/Stockholm");

    @Test
    void identicalOffsetValuesAreEqual() {
        assertBehaviour(offset("2020-01-01T12:00+01:00"), offset("2020-01-01T12:00+01:00"), true, Comparison.EQUAL);
    }

    @Test
    void identicalNamedZoneValuesAreEqual() {
        assertBehaviour(
                named("2020-01-01T12:00", STOCKHOLM), named("2020-01-01T12:00", STOCKHOLM), true, Comparison.EQUAL);
    }

    @Test
    void sameInstantDifferentOffsetsAreNotEqual() {
        assertBehaviour(offset("2020-01-01T12:00+01:00"), offset("2020-01-01T11:00Z"), false, Comparison.GREATER_THAN);
    }

    @Test
    void sameInstantOffsetVsNamedZoneAreNotEqual() {
        assertBehaviour(
                offset("2020-01-01T12:00+01:00"), named("2020-01-01T12:00", STOCKHOLM), false, Comparison.SMALLER_THAN);
    }

    @Test
    void sameInstantDifferentNamedZonesOrderAlphabetically() {
        assertBehaviour(
                named("2020-01-01T12:00", ZoneId.of("Europe/Berlin")),
                named("2020-01-01T12:00", STOCKHOLM),
                false,
                Comparison.SMALLER_THAN);
    }

    @Test
    void legacyAndCurrentZoneNamesAreNotEqual() {
        assertBehaviour(
                named("2020-01-01T12:00", ZoneId.of("Europe/Kiev")),
                named("2020-01-01T12:00", ZoneId.of("Europe/Kyiv")),
                false,
                Comparison.SMALLER_THAN);
    }

    @Test
    void earlierInstantOrdersFirst() {
        assertBehaviour(offset("2020-01-01T11:00Z"), offset("2020-01-01T12:00Z"), false, Comparison.SMALLER_THAN);
    }

    @Test
    void nanosecondsBreakTie() {
        assertBehaviour(
                offset("2020-01-01T12:00:00.000000001Z"), offset("2020-01-01T12:00Z"), false, Comparison.GREATER_THAN);
    }

    @Test
    void dstOverlapIsEqualButOrdersDifferently() {
        assertBehaviour(dstOverlapEarlier(), dstOverlapLater(), true, Comparison.SMALLER_THAN);
    }

    @Test
    void dstOverlapIsEqualButHashCodesDiffer() {
        assertThat(dstOverlapEarlier().hashCode())
                .isNotEqualTo(dstOverlapLater().hashCode());
    }

    @Test
    void sameInstantAcrossDateBoundaryAreNotEqual() {
        assertBehaviour(offset("2000-01-01T00:30+01:00"), offset("1999-12-31T23:30Z"), false, Comparison.GREATER_THAN);
    }

    @Test
    void zuluAndZeroOffsetAreIdentical() {
        assertBehaviour(offset("2020-01-01T12:00Z"), offset("2020-01-01T12:00+00:00"), true, Comparison.EQUAL);
    }

    @Test
    void sameInstantValuesOrderWithinMinAndMaxOffsetOfThatInstant() {
        DateTimeValue reference = offset("2020-01-01T11:00Z");
        DateTimeValue lower = withOffsetSameInstant(reference, ZoneOffset.MIN);
        DateTimeValue upper = withOffsetSameInstant(reference, ZoneOffset.MAX);
        List<DateTimeValue> sameInstant = List.of(
                reference,
                offset("2020-01-01T12:00+01:00"),
                named("2020-01-01T12:00", STOCKHOLM),
                named("2020-01-01T12:00", ZoneId.of("Europe/Berlin")),
                named("2020-01-02T01:00", ZoneId.of("Pacific/Kiritimati")),
                named("2019-12-31T23:00", ZoneId.of("Etc/GMT+12")));
        for (DateTimeValue value : sameInstant) {
            assertThat(lower.unsafeTernaryCompareTo(value)).isEqualTo(Comparison.SMALLER_THAN);
            assertThat(value.unsafeTernaryCompareTo(upper)).isEqualTo(Comparison.SMALLER_THAN);
        }
    }

    @Test
    void neighbouringInstantsOrderOutsideMinAndMaxOffsetOfThatInstant() {
        DateTimeValue reference = offset("2020-01-01T11:00Z");
        DateTimeValue lower = withOffsetSameInstant(reference, ZoneOffset.MIN);
        DateTimeValue upper = withOffsetSameInstant(reference, ZoneOffset.MAX);
        assertThat(offset("2020-01-01T10:59:59.999999999Z").unsafeTernaryCompareTo(lower))
                .isEqualTo(Comparison.SMALLER_THAN);
        assertThat(offset("2020-01-01T11:00:00.000000001Z").unsafeTernaryCompareTo(upper))
                .isEqualTo(Comparison.GREATER_THAN);
    }

    private static void assertBehaviour(
            DateTimeValue a, DateTimeValue b, boolean expectedEquals, Comparison expectedOrder) {
        Equality expectedEquality = expectedEquals ? Equality.TRUE : Equality.FALSE;
        assertThat(a.equals((Value) b)).isEqualTo(expectedEquals);
        assertThat(b.equals((Value) a)).isEqualTo(expectedEquals);
        assertThat(a.ternaryEquals(b)).isEqualTo(expectedEquality);
        assertThat(a.unsafeTernaryCompareTo(b)).isEqualTo(expectedOrder);
        assertThat(b.unsafeTernaryCompareTo(a)).isEqualTo(reverse(expectedOrder));
    }

    private static Comparison reverse(Comparison comparison) {
        return switch (comparison) {
            case GREATER_THAN -> Comparison.SMALLER_THAN;
            case SMALLER_THAN -> Comparison.GREATER_THAN;
            default -> comparison;
        };
    }

    private static DateTimeValue offset(String text) {
        return datetime(ZonedDateTime.parse(text));
    }

    private static DateTimeValue withOffsetSameInstant(DateTimeValue value, ZoneOffset offset) {
        return datetime(value.temporal().withZoneSameInstant(offset));
    }

    private static DateTimeValue named(String localDateTime, ZoneId zone) {
        return datetime(ZonedDateTime.of(LocalDateTime.parse(localDateTime), zone));
    }

    private static DateTimeValue dstOverlapEarlier() {
        return datetime(ZonedDateTime.of(LocalDateTime.parse("2020-10-25T02:30"), STOCKHOLM)
                .withEarlierOffsetAtOverlap());
    }

    private static DateTimeValue dstOverlapLater() {
        return datetime(ZonedDateTime.of(LocalDateTime.parse("2020-10-25T02:30"), STOCKHOLM)
                .withLaterOffsetAtOverlap());
    }
}
