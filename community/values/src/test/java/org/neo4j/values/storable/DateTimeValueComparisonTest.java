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
import static org.assertj.core.api.Assertions.assertThatThrownBy;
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
 * Instant bounds: {@code lowerInstantBound} is the lowest storable representation of the instant and
 * {@code upperInstantBound} the greatest. Both edges are inclusive, so every storable representation of the
 * instant orders within {@code [lower, upper]}: the lower bound is the representation at the earliest
 * representable offset, the upper at the latest. Non-zoned values return themselves. Named fixed-offset zone
 * ids ({@code UTC+18:00}) are constructible but cannot be stored or indexed, so they are outside the
 * contract; at the minimum and maximum instants the value is its own bound.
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
    void sameInstantValuesOrderWithinTheInstantBounds() {
        DateTimeValue reference = offset("2020-01-01T11:00Z");
        DateTimeValue lower = reference.lowerInstantBound();
        DateTimeValue upper = reference.upperInstantBound();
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
    void namedZoneAtTheMaxOffsetOrdersAfterTheOffsetOnlyRepresentation() {
        DateTimeValue reference = offset("2020-01-01T11:00Z");
        DateTimeValue named = named("2020-01-02T05:00", ZoneId.of("UTC+18:00"));
        DateTimeValue offsetOnly = offset("2020-01-02T05:00+18:00");

        assertThat(reference.compareInstant(named)).isZero();
        assertThat(named.compareInstant(offsetOnly)).isZero();
        assertThat(named.unsafeTernaryCompareTo(offsetOnly)).isEqualTo(Comparison.GREATER_THAN);
    }

    @Test
    void compareInstantIgnoresOffsetAndZone() {
        DateTimeValue reference = offset("2020-01-01T11:00Z");
        List<DateTimeValue> sameInstant = List.of(
                offset("2020-01-01T12:00+01:00"),
                named("2020-01-01T12:00", STOCKHOLM),
                named("2020-01-01T12:00", ZoneId.of("Europe/Berlin")),
                named("2020-01-02T01:00", ZoneId.of("Pacific/Kiritimati")),
                named("2019-12-31T23:00", ZoneId.of("Etc/GMT+12")));
        for (DateTimeValue value : sameInstant) {
            assertThat(reference.compareInstant(value)).isZero();
            assertThat(value.compareInstant(reference)).isZero();
        }
        assertThat(offset("2020-01-01T10:59:59.999999999Z").compareInstant(reference))
                .isNegative();
        assertThat(offset("2020-01-01T11:00:00.000000001Z").compareInstant(reference))
                .isPositive();
    }

    @Test
    void compareInstantDistinguishesDstOverlapValuesThatAreEqual() {
        DateTimeValue earlier = dstOverlapEarlier();
        DateTimeValue later = dstOverlapLater();
        assertThat(earlier.ternaryEquals(later)).isEqualTo(Equality.TRUE);
        assertThat(earlier.compareInstant(later)).isNegative();
        assertThat(later.compareInstant(earlier)).isPositive();
    }

    @Test
    void neighbouringInstantsOrderOutsideTheInstantBounds() {
        DateTimeValue reference = offset("2020-01-01T11:00Z");
        DateTimeValue lower = reference.lowerInstantBound();
        DateTimeValue upper = reference.upperInstantBound();
        assertThat(offset("2020-01-01T10:59:59.999999999Z").unsafeTernaryCompareTo(lower))
                .isEqualTo(Comparison.SMALLER_THAN);
        assertThat(offset("2020-01-01T11:00:00.000000001Z").unsafeTernaryCompareTo(upper))
                .isEqualTo(Comparison.GREATER_THAN);
    }

    @Test
    void instantBoundsUseTheLowestAndGreatestStorableOffsets() {
        DateTimeValue value = named("2020-01-01T12:00", STOCKHOLM);

        DateTimeValue lower = value.lowerInstantBound();
        DateTimeValue upper = value.upperInstantBound();

        assertThat(lower.temporal().getZone()).isEqualTo(ZoneOffset.MIN);
        assertThat(upper.temporal().getZone()).isEqualTo(ZoneOffset.MAX);
        assertThat(lower.temporal().toInstant()).isEqualTo(value.temporal().toInstant());
        assertThat(upper.temporal().toInstant()).isEqualTo(value.temporal().toInstant());
    }

    @Test
    void instantBoundsFollowTheInstantOnDstOverlap() {
        DateTimeValue earlier = dstOverlapEarlier();
        DateTimeValue later = dstOverlapLater();

        DateTimeValue earlierLower = earlier.lowerInstantBound();
        DateTimeValue laterLower = later.lowerInstantBound();

        assertThat(earlierLower.temporal().toInstant())
                .isEqualTo(earlier.temporal().toInstant());
        assertThat(laterLower.temporal().toInstant()).isEqualTo(later.temporal().toInstant());
        assertThat(earlierLower.unsafeTernaryCompareTo(laterLower)).isEqualTo(Comparison.SMALLER_THAN);
    }

    @Test
    void valuesAlreadyAtMinOffsetAreTheirOwnLowerBound() {
        DateTimeValue atMinOffset = offset("2020-01-01T00:00-18:00");

        assertThat(atMinOffset.lowerInstantBound()).isEqualTo(atMinOffset);
    }

    @Test
    void minInstantIsItsOwnLowerBound() {
        DateTimeValue minInstant = datetime(ZonedDateTime.of(LocalDateTime.MIN, ZoneOffset.MAX));

        DateTimeValue lower = minInstant.lowerInstantBound();

        assertThat(lower).isEqualTo(minInstant);
    }

    @Test
    void maxInstantIsItsOwnUpperBound() {
        DateTimeValue maxInstant = datetime(ZonedDateTime.of(LocalDateTime.MAX, ZoneOffset.MIN));

        DateTimeValue upper = maxInstant.upperInstantBound();

        assertThat(upper).isEqualTo(maxInstant);
    }

    @Test
    void terminalInstantUpperBoundIsTheGreatestStorableRepresentation() {
        DateTimeValue namedMax = datetime(ZonedDateTime.of(LocalDateTime.MAX, ZoneId.of("UTC-18:00")));

        DateTimeValue upper = namedMax.upperInstantBound();

        // The named fixed-offset zone is not storable, so the bound is the plain offset representation.
        assertThat(upper).isEqualTo(datetime(ZonedDateTime.of(LocalDateTime.MAX, ZoneOffset.MIN)));
        assertThat(upper.temporal().getZone()).isEqualTo(ZoneOffset.MIN);
        assertThat(upper.compareInstant(namedMax)).isZero();
    }

    @Test
    void namedFixedOffsetZonesCannotBeCompared() {
        DateTimeValue first = named("2020-01-02T05:00", ZoneId.of("UTC+18:00"));
        DateTimeValue second = named("2020-01-02T05:00", ZoneId.of("UTC+18:00"));

        // TimeZones.map does not know synthetic fixed-offset region ids, so same-instant named zones cannot be ordered.
        assertThatThrownBy(() -> first.unsafeTernaryCompareTo(second))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("unknown tzid 'UTC+18:00'");
    }

    @Test
    void boundaryInstantUsesTheGreatestOffset() {
        DateTimeValue minBoundary = datetime(ZonedDateTime.of(LocalDateTime.MIN.plusHours(18), ZoneOffset.UTC));
        DateTimeValue maxBoundary = datetime(ZonedDateTime.of(LocalDateTime.MAX.minusHours(18), ZoneOffset.UTC));

        assertThat(minBoundary.lowerInstantBound())
                .isEqualTo(datetime(ZonedDateTime.of(LocalDateTime.MIN, ZoneOffset.MIN)));
        assertThat(maxBoundary.upperInstantBound())
                .isEqualTo(datetime(ZonedDateTime.of(LocalDateTime.MAX, ZoneOffset.MAX)));
    }

    @Test
    void lowerBoundNearTheMinimumIsTheEarliestRepresentation() {
        DateTimeValue minInstant = datetime(ZonedDateTime.of(LocalDateTime.MIN, ZoneOffset.MAX));
        DateTimeValue justAbove = datetime(minInstant.temporal().plusSeconds(1));

        DateTimeValue lower = justAbove.lowerInstantBound();

        assertThat(justAbove.unsafeTernaryCompareTo(minInstant)).isEqualTo(Comparison.GREATER_THAN);
        assertThat(lower.compareInstant(justAbove)).isZero();
        assertThat(lower.temporal().getOffset()).isEqualTo(ZoneOffset.ofTotalSeconds(18 * 3600 - 1));
        for (ZoneOffset offset : new ZoneOffset[] {ZoneOffset.ofTotalSeconds(18 * 3600 - 1), ZoneOffset.MAX}) {
            DateTimeValue representation = datetime(justAbove.temporal().withZoneSameInstant(offset));
            assertThat(lower.unsafeTernaryCompareTo(representation)).isNotEqualTo(Comparison.GREATER_THAN);
        }
    }

    @Test
    void upperBoundNearTheMinimumUsesTheGreatestOffset() {
        DateTimeValue minInstant = datetime(ZonedDateTime.of(LocalDateTime.MIN, ZoneOffset.MAX));
        DateTimeValue justAbove = datetime(minInstant.temporal().plusSeconds(1));

        DateTimeValue upper = justAbove.upperInstantBound();

        assertThat(upper.compareInstant(justAbove)).isZero();
        assertThat(upper.temporal().getOffset()).isEqualTo(ZoneOffset.MAX);
        assertThat(upper.temporal().toLocalDateTime()).isEqualTo(LocalDateTime.MIN.plusSeconds(1));
        for (ZoneOffset offset : new ZoneOffset[] {ZoneOffset.ofTotalSeconds(18 * 3600 - 1), ZoneOffset.MAX}) {
            DateTimeValue representation = datetime(justAbove.temporal().withZoneSameInstant(offset));
            assertThat(upper.unsafeTernaryCompareTo(representation)).isNotEqualTo(Comparison.SMALLER_THAN);
        }
    }

    @Test
    void upperBoundSortsAtOrAboveEveryStorableRepresentation() {
        DateTimeValue reference = offset("2020-01-01T11:00Z");
        DateTimeValue upper = reference.upperInstantBound();

        assertThat(upper.temporal().getOffset()).isEqualTo(ZoneOffset.MAX);
        for (ZoneOffset offset : new ZoneOffset[] {ZoneOffset.MIN, ZoneOffset.ofTotalSeconds(18 * 3600 - 1)}) {
            DateTimeValue representation = datetime(reference.temporal().withZoneSameInstant(offset));
            assertThat(upper.unsafeTernaryCompareTo(representation)).isEqualTo(Comparison.GREATER_THAN);
        }
        // A named fixed-offset zone sorts after the plain offset but cannot be stored, so it is outside the contract.
        DateTimeValue namedMaxOffset = datetime(reference.temporal().withZoneSameInstant(ZoneId.of("UTC+18:00")));
        assertThat(upper.unsafeTernaryCompareTo(namedMaxOffset)).isEqualTo(Comparison.SMALLER_THAN);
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
