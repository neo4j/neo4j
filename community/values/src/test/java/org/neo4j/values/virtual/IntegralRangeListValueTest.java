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
package org.neo4j.values.virtual;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertIterableEquals;
import static org.neo4j.values.storable.Values.longValue;
import static org.neo4j.values.virtual.VirtualValues.EMPTY_LIST;
import static org.neo4j.values.virtual.VirtualValues.list;
import static org.neo4j.values.virtual.VirtualValues.range;

import org.junit.jupiter.api.Test;
import org.neo4j.gqlstatus.ErrorGqlStatusObjectAssertions;
import org.neo4j.gqlstatus.GqlStatusInfoCodes;
import org.neo4j.values.storable.ArrayValue;
import org.neo4j.values.storable.Values;

class IntegralRangeListValueTest {
    @Test
    void shouldHandleRangeWithStepOne() {
        ListValue range = range(5L, 11L, 1L);

        ListValue expected = list(
                longValue(5L),
                longValue(6L),
                longValue(7L),
                longValue(8L),
                longValue(9L),
                longValue(10L),
                longValue(11L));

        assertSame(range, expected);
    }

    @Test
    void shouldHandleRangeWithBiggerSteps() {
        ListValue range = range(5L, 11L, 3L);

        ListValue expected = list(longValue(5L), longValue(8L), longValue(11L));

        assertSame(range, expected);
    }

    @Test
    void shouldHandleNegativeStep() {
        ListValue range = range(11L, 5L, -3L);

        ListValue expected = list(longValue(11L), longValue(8L), longValue(5L));

        assertSame(range, expected);
    }

    @Test
    void shouldHandleNegativeStepWithPositiveRange() {
        ListValue range = range(2L, 8L, -1L);

        ListValue expected = EMPTY_LIST;

        assertSame(range, expected);
    }

    @Test
    void shouldHandlePositiveStepWithNegativeRange() {
        ListValue range = range(8L, 2L, 1L);

        ListValue expected = EMPTY_LIST;

        assertSame(range, expected);
    }

    @Test
    void shouldHandleNegativeStepLargerThanDistanceWithPositiveRange() {
        assertSame(range(0L, 1L, -2L), EMPTY_LIST);
        assertSame(range(0L, 5L, -10L), EMPTY_LIST);
        assertSame(range(-5L, -4L, -3L), EMPTY_LIST);
    }

    @Test
    void shouldHandlePositiveStepLargerThanDistanceWithNegativeRange() {
        assertSame(range(1L, 0L, 2L), EMPTY_LIST);
        assertSame(range(5L, 0L, 10L), EMPTY_LIST);
        assertSame(range(-4L, -5L, 3L), EMPTY_LIST);
    }

    @Test
    void shouldHandleStepLargerThanDistanceWithConsistentDirection() {
        assertSame(range(0L, 1L, 2L), list(longValue(0L)));
        assertSame(range(1L, 0L, -2L), list(longValue(1L)));
        assertSame(range(1L, 1L, -5L), list(longValue(1L)));
    }

    @Test
    void shouldHandleInconsistentDirectionForLongRanges() {
        assertSame(range(Long.MAX_VALUE - 1, Long.MAX_VALUE, -2L), EMPTY_LIST);
        assertSame(range(Long.MIN_VALUE + 1, Long.MIN_VALUE, 2L), EMPTY_LIST);
        assertSame(range(Long.MAX_VALUE - 1, Long.MAX_VALUE, 2L), list(longValue(Long.MAX_VALUE - 1)));
    }

    @Test
    void shouldHandleRangesSpanningMoreThanIntegerRange() {
        ListValue range = range(Integer.MIN_VALUE, Integer.MAX_VALUE, Integer.MAX_VALUE);

        ListValue expected = list(longValue(Integer.MIN_VALUE), longValue(-1L), longValue(Integer.MAX_VALUE - 1L));

        assertEquals(3L, range.actualSize());
        assertIterableEquals(expected, range);
    }

    @Test
    void reverseShouldRespectStep() {
        assertSame(range(0L, 10L, 3L).reverse(), list(longValue(9L), longValue(6L), longValue(3L), longValue(0L)));
        assertSame(range(10L, 0L, -3L).reverse(), list(longValue(1L), longValue(4L), longValue(7L), longValue(10L)));
        assertSame(range(0L, 1L, 2L).reverse(), list(longValue(0L)));
    }

    @Test
    void reverseShouldRespectStepForLongRanges() {
        long start = Long.MAX_VALUE - 10L;
        assertSame(
                range(start, Long.MAX_VALUE, 4L).reverse(),
                list(longValue(start + 8L), longValue(start + 4L), longValue(start)));
    }

    @Test
    void reverseOfEmptyRangeShouldBeEmpty() {
        assertSame(range(0L, 1L, -2L).reverse(), EMPTY_LIST);
        assertSame(range(5L, 0L, 1L).reverse(), EMPTY_LIST);
    }

    @Test
    void rangeListsAreStorable() {
        ListValue range = range(5L, 11L, 2L);

        ArrayValue expected = Values.longArray(new long[] {5, 7, 9, 11});

        assertEquals(expected, range.toStorableArray());
    }

    @Test
    void rangeListsShouldFailOnSizeOverflow() {
        ListValue range = range(0, Long.MAX_VALUE, 1L);
        ErrorGqlStatusObjectAssertions.assertThatThrownBy(range::actualSize)
                .isInstanceOf(org.neo4j.exceptions.ArithmeticException.class)
                .hasMessage("numeric value out of range")
                .hasGqlStatus(GqlStatusInfoCodes.STATUS_22003)
                .hasStatusDescription(
                        "error: data exception - numeric value out of range. The numeric value 9223372036854775807+1 is outside the required range.")
                .gqlCause()
                .hasGqlStatus(GqlStatusInfoCodes.STATUS_22N28)
                .hasStatusDescription(
                        "error: data exception - overflow error. The result of the operation '+' has caused an overflow.");
    }

    private void assertSame(ListValue list, ListValue expected) {
        assertEquals(list, expected);
        assertEquals(list.hashCode(), expected.hashCode());
        assertIterableEquals(list, expected);
    }
}
