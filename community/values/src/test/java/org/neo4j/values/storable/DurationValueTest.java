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

import static java.time.ZoneOffset.UTC;
import static java.time.ZoneOffset.ofHours;
import static java.time.temporal.ChronoUnit.DAYS;
import static java.time.temporal.ChronoUnit.MONTHS;
import static java.time.temporal.ChronoUnit.NANOS;
import static java.time.temporal.ChronoUnit.SECONDS;
import static java.util.Collections.singletonList;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.neo4j.internal.helpers.collection.Pair.pair;
import static org.neo4j.values.storable.DateTimeValue.datetime;
import static org.neo4j.values.storable.DateValue.date;
import static org.neo4j.values.storable.DurationValue.MAX_VALUE;
import static org.neo4j.values.storable.DurationValue.ZERO;
import static org.neo4j.values.storable.DurationValue.between;
import static org.neo4j.values.storable.DurationValue.duration;
import static org.neo4j.values.storable.DurationValue.durationBetween;
import static org.neo4j.values.storable.DurationValue.parse;
import static org.neo4j.values.storable.DurationValue.parsePattern;
import static org.neo4j.values.storable.LocalTimeValue.localTime;
import static org.neo4j.values.storable.TimeValue.time;
import static org.neo4j.values.storable.Values.NO_VALUE;
import static org.neo4j.values.storable.Values.booleanValue;
import static org.neo4j.values.storable.Values.doubleValue;
import static org.neo4j.values.storable.Values.longValue;
import static org.neo4j.values.storable.Values.stringValue;
import static org.neo4j.values.utils.AnyValueTestUtil.assertEqual;
import static org.neo4j.values.utils.AnyValueTestUtil.assertNotEqual;

import java.time.LocalDate;
import java.time.ZoneId;
import java.time.temporal.ChronoUnit;
import java.time.temporal.Temporal;
import java.util.ArrayList;
import java.util.List;
import org.assertj.core.api.ThrowableAssert;
import org.junit.jupiter.api.Test;
import org.neo4j.exceptions.ArithmeticException;
import org.neo4j.exceptions.InvalidArgumentException;
import org.neo4j.exceptions.TemporalParseException;
import org.neo4j.exceptions.UnsupportedTemporalUnitException;
import org.neo4j.gqlstatus.ErrorGqlStatusObjectAssertions;
import org.neo4j.gqlstatus.GqlStatusInfoCodes;
import org.neo4j.internal.helpers.collection.Pair;
import org.neo4j.values.AnyValue;
import org.neo4j.values.utils.TemporalUtil;
import org.neo4j.values.virtual.MapValue;
import org.neo4j.values.virtual.VirtualValues;

class DurationValueTest {
    @Test
    void shouldNormalizeNanoseconds() {
        // given
        DurationValue evenPos = duration(0, 0, 0, 1_000_000_000);
        DurationValue evenNeg = duration(0, 0, 0, -1_000_000_000);
        DurationValue pos = duration(0, 0, 0, 1_500_000_000);
        DurationValue neg = duration(0, 0, 0, -1_400_000_000);

        // then
        assertEquals(500_000_000, pos.get(NANOS), "+nanos");
        assertEquals(1, pos.get(SECONDS), "+seconds");
        assertEquals(600_000_000, neg.get(NANOS), "+nanos");
        assertEquals(-2, neg.get(SECONDS), "-seconds");

        assertEquals(0, evenPos.get(NANOS), "+nanos");
        assertEquals(1, evenPos.get(SECONDS), "+seconds");
        assertEquals(0, evenNeg.get(NANOS), "+nanos");
        assertEquals(-1, evenNeg.get(SECONDS), "-seconds");
    }

    @Test
    void shouldFormatDurationToString() {
        testDurationToString(1, 0, "PT1S");
        testDurationToString(-1, 0, "PT-1S");

        testDurationToString(59, -500_000_000, "PT58.5S");
        testDurationToString(59, 500_000_000, "PT59.5S");
        testDurationToString(60, -500_000_000, "PT59.5S");
        testDurationToString(60, 500_000_000, "PT1M0.5S");
        testDurationToString(61, -500_000_000, "PT1M0.5S");

        testDurationToString(-59, 500_000_000, "PT-58.5S");
        testDurationToString(-59, -500_000_000, "PT-59.5S");
        testDurationToString(-60, 500_000_000, "PT-59.5S");
        testDurationToString(-60, -500_000_000, "PT-1M-0.5S");
        testDurationToString(-61, 500_000_000, "PT-1M-0.5S");
        testDurationToString(-61, -500_000_000, "PT-1M-1.5S");

        testDurationToString(0, 5, "PT0.000000005S");
        testDurationToString(0, -5, "PT-0.000000005S");
        testDurationToString(0, 999_999_999, "PT0.999999999S");
        testDurationToString(0, -999_999_999, "PT-0.999999999S");

        testDurationToString(1, 5, "PT1.000000005S");
        testDurationToString(-1, -5, "PT-1.000000005S");
        testDurationToString(1, -5, "PT0.999999995S");
        testDurationToString(-1, 5, "PT-0.999999995S");
        testDurationToString(1, 999999999, "PT1.999999999S");
        testDurationToString(-1, -999999999, "PT-1.999999999S");
        testDurationToString(1, -999999999, "PT0.000000001S");
        testDurationToString(-1, 999999999, "PT-0.000000001S");

        testDurationToString(-78036, -143000000, "PT-21H-40M-36.143S");
    }

    private static void testDurationToString(long seconds, int nanos, String expectedValue) {
        assertEquals(expectedValue, duration(0, 0, seconds, nanos).prettyPrint());
    }

    @Test
    void shouldNormalizeSecondsAndNanos() {
        // given
        DurationValue pos = duration(0, 0, 5, -1_400_000_000);
        DurationValue neg = duration(0, 0, -5, 1_500_000_000);
        DurationValue x = duration(0, 0, 1, -1_400_000_000);

        DurationValue y = duration(0, 0, -59, -500_000_000);
        DurationValue y2 = duration(0, 0, -60, 500_000_000);

        // then
        assertEquals(600_000_000, pos.get(NANOS), "+nanos");
        assertEquals(3, pos.get(SECONDS), "+seconds");
        assertEquals(500_000_000, neg.get(NANOS), "+nanos");
        assertEquals(-4, neg.get(SECONDS), "-seconds");
        assertEquals(600_000_000, x.get(NANOS), "+nanos");
        assertEquals(-1, x.get(SECONDS), "-seconds");
        assertEquals(500_000_000, y.get(NANOS), "+nanos");
        assertEquals(-60, y.get(SECONDS), "-seconds");
        assertEquals(500_000_000, y2.get(NANOS), "+nanos");
        assertEquals(-60, y2.get(SECONDS), "-seconds");
    }

    @Test
    void shouldFormatAsPrettyString() {
        assertEquals("P1Y", prettyPrint(12, 0, 0, 0));
        assertEquals("P5M", prettyPrint(5, 0, 0, 0));
        assertEquals("P84D", prettyPrint(0, 84, 0, 0));
        assertEquals("P2Y4M11D", prettyPrint(28, 11, 0, 0));
        assertEquals("PT5S", prettyPrint(0, 0, 5, 0));
        assertEquals("PT30H22M8S", prettyPrint(0, 0, 109328, 0));
        assertEquals("PT7.123456789S", prettyPrint(0, 0, 7, 123_456_789));
        assertEquals("PT0.000000001S", prettyPrint(0, 0, 0, 1));
        assertEquals("PT0.1S", prettyPrint(0, 0, 0, 100_000_000));
        assertEquals("PT0S", prettyPrint(0, 0, 0, 0));
        assertEquals("PT1S", prettyPrint(0, 0, 0, 1_000_000_000));
        assertEquals("PT-1S", prettyPrint(0, 0, 0, -1_000_000_000));
        assertEquals("PT1.5S", prettyPrint(0, 0, 1, 500_000_000));
        assertEquals("PT-1.4S", prettyPrint(0, 0, -1, -400_000_000));
    }

    private static String prettyPrint(long months, long days, long seconds, int nanos) {
        return duration(months, days, seconds, nanos).prettyPrint();
    }

    @Test
    void shouldHandleLargeNanos() {
        DurationValue duration = DurationValue.duration(0L, 0L, 0L, Long.MAX_VALUE);
        assertEquals(Long.MAX_VALUE, duration.get("nanoseconds").value());
    }

    @Test
    void shouldParseDuration() {
        assertEquals(duration(14, 25, 18367, 800_000_000), parse("+P1Y2M3W4DT5H6M7.8S"));

        assertEquals(duration(0, 0, 0, -100000000), parse("PT-0.1S"));
        assertEquals(duration(0, 0, 0, -20000000), parse("PT-0.02S"));
        assertEquals(duration(0, 0, 0, -3000000), parse("PT-0.003S"));
        assertEquals(duration(0, 0, 0, -400000), parse("PT-0.0004S"));
        assertEquals(duration(0, 0, 0, -50000), parse("PT-0.00005S"));
        assertEquals(duration(0, 0, 0, -6000), parse("PT-0.000006S"));
        assertEquals(duration(0, 0, 0, -700), parse("PT-0.0000007S"));
        assertEquals(duration(0, 0, 0, -80), parse("PT-0.00000008S"));
        assertEquals(duration(0, 0, 0, -9), parse("PT-0.000000009S"));

        assertEquals(duration(0, 0, 0, 900_000_000), parse("PT0.900000000S"));
        assertEquals(duration(0, 0, 0, 800_000_000), parse("PT0.80000000S"));
        assertEquals(duration(0, 0, 0, 700_000_000), parse("PT0.7000000S"));
        assertEquals(duration(0, 0, 0, 600_000_000), parse("PT0.600000S"));
        assertEquals(duration(0, 0, 0, 500_000_000), parse("PT0.50000S"));
        assertEquals(duration(0, 0, 0, 400_000_000), parse("PT0.4000S"));
        assertEquals(duration(0, 0, 0, 300_000_000), parse("PT0.300S"));
        assertEquals(duration(0, 0, 0, 200_000_000), parse("PT0.20S"));
        assertEquals(duration(0, 0, 0, 100_000_000), parse("PT0.1S"));

        assertParsesOne("P", "Y", 12, 0, 0);
        assertParsesOne("P", "M", 1, 0, 0);
        assertParsesOne("P", "W", 0, 7, 0);
        assertParsesOne("P", "D", 0, 1, 0);
        assertParsesOne("PT", "H", 0, 0, 3600);
        assertParsesOne("PT", "M", 0, 0, 60);
        assertParsesOne("PT", "S", 0, 0, 1);

        assertEquals(duration(0, 0, -1, -100_000_000), parse("PT-1,1S"));

        assertEquals(duration(10, 0, 0, 0), parse("P1Y-2M"));
        assertEquals(duration(0, 20, 0, 0), parse("P3W-1D"));
        assertEquals(duration(0, 0, 3000, 0), parse("PT1H-10M"));
        assertEquals(duration(0, 0, 3000, 0), parse("PT1H-600S"));
        assertEquals(duration(0, 0, 50, 0), parse("PT1M-10S"));
    }

    private static void assertParsesOne(String prefix, String suffix, int months, int days, int seconds) {
        assertEquals(duration(months, days, seconds, 0), parse(prefix + "1" + suffix));
        assertEquals(duration(months, days, seconds, 0), parse("+" + prefix + "1" + suffix));
        assertEquals(duration(months, days, seconds, 0), parse(prefix + "+1" + suffix));
        assertEquals(duration(months, days, seconds, 0), parse("+" + prefix + "+1" + suffix));

        assertEquals(duration(-months, -days, -seconds, 0), parse("-" + prefix + "1" + suffix));
        assertEquals(duration(-months, -days, -seconds, 0), parse(prefix + "-1" + suffix));
        assertEquals(duration(-months, -days, -seconds, 0), parse("+" + prefix + "-1" + suffix));
        assertEquals(duration(-months, -days, -seconds, 0), parse("-" + prefix + "+1" + suffix));

        assertEquals(duration(months, days, seconds, 0), parse("-" + prefix + "-1" + suffix));
    }

    @Test
    void shouldParseDateBasedDuration() {
        assertEquals(duration(14, 17, 45252, 123400000), parse("P0001-02-17T12:34:12.1234"));
        assertEquals(duration(14, 17, 45252, 123400000), parse("P00010217T123412.1234"));
    }

    @Test
    void shouldParseNegativeDuration() {
        assertEquals(duration(-12, 0, 0, 0), parse("-P1Y"));
        assertEquals(duration(12, 0, 0, 0), parse("-P-1Y"));
        assertEquals(duration(6, 0, 0, 0), parse("-P-6M"));

        /*
         * -(1 year, -2 months, 3 days, -4h, 5m, -6s) =
         * -1 year, 2 months, -3 days, 4h, -5m, 6s =
         * (-12 + 2) months, -3 days, (4*60*60 - 5*60 + 6) s =
         * -10 months, -3 days, 14106s
         */
        assertEquals(duration(-10, -3, 14106, 0), parse("-P1Y-2M3DT-4H5M-6S"));
    }

    @Test
    void shouldParseNegativeDurationWithFractionalComponent() {
        assertEquals(duration(-6, 0, 0, 0), parse("-P0.5Y"));
        assertEquals(duration(6, 0, 0, 0), parse("-P-0.5Y"));

        assertEquals(parse("P0.5M"), parse("-P-0.5M"));
        assertEquals(parse("P1Y-0.5M"), parse("-P-1Y0.5M"));

        // 1.5 weeks = 10.5 days = 10 days 12h = 10 days 12*60*60s = 10 days 43200s
        assertEquals(duration(0, -10, -43200, 0), parse("-P1.5W"));
        assertEquals(duration(10, -10, -43200, 0), parse("-P-1Y2M1.5W"));

        // 0.1 days = 2.4h = 2.4*60*60s = 8640s
        assertEquals(duration(0, -3, -8640, 0), parse("-P3.1D"));
        assertEquals(duration(-5, 3, 8640, 0), parse("-P5M-3.1D"));

        // 0.2h = 12min = 12*60s = 720s
        assertEquals(duration(0, 0, 720, 0), parse("-PT-0.2H"));
        assertEquals(duration(0, 3, -720, 0), parse("-P-3DT0.2H"));

        assertEquals(duration(0, 0, -66, 0), parse("-PT1.1M"));
        assertEquals(duration(0, -1, 66, 0), parse("-P1DT-1.1M"));

        assertEquals(duration(0, 0, 6, 550000000), parse("-PT-6.55S"));
    }

    @Test
    void shouldParseDurationWithFractionalComponentConversion() {
        // years + months => months
        assertEquals(parse("P14.2M"), parse("P1Y2.2M"));

        // weeks + days => days
        // 0.5 days = 12h = 12*60*60s = 43200s
        assertEquals(duration(0, 16, 43200, 0), parse("P2W2.5D"));

        // hours + minutes => seconds
        // 1 h 72.5 min = 1*60*60 + 72*60 + 30 s = 7950s
        assertEquals(duration(0, 0, 7950, 0), parse("PT1H72.5M"));

        // hours + minutes + seconds => seconds
        // 1 h 72 min 72.5 s = 1*60*60 + 72*60 + 72.5 s = 7992.5s
        assertEquals(duration(0, 0, 7992, 500000000), parse("PT1H72M72.5S"));

        // minutes + seconds => seconds
        // 2 min 72.5 s = 2*60 + 72.5 s = 192.5s
        assertEquals(duration(0, 0, 192, 500000000), parse("PT2M72.5S"));
    }

    @Test
    void shouldNotParseInvalidDurationStrings() {
        assertThrows(TemporalParseException.class, () -> parse(""));
        assertThrows(TemporalParseException.class, () -> parse("P"));
        assertThrows(TemporalParseException.class, () -> parse("PT"));
        assertThrows(TemporalParseException.class, () -> parse("PT.S"));
        assertThrows(TemporalParseException.class, () -> parse("PT,S"));
        assertThrows(TemporalParseException.class, () -> parse("PT.0S"));
        assertThrows(TemporalParseException.class, () -> parse("PT,0S"));
        assertThrows(TemporalParseException.class, () -> parse("PT0.S"));
        assertThrows(TemporalParseException.class, () -> parse("PT0,S"));
        assertThrows(TemporalParseException.class, () -> parse("PT1,-1S"));
        assertThrows(TemporalParseException.class, () -> parse("PT1.-1S"));
        for (String s : new String[] {"Y", "M", "W", "D"}) {
            assertThrows(TemporalParseException.class, () -> parse("P-" + s));
            assertThrows(TemporalParseException.class, () -> parse("P1" + s + "T"));
        }
        for (String s : new String[] {"H", "M", "S"}) {
            assertThrows(TemporalParseException.class, () -> parse("PT-" + s));
            assertThrows(TemporalParseException.class, () -> parse("T1" + s));
        }
    }

    @Test
    void shouldParseDurationPatternWithLiterals() {
        assertEquals(duration(0, 0, 3600, 0), parsePattern(stringValue("1 hours"), stringValue("h 'hours'")));
        assertEquals(duration(16, 25, 0, 0), parsePattern(stringValue("P1Y4M25D"), stringValue("'P'y'Y'M'M'd'D'")));
        assertEquals(duration(0, 0, 3, 0), parsePattern(stringValue("3𓀡0"), stringValue("s'𓀡'h")));
        assertEquals(duration(0, 0, 3600, 0), parsePattern(stringValue("1  0"), stringValue("h '' m")));
        assertEquals(duration(0, 0, 3600, 0), parsePattern(stringValue("1 ' 0"), stringValue("h '''' m")));
        // unescaped non-token characters are literals too, matched like escaped ones
        assertEquals(duration(16, 3, 0, 0), parsePattern(stringValue("1-4-3"), stringValue("y-M-d")));
        assertEquals(duration(0, 0, 36610, 0), parsePattern(stringValue("10:10:10"), stringValue("h:m:s")));
    }

    @Test
    void shouldNotParseDurationPatternWhenEscapedLiteralOverrunsInput() {
        assertThrows(TemporalParseException.class, () -> parsePattern(stringValue("1"), stringValue("'ab'H H")));
        assertThrows(TemporalParseException.class, () -> parsePattern(stringValue("1"), stringValue("'a'H")));
        assertThrows(TemporalParseException.class, () -> parsePattern(stringValue("1"), stringValue("''''H H")));
        assertThrows(TemporalParseException.class, () -> parsePattern(stringValue("1"), stringValue("''''H")));
        assertThrows(TemporalParseException.class, () -> parsePattern(stringValue("1"), stringValue("'ab'")));
        // a literal that consumes the input exactly leaves nothing for a following field token
        assertThrows(TemporalParseException.class, () -> parsePattern(stringValue("ab"), stringValue("'ab'H m")));
    }

    @Test
    void shouldNotParseDurationPatternWhenLiteralDoesNotMatchInput() {
        assertThrows(TemporalParseException.class, () -> parsePattern(stringValue("b1"), stringValue("'a'H")));
        assertThrows(TemporalParseException.class, () -> parsePattern(stringValue("1a0"), stringValue("h 'b' m")));
        // unescaped non-token characters must match the input like escaped ones
        assertThrows(TemporalParseException.class, () -> parsePattern(stringValue("1q14 5"), stringValue("y q M")));
        assertThrows(TemporalParseException.class, () -> parsePattern(stringValue("1_4"), stringValue("y-M")));
        assertThrows(TemporalParseException.class, () -> parsePattern(stringValue("1.2"), stringValue("h:m")));
        assertThrows(TemporalParseException.class, () -> parsePattern(stringValue("1-"), stringValue("y --")));
    }

    @Test
    void shouldNotParseDurationPatternWhenTrailingTokenHasNoInput() {
        assertThrows(TemporalParseException.class, () -> parsePattern(stringValue("ab"), stringValue("'ab'H")));
        assertThrows(TemporalParseException.class, () -> parsePattern(stringValue("a"), stringValue("'a'H")));
        assertThrows(
                TemporalParseException.class, () -> parsePattern(stringValue("1 years"), stringValue("y 'years' q")));
        assertThrows(TemporalParseException.class, () -> parsePattern(stringValue(""), stringValue("H")));
    }

    @Test
    void shouldNotParseDurationPatternWithUnbalancedEscapes() {
        // the malformed pattern is reported even though the input would also fail to match
        assertThrows(InvalidArgumentException.class, () -> parsePattern(stringValue("1 ' 1"), stringValue("h ' m")));
        assertThrows(InvalidArgumentException.class, () -> parsePattern(stringValue("1 ' 1"), stringValue("h ''' m")));
    }

    @Test
    void shouldTreatPatternWithoutFieldTokensAsZeroDuration() {
        assertEquals(duration(0, 0, 0, 0), parsePattern(stringValue("ab"), stringValue("'ab'")));
    }

    @Test
    void shouldWriteDuration() {
        // given
        for (DurationValue duration : new DurationValue[] {
            duration(0, 0, 0, 0),
            duration(1, 0, 0, 0),
            duration(0, 1, 0, 0),
            duration(0, 0, 1, 0),
            duration(0, 0, 0, 1),
        }) {
            List<DurationValue> values = new ArrayList<>(1);
            ValueWriter<RuntimeException> writer = new ThrowingValueWriter.AssertOnly() {
                @Override
                public void writeDuration(long months, long days, long seconds, int nanos) {
                    values.add(duration(months, days, seconds, nanos));
                }
            };

            // when
            duration.writeTo(writer);

            // then
            assertEquals(singletonList(duration), values);
        }
    }

    @Test
    void shouldAddToLocalDate() {
        assertEquals(LocalDate.of(2017, 12, 5), LocalDate.of(2017, 12, 4).plus(parse("PT24H")), "seconds");
        assertEquals(LocalDate.of(2017, 12, 3), LocalDate.of(2017, 12, 4).minus(parse("PT24H")), "seconds");
        assertEquals(LocalDate.of(2017, 12, 4), LocalDate.of(2017, 12, 4).plus(parse("PT24H-1S")), "seconds");
        assertEquals(LocalDate.of(2017, 12, 4), LocalDate.of(2017, 12, 4).minus(parse("PT24H-1S")), "seconds");
        assertEquals(LocalDate.of(2017, 12, 5), LocalDate.of(2017, 12, 4).plus(parse("P1D")), "days");
        assertEquals(LocalDate.of(2017, 12, 3), LocalDate.of(2017, 12, 4).minus(parse("P1D")), "days");
    }

    @Test
    void shouldFailOnOverflowWhenAddingDurationToTemporal() {
        ErrorGqlStatusObjectAssertions.assertThatThrownBy(
                        () -> DurationValue.MAX_VALUE.addTo(LocalDate.of(2017, 12, 3)))
                .isInstanceOf(ArithmeticException.class)
                .hasGqlStatus(GqlStatusInfoCodes.STATUS_22003)
                .hasStatusDescription(
                        "error: data exception - numeric value out of range. The numeric value 2017-12-03 + 106751991167300 Days is outside the required range.")
                .gqlCause()
                .hasGqlStatus(GqlStatusInfoCodes.STATUS_22N28)
                .hasStatusDescription(
                        "error: data exception - overflow error. The result of the operation '+' has caused an overflow.");
    }

    @Test
    void shouldFailOnOverflowWhenSubtractingDurationFromTemporal() {
        ErrorGqlStatusObjectAssertions.assertThatThrownBy(
                        () -> DurationValue.MAX_VALUE.subtractFrom(LocalDate.of(2017, 12, 3)))
                .isInstanceOf(ArithmeticException.class)
                .hasGqlStatus(GqlStatusInfoCodes.STATUS_22003)
                .hasStatusDescription(
                        "error: data exception - numeric value out of range. The numeric value 2017-12-03 - 106751991167300 Days is outside the required range.")
                .gqlCause()
                .hasGqlStatus(GqlStatusInfoCodes.STATUS_22N28)
                .hasStatusDescription(
                        "error: data exception - overflow error. The result of the operation '-' has caused an overflow.");
    }

    @Test
    void shouldFailOnWrongTypedDurationField() {
        record Case(MapValue map, String component, String valueType) {}

        List<Case> cases = List.of(
                // Every writable duration field is rejected when given a non-number value.
                new Case(field("years", booleanValue(true)), "years", "BOOLEAN"),
                new Case(field("months", stringValue("abc")), "months", "STRING"),
                new Case(field("weeks", booleanValue(false)), "weeks", "BOOLEAN"),
                new Case(field("days", stringValue("abc")), "days", "STRING"),
                new Case(field("hours", booleanValue(true)), "hours", "BOOLEAN"),
                new Case(field("minutes", stringValue("abc")), "minutes", "STRING"),
                new Case(field("seconds", booleanValue(true)), "seconds", "BOOLEAN"),
                new Case(field("milliseconds", stringValue("abc")), "milliseconds", "STRING"),
                new Case(field("microseconds", booleanValue(true)), "microseconds", "BOOLEAN"),
                new Case(field("nanoseconds", stringValue("abc")), "nanoseconds", "STRING"),
                // Non-number value types other than BOOLEAN/STRING are reported by their Cypher type name.
                new Case(field("hours", date(2020, 1, 1)), "hours", "DATE"),
                new Case(field("seconds", VirtualValues.list(longValue(1), longValue(2))), "seconds", "LIST<INTEGER>"),
                // With several fields set, the first wrong-typed field (in decreasing-unit order) is reported.
                new Case(
                        VirtualValues.map(
                                new String[] {"hours", "minutes"}, new AnyValue[] {longValue(10), stringValue("abc")}),
                        "minutes",
                        "STRING"),
                new Case(
                        VirtualValues.map(
                                new String[] {"days", "seconds"}, new AnyValue[] {longValue(2), booleanValue(true)}),
                        "seconds",
                        "BOOLEAN"),
                // A valid floating-point field alongside a wrong-typed field still reports the wrong-typed one.
                new Case(
                        VirtualValues.map(
                                new String[] {"weeks", "days"}, new AnyValue[] {doubleValue(1.5), stringValue("x")}),
                        "days",
                        "STRING"));

        for (Case c : cases) {
            ErrorGqlStatusObjectAssertions.assertThatThrownBy(() -> DurationValue.build(c.map()))
                    .as("duration(%s)", c.map())
                    .isInstanceOf(UnsupportedTemporalUnitException.class)
                    .hasGqlStatus(GqlStatusInfoCodes.STATUS_22G08)
                    .hasStatusDescription("error: data exception - invalid duration function field value")
                    .gqlCause()
                    .hasGqlStatus(GqlStatusInfoCodes.STATUS_22N40)
                    .hasStatusDescription("error: data exception - non-assignable temporal component. Cannot assign '"
                            + c.component() + "' of a " + c.valueType() + ".");
        }
    }

    private static MapValue field(String name, AnyValue value) {
        return VirtualValues.map(new String[] {name}, new AnyValue[] {value});
    }

    private static MapValue fields(String k1, AnyValue v1, String k2, AnyValue v2) {
        return VirtualValues.map(new String[] {k1, k2}, new AnyValue[] {v1, v2});
    }

    private static MapValue fields(String k1, AnyValue v1, String k2, AnyValue v2, String k3, AnyValue v3) {
        return VirtualValues.map(new String[] {k1, k2, k3}, new AnyValue[] {v1, v2, v3});
    }

    @Test
    void shouldIgnoreNullDurationFields() {
        // expected == null means the map should fail with "at least one field required" (22N30).
        record Case(MapValue map, DurationValue expected) {}

        String[] durationFields = {
            "years", "months", "weeks", "days", "hours",
            "minutes", "seconds", "milliseconds", "microseconds", "nanoseconds"
        };

        List<Case> cases = new ArrayList<>();

        // A field explicitly set to null is ignored, so a lone null field behaves like an empty map (22N30).
        for (String f : durationFields) {
            cases.add(new Case(field(f, NO_VALUE), null));
        }
        // A map where every field is null also behaves like an empty map.
        AnyValue[] allNull = new AnyValue[durationFields.length];
        java.util.Arrays.fill(allNull, NO_VALUE);
        cases.add(new Case(VirtualValues.map(durationFields.clone(), allNull), null));

        // A null field is ignored while the remaining (non-null) field is still applied. Each field, in turn,
        // is the null one, paired with a different anchor field so the anchor drives the resulting duration.
        cases.add(new Case(fields("years", NO_VALUE, "months", longValue(1)), duration(1, 0, 0, 0)));
        cases.add(new Case(fields("months", NO_VALUE, "days", longValue(2)), duration(0, 2, 0, 0)));
        cases.add(new Case(fields("weeks", NO_VALUE, "days", longValue(3)), duration(0, 3, 0, 0)));
        cases.add(new Case(fields("days", NO_VALUE, "hours", longValue(1)), duration(0, 0, 3600, 0)));
        cases.add(new Case(fields("hours", NO_VALUE, "minutes", longValue(5)), duration(0, 0, 300, 0)));
        cases.add(new Case(fields("minutes", NO_VALUE, "seconds", longValue(7)), duration(0, 0, 7, 0)));
        cases.add(new Case(fields("seconds", NO_VALUE, "days", longValue(1)), duration(0, 1, 0, 0)));
        cases.add(new Case(fields("milliseconds", NO_VALUE, "nanoseconds", longValue(5)), duration(0, 0, 0, 5)));
        cases.add(new Case(fields("microseconds", NO_VALUE, "nanoseconds", longValue(5)), duration(0, 0, 0, 5)));
        cases.add(new Case(fields("nanoseconds", NO_VALUE, "microseconds", longValue(5)), duration(0, 0, 0, 5000)));

        // Combinations: several nulls ignored at once, nulls mixed with integral and with floating-point fields.
        cases.add(new Case(
                VirtualValues.map(
                        new String[] {"days", "hours", "minutes"}, new AnyValue[] {longValue(2), NO_VALUE, NO_VALUE}),
                duration(0, 2, 0, 0)));
        cases.add(new Case(
                VirtualValues.map(
                        new String[] {"years", "months", "days"},
                        new AnyValue[] {longValue(1), longValue(2), NO_VALUE}),
                duration(14, 0, 0, 0)));
        cases.add(new Case(fields("hours", doubleValue(1.5), "minutes", NO_VALUE), duration(0, 0, 5400, 0)));

        for (Case c : cases) {
            if (c.expected() == null) {
                ErrorGqlStatusObjectAssertions.assertThatThrownBy(() -> DurationValue.build(c.map()))
                        .as("duration(%s)", c.map())
                        .isInstanceOf(InvalidArgumentException.class)
                        .hasGqlStatus(GqlStatusInfoCodes.STATUS_22007)
                        .gqlCause()
                        .hasGqlStatus(GqlStatusInfoCodes.STATUS_22N30);
            } else {
                assertEquals(c.expected(), DurationValue.build(c.map()), "duration(" + c.map() + ")");
            }
        }
    }

    @Test
    void shouldHaveSensibleHashCode() {
        assertEquals(0, duration(0, 0, 0, 0).hashCode());

        assertNotEquals(duration(0, 0, 0, 1).hashCode(), duration(0, 0, 0, 2).hashCode());
        assertNotEquals(duration(0, 0, 0, 1).hashCode(), duration(0, 0, 1, 0).hashCode());
        assertNotEquals(duration(0, 0, 0, 1).hashCode(), duration(0, 1, 0, 0).hashCode());
        assertNotEquals(duration(0, 0, 0, 1).hashCode(), duration(1, 0, 0, 0).hashCode());

        assertNotEquals(duration(0, 0, 1, 0).hashCode(), duration(0, 0, 2, 0).hashCode());
        assertNotEquals(duration(0, 0, 1, 0).hashCode(), duration(0, 0, 0, 1).hashCode());
        assertNotEquals(duration(0, 0, 1, 0).hashCode(), duration(0, 1, 0, 0).hashCode());
        assertNotEquals(duration(0, 0, 1, 0).hashCode(), duration(1, 0, 0, 0).hashCode());

        assertNotEquals(duration(0, 1, 0, 0).hashCode(), duration(0, 2, 0, 0).hashCode());
        assertNotEquals(duration(0, 1, 0, 0).hashCode(), duration(0, 0, 0, 1).hashCode());
        assertNotEquals(duration(0, 1, 0, 0).hashCode(), duration(0, 0, 1, 0).hashCode());
        assertNotEquals(duration(0, 1, 0, 0).hashCode(), duration(1, 0, 0, 0).hashCode());

        assertNotEquals(duration(1, 0, 0, 0).hashCode(), duration(2, 0, 0, 0).hashCode());
        assertNotEquals(duration(1, 0, 0, 0).hashCode(), duration(0, 0, 0, 1).hashCode());
        assertNotEquals(duration(1, 0, 0, 0).hashCode(), duration(0, 0, 1, 0).hashCode());
        assertNotEquals(duration(1, 0, 0, 0).hashCode(), duration(0, 1, 0, 0).hashCode());
    }

    @Test
    void shouldThrowExceptionOnAddOverflow() {
        DurationValue duration1 = duration(0, 0, Long.MAX_VALUE, 500_000_000);
        DurationValue duration2 = duration(0, 0, 1, 0);
        DurationValue duration3 = duration(0, 0, 0, 500_000_000);
        assertThrows(InvalidArgumentException.class, () -> duration1.add(duration2));
        assertThrows(InvalidArgumentException.class, () -> duration1.add(duration3));
    }

    @Test
    void shouldThrowExceptionOnSubtractOverflow() {
        DurationValue duration1 = duration(0, 0, Long.MIN_VALUE, 0);
        DurationValue duration2 = duration(0, 0, 1, 0);
        assertThrows(InvalidArgumentException.class, () -> duration1.sub(duration2));
    }

    @Test
    void shouldThrowExceptionOnMultiplyOverflow() {
        DurationValue duration = duration(0, 0, Long.MAX_VALUE, 0);
        assertThrows(InvalidArgumentException.class, () -> duration.mul(Values.intValue(2)));
        assertThrows(InvalidArgumentException.class, () -> duration.mul(Values.floatValue(2)));
    }

    @Test
    void shouldThrowExceptionOnDivideOverflow() {
        DurationValue duration = duration(0, 0, Long.MAX_VALUE, 0);
        assertThrows(InvalidArgumentException.class, () -> duration.div(Values.floatValue(0.5f)));
    }

    @Test
    void shouldMultiplyDurationByInteger() {
        assertEquals(duration(2, 0, 0, 0), duration(1, 0, 0, 0).mul(longValue(2)));
        assertEquals(duration(0, 2, 0, 0), duration(0, 1, 0, 0).mul(longValue(2)));
        assertEquals(duration(0, 0, 2, 0), duration(0, 0, 1, 0).mul(longValue(2)));
        assertEquals(duration(0, 0, 0, 2), duration(0, 0, 0, 1).mul(longValue(2)));

        assertEquals(duration(0, 40, 0, 0), duration(0, 20, 0, 0).mul(longValue(2)));
        assertEquals(duration(0, 0, 100_000, 0), duration(0, 0, 50_000, 0).mul(longValue(2)));
        assertEquals(duration(0, 0, 1, 0), duration(0, 0, 0, 500_000_000).mul(longValue(2)));
    }

    @Test
    void shouldMultiplyDurationByFloat() {
        assertEquals(duration(0, 0, 0, 500_000_000), duration(0, 0, 1, 0).mul(doubleValue(0.5)));
        assertEquals(duration(0, 0, 43200, 0), duration(0, 1, 0, 0).mul(doubleValue(0.5)));
        assertEquals(duration(0, 15, 18873, 0), duration(1, 0, 0, 0).mul(doubleValue(0.5)));
    }

    @Test
    void shouldDivideDuration() {
        assertEquals(duration(0, 0, 0, 500_000_000), duration(0, 0, 1, 0).div(longValue(2)));
        assertEquals(duration(0, 0, 43200, 0), duration(0, 1, 0, 0).div(longValue(2)));
        assertEquals(duration(0, 15, 18873, 0), duration(1, 0, 0, 0).div(longValue(2)));
    }

    @Test
    void shouldComputeDurationBetweenDates() {
        assertEquals(duration(22, 23, 0, 0), durationBetween(date(2016, 1, 27), date(2017, 12, 20)));
        assertEquals(duration(0, 693, 0, 0), between(DAYS, date(2016, 1, 27), date(2017, 12, 20)));
        assertEquals(duration(22, 0, 0, 0), between(MONTHS, date(2016, 1, 27), date(2017, 12, 20)));
        assertEquals(duration(0, 0, 24 * 60 * 60, 0), between(SECONDS, date(2016, 1, 27), date(2016, 1, 28)));
    }

    @Test
    void shouldComputeDurationBetweenLocalTimes() {
        assertEquals(duration(0, 0, 10623, 0), durationBetween(localTime(11, 30, 52, 0), localTime(14, 27, 55, 0)));
        assertEquals(duration(0, 0, 10623, 0), between(SECONDS, localTime(11, 30, 52, 0), localTime(14, 27, 55, 0)));
    }

    @Test
    void shouldComputeDurationBetweenTimes() {
        assertEquals(
                duration(0, 0, 140223, 0),
                durationBetween(time(11, 30, 52, 0, ofHours(18)), time(14, 27, 55, 0, ofHours(-18))));
        assertEquals(duration(0, 0, 10623, 0), between(SECONDS, time(11, 30, 52, 0, UTC), time(14, 27, 55, 0, UTC)));

        assertEquals(duration(0, 0, 10623, 0), durationBetween(time(11, 30, 52, 0, UTC), localTime(14, 27, 55, 0)));
        assertEquals(
                duration(0, 0, 10623, 0), durationBetween(time(11, 30, 52, 0, ofHours(17)), localTime(14, 27, 55, 0)));
        assertEquals(duration(0, 0, -10623, 0), durationBetween(localTime(14, 27, 55, 0), time(11, 30, 52, 0, UTC)));
        assertEquals(
                duration(0, 0, -10623, 0), durationBetween(localTime(14, 27, 55, 0), time(11, 30, 52, 0, ofHours(17))));
    }

    @Test
    void shouldComputeDurationBetweenDateAndTime() {
        assertEquals(parse("PT14H32M11S"), durationBetween(date(2017, 12, 21), localTime(14, 32, 11, 0)));
        assertEquals(parse("PT14H32M11S"), between(SECONDS, date(2017, 12, 21), localTime(14, 32, 11, 0)));
        assertEquals(parse("P0D"), between(DAYS, date(2017, 12, 21), localTime(14, 32, 11, 0)));
        assertEquals(parse("-PT14H32M11S"), durationBetween(localTime(14, 32, 11, 0), date(2017, 12, 21)));
        assertEquals(parse("-PT14H32M11S"), between(SECONDS, localTime(14, 32, 11, 0), date(2017, 12, 21)));
        assertEquals(parse("P0D"), between(DAYS, localTime(14, 32, 11, 0), date(2017, 12, 21)));
        assertEquals(parse("PT14H32M11S"), durationBetween(date(2017, 12, 21), time(14, 32, 11, 0, UTC)));
        assertEquals(parse("-PT14H32M11S"), durationBetween(time(14, 32, 11, 0, UTC), date(2017, 12, 21)));
        assertEquals(parse("PT14H32M11S"), durationBetween(date(2017, 12, 21), time(14, 32, 11, 0, ofHours(-12))));
        assertEquals(parse("-PT14H32M11S"), durationBetween(time(14, 32, 11, 0, ofHours(-12)), date(2017, 12, 21)));
    }

    @Test
    void shouldComputeDurationBetweenDateTimeAndTime() {
        assertEquals(
                parse("PT8H-20M"),
                durationBetween(datetime(date(2017, 12, 21), time(6, 52, 11, 0, UTC)), localTime(14, 32, 11, 0)));
        assertEquals(
                parse("PT-8H+20M"),
                durationBetween(localTime(14, 32, 11, 0), datetime(date(2017, 12, 21), time(6, 52, 11, 0, UTC))));

        assertEquals(parse("-PT14H32M11S"), durationBetween(localTime(14, 32, 11, 0), date(2017, 12, 21)));
        assertEquals(parse("PT14H32M11S"), durationBetween(date(2017, 12, 21), time(14, 32, 11, 0, UTC)));
        assertEquals(parse("-PT14H32M11S"), durationBetween(time(14, 32, 11, 0, UTC), date(2017, 12, 21)));
        assertEquals(parse("PT14H32M11S"), durationBetween(date(2017, 12, 21), time(14, 32, 11, 0, ofHours(-12))));
        assertEquals(parse("-PT14H32M11S"), durationBetween(time(14, 32, 11, 0, ofHours(-12)), date(2017, 12, 21)));
    }

    @Test
    void shouldComputeDurationBetweenDateTimeAndDateTime() {
        assertEquals(
                parse("PT1H"),
                durationBetween(
                        datetime(date(2017, 12, 21), time(6, 52, 11, 0, UTC)),
                        datetime(date(2017, 12, 21), time(7, 52, 11, 0, UTC))));
        assertEquals(
                parse("P1D"),
                durationBetween(
                        datetime(date(2017, 12, 21), time(6, 52, 11, 0, UTC)),
                        datetime(date(2017, 12, 22), time(6, 52, 11, 0, UTC))));
        assertEquals(
                parse("P1DT1H"),
                durationBetween(
                        datetime(date(2017, 12, 21), time(6, 52, 11, 0, UTC)),
                        datetime(date(2017, 12, 22), time(7, 52, 11, 0, UTC))));
    }

    @Test
    void shouldGetSameInstantWhenAddingDurationBetweenToInstant() {
        // given
        @SuppressWarnings("unchecked")
        Pair<Temporal, Temporal>[] input = new Pair[] {
            pair( // change from CET to CEST - second time of day after first
                    datetime(date(2017, 3, 20), localTime(13, 37, 0, 0), ZoneId.of("Europe/Stockholm")),
                    datetime(date(2017, 3, 26), localTime(19, 40, 0, 0), ZoneId.of("Europe/Stockholm"))),
            pair( // change from CET to CEST - second time of day before first
                    datetime(date(2017, 3, 20), localTime(13, 37, 0, 0), ZoneId.of("Europe/Stockholm")),
                    datetime(date(2017, 3, 26), localTime(11, 40, 0, 0), ZoneId.of("Europe/Stockholm"))),
            pair( // change from CEST to CET - second time of day after first
                    datetime(date(2017, 10, 20), localTime(13, 37, 0, 0), ZoneId.of("Europe/Stockholm")),
                    datetime(date(2017, 10, 29), localTime(19, 40, 0, 0), ZoneId.of("Europe/Stockholm"))),
            pair( // change from CEST to CET - second time of day before first
                    datetime(date(2017, 10, 20), localTime(13, 37, 0, 0), ZoneId.of("Europe/Stockholm")),
                    datetime(date(2017, 10, 29), localTime(11, 40, 0, 0), ZoneId.of("Europe/Stockholm"))),
        };
        for (Pair<Temporal, Temporal> pair : input) {
            Temporal a = pair.first(), b = pair.other();

            // when
            DurationValue diffAB = durationBetween(a, b);
            DurationValue diffBA = durationBetween(b, a);
            DurationValue diffABs = between(SECONDS, a, b);
            DurationValue diffBAs = between(SECONDS, b, a);

            // then
            assertEquals(b, a.plus(diffAB), diffAB.prettyPrint());
            assertEquals(a, b.plus(diffBA), diffBA.prettyPrint());
            assertEquals(b, a.plus(diffABs), diffABs.prettyPrint());
            assertEquals(a, b.plus(diffBAs), diffBAs.prettyPrint());
        }
    }

    @Test
    void shouldEqualItself() {
        assertEqual(duration(40, 3, 13, 37), duration(40, 3, 13, 37));
        assertEqual(duration(40, 3, 14, 37), duration(40, 3, 13, 1_000_000_037));
    }

    @Test
    void shouldNotEqualOther() {
        assertNotEqual(duration(40, 3, 13, 37), duration(40, 3, 14, 37));

        // average nbr of seconds on a month doesn't imply equality
        assertNotEqual(duration(1, 0, 0, 0), duration(0, 0, 2_629_800, 0));

        // not the same due to leap seconds
        assertNotEqual(duration(0, 1, 0, 0), duration(0, 0, 60 * 60 * 24, 0));

        // average nbr of days in 400 years doesn't imply equality
        assertNotEqual(duration(400 * 12, 0, 0, 0), duration(0, 146_097, 0, 0));
    }

    @Test
    public void shouldApproximateFractionalMonth() {
        DurationValue result = DurationValue.approximate(10.8, 0, 0, 0);
        assertEqual(result, DurationValue.duration(10, 24, 30196, 800000001));
    }

    @Test
    public void shouldApproximateFractionalMonthFromNegativeDuration() {
        DurationValue result = DurationValue.approximate(10.8, 0, 0, 0, -1);
        assertEqual(result, DurationValue.duration(-10, -24, -30196, -800000001));
    }

    @Test
    public void shouldApproximateWithoutAccumulatedRoundingErrors() {
        double months = 1.9013243104086859E-16; // 0.5 ns
        double nanos =
                0.6; // with 1.1 ns we should be on the safe side to get rounded to 1 ns, even with rounding errors
        DurationValue result = DurationValue.approximate(months, 0, 0, nanos);
        assertEqual(result, DurationValue.duration(0, 0, 0, 1));
    }

    @Test
    public void shouldNotOverflowOnBiggerValues() {
        assertEqual(DurationValue.approximate(293 * 12, 0, 0, 0), DurationValue.duration(293 * 12, 0, 0, 0));
        assertEqual(DurationValue.approximate(0, 106752, 0, 0), DurationValue.duration(0, 106752, 0, 0));
        assertEqual(DurationValue.approximate(0, 0, 9223372037L, 0), DurationValue.duration(0, 0, 9223372037L, 0));
    }

    @Test
    public void testGqlInfoForApproximateOverflowError() {
        assertDurationOverflow(() -> DurationValue.approximate(1e30, 0, 0, 0), "duration()");
    }

    @Test
    void shouldNotThrowWhenInsideOverflowLimit() {
        // when
        duration(0, 0, Long.MAX_VALUE, 999_999_999);

        // then should not throw
    }

    @Test
    void shouldThrowOnOverflowOnNanos() {
        // when
        int nanos = 1_000_000_000;
        long seconds = Long.MAX_VALUE;
        assertConstructorThrows(0, 0, seconds, nanos);
    }

    @Test
    void shouldThrowOnOverflowFromDaysSecondsNanosCombo() {
        // when
        assertConstructorThrows(0, 1, Long.MAX_VALUE - TemporalUtil.SECONDS_PER_DAY, TemporalUtil.NANOS_PER_SECOND);
        assertConstructorThrows(
                0, -1, Long.MIN_VALUE + TemporalUtil.SECONDS_PER_DAY, -2 * TemporalUtil.NANOS_PER_SECOND);
        assertConstructorThrows(0, 0, Long.MIN_VALUE, -1L);
        assertConstructorThrows(0, 1, Long.MIN_VALUE, -10 * TemporalUtil.NANOS_PER_SECOND);
        assertConstructorThrows(
                0, 1, Long.MIN_VALUE, -TemporalUtil.SECONDS_PER_DAY * TemporalUtil.NANOS_PER_SECOND - 1);
    }

    @Test
    void shouldThrowOnNegativeOverflowOnNanos() {
        // when
        int nanos = -1_000_000_000;
        long seconds = Long.MIN_VALUE;
        assertConstructorThrows(0, 0, seconds, nanos);
    }

    @Test
    void shouldThrowOnOverflowOnDays() {
        // when
        long days = Long.MAX_VALUE / TemporalUtil.SECONDS_PER_DAY;
        long seconds = Long.MAX_VALUE - days * TemporalUtil.SECONDS_PER_DAY;
        assertConstructorThrows(0, days, seconds + 1, 0);
    }

    @Test
    void shouldThrowOnNegativeOverflowOnDays() {
        // when
        long days = Long.MIN_VALUE / TemporalUtil.SECONDS_PER_DAY;
        long seconds = Long.MIN_VALUE - days * TemporalUtil.SECONDS_PER_DAY;
        assertConstructorThrows(0, days, seconds - 1, 0);
    }

    @Test
    void shouldThrowOnOverflowOnMonths() {
        // when
        long months = Long.MAX_VALUE / TemporalUtil.AVG_SECONDS_PER_MONTH;
        long seconds = Long.MAX_VALUE - months * TemporalUtil.AVG_SECONDS_PER_MONTH;
        assertConstructorThrows(months, 0, seconds + 1, 0);
    }

    @Test
    void shouldThrowOnNegativeOverflowOnMonths() {
        // when
        long months = Long.MIN_VALUE / TemporalUtil.AVG_SECONDS_PER_MONTH;
        long seconds = Long.MIN_VALUE - months * TemporalUtil.AVG_SECONDS_PER_MONTH;
        assertConstructorThrows(months, 0, seconds - 1, 0);
    }

    @Test
    void shouldThrowOnParsingYearsOverflow() {
        long years = Long.MAX_VALUE;
        ErrorGqlStatusObjectAssertions.assertThatThrownBy(() -> DurationValue.parse("P" + years + "Y"))
                .isInstanceOf(InvalidArgumentException.class)
                .hasMessageContaining("Invalid value for duration")
                .hasMessageContaining("years=" + years)
                .hasGqlStatus(GqlStatusInfoCodes.STATUS_22015)
                .gqlCause()
                .hasGqlStatus(GqlStatusInfoCodes.STATUS_22N28)
                .hasStatusDescription(
                        "error: data exception - overflow error. The result of the operation 'duration()' has caused an overflow.");
    }

    @Test
    void shouldThrowOnParsingYearAndMonthOverflow() {
        long years = 1;
        long months = Long.MAX_VALUE;
        ErrorGqlStatusObjectAssertions.assertThatThrownBy(() -> DurationValue.parse("P" + years + "Y" + months + "M"))
                .isInstanceOf(InvalidArgumentException.class)
                .hasMessageContaining("Invalid value for duration")
                .hasMessageContaining("years=" + years)
                .hasMessageContaining("months=" + months)
                .hasGqlStatus(GqlStatusInfoCodes.STATUS_22015)
                .gqlCause()
                .hasGqlStatus(GqlStatusInfoCodes.STATUS_22N28)
                .hasStatusDescription(
                        "error: data exception - overflow error. The result of the operation 'duration()' has caused an overflow.");
    }

    @Test
    void shouldThrowOnParsingWeeksOverflow() {
        long weeks = Long.MAX_VALUE;
        ErrorGqlStatusObjectAssertions.assertThatThrownBy(() -> DurationValue.parse("P" + weeks + "W"))
                .isInstanceOf(InvalidArgumentException.class)
                .hasMessageContaining("Invalid value for duration")
                .hasMessageContaining("weeks=" + weeks)
                .hasGqlStatus(GqlStatusInfoCodes.STATUS_22015)
                .gqlCause()
                .hasGqlStatus(GqlStatusInfoCodes.STATUS_22N28)
                .hasStatusDescription(
                        "error: data exception - overflow error. The result of the operation 'duration()' has caused an overflow.");
    }

    @Test
    void shouldThrowOnParsingWeeksAndDaysOverflow() {
        long weeks = 1;
        long days = Long.MAX_VALUE;
        ErrorGqlStatusObjectAssertions.assertThatThrownBy(() -> DurationValue.parse("P" + weeks + "W" + days + "D"))
                .isInstanceOf(InvalidArgumentException.class)
                .hasMessageContaining("Invalid value for duration")
                .hasMessageContaining("weeks=" + weeks)
                .hasMessageContaining("days=" + days)
                .hasGqlStatus(GqlStatusInfoCodes.STATUS_22015)
                .gqlCause()
                .hasGqlStatus(GqlStatusInfoCodes.STATUS_22N28)
                .hasStatusDescription(
                        "error: data exception - overflow error. The result of the operation 'duration()' has caused an overflow.");
    }

    @Test
    void shouldThrowOnParsingHoursOverflow() {
        long hours = Long.MAX_VALUE;
        ErrorGqlStatusObjectAssertions.assertThatThrownBy(() -> DurationValue.parse("PT" + hours + "H"))
                .isInstanceOf(InvalidArgumentException.class)
                .hasMessageContaining("Invalid value for duration")
                .hasMessageContaining("hours=" + hours)
                .hasGqlStatus(GqlStatusInfoCodes.STATUS_22015)
                .gqlCause()
                .hasGqlStatus(GqlStatusInfoCodes.STATUS_22N28)
                .hasStatusDescription(
                        "error: data exception - overflow error. The result of the operation 'duration()' has caused an overflow.");
    }

    @Test
    void shouldThrowOnParsingHoursAndSecondsOverflow() {
        long hours = 1;
        long seconds = Long.MAX_VALUE;
        ErrorGqlStatusObjectAssertions.assertThatThrownBy(() -> DurationValue.parse("PT" + hours + "H" + seconds + "S"))
                .isInstanceOf(InvalidArgumentException.class)
                .hasMessageContaining("Invalid value for duration")
                .hasMessageContaining("hours=" + hours)
                .hasMessageContaining("seconds=" + seconds)
                .hasGqlStatus(GqlStatusInfoCodes.STATUS_22015)
                .gqlCause()
                .hasGqlStatus(GqlStatusInfoCodes.STATUS_22N28)
                .hasStatusDescription(
                        "error: data exception - overflow error. The result of the operation 'duration()' has caused an overflow.");
    }

    @Test
    void shouldThrowOnMinutesOverflow() {
        long minutes = Long.MAX_VALUE;
        ErrorGqlStatusObjectAssertions.assertThatThrownBy(() -> DurationValue.parse("PT" + minutes + "M"))
                .isInstanceOf(InvalidArgumentException.class)
                .hasMessageContaining("Invalid value for duration")
                .hasMessageContaining("minutes=" + minutes)
                .hasGqlStatus(GqlStatusInfoCodes.STATUS_22015)
                .gqlCause()
                .hasGqlStatus(GqlStatusInfoCodes.STATUS_22N28)
                .hasStatusDescription(
                        "error: data exception - overflow error. The result of the operation 'duration()' has caused an overflow.");
    }

    @Test
    void shouldThrowOnParsingComponentOutsideLongRange() {
        String outsideLongRange = "9223372036854775808"; // Long.MAX_VALUE + 1
        String[] oversized = {
            "P" + outsideLongRange + "Y",
            "P" + outsideLongRange + "M",
            "P" + outsideLongRange + "W",
            "P" + outsideLongRange + "D",
            "PT" + outsideLongRange + "H",
            "PT" + outsideLongRange + "M",
            "PT" + outsideLongRange + "S",
            "-P" + outsideLongRange + "M",
            "P-" + outsideLongRange + "M",
        };
        for (String s : oversized) {
            ErrorGqlStatusObjectAssertions.assertThatThrownBy(() -> DurationValue.parse(s))
                    .isInstanceOf(InvalidArgumentException.class)
                    .hasMessageContaining("Invalid value for duration")
                    .hasMessageContaining(outsideLongRange)
                    .hasMessageNotContaining("For input string")
                    .hasGqlStatus(GqlStatusInfoCodes.STATUS_22015)
                    .gqlCause()
                    .hasGqlStatus(GqlStatusInfoCodes.STATUS_22N28)
                    .hasStatusDescription(
                            "error: data exception - overflow error. The result of the operation 'duration()' has caused an overflow.");
        }
    }

    @Test
    void shouldThrowOnParsingHoursOverflowWithFractionalMinutes() {
        long hours = 2562047788015216L; // ceil(Long.MAX_VALUE / 3600), hours * 3600 overflows
        ErrorGqlStatusObjectAssertions.assertThatThrownBy(() -> DurationValue.parse("PT" + hours + "H1.5M"))
                .isInstanceOf(InvalidArgumentException.class)
                .hasMessageContaining("Invalid value for duration")
                .hasMessageContaining("hours=" + hours)
                .hasGqlStatus(GqlStatusInfoCodes.STATUS_22015)
                .gqlCause()
                .hasGqlStatus(GqlStatusInfoCodes.STATUS_22N28)
                .hasStatusDescription(
                        "error: data exception - overflow error. The result of the operation 'duration()' has caused an overflow.");
        ErrorGqlStatusObjectAssertions.assertThatThrownBy(() -> DurationValue.parse("-PT" + hours + "H1.5M"))
                .isInstanceOf(InvalidArgumentException.class)
                .hasMessageContaining("Invalid value for duration")
                .hasMessageContaining("hours=" + hours)
                .hasGqlStatus(GqlStatusInfoCodes.STATUS_22015)
                .gqlCause()
                .hasGqlStatus(GqlStatusInfoCodes.STATUS_22N28)
                .hasStatusDescription(
                        "error: data exception - overflow error. The result of the operation 'duration()' has caused an overflow.");
    }

    @Test
    void shouldParseHoursJustBelowOverflowLimitWithFractionalMinutes() {
        long hours = 2562047788015215L; // hours * 3600 stays within the long range
        DurationValue value = DurationValue.parse("PT" + hours + "H1.5M");
        // the fractional-minutes path computes in double precision, so the exact seconds may be rounded,
        // but the duration must stay positive — no wraparound into a negative duration
        assertTrue(value.get(SECONDS) > 0);
        assertTrue(value.compareTo(ZERO) > 0);
    }

    @Test
    void shouldThrowOnParsingMonthsOverflow() {
        long months = 3507324295524L; // months * AVG_SECONDS_PER_MONTH overflows
        ErrorGqlStatusObjectAssertions.assertThatThrownBy(() -> DurationValue.parse("P" + months + "M"))
                .isInstanceOf(InvalidArgumentException.class)
                .hasMessageContaining("Invalid value for duration")
                .hasGqlStatus(GqlStatusInfoCodes.STATUS_22015)
                .gqlCause()
                .hasGqlStatus(GqlStatusInfoCodes.STATUS_22N28)
                .hasStatusDescription(
                        "error: data exception - overflow error. The result of the operation 'duration()' has caused an overflow.");
    }

    @Test
    void shouldThrowOnParsingDaysOverflow() {
        long days = 106751991167301L; // days * SECONDS_PER_DAY overflows
        ErrorGqlStatusObjectAssertions.assertThatThrownBy(() -> DurationValue.parse("P" + days + "D"))
                .isInstanceOf(InvalidArgumentException.class)
                .hasMessageContaining("Invalid value for duration")
                .hasGqlStatus(GqlStatusInfoCodes.STATUS_22015)
                .gqlCause()
                .hasGqlStatus(GqlStatusInfoCodes.STATUS_22N28)
                .hasStatusDescription(
                        "error: data exception - overflow error. The result of the operation 'duration()' has caused an overflow.");
    }

    @Test
    void shouldThrowOnParsingAccumulatedSecondsOverflow() {
        long days = 106751991167300L; // days * SECONDS_PER_DAY stays within the long range
        long hours = 2562047788015215L; // hours * 3600 stays within the long range
        ErrorGqlStatusObjectAssertions.assertThatThrownBy(() -> DurationValue.parse("P" + days + "DT" + hours + "H"))
                .isInstanceOf(InvalidArgumentException.class)
                .hasMessageContaining("Invalid value for duration")
                .hasGqlStatus(GqlStatusInfoCodes.STATUS_22015)
                .gqlCause()
                .hasGqlStatus(GqlStatusInfoCodes.STATUS_22N28)
                .hasStatusDescription(
                        "error: data exception - overflow error. The result of the operation 'duration()' has caused an overflow.");
    }

    @Test
    void shouldThrowOnParsingFractionalComponentOverflow() {
        assertDurationOverflow(() -> DurationValue.parse("P99999999999999999999.5Y"), "duration()");
        assertDurationOverflow(() -> DurationValue.parse("PT99999999999999999999.5H"), "duration()");
    }

    @Test
    void shouldParseMaxNumberOfSeconds() {
        DurationValue value = DurationValue.parse("PT" + Long.MAX_VALUE + ".999999999S");
        assertEquals(MAX_VALUE, value);
    }

    @Test
    void shouldParseFractions() {
        assertEquals(DurationValue.duration(6, 0, 0, 0), DurationValue.parse("P0.5Y"));
        assertEquals(DurationValue.duration(1, 15, 18873, 0), DurationValue.parse("P1.5M"));
        assertEquals(DurationValue.duration(0, 17, 43200, 0), DurationValue.parse("P2.5W"));
        assertEquals(DurationValue.duration(0, 3, 43200, 0), DurationValue.parse("P3.5D"));
        assertEquals(DurationValue.duration(16, 15, 18873, 0), DurationValue.parse("P1Y4.5M"));
        assertEquals(DurationValue.duration(13, 38, 43200, 0), DurationValue.parse("P1Y1M5.5W"));
        assertEquals(DurationValue.duration(13, 6, 43200, 0), DurationValue.parse("P1Y1M6.5D"));
    }

    @Test
    void shouldNotOverflowWhenMapComponentsCancel() {
        assertEquals(
                duration(5, 0, 0, 0),
                DurationValue.build(fields(
                        "years", longValue(768_614_336_404_564_651L),
                        "months", longValue(-9_223_372_036_854_775_807L))));
        assertEquals(
                duration(0, 6, 0, 0),
                DurationValue.build(
                        fields("weeks", longValue(1_317_624_576_693_539_402L), "days", longValue(Long.MIN_VALUE))));
        assertEquals(
                duration(0, 0, 1_791, 0),
                DurationValue.build(fields(
                        "hours", longValue(2_562_047_788_015_216L),
                        "minutes", longValue(-153_722_867_280_912_930L),
                        "seconds", longValue(-9))));
        assertEquals(
                ZERO,
                DurationValue.build(fields(
                        "milliseconds", longValue(9_223_372_036_855L),
                        "microseconds", longValue(-9_223_372_036_855_000L))));
    }

    @Test
    void shouldThrowWhenMapComponentsOverflowInTheTotal() {
        record Case(MapValue map) {}

        // One genuinely overflowing total per lane: months, days, seconds and nanoseconds.
        List<Case> cases = List.of(
                new Case(fields("years", longValue(768_614_336_404_564_651L), "months", longValue(4))),
                new Case(fields("weeks", longValue(1_317_624_576_693_539_402L), "days", longValue(6))),
                new Case(fields("hours", longValue(153_722_867_280_912_930L), "minutes", longValue(7))),
                new Case(fields(
                        "milliseconds",
                        longValue(9_223_372_036_854L),
                        "microseconds",
                        longValue(775L),
                        "nanoseconds",
                        longValue(808))));

        for (Case c : cases) {
            assertDurationOverflow(() -> DurationValue.build(c.map()), "duration()");
        }
    }

    @Test
    void shouldAcceptSubsecondComponentsAtTheLaneBoundary() {
        assertEquals(
                duration(0, 0, 9_223_372_036L, 854_775_807L),
                DurationValue.build(fields(
                        "milliseconds",
                        longValue(9_223_372_036_854L),
                        "microseconds",
                        longValue(775L),
                        "nanoseconds",
                        longValue(807))));
    }

    @Test
    void shouldNotOverflowWhenPlusAmountCancels() {
        assertEquals(
                duration(0, 0, -9_223_372_036L, 144_999_999L),
                duration(0, 0, 0, 999_999_999L).plus(-9_223_372_036_855L, ChronoUnit.MILLIS));
        assertEquals(
                duration(0, 0, Long.MIN_VALUE, 0),
                duration(0, 0, 52, 0).plus(-153_722_867_280_912_931L, ChronoUnit.MINUTES));
        assertDurationOverflow(() -> duration(0, 0, 0, 0).plus(-9_223_372_036_855L, ChronoUnit.MILLIS), "duration()");
        assertDurationOverflow(
                () -> duration(0, 0, 52, 0).plus(-153_722_867_280_912_932L, ChronoUnit.MINUTES), "duration()");
    }

    private static void assertConstructorThrows(long months, long days, long seconds, long nanos) {
        assertThatThrownBy(() -> duration(months, days, seconds, nanos))
                .isInstanceOf(InvalidArgumentException.class)
                .hasMessageContaining("Invalid value for duration")
                .hasMessageContaining("months=" + months)
                .hasMessageContaining("days=" + days)
                .hasMessageContaining("seconds=" + seconds)
                .hasMessageContaining("nanos=" + nanos);
    }

    private static void assertDurationOverflow(ThrowableAssert.ThrowingCallable callable, String operation) {
        ErrorGqlStatusObjectAssertions.assertThatThrownBy(callable)
                .isInstanceOf(InvalidArgumentException.class)
                .hasGqlStatus(GqlStatusInfoCodes.STATUS_22015)
                .gqlCause()
                .hasGqlStatus(GqlStatusInfoCodes.STATUS_22N28)
                .hasStatusDescription("error: data exception - overflow error. The result of the operation '"
                        + operation + "' has caused an overflow.");
    }

    @Test
    void shouldThrowOnNaNWhenApproximating() {
        assertDurationOverflow(() -> DurationValue.approximate(Double.NaN, 0, 0, 0), "duration()");
    }

    @Test
    void shouldThrowOnInfinityWhenApproximating() {
        assertDurationOverflow(() -> DurationValue.approximate(0, 0, Double.POSITIVE_INFINITY, 0), "duration()");
    }

    @Test
    void shouldThrowOnMultiplyByNonFiniteNumber() {
        DurationValue duration = duration(0, 0, 1, 0);
        assertDurationOverflow(() -> duration.mul(doubleValue(Double.NaN)), "*");
        assertDurationOverflow(() -> duration.mul(doubleValue(Double.POSITIVE_INFINITY)), "*");
        assertDurationOverflow(() -> duration.mul(doubleValue(Double.NEGATIVE_INFINITY)), "*");
        assertDurationOverflow(() -> duration(0, 1, 0, 0).mul(doubleValue(Double.NaN)), "*");
    }

    @Test
    void shouldThrowOnDivideByNonFiniteNumber() {
        DurationValue duration = duration(0, 0, 1, 0);
        assertDurationOverflow(() -> duration.div(doubleValue(Double.NaN)), "/");
        assertDurationOverflow(() -> duration.div(doubleValue(0.0)), "/");
        assertDurationOverflow(() -> duration.div(doubleValue(-0.0)), "/");
    }

    @Test
    void shouldThrowDivisionByZeroOnDivideByIntegerZero() {
        ErrorGqlStatusObjectAssertions.assertThatThrownBy(
                        () -> duration(0, 0, 1, 0).div(longValue(0)))
                .isInstanceOf(ArithmeticException.class)
                .hasGqlStatus(GqlStatusInfoCodes.STATUS_22012)
                .gqlCause()
                .hasGqlStatus(GqlStatusInfoCodes.STATUS_22N28)
                .hasStatusDescription(
                        "error: data exception - overflow error. The result of the operation '/ by zero' has caused an overflow.");
    }

    @Test
    void shouldThrowOnNonFiniteFieldInMapConstructor() {
        assertDurationOverflow(() -> DurationValue.build(field("seconds", doubleValue(Double.NaN))), "duration()");
        assertDurationOverflow(() -> DurationValue.build(field("months", doubleValue(Double.NaN))), "duration()");
        assertDurationOverflow(() -> DurationValue.build(field("days", doubleValue(Double.NaN))), "duration()");
        assertDurationOverflow(() -> DurationValue.build(field("nanoseconds", doubleValue(Double.NaN))), "duration()");
    }

    @Test
    void shouldThrowOnMapConstructorScalingOverflow() {
        String[] fields = {"years", "hours", "minutes", "milliseconds", "microseconds"};
        for (String name : fields) {
            for (long value : new long[] {Long.MAX_VALUE, -Long.MAX_VALUE}) {
                assertDurationOverflow(() -> DurationValue.build(field(name, longValue(value))), "duration()");
            }
        }
    }

    @Test
    void shouldThrowOnMapConstructorSumOverflow() {
        assertDurationOverflow(
                () -> DurationValue.build(fields("years", longValue(1), "months", longValue(Long.MAX_VALUE))),
                "duration()");
        assertDurationOverflow(
                () -> DurationValue.build(fields("weeks", longValue(1), "days", longValue(Long.MAX_VALUE))),
                "duration()");
    }

    @Test
    void shouldNotThrowOnMapConstructorAtRepresentableBoundary() {
        assertEquals(
                duration(3_507_324_295_512L, 0, 0, 0),
                DurationValue.build(field("years", longValue(292_277_024_626L))));
        assertDurationOverflow(() -> DurationValue.build(field("years", longValue(292_277_024_627L))), "duration()");
    }

    @Test
    void shouldThrowOnPatternParsingOverflow() {
        for (String pattern : new String[] {"y", "q", "w", "h", "m", "A"}) {
            for (String value : new String[] {"9223372036854775807", "-9223372036854775807"}) {
                assertDurationOverflow(() -> parsePattern(stringValue(value), stringValue(pattern)), "duration()");
            }
        }
    }

    @Test
    void shouldThrowOnPatternParsingComponentOutsideLongRange() {
        ErrorGqlStatusObjectAssertions.assertThatThrownBy(
                        () -> parsePattern(stringValue("9223372036854775808"), stringValue("y")))
                .isInstanceOf(InvalidArgumentException.class)
                .hasMessageContaining("Invalid value for duration")
                .hasGqlStatus(GqlStatusInfoCodes.STATUS_22015)
                .gqlCause()
                .hasGqlStatus(GqlStatusInfoCodes.STATUS_22N28)
                .hasStatusDescription(
                        "error: data exception - overflow error. The result of the operation 'duration()' has caused an overflow.");
    }

    @Test
    void shouldThrowOnAccessorOverflow() {
        DurationValue duration = duration(0, 0, Long.MAX_VALUE, 0);
        for (String field : new String[] {"milliseconds", "microseconds", "nanoseconds"}) {
            assertDurationOverflow(() -> duration.get(field), field);
        }
    }

    @Test
    void shouldNotThrowOnAccessorAtBoundary() {
        assertEquals(
                longValue(9_223_372_036_000_000_000L),
                duration(0, 0, 9_223_372_036L, 0).get("nanoseconds"));
        assertDurationOverflow(() -> duration(0, 0, 9_223_372_037L, 0).get("nanoseconds"), "nanoseconds");
    }

    @Test
    void shouldHandleNegativeNanosAtBoundary() {
        assertEquals(
                longValue(Long.MIN_VALUE), duration(0, 0, 0, Long.MIN_VALUE).get("nanoseconds"));
        assertEquals(
                longValue(Long.MIN_VALUE),
                duration(0, 0, Long.MIN_VALUE / 1_000_000_000L, Long.MIN_VALUE % 1_000_000_000L)
                        .get("nanoseconds"));
    }

    @Test
    void shouldHandleNegativeAccessorAtBoundary() {
        assertEquals(
                longValue(-9_223_372_036_854_775_001L),
                duration(0, 0, -9_223_372_036_854_776L, 999_999_999L).get("milliseconds"));
        assertEquals(
                longValue(-9_223_372_036_854_000_001L),
                duration(0, 0, -9_223_372_036_855L, 999_999_999L).get("microseconds"));
        assertEquals(
                longValue(Long.MIN_VALUE),
                duration(0, 0, -9_223_372_037L, 145_224_192L).get("nanoseconds"));
    }

    @Test
    void shouldThrowOnNegativeAccessorOnePastBoundary() {
        assertDurationOverflow(() -> duration(0, 0, -9_223_372_037L, 0).get("nanoseconds"), "nanoseconds");
        assertDurationOverflow(() -> duration(0, 0, -9_223_372_036_854_776L, 0).get("milliseconds"), "milliseconds");
        assertDurationOverflow(() -> duration(0, 0, -9_223_372_036_855L, 0).get("microseconds"), "microseconds");
    }

    @Test
    void shouldHandlePositiveAccessorAtExactBoundary() {
        assertEquals(
                longValue(Long.MAX_VALUE),
                duration(0, 0, 9_223_372_036L, 854_775_807L).get("nanoseconds"));
        assertEquals(
                longValue(Long.MAX_VALUE),
                duration(0, 0, 9_223_372_036_854_775L, 807_000_000L).get("milliseconds"));
        assertEquals(
                longValue(Long.MAX_VALUE),
                duration(0, 0, 9_223_372_036_854L, 775_807_000L).get("microseconds"));
        assertDurationOverflow(
                () -> duration(0, 0, 9_223_372_036L, 854_775_808L).get("nanoseconds"), "nanoseconds");
        assertDurationOverflow(
                () -> duration(0, 0, 9_223_372_036_854_775L, 808_000_000L).get("milliseconds"), "milliseconds");
        assertDurationOverflow(
                () -> duration(0, 0, 9_223_372_036_854L, 775_808_000L).get("microseconds"), "microseconds");
    }

    @Test
    void shouldHandleNegativeAccessorWithAddendEqualToRemainder() {
        assertEquals(
                longValue(Long.MIN_VALUE),
                duration(0, 0, -9_223_372_036_854_776L, 192_000_000L).get("milliseconds"));
        assertEquals(
                longValue(Long.MIN_VALUE),
                duration(0, 0, -9_223_372_036_855L, 224_192_000L).get("microseconds"));
    }

    @Test
    void shouldThrowWhenProductUnderflowsBelowTheSalvageableBoundary() {
        assertDurationOverflow(
                () -> duration(0, 0, -9_223_372_038L, 999_999_999L).get("nanoseconds"), "nanoseconds");
        assertDurationOverflow(
                () -> duration(0, 0, -9_223_372_036_854_777L, 999_999_999L).get("milliseconds"), "milliseconds");
        assertDurationOverflow(
                () -> duration(0, 0, -9_223_372_036_856L, 999_999_999L).get("microseconds"), "microseconds");
    }

    @Test
    void shouldFormatTheTotalNanosOfTheMinimumDuration() {
        assertEquals("-9223372036854775808", duration(0, 0, 0, Long.MIN_VALUE).format("N"));
    }

    @Test
    void shouldReportTheCombinedDescriptionForMultiplicationOverflow() {
        assertThatThrownBy(() -> duration(0, 0, 9_223_372_037L, 0).get("nanoseconds"))
                .hasMessageContaining("Value was seconds=9223372037, nanos=0");
        assertThatThrownBy(() -> duration(0, 0, -9_223_372_037L, 0).get("nanoseconds"))
                .hasMessageContaining("Value was seconds=-9223372037, nanos=0");
    }

    @Test
    void shouldKeepTheCombinedDescriptionForAdditionOverflow() {
        assertThatThrownBy(() -> duration(0, 0, 9_223_372_036L, 854_775_808L).get("nanoseconds"))
                .hasMessageContaining("Value was seconds=9223372036, nanos=854775808");
    }

    @Test
    void shouldThrowOnPlusUnitOverflow() {
        DurationValue duration = duration(0, 0, Long.MAX_VALUE, 0);
        assertDurationOverflow(() -> duration.plus(Long.MAX_VALUE, ChronoUnit.HOURS), "duration()");
        assertDurationOverflow(() -> duration.plus(Long.MAX_VALUE, ChronoUnit.YEARS), "duration()");
        assertDurationOverflow(() -> duration.plus(Long.MAX_VALUE, ChronoUnit.NANOS), "duration()");
    }
}
