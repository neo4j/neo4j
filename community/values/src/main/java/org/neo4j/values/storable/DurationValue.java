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

import static java.lang.Double.parseDouble;
import static java.lang.Long.parseLong;
import static java.time.temporal.ChronoField.EPOCH_DAY;
import static java.time.temporal.ChronoField.NANO_OF_SECOND;
import static java.time.temporal.ChronoField.OFFSET_SECONDS;
import static java.time.temporal.ChronoField.SECOND_OF_MINUTE;
import static java.time.temporal.ChronoUnit.DAYS;
import static java.time.temporal.ChronoUnit.MONTHS;
import static java.time.temporal.ChronoUnit.NANOS;
import static java.time.temporal.ChronoUnit.SECONDS;
import static java.util.Objects.requireNonNull;
import static java.util.regex.Pattern.CASE_INSENSITIVE;
import static org.neo4j.memory.HeapEstimator.shallowSizeOfInstance;
import static org.neo4j.values.storable.NumberValue.castToLong;
import static org.neo4j.values.storable.NumberValue.safeCastFloatingPoint;
import static org.neo4j.values.storable.Values.NO_VALUE;
import static org.neo4j.values.utils.TemporalUtil.AVG_NANOS_PER_MONTH;
import static org.neo4j.values.utils.TemporalUtil.AVG_SECONDS_PER_MONTH;
import static org.neo4j.values.utils.TemporalUtil.NANOS_PER_SECOND;
import static org.neo4j.values.utils.TemporalUtil.SECONDS_PER_DAY;
import static org.neo4j.values.utils.ValueMath.HASH_CONSTANT;

import java.time.DateTimeException;
import java.time.Duration;
import java.time.Period;
import java.time.temporal.ChronoUnit;
import java.time.temporal.Temporal;
import java.time.temporal.TemporalAmount;
import java.time.temporal.TemporalUnit;
import java.time.temporal.UnsupportedTemporalTypeException;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import org.neo4j.exceptions.InvalidArgumentException;
import org.neo4j.exceptions.TemporalParseException;
import org.neo4j.exceptions.UnsupportedTemporalUnitException;
import org.neo4j.gqlstatus.GqlHelper;
import org.neo4j.hashing.HashFunction;
import org.neo4j.values.AnyValue;
import org.neo4j.values.Comparison;
import org.neo4j.values.Equality;
import org.neo4j.values.StructureBuilder;
import org.neo4j.values.ValueMapper;
import org.neo4j.values.utils.ValueTypeNames;
import org.neo4j.values.virtual.MapValue;

/**
 * We use our own implementation because neither {@link java.time.Duration} nor {@link java.time.Period} fits our needs.
 * {@link java.time.Duration} only works with seconds, assumes 24H days, and is unable to handle larger units than days.
 * {@link java.time.Period} only works with units from days or larger, and does not deal with time.
 */
public final class DurationValue extends ScalarValue implements TemporalAmount, Comparable<DurationValue> {
    static final long SHALLOW_SIZE = shallowSizeOfInstance(DurationValue.class);

    public static final DurationValue MIN_VALUE = duration(0, 0, Long.MIN_VALUE, 0);
    public static final DurationValue MAX_VALUE = duration(0, 0, Long.MAX_VALUE, 999_999_999);
    public static final String CYPHER_TYPE_NAME = "DURATION";

    public static final DurationValue ZERO = new DurationValue(0, 0, 0, 0);
    private static final List<TemporalUnit> UNITS = List.of(MONTHS, DAYS, SECONDS, NANOS);
    // This comparator is safe until 292,271,023,045 years. After that, we have an overflow.
    private static final Comparator<DurationValue> COMPARATOR = Comparator.comparingLong(
                    DurationValue::getAverageLengthInSeconds)
            .thenComparingLong(d -> d.nanos) // nanos are guaranteed to be smaller than NANOS_PER_SECOND
            .thenComparingLong(
                    d -> d.months) // At this point, the durations have the same length and we compare by the individual
            // fields.
            .thenComparingLong(d -> d.days)
            .thenComparingLong(d -> d.seconds);
    private final long months;
    private final long days;
    private final long seconds;
    private final int nanos;

    private DurationValue(long months, long days, long seconds, long nanos) {
        assertNoOverflow(months, days, seconds, nanos);
        seconds = secondsWithNanos(seconds, nanos);
        nanos %= NANOS_PER_SECOND;
        // normalize nanos to be between 0 and NANOS_PER_SECOND-1
        if (nanos < 0) {
            seconds -= 1;
            nanos += NANOS_PER_SECOND;
        }
        this.months = months;
        this.days = days;
        this.seconds = seconds;
        this.nanos = (int) nanos;
    }

    private static DurationValue newDuration(long months, long days, long seconds, long nanos) {
        return seconds == 0 && days == 0 && months == 0 && nanos == 0 // ordered by probability of non-zero
                ? ZERO
                : new DurationValue(months, days, seconds, nanos);
    }

    public static DurationValue duration(Duration value) {
        requireNonNull(value, "Duration");
        return newDuration(0, 0, value.getSeconds(), value.getNano());
    }

    public static DurationValue duration(Period value) {
        requireNonNull(value, "Period");
        return newDuration(value.toTotalMonths(), value.getDays(), 0, 0);
    }

    public static DurationValue duration(long months, long days, long seconds, long nanos) {
        return newDuration(months, days, seconds, nanos);
    }

    public static DurationValue parse(CharSequence text) {
        return TemporalValue.parse(DurationValue.class, PATTERN, DurationValue::parse, text);
    }

    public static DurationValue parse(TextValue text) {
        return TemporalValue.parse(DurationValue.class, PATTERN, DurationValue::parse, text);
    }

    public static DurationValue build(MapValue map) {
        // A field explicitly set to null is ignored, so that e.g. duration({days: null}) behaves like duration({}).
        // This filtering happens before the "at least one field" (22N30) check and the field type check.
        return StructureBuilder.build(builder(), map.filter((key, value) -> value != NO_VALUE));
    }

    public static DurationValue between(TemporalUnit unit, Temporal from, Temporal to) {
        if (unit == null) {
            return durationBetween(from, to);
        } else if (unit instanceof ChronoUnit) {
            switch ((ChronoUnit) unit) {
                case MONTHS:
                    return newDuration(assertValidUntil(from, to, unit), 0, 0, 0);
                case DAYS:
                    return newDuration(0, assertValidUntil(from, to, unit), 0, 0);
                case SECONDS:
                    return durationInSecondsAndNanos(from, to);
                default:
                    throw UnsupportedTemporalUnitException.internalError(
                            DurationValue.class.getSimpleName(), "Unsupported unit: " + unit);
            }
        } else {
            throw UnsupportedTemporalUnitException.internalError(
                    DurationValue.class.getSimpleName(), "Unsupported unit: " + unit);
        }
    }

    private static StructureBuilder<AnyValue, DurationValue> builder() {
        return new DurationBuilder<>() {
            @Override
            DurationValue create(
                    AnyValue years,
                    AnyValue months,
                    AnyValue weeks,
                    AnyValue days,
                    AnyValue hours,
                    AnyValue minutes,
                    AnyValue seconds,
                    AnyValue milliseconds,
                    AnyValue microseconds,
                    AnyValue nanoseconds) {
                var allIntegralValues = Stream.of(
                                years,
                                months,
                                weeks,
                                days,
                                hours,
                                minutes,
                                seconds,
                                milliseconds,
                                microseconds,
                                nanoseconds)
                        .allMatch(t -> t == null || t instanceof IntegralValue);

                if (allIntegralValues) {
                    long yearsValue = castToLong("years", years);
                    long monthsValue = castToLong("months", months);
                    long weeksValue = castToLong("weeks", weeks);
                    long daysValue = castToLong("days", days);
                    long hoursValue = castToLong("hours", hours);
                    long minutesValue = castToLong("minutes", minutes);
                    long secondsValue = castToLong("seconds", seconds);
                    long millisecondsValue = castToLong("milliseconds", milliseconds);
                    long microsecondsValue = castToLong("microseconds", microseconds);
                    long nanosecondsValue = castToLong("nanoseconds", nanoseconds);
                    long monthsAcc = safeMultiplyAdd(
                            yearsValue,
                            12,
                            monthsValue,
                            "duration()",
                            "years=" + yearsValue + ", months=" + monthsValue);
                    long daysAcc = safeMultiplyAdd(
                            weeksValue, 7, daysValue, "duration()", "weeks=" + weeksValue + ", days=" + daysValue);

                    long secondsAcc = safeSumOfProducts(
                            hoursValue,
                            3600,
                            minutesValue,
                            60,
                            secondsValue,
                            "duration()",
                            "hours=" + hoursValue + ", minutes=" + minutesValue + ", seconds=" + secondsValue);

                    long nanosAcc = safeSumOfProducts(
                            millisecondsValue,
                            1_000_000,
                            microsecondsValue,
                            1_000,
                            nanosecondsValue,
                            "duration()",
                            "milliseconds=" + millisecondsValue + ", microseconds=" + microsecondsValue
                                    + ", nanoseconds=" + nanosecondsValue);

                    return duration(monthsAcc, daysAcc, secondsAcc, nanosAcc);
                } else {
                    double monthsValue =
                            safeCastDurationField("years", years) * 12 + safeCastDurationField("months", months);
                    double daysValue = safeCastDurationField("weeks", weeks) * 7 + safeCastDurationField("days", days);
                    double secondsValue = safeCastDurationField("hours", hours) * 3600
                            + safeCastDurationField("minutes", minutes) * 60
                            + safeCastDurationField("seconds", seconds);
                    double nanosValue = safeCastDurationField("milliseconds", milliseconds) * 1_000_000
                            + safeCastDurationField("microseconds", microseconds) * 1_000
                            + safeCastDurationField("nanoseconds", nanoseconds);
                    return approximate(monthsValue, daysValue, secondsValue, nanosValue);
                }
            }
        };
    }

    /**
     * Casts a duration field value to a floating point, turning the type mismatch reported by
     * {@link NumberValue#safeCastFloatingPoint} into a proper (non-internal) error.
     */
    private static double safeCastDurationField(String name, AnyValue value) {
        try {
            return safeCastFloatingPoint(name, value, 0);
        } catch (IllegalArgumentException e) {
            throw UnsupportedTemporalUnitException.cannotAssignDurationField(name, ValueTypeNames.nameOfType(value), e);
        }
    }

    @Override
    public int compareTo(DurationValue other) {
        return COMPARATOR.compare(this, other);
    }

    @Override
    protected int unsafeCompareTo(Value otherValue) {
        return compareTo((DurationValue) otherValue);
    }

    @Override
    Comparison unsafeTernaryCompareTo(Value other) {

        if (ternaryEquals(other) == Equality.TRUE) {
            return Comparison.EQUAL;
        } else {
            return Comparison.UNDEFINED;
        }
    }

    @Override
    public boolean isIncomparableType() {
        return true;
    }

    @Override
    public long estimatedHeapUsage() {
        return SHALLOW_SIZE;
    }

    private long getAverageLengthInSeconds() {
        return calcAverageLengthInSeconds(this.months, this.days, this.seconds);
    }

    private static long calcAverageLengthInSeconds(long months, long days, long seconds) {
        long daysInSeconds = Math.multiplyExact(days, SECONDS_PER_DAY);
        long monthsInSeconds = Math.multiplyExact(months, AVG_SECONDS_PER_MONTH);
        return Math.addExact(seconds, Math.addExact(daysInSeconds, monthsInSeconds));
    }

    private static long secondsWithNanos(long seconds, long nanos) {
        return Math.addExact(seconds, nanos / NANOS_PER_SECOND);
    }

    private static void assertNoOverflow(long months, long days, long seconds, long nanos) {
        try {
            // This is a mess really..
            // Since different values can have different signs (as allowed by Cypher & embedded)
            // We need to check all combinations of values for overflow

            // Nanos are normalized to [0, NANOS_PER_SEC-1] so first we check that seconds don't overflow
            long secondsWithNanos = secondsWithNanos(seconds, nanos);
            if (nanos < 0) {
                secondsWithNanos = Math.subtractExact(secondsWithNanos, 1);
            }
            // Then we check that the days+months+seconds dont overflow, with and without the nanos included
            calcAverageLengthInSeconds(months, days, seconds);
            calcAverageLengthInSeconds(months, days, secondsWithNanos);
        } catch (java.lang.ArithmeticException | org.neo4j.exceptions.ArithmeticException e) {
            throw invalidDuration(
                    "duration()",
                    "months=" + months + ", days=" + days + ", seconds=" + seconds + ", nanos=" + nanos,
                    e);
        }
    }

    long nanosOfDay() {
        return (seconds % SECONDS_PER_DAY) * NANOS_PER_SECOND + nanos;
    }

    long totalMonths() {
        return months;
    }

    /**
     * The number of days of this duration, as computed by the days and the whole days made up of seconds. This
     * excludes the days contributed by the months.
     *
     * @return the total number of days of this duration.
     */
    long totalDays() {
        return days + (seconds / SECONDS_PER_DAY);
    }

    private static final String UNIT_BASED_PATTERN = "(?:(?<years>[-+]?[0-9]+(?:[.,][0-9]+)?)Y)?"
            + "(?:(?<months>[-+]?[0-9]+(?:[.,][0-9]+)?)M)?"
            + "(?:(?<weeks>[-+]?[0-9]+(?:[.,][0-9]+)?)W)?"
            + "(?:(?<days>[-+]?[0-9]+(?:[.,][0-9]+)?)D)?"
            + "(?<T>T"
            + "(?:(?<hours>[-+]?[0-9]+(?:[.,][0-9]+)?)H)?"
            + "(?:(?<minutes>[-+]?[0-9]+(?:[.,][0-9]+)?)M)?"
            + "(?:(?<seconds>[-+]?[0-9]+)(?:[.,](?<subseconds>[0-9]{1,9}))?S)?)?";
    private static final String DATE_BASED_PATTERN = "(?:"
            + "(?<year>[0-9]{4})(?:"
            + "-(?<longMonth>[0-9]{2})-(?<longDay>[0-9]{2})|"
            + "(?<shortMonth>[0-9]{2})(?<shortDay>[0-9]{2}))"
            + ")?(?<time>T"
            + "(?:(?<shortHour>[0-9]{2})(?:(?<shortMinute>[0-9]{2})"
            + "(?:(?<shortSecond>[0-9]{2})(?:[.,](?<shortSub>[0-9]{1,9}))?)?)?|"
            + "(?<longHour>[0-9]{2}):(?<longMinute>[0-9]{2})"
            + "(?::(?<longSecond>[0-9]{2})(?:[.,](?<longSub>[0-9]{1,9}))?)?))?";
    private static final Pattern PATTERN = Pattern.compile(
            "(?<sign>[-+]?)P(?:" + UNIT_BASED_PATTERN + "|" + DATE_BASED_PATTERN + ")", CASE_INSENSITIVE);

    private static DurationValue parse(Matcher matcher) {
        String year = matcher.group("year");
        String time = matcher.group("time");
        if (year != null || time != null) {
            return parseDateDuration(year, matcher, time != null);
        } else {
            return parseDuration(matcher);
        }
    }

    private static DurationValue parseDuration(Matcher matcher) {
        int sign = "-".equals(matcher.group("sign")) ? -1 : 1;
        String y = matcher.group("years");
        String m = matcher.group("months");
        String w = matcher.group("weeks");
        String d = matcher.group("days");
        String t = matcher.group("T");
        if ((y == null && m == null && w == null && d == null && t == null) || "T".equalsIgnoreCase(t)) {
            return null;
        }
        int pos;
        if ((pos = fractionPoint(y)) >= 0) {
            if (m != null || w != null || d != null || t != null) {
                return null;
            }
            return approximate(parseFractional(y, pos) * 12, 0, 0, 0, sign);
        }

        long years = optLong(y);
        long monthsAcc = scale(years, 12, "years");
        if ((pos = fractionPoint(m)) >= 0) {
            if (w != null || d != null || t != null) {
                return null;
            }
            return approximate(monthsAcc + parseFractional(m, pos), 0, 0, 0, sign);
        }

        long months = optLong(m);
        monthsAcc = safeAdd(monthsAcc, months, "duration()", "years=" + years + ", months=" + months);
        if ((pos = fractionPoint(w)) >= 0) {
            if (d != null || t != null) {
                return null;
            }
            return approximate(monthsAcc, parseFractional(w, pos) * 7, 0, 0, sign);
        }

        long weeks = optLong(w);
        long daysAcc = scale(weeks, 7, "weeks");
        if ((pos = fractionPoint(d)) >= 0) {
            if (t != null) {
                return null;
            }
            return approximate(monthsAcc, daysAcc + parseFractional(d, pos), 0, 0, sign);
        }

        long days = optLong(d);
        daysAcc = safeAdd(days, daysAcc, "duration()", "weeks=" + weeks + ", days=" + days);
        return parseDuration(sign, monthsAcc, daysAcc, matcher, false, "hours", "minutes", "seconds", "subseconds");
    }

    private static DurationValue parseDateDuration(String year, Matcher matcher, boolean time) {
        long months = 0;
        long days = 0;
        if (year != null) {
            String month = matcher.group("longMonth");
            String day;
            if (month == null) {
                month = matcher.group("shortMonth");
                day = matcher.group("shortDay");
            } else {
                day = matcher.group("longDay");
            }
            months = parseLong(month);
            if (months > 12) {
                throw InvalidArgumentException.temporalOutOfRange(ChronoUnit.MONTHS, months);
            }
            months += parseLong(year) * 12;
            days = parseLong(day);
            if (days > 31) {
                throw InvalidArgumentException.temporalOutOfRange(ChronoUnit.DAYS, days);
            }
        }
        int sign = "-".equals(matcher.group("sign")) ? -1 : 1;
        if (time) {
            if (matcher.group("longHour") != null) {
                return parseDuration(
                        sign, months, days, matcher, true, "longHour", "longMinute", "longSecond", "longSub");
            } else {
                return parseDuration(
                        sign, months, days, matcher, true, "shortHour", "shortMinute", "shortSecond", "shortSub");
            }
        } else {
            return duration(sign * months, sign * days, 0, 0);
        }
    }

    private static DurationValue parseDuration(
            int sign,
            long months,
            long days,
            Matcher matcher,
            boolean strict,
            String hour,
            String min,
            String sec,
            String sub) {
        String h = matcher.group(hour);
        String m = matcher.group(min);
        String s = matcher.group(sec);
        String n = matcher.group(sub);
        if (!strict) {
            int pos;
            if ((pos = fractionPoint(h)) >= 0) {
                if (m != null || s != null) {
                    return null;
                }
                return approximate(months, days, parseFractional(h, pos) * 3600, 0, sign);
            }
            long secondsFromHours = safeMultiply(optLong(h), 3600, "duration()", "hours=" + h);
            if ((pos = fractionPoint(m)) >= 0) {
                if (s != null) {
                    return null;
                }
                return approximate(months, days, secondsFromHours + parseFractional(m, pos) * 60, 0, sign);
            }
        }
        long hours = optLong(h);
        long minutes = optLong(m);
        long seconds = optLong(s);
        if (strict) {
            if (hours > 24) {
                throw InvalidArgumentException.temporalOutOfRange(ChronoUnit.HOURS, hours);
            }
            if (minutes > 60) {
                throw InvalidArgumentException.temporalOutOfRange(ChronoUnit.MINUTES, minutes);
            }
            if (seconds > 60) {
                throw InvalidArgumentException.temporalOutOfRange(ChronoUnit.SECONDS, seconds);
            }
        }

        long nanos = optLong(n);
        if (nanos != 0) {
            for (int i = n.length(); i < 9; i++) {
                nanos *= 10;
            }
            if (s.startsWith("-")) {
                nanos = -nanos;
            }
        }

        long secondsAcc;
        try {
            secondsAcc = Math.addExact(seconds, Math.multiplyExact(hours, 3600L));
            secondsAcc = Math.addExact(secondsAcc, Math.multiplyExact(minutes, 60L));
        } catch (java.lang.ArithmeticException e) {
            throw invalidDuration(
                    "duration()",
                    "months=" + months + ", days=" + days + ", hours=" + hours + ", minutes=" + minutes + ", seconds="
                            + seconds + ", nanos=" + nanos,
                    e);
        }

        return duration(sign * months, sign * days, sign * secondsAcc, sign * nanos);
    }

    private static double parseFractional(String input, int pos) {
        return parseDouble(
                input.charAt(pos) == '.' ? input : (input.substring(0, pos) + "." + input.substring(pos + 1)));
    }

    private static int fractionPoint(String field) {
        if (field == null) {
            return -1;
        }
        int fractionPoint = field.indexOf('.');
        if (fractionPoint < 0) {
            fractionPoint = field.indexOf(',');
        }
        return fractionPoint;
    }

    private static long optLong(String value) {
        if (value == null) {
            return 0;
        }
        try {
            return parseLong(value);
        } catch (NumberFormatException e) {
            throw invalidDuration("duration()", value, e);
        }
    }

    static DurationValue durationBetween(Temporal from, Temporal to) {
        long months = 0;
        long days = 0;
        if (from.isSupported(EPOCH_DAY) && to.isSupported(EPOCH_DAY)) {
            months = assertValidUntil(from, to, ChronoUnit.MONTHS);
            try {
                from = from.plus(months, ChronoUnit.MONTHS);
            } catch (DateTimeException | java.lang.ArithmeticException e) {
                throw org.neo4j.exceptions.ArithmeticException.wrappedArithmeticException(
                        String.format("durationBetween(%s, %s)", from, to), "durationBetween()", e);
            }

            days = assertValidUntil(from, to, ChronoUnit.DAYS);
            try {
                from = from.plus(days, ChronoUnit.DAYS);
            } catch (DateTimeException | java.lang.ArithmeticException e) {
                throw org.neo4j.exceptions.ArithmeticException.wrappedArithmeticException(
                        String.format("durationBetween(%s, %s)", from, to), "durationBetween()", e);
            }
        }
        long nanos = assertValidUntil(from, to, NANOS);
        return newDuration(months, days, nanos / NANOS_PER_SECOND, nanos % NANOS_PER_SECOND);
    }

    private static DurationValue durationInSecondsAndNanos(Temporal from, Temporal to) {
        long seconds;
        long nanos;
        boolean negate = false;
        if (from.isSupported(OFFSET_SECONDS) && !to.isSupported(OFFSET_SECONDS)) {
            negate = true;
            Temporal tmp = from;
            from = to;
            to = tmp;
        }
        seconds = assertValidUntil(from, to, SECONDS);
        int fromNanos = from.isSupported(NANO_OF_SECOND) ? from.get(NANO_OF_SECOND) : 0;
        int toNanos = to.isSupported(NANO_OF_SECOND) ? to.get(NANO_OF_SECOND) : 0;
        nanos = toNanos - fromNanos;

        boolean differenceIsLessThanOneSecond = seconds == 0
                && from.isSupported(SECOND_OF_MINUTE)
                && to.isSupported(SECOND_OF_MINUTE)
                && from.get(SECOND_OF_MINUTE) != to.get(SECOND_OF_MINUTE);

        if (nanos < 0 && (seconds > 0 || differenceIsLessThanOneSecond)) {
            nanos = NANOS_PER_SECOND + nanos;
        } else if (nanos > 0 && (seconds < 0 || differenceIsLessThanOneSecond)) {
            nanos = nanos - NANOS_PER_SECOND;
        }
        if (negate) {
            seconds = -seconds;
            nanos = -nanos;
        }
        return duration(0, 0, seconds, nanos);
    }

    @Override
    public boolean equals(Value other) {
        if (other instanceof DurationValue that) {
            return that.months == this.months
                    && that.days == this.days
                    && that.seconds == this.seconds
                    && that.nanos == this.nanos;
        } else {
            return false;
        }
    }

    @Override
    public <E extends Exception> void writeTo(ValueWriter<E> writer) throws E {
        writer.writeDuration(months, days, seconds, nanos);
    }

    @Override
    public TemporalAmount asObjectCopy() {
        return this;
    }

    @Override
    public String toString() {
        return prettyPrint();
    }

    @Override
    public String getTypeName() {
        return "Duration";
    }

    @Override
    public String prettyPrint() {
        if (this == ZERO) {
            return "PT0S"; // no need to allocate a string builder if we know the result
        }
        StringBuilder str = new StringBuilder().append('P');
        append(str, months / 12, 'Y');
        append(str, months % 12, 'M');
        append(str, days, 'D');
        if (seconds != 0 || nanos != 0) {
            boolean negative = seconds < 0;
            long s = seconds;
            int n = nanos;
            if (negative && nanos != 0) {
                s++;
                n -= NANOS_PER_SECOND;
            }
            str.append('T');
            append(str, s / 3600, 'H');
            s %= 3600;
            append(str, s / 60, 'M');
            s %= 60;
            if (s != 0) {
                if (negative && s >= 0 && n != 0) {
                    str.append('-');
                }
                str.append(s);
                if (n != 0) {
                    nanos(str, n);
                }
                str.append('S');
            } else if (n != 0) {
                if (negative) {
                    str.append('-');
                }
                str.append('0');
                nanos(str, n);
                str.append('S');
            }
        }
        if (str.length() == 1) { // this was all zeros (but not ZERO for some reason), ensure well formed output:
            str.append("T0S");
        }
        return str.toString();
    }

    @Override
    public String prettify() {
        return prettyPrint();
    }

    private enum DurationToken {
        YEARS_TOKEN(true),
        QUARTERS_TOKEN(true),
        MONTHS_TOKEN(true),
        WEEKS_TOKEN(true),
        DAYS_TOKEN(true),
        HOURS_TOKEN(true),
        MINUTES_TOKEN(true),
        SECONDS_TOKEN(true),
        MILLISECONDS_TOKEN(true),
        FRACTION_TOKEN(true),
        NANOSECONDS_TOKEN(true),
        ESCAPE_TOKEN(false),
        NOT_A_COMPONENT_TOKEN(false);

        public final boolean isToken;

        DurationToken(boolean isToken) {
            this.isToken = isToken;
        }
    }

    private static DurationToken getComponent(char c) {
        return switch (c) {
            case 'y', 'Y', 'u' -> DurationToken.YEARS_TOKEN;
            case 'q', 'Q' -> DurationToken.QUARTERS_TOKEN;
            case 'M', 'L' -> DurationToken.MONTHS_TOKEN;
            case 'w', 'W' -> DurationToken.WEEKS_TOKEN;
            case 'd', 'D' -> DurationToken.DAYS_TOKEN;
            case 'h', 'H', 'k', 'K' -> DurationToken.HOURS_TOKEN;
            case 'm' -> DurationToken.MINUTES_TOKEN;
            case 's' -> DurationToken.SECONDS_TOKEN;
            case 'n', 'S' -> DurationToken.FRACTION_TOKEN;
            case 'A' -> DurationToken.MILLISECONDS_TOKEN;
            case 'N' -> DurationToken.NANOSECONDS_TOKEN;
            case '\'' -> DurationToken.ESCAPE_TOKEN;
            default -> DurationToken.NOT_A_COMPONENT_TOKEN;
        };
    }

    public void padLeftZeros(StringBuilder sb, long input, int length) {
        int strLength = Long.toString(input).length();
        if (strLength < length) {
            int padLength = sb.length() + length - strLength;
            sb.repeat('0', padLength - sb.length());
        }
        sb.append(input);
    }

    /**
     * Format according to the following pattern.
     * A character will consume as much as possible of the remainder of the duration.
     * +-----------------+------------+--------------------+
     * | Component Group | Characters | Field              |
     * +-----------------+------------+--------------------+
     * |                 | y/Y/u      | Years              |
     * +                 +------------+--------------------+
     * |     Months      | q/Q        | Quarters           |
     * +                 +------------+--------------------+
     * |                 | M/L        | Months             |
     * +-----------------+------------+--------------------+
     * |                 | w/W        | Weeks              |
     * +      Days       +------------+--------------------+
     * |                 | d/D        | Days               |
     * +-----------------+------------+--------------------+
     * |                 | h/H/k/K    | Hours              |
     * +                 +------------+--------------------+
     * |                 | m          | Minutes            |
     * +                 +------------+--------------------+
     * |                 | s          | Seconds            |
     * +     Seconds     +------------+--------------------+
     * |                 | n/S        | Fraction of Second |
     * +                 +------------+--------------------+
     * |                 | A          | Milliseconds       |
     * +                 +------------+--------------------+
     * |                 | N          | Nanoseconds        |
     * +-----------------+------------+--------------------+
     */
    public String format(String pattern) {
        DurationToken previousToken = DurationToken.NOT_A_COMPONENT_TOKEN;
        boolean inEscape = false;

        int[] counters = new int[DurationToken.values().length];

        for (int i = 0; i < pattern.length(); i++) {
            char c = pattern.charAt(i);
            DurationToken cType = getComponent(c);
            if (inEscape) {
                if (cType == DurationToken.ESCAPE_TOKEN) {
                    if (i + 1 < pattern.length() && getComponent(pattern.charAt(i + 1)) == DurationToken.ESCAPE_TOKEN) {
                        i += 1;
                    } else {
                        inEscape = false;
                    }
                }
            } else if (cType.isToken) {
                if (previousToken != cType) counters[cType.ordinal()] = 0;
                counters[cType.ordinal()] += 1;
            } else if (cType == DurationToken.ESCAPE_TOKEN) {
                inEscape = true;
            }
            previousToken = cType;
        }

        if (inEscape) {
            throw InvalidArgumentException.patternParsingFailed();
        }

        boolean hasHours = counters[DurationToken.HOURS_TOKEN.ordinal()] > 0;
        boolean hasMinutes = counters[DurationToken.MINUTES_TOKEN.ordinal()] > 0;
        boolean hasSeconds = counters[DurationToken.SECONDS_TOKEN.ordinal()] > 0;
        boolean hasMilliseconds = counters[DurationToken.MILLISECONDS_TOKEN.ordinal()] > 0;

        long years = get(DurationFields.YEARS.propertyKey).longValue();
        long quarters = get(counters[DurationToken.YEARS_TOKEN.ordinal()] > 0
                        ? DurationFields.QUARTERS_OF_YEAR.propertyKey
                        : DurationFields.QUARTERS.propertyKey)
                .longValue();
        long months = get(counters[DurationToken.QUARTERS_TOKEN.ordinal()] > 0
                        ? DurationFields.MONTHS_OF_QUARTER.propertyKey
                        : counters[DurationToken.YEARS_TOKEN.ordinal()] > 0
                                ? DurationFields.MONTHS_OF_YEAR.propertyKey
                                : DurationFields.MONTHS.propertyKey)
                .longValue();
        long weeks = get(DurationFields.WEEKS.propertyKey).longValue();
        long days = get(counters[DurationToken.WEEKS_TOKEN.ordinal()] > 0
                        ? DurationFields.DAYS_OF_WEEK.propertyKey
                        : DurationFields.DAYS.propertyKey)
                .longValue();
        long hours = hasHours ? get(DurationFields.HOURS.propertyKey).longValue() : 0;
        long minutes = hasMinutes
                ? get(hasHours ? DurationFields.MINUTES_OF_HOUR.propertyKey : DurationFields.MINUTES.propertyKey)
                        .longValue()
                : 0;
        long seconds = hasSeconds
                ? get(DurationFields.SECONDS.propertyKey).longValue()
                        - TimeUnit.HOURS.toSeconds(hours)
                        - TimeUnit.MINUTES.toSeconds(minutes)
                : 0;
        long millis = hasMilliseconds
                ? get(DurationFields.MILLISECONDS.propertyKey).longValue()
                        - TimeUnit.HOURS.toMillis(hours)
                        - TimeUnit.MINUTES.toMillis(minutes)
                        - TimeUnit.SECONDS.toMillis(seconds)
                : 0;
        long nanos = get(DurationFields.NANOSECONDS.propertyKey).longValue()
                - TimeUnit.HOURS.toNanos(hours)
                - TimeUnit.MINUTES.toNanos(minutes)
                - TimeUnit.SECONDS.toNanos(seconds)
                - TimeUnit.MILLISECONDS.toNanos(millis);

        long fraction = get(DurationFields.NANOSECONDS_OF_SECOND.propertyKey).longValue();

        long[] calculatedUnits =
                new long[] {years, quarters, months, weeks, days, hours, minutes, seconds, millis, fraction, nanos, 0, 0
                };

        StringBuilder str = new StringBuilder();
        previousToken = DurationToken.NOT_A_COMPONENT_TOKEN;

        for (int i = 0; i < pattern.length(); i++) {
            char c = pattern.charAt(i);
            DurationToken cType = getComponent(c);
            if (inEscape) {
                if (cType == DurationToken.ESCAPE_TOKEN) {
                    if (i + 1 < pattern.length() && getComponent(pattern.charAt(i + 1)) == DurationToken.ESCAPE_TOKEN) {
                        str.append(c);
                        i += 1;
                    } else {
                        inEscape = false;
                    }
                } else {
                    str.append(c);
                }
            } else {
                if (previousToken != cType && previousToken == DurationToken.FRACTION_TOKEN) {
                    StringBuilder frac = new StringBuilder(Long.toString(fraction));
                    while (frac.length() < 9) {
                        frac.insert(0, "0");
                    }
                    str.append(frac, 0, counters[previousToken.ordinal()]);
                } else if (previousToken != cType && previousToken.isToken) {
                    padLeftZeros(str, calculatedUnits[previousToken.ordinal()], counters[previousToken.ordinal()]);
                }

                if (cType.isToken) {
                    if (previousToken != cType) counters[cType.ordinal()] = 0;
                    counters[cType.ordinal()] += 1;
                } else if (cType == DurationToken.ESCAPE_TOKEN) {
                    inEscape = true;
                } else {
                    str.append(c);
                }
            }
            previousToken = cType;
        }

        if (previousToken == DurationToken.FRACTION_TOKEN) {
            StringBuilder frac = new StringBuilder(Long.toString(fraction));
            while (frac.length() < 9) {
                frac.insert(0, "0");
            }
            str.append(frac, 0, counters[previousToken.ordinal()]);
        } else if (previousToken.isToken) {
            padLeftZeros(str, calculatedUnits[previousToken.ordinal()], counters[previousToken.ordinal()]);
        }

        return str.toString();
    }

    static class ParseContext {
        boolean[] seenElements;
        long[] values;
        int inputIndex;
        boolean inEscape;
        String pattern;
        String input;

        public ParseContext(
                boolean[] seenElements, long[] values, int inputIndex, boolean inEscape, String pattern, String input) {
            this.seenElements = seenElements;
            this.values = values;
            this.inputIndex = inputIndex;
            this.inEscape = false;
            this.pattern = pattern;
            this.input = input;
        }

        public void incIndex() {
            inputIndex += 1;
        }

        public void incIndex(int inc) {
            inputIndex += inc;
        }

        public void matchInputChar(char literal) {
            if (inputIndex >= input.length() || input.charAt(inputIndex) != literal) {
                throw TemporalParseException.mismatchedPattern(pattern, input, CYPHER_TYPE_NAME);
            }
            inputIndex += 1;
        }

        public void toggleEscape() {
            inEscape = !inEscape;
        }

        public void seen(int token) {
            seenElements[token] = true;
        }

        public void hasSeen(int token) {
            if (seenElements[token]) {
                throw TemporalParseException.mismatchedPattern(pattern, input, CYPHER_TYPE_NAME);
            }
        }

        public void setValue(int token, String value) {
            values[token] = optLong(value);
        }

        private char nextChar(int length, boolean last) {
            if (inputIndex + length + 1 >= input.length()) {
                if (last) {
                    return '!';
                } else {
                    throw TemporalParseException.mismatchedPattern(pattern, input, CYPHER_TYPE_NAME);
                }
            }
            return input.charAt(inputIndex + length + 1);
        }

        public void getValue(int previous, boolean last) {
            String intTokens = "0123456789";
            hasSeen(previous);
            if (inputIndex >= input.length()) {
                throw TemporalParseException.mismatchedPattern(pattern, input, CYPHER_TYPE_NAME);
            }

            StringBuilder value = new StringBuilder().append(input.charAt(inputIndex));
            int valueLength = 0;
            char nextInputChar = nextChar(0, last);
            while (intTokens.indexOf(nextInputChar) > -1) {
                value.append(nextInputChar);

                valueLength += 1;
                nextInputChar = nextChar(valueLength, last);
            }

            incIndex(valueLength);

            if (previous == DurationToken.FRACTION_TOKEN.ordinal()) {
                value.repeat('0', Math.max(0, 9 - value.length()));
            }

            seen(previous);
            setValue(previous, value.toString());
            incIndex();
        }

        public DurationValue getDuration() {
            long months = safeAdd(
                    scale(values[0], 12, "years"),
                    scale(values[1], 3, "quarters"),
                    "duration()",
                    "years=" + values[0] + ", quarters=" + values[1]);
            months = safeAdd(months, values[2], "duration()", "months=" + values[2]);

            long days = safeAdd(
                    scale(values[3], 7, "weeks"),
                    values[4],
                    "duration()",
                    "weeks=" + values[3] + ", days=" + values[4]);

            long seconds = safeAdd(
                    scale(values[5], 3600, "hours"),
                    scale(values[6], 60, "minutes"),
                    "duration()",
                    "hours=" + values[5] + ", minutes=" + values[6]);
            seconds = safeAdd(seconds, values[7], "duration()", "seconds=" + values[7]);

            long nanos = safeAdd(
                    scale(values[8], 1_000_000, "milliseconds"),
                    values[9],
                    "duration()",
                    "milliseconds=" + values[8] + ", fraction=" + values[9]);
            nanos = safeAdd(nanos, values[10], "duration()", "nanoseconds=" + values[10]);

            return newDuration(months, days, seconds, nanos);
        }
    }

    public static DurationValue parsePattern(TextValue text, TextValue patternInput) {

        String input = text.stringValue();
        String pattern = patternInput.stringValue();

        // A malformed pattern must be reported as such even when the input would fail to match first,
        // so the escape balance is validated before any input is consumed.
        boolean escapeOpen = false;
        for (int i = 0; i < pattern.length(); i++) {
            if (getComponent(pattern.charAt(i)) == DurationToken.ESCAPE_TOKEN) {
                if (escapeOpen
                        && i + 1 < pattern.length()
                        && getComponent(pattern.charAt(i + 1)) == DurationToken.ESCAPE_TOKEN) {
                    i += 1;
                } else {
                    escapeOpen = !escapeOpen;
                }
            }
        }
        if (escapeOpen) {
            throw InvalidArgumentException.patternParsingFailed();
        }

        ParseContext ctx = new ParseContext(
                new boolean[DurationToken.values().length],
                new long[DurationToken.values().length],
                0,
                false,
                pattern,
                input);

        DurationToken currentToken;
        DurationToken previousToken = DurationToken.NOT_A_COMPONENT_TOKEN;

        for (int i = 0; i < pattern.length(); i++) {
            currentToken = getComponent(pattern.charAt(i));

            if (ctx.inEscape) {
                if (currentToken == DurationToken.ESCAPE_TOKEN) {
                    if (i + 1 < pattern.length() && getComponent(pattern.charAt(i + 1)) == DurationToken.ESCAPE_TOKEN) {
                        i += 1;
                        ctx.matchInputChar(pattern.charAt(i));
                    } else {
                        ctx.toggleEscape();
                    }
                } else {
                    ctx.matchInputChar(pattern.charAt(i));
                }
            } else {
                if (previousToken.isToken && currentToken != previousToken) {
                    ctx.getValue(previousToken.ordinal(), false);
                }

                if (currentToken == DurationToken.ESCAPE_TOKEN) {
                    ctx.toggleEscape();
                } else if (currentToken == DurationToken.NOT_A_COMPONENT_TOKEN) {
                    ctx.matchInputChar(pattern.charAt(i));
                }
            }

            previousToken = currentToken;
        }

        if (previousToken.isToken) {
            ctx.getValue(previousToken.ordinal(), true);
        }

        if (ctx.inputIndex + 1 < input.length()) {
            throw TemporalParseException.mismatchedPattern(pattern, input, CYPHER_TYPE_NAME);
        }

        return ctx.getDuration();
    }

    private static void nanos(StringBuilder str, int nanos) {
        str.append('.');
        int n = nanos < 0 ? -nanos : nanos;
        for (int mod = (int) NANOS_PER_SECOND; mod > 1 && n > 0; n %= mod) {
            mod /= 10;
            str.append(n / mod);
        }
    }

    private static void append(StringBuilder str, long quantity, char unit) {
        if (quantity != 0) {
            str.append(quantity).append(unit);
        }
    }

    @Override
    public ValueRepresentation valueRepresentation() {
        return ValueRepresentation.DURATION;
    }

    @Override
    protected int computeHash() {
        int result = (int) (months ^ (months >>> 32));
        result = HASH_CONSTANT * result + (int) (days ^ (days >>> 32));
        result = HASH_CONSTANT * result + (int) (seconds ^ (seconds >>> 32));
        result = HASH_CONSTANT * result + nanos;
        return result;
    }

    @Override
    public long updateHash(HashFunction hashFunction, long hash) {
        hash = hashFunction.update(hash, months);
        hash = hashFunction.update(hash, days);
        hash = hashFunction.update(hash, seconds);
        hash = hashFunction.update(hash, nanos);
        return hash;
    }

    @Override
    public <T> T map(ValueMapper<T> mapper) {
        return mapper.mapDuration(this);
    }

    @Override
    public long get(TemporalUnit unit) {
        if (unit instanceof ChronoUnit) {
            switch ((ChronoUnit) unit) {
                case MONTHS:
                    return months;
                case DAYS:
                    return days;
                case SECONDS:
                    return seconds;
                case NANOS:
                    return nanos;
                default:
                    break;
            }
        }
        throw UnsupportedTemporalUnitException.internalError(
                DurationValue.class.getSimpleName(), "Unsupported unit: " + unit);
    }

    /**
     * In contrast to {@link #get(TemporalUnit)}, this method supports more units, namely:
     *
     * years, hours, minutes, milliseconds, microseconds,
     * monthsOfYear, minutesOfHour, secondsOfMinute, millisecondsOfSecond, microsecondsOfSecond, nanosecondsOfSecond
     */
    public LongValue get(String fieldName) {
        long val = DurationFields.fromName(fieldName).asTimeStamp(months, days, seconds, nanos);
        return Values.longValue(val);
    }

    @Override
    public List<TemporalUnit> getUnits() {
        return UNITS;
    }

    public DurationValue plus(long amount, TemporalUnit unit) {
        if (unit instanceof ChronoUnit) {
            switch ((ChronoUnit) unit) {
                case NANOS:
                    return duration(months, days, seconds, plusAmount(nanos, amount, 1));
                case MICROS:
                    return duration(months, days, seconds, plusAmount(nanos, amount, 1_000));
                case MILLIS:
                    return duration(months, days, seconds, plusAmount(nanos, amount, 1_000_000));
                case SECONDS:
                    return duration(months, days, plusAmount(seconds, amount, 1), nanos);
                case MINUTES:
                    return duration(months, days, plusAmount(seconds, amount, 60), nanos);
                case HOURS:
                    return duration(months, days, plusAmount(seconds, amount, 3_600), nanos);
                case HALF_DAYS:
                    return duration(months, days, plusAmount(seconds, amount, 12 * 3_600), nanos);
                case DAYS:
                    return duration(months, plusAmount(days, amount, 1), seconds, nanos);
                case WEEKS:
                    return duration(months, plusAmount(days, amount, 7), seconds, nanos);
                case MONTHS:
                    return duration(plusAmount(months, amount, 1), days, seconds, nanos);
                case YEARS:
                    return duration(plusAmount(months, amount, 12), days, seconds, nanos);
                case DECADES:
                    return duration(plusAmount(months, amount, 120), days, seconds, nanos);
                case CENTURIES:
                    return duration(plusAmount(months, amount, 1_200), days, seconds, nanos);
                case MILLENNIA:
                    return duration(plusAmount(months, amount, 12_000), days, seconds, nanos);
                default:
                    break;
            }
        }
        throw new UnsupportedOperationException("Unsupported unit: " + unit);
    }

    @Override
    public Temporal addTo(Temporal temporal) {
        if (months != 0 && temporal.isSupported(MONTHS)) {
            temporal = assertValidPlus(temporal, months, MONTHS);
        }
        if (days != 0 && temporal.isSupported(DAYS)) {
            temporal = assertValidPlus(temporal, days, DAYS);
        }
        if (seconds != 0) {
            if (temporal.isSupported(SECONDS)) {
                temporal = assertValidPlus(temporal, seconds, SECONDS);
            } else {
                long asDays = seconds / SECONDS_PER_DAY;
                if (asDays != 0) {
                    temporal = assertValidPlus(temporal, asDays, DAYS);
                }
            }
        }
        if (nanos != 0 && temporal.isSupported(NANOS)) {
            temporal = assertValidPlus(temporal, nanos, NANOS);
        }
        return temporal;
    }

    @Override
    public Temporal subtractFrom(Temporal temporal) {
        if (months != 0 && temporal.isSupported(MONTHS)) {
            temporal = assertValidMinus(temporal, months, MONTHS);
        }
        if (days != 0 && temporal.isSupported(DAYS)) {
            temporal = assertValidMinus(temporal, days, DAYS);
        }
        if (seconds != 0) {
            if (temporal.isSupported(SECONDS)) {
                temporal = assertValidMinus(temporal, seconds, SECONDS);
            } else if (temporal.isSupported(DAYS)) {
                long asDays = seconds / SECONDS_PER_DAY;
                if (asDays != 0) {
                    temporal = assertValidMinus(temporal, asDays, DAYS);
                }
            }
        }
        if (nanos != 0 && temporal.isSupported(NANOS)) {
            temporal = assertValidMinus(temporal, nanos, NANOS);
        }
        return temporal;
    }

    public DurationValue add(DurationValue that) {
        try {
            return duration(
                    Math.addExact(this.months, that.months),
                    Math.addExact(this.days, that.days),
                    Math.addExact(this.seconds, that.seconds),
                    Math.addExact(this.nanos, that.nanos));
        } catch (java.lang.ArithmeticException e) {
            throw invalidDurationAdd(this, that, e);
        }
    }

    public DurationValue sub(DurationValue that) {
        try {
            return duration(
                    Math.subtractExact(this.months, that.months),
                    Math.subtractExact(this.days, that.days),
                    Math.subtractExact(this.seconds, that.seconds),
                    Math.subtractExact(this.nanos, that.nanos));
        } catch (java.lang.ArithmeticException e) {
            throw invalidDurationSubtract(this, that, e);
        }
    }

    public DurationValue mul(NumberValue number) {
        try {
            if (number instanceof IntegralValue) {
                long factor = number.longValue();
                return duration(
                        Math.multiplyExact(months, factor),
                        Math.multiplyExact(days, factor),
                        Math.multiplyExact(seconds, factor),
                        Math.multiplyExact(nanos, factor));
            }
            if (number instanceof FloatingPointValue) {
                double factor = number.doubleValue();
                return approximate(months * factor, days * factor, seconds * factor, nanos * factor, 1, "*");
            }
        } catch (java.lang.ArithmeticException e) {
            throw invalidDurationMultiply(this, number, e);
        }
        // Should be unreachable unless someone adds a NumberValue that is not IntegralValue or FloatingPointValue
        throw InvalidArgumentException.needIntegerOrFloat(number.prettyPrint(), number.getTypeName());
    }

    public DurationValue div(NumberValue number) {
        // CypherMath.divide already rejects an integral zero divisor for a query; this keeps the value API
        // reporting the same 22012 rather than the overflow a float zero produces.
        if (number instanceof IntegralValue && number.longValue() == 0) {
            throw org.neo4j.exceptions.ArithmeticException.divisionByZero();
        }
        double divisor = number.doubleValue();
        return approximate(months / divisor, days / divisor, seconds / divisor, nanos / divisor, 1, "/");
    }

    /**
     * Returns an approximation of the provided values by rounding to whole units and recalculating
     * the remainder into the smaller units.
     */
    public static DurationValue approximate(double months, double days, double seconds, double nanos) {
        return approximate(months, days, seconds, nanos, 1, "duration()");
    }

    public static DurationValue approximate(double months, double days, double seconds, double nanos, int sign) {
        return approximate(months, days, seconds, nanos, sign, "duration()");
    }

    /**
     * As {@link #approximate(double, double, double, double)}, but {@code operation} names the calling
     * arithmetic in the failure, so an overflow reports the operator the user wrote rather than a conversion.
     */
    private static DurationValue approximate(
            double months, double days, double seconds, double nanos, int sign, String operation) {
        long monthsAsLong = safeDoubleToLong(months, operation);

        double monthDiffInNanos = AVG_NANOS_PER_MONTH * (months - monthsAsLong);
        days += monthDiffInNanos / (NANOS_PER_SECOND * SECONDS_PER_DAY);
        long daysAsLong = safeDoubleToLong(days, operation);

        double daysDiffInNanos = NANOS_PER_SECOND * SECONDS_PER_DAY * (days - daysAsLong);
        seconds += daysDiffInNanos / NANOS_PER_SECOND;
        long secondsAsLong = safeDoubleToLong(seconds, operation);

        double secondsDiffInNanos = NANOS_PER_SECOND * (seconds - secondsAsLong);
        nanos += secondsDiffInNanos;
        long nanosAsLong = safeDoubleToLong(nanos, operation);

        return duration(sign * monthsAsLong, sign * daysAsLong, sign * secondsAsLong, sign * nanosAsLong);
    }

    /**
     * Normalize parts so that
     *
     *   nanos < NANOS_PER_SECOND
     *   seconds < SECONDS_PER_DAY
     *
     * Days are not normalized to months because the big variance in days/month.
     */
    public DurationValue normalize() {
        long d = days;
        long s = seconds;
        long n = nanos;

        if (n < NANOS_PER_SECOND && s < SECONDS_PER_DAY) {
            return this;
        }

        if (n >= NANOS_PER_SECOND) {
            long extraSeconds = n / NANOS_PER_SECOND;
            s += extraSeconds;
            n -= extraSeconds * NANOS_PER_SECOND;
        }

        if (s >= SECONDS_PER_DAY) {
            long extraDays = s / SECONDS_PER_DAY;
            d += extraDays;
            s -= extraDays * SECONDS_PER_DAY;
        }

        return duration(months, d, s, n);
    }

    /**
     * Will cast a double to a long, but only if it is inside the limits of [Long.MIN_VALUE, LONG.MAX_VALUE]
     * We need this to detect overflow errors, whereas normal truncation is OK while approximating.
     */
    private static long safeDoubleToLong(double d, String operation) {
        if (Double.isNaN(d) || d > Long.MAX_VALUE || d < Long.MIN_VALUE) {
            throw invalidDuration(operation, String.valueOf(d));
        }
        return (long) d;
    }

    static long safeAdd(long x, long y, String operation, String description) {
        try {
            return Math.addExact(y, x);
        } catch (ArithmeticException e) {
            throw invalidDuration(operation, description, e);
        }
    }

    static long safeMultiply(long x, long y, String operation, String description) {
        try {
            return Math.multiplyExact(x, y);
        } catch (ArithmeticException e) {
            throw invalidDuration(operation, description, e);
        }
    }

    /**
     * Computes {@code x * factor + addend} exactly, reporting 22015/22N28 only when the result is out of long range.
     * Accepts any signed operands. The in-range path is the guarded multiply-add; the exact 128-bit evaluation runs
     * only after an intermediate has overflowed.
     */
    private static long safeMultiplyAdd(long x, long factor, long addend, String operation, String description) {
        try {
            return multiplyAdd(x, factor, addend);
        } catch (ArithmeticException e) {
            return exactProductPlus(x, factor, addend, operation, description, e);
        }
    }

    /**
     * Computes a scaled duration accessor exactly, reporting 22015/22N28 only when the result is out of long range.
     * {@code factor} is one of the nanosecond scales (1000, 1_000_000, NANOS_PER_SECOND) and {@code nanos} is the
     * normalized non-negative sub-second component.
     */
    static long safeMultiplyAdd(long seconds, long factor, long nanos, String operation) {
        long addend = nanos / (NANOS_PER_SECOND / factor);
        try {
            return multiplyAdd(seconds, factor, addend);
        } catch (ArithmeticException e) {
            return exactProductPlus(seconds, factor, addend, operation, "seconds=" + seconds + ", nanos=" + nanos, e);
        }
    }

    /** The guarded multiply-add fast path; callers handle the {@link ArithmeticException}. */
    private static long multiplyAdd(long x, long factor, long addend) {
        return Math.addExact(Math.multiplyExact(x, factor), addend);
    }

    /**
     * Computes {@code a * af + b * bf + c} exactly, reporting 22015/22N28 only when the result is out of long range.
     * Accepts any signed operands, including components that overflow individually but cancel.
     */
    private static long safeSumOfProducts(
            long a, long af, long b, long bf, long c, String operation, String description) {
        try {
            return Math.addExact(Math.addExact(Math.multiplyExact(a, af), Math.multiplyExact(b, bf)), c);
        } catch (ArithmeticException e) {
            Wide wide = wideSumOfTwoProducts(a, af, b, bf, c);
            if (!wide.fitsInLong()) {
                throw invalidDuration(operation, description, e);
            }
            return wide.low();
        }
    }

    /**
     * Exact {@code x * factor + addend} after the guarded form overflowed. A product of two longs always fits signed
     * 128 bits, so only the final sign-extension check can fail.
     */
    private static long exactProductPlus(
            long x, long factor, long addend, String operation, String description, ArithmeticException cause) {
        long product = x * factor;
        long low = product + addend;
        long high = Math.multiplyHigh(x, factor) + (addend >> 63) + (Long.compareUnsigned(low, product) < 0 ? 1 : 0);
        if (high != (low >> 63)) {
            throw invalidDuration(operation, description, cause);
        }
        return low;
    }

    /**
     * Exact {@code a * af + b * bf + c} as a signed 128-bit value. The sum is not assumed to fit 128 bits in general;
     * the constant factors used here keep both products near 2^83, far inside that range.
     */
    private static Wide wideSumOfTwoProducts(long a, long af, long b, long bf, long c) {
        long aLo = a * af;
        long aHi = Math.multiplyHigh(a, af);
        long bLo = b * bf;
        long bHi = Math.multiplyHigh(b, bf);
        long lo = aLo + bLo;
        long hi = aHi + bHi + (Long.compareUnsigned(lo, aLo) < 0 ? 1 : 0);
        long sum = lo + c;
        long high = hi + (c >> 63) + (Long.compareUnsigned(sum, lo) < 0 ? 1 : 0);
        return new Wide(high, sum);
    }

    private record Wide(long high, long low) {
        boolean fitsInLong() {
            return high == (low >> 63);
        }
    }

    /** Scales a duration field into a smaller unit, e.g. {@code years * 12}, naming the field in the failure. */
    private static long scale(long value, long factor, String field) {
        return safeMultiply(value, factor, "duration()", field + "=" + value);
    }

    /** Adds {@code amount * factor} to one field, guarding both the scaling and the addition. */
    private static long plusAmount(long field, long amount, long factor) {
        return safeMultiplyAdd(amount, factor, field, "duration()", "amount=" + amount);
    }

    /** The 22015/22N28 pair for an overflow while reading or combining duration fields. */
    private static InvalidArgumentException invalidDuration(String operation, String description, Exception e) {
        return durationOverflow(
                operation, "Invalid value for duration, will cause overflow. Value was " + description, e);
    }

    /** As {@link #invalidDuration(String, String, Exception)}, for a failure with nothing to attach. */
    private static InvalidArgumentException invalidDuration(String operation, String description) {
        return durationOverflow(operation, "Invalid value for duration, will cause overflow. Value was " + description);
    }

    private static InvalidArgumentException durationOverflow(String operation, String message, Exception e) {
        return new InvalidArgumentException(GqlHelper.getGql22015_22N28(operation), message, e);
    }

    private static InvalidArgumentException durationOverflow(String operation, String message) {
        return new InvalidArgumentException(GqlHelper.getGql22015_22N28(operation), message);
    }

    private static Temporal assertValidPlus(Temporal temporal, long amountToAdd, TemporalUnit unit) {
        try {
            return temporal.plus(amountToAdd, unit);
        } catch (DateTimeException | java.lang.ArithmeticException e) {
            throw org.neo4j.exceptions.ArithmeticException.wrappedArithmeticException(
                    String.format("%s + %s %s", temporal, amountToAdd, unit), "+", e);
        }
    }

    private static Temporal assertValidMinus(Temporal temporal, long amountToAdd, TemporalUnit unit) {
        try {
            return temporal.minus(amountToAdd, unit);
        } catch (DateTimeException | java.lang.ArithmeticException e) {
            throw org.neo4j.exceptions.ArithmeticException.wrappedArithmeticException(
                    String.format("%s - %s %s", temporal, amountToAdd, unit), "-", e);
        }
    }

    private static long assertValidUntil(Temporal from, Temporal to, TemporalUnit unit) {
        try {
            return from.until(to, unit);
        } catch (UnsupportedTemporalTypeException e) {
            String prettyVal = unit instanceof Value v ? v.prettyPrint() : String.valueOf(unit);
            throw UnsupportedTemporalUnitException.cannotProcess(prettyVal, e);
        } catch (DateTimeException e) {
            String prettyVal = to instanceof Value v ? v.prettyPrint() : String.valueOf(to);
            throw InvalidArgumentException.cannotProcessTemporal(prettyVal, e);
        }
    }

    private static InvalidArgumentException invalidDurationAdd(DurationValue o1, DurationValue o2, Exception e) {
        return durationOverflow("+", "Can not add duration " + o1 + " and " + o2 + " without causing overflow.", e);
    }

    private static InvalidArgumentException invalidDurationSubtract(DurationValue o1, DurationValue o2, Exception e) {
        return durationOverflow(
                "-", "Can not subtract duration " + o1 + " and " + o2 + " without causing overflow.", e);
    }

    private static InvalidArgumentException invalidDurationMultiply(
            DurationValue o1, NumberValue numberValue, Exception e) {
        return durationOverflow(
                "*", "Can not multiply duration " + o1 + " with " + numberValue + " without causing overflow.", e);
    }
}
