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

import static org.neo4j.values.storable.DateTimeValue.datetime;
import static org.neo4j.values.storable.DateTimeValue.parseZoneName;
import static org.neo4j.values.storable.IntegralValue.safeCastIntegral;
import static org.neo4j.values.storable.LocalDateTimeValue.localDateTime;
import static org.neo4j.values.storable.TimeValue.time;

import java.time.DateTimeException;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.chrono.ChronoZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.time.temporal.ChronoField;
import java.time.temporal.ChronoUnit;
import java.time.temporal.IsoFields;
import java.time.temporal.Temporal;
import java.time.temporal.TemporalAdjuster;
import java.time.temporal.TemporalAmount;
import java.time.temporal.TemporalField;
import java.time.temporal.TemporalQuery;
import java.time.temporal.TemporalUnit;
import java.time.temporal.UnsupportedTemporalTypeException;
import java.time.temporal.ValueRange;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.neo4j.exceptions.ArithmeticException;
import org.neo4j.exceptions.InvalidArgumentException;
import org.neo4j.exceptions.TemporalParseException;
import org.neo4j.exceptions.UnsupportedTemporalUnitException;
import org.neo4j.hashing.HashFunction;
import org.neo4j.internal.helpers.collection.Pair;
import org.neo4j.values.AnyValue;
import org.neo4j.values.StructureBuilder;
import org.neo4j.values.utils.ValueTypeNames;
import org.neo4j.values.virtual.MapValue;

public abstract class TemporalValue<T extends Temporal, V extends TemporalValue<T, V>> extends HashMemoizingScalarValue
        implements Temporal {
    TemporalValue() {
        // subclasses are confined to this package,
        // but type-checking is valuable to be able to do outside
        // (therefore the type itself is public)
    }

    public abstract TemporalValue<T, V> add(DurationValue duration);

    public abstract TemporalValue<T, V> sub(DurationValue duration);

    /**
     * The lowest storable representation of this value's instant, used as an inclusive lower seek bound.
     */
    public abstract V lowerInstantBound();

    /**
     * The greatest storable representation of this value's instant, used as an inclusive upper seek bound.
     * Named fixed-offset zone ids are constructible but not storable, so they are outside this contract.
     */
    public abstract V upperInstantBound();

    abstract T temporal();

    abstract String getTemporalCypherTypeName();

    /**
     * @return the date part of this temporal, if date is supported.
     */
    abstract LocalDate getDatePart();

    /**
     * @return the local time part of this temporal, if time is supported.
     */
    abstract LocalTime getLocalTimePart();

    /**
     * @return the time part of this temporal, if time is supported.
     */
    abstract OffsetTime getTimePart(Supplier<ZoneId> defaultZone);

    /**
     * @return the zone id, if time is supported. If time is supported, but no timezone, the defaultZone will be used.
     * @throws UnsupportedTemporalUnitException if time is not supported
     */
    abstract ZoneId getZoneId(Supplier<ZoneId> defaultZone);

    /**
     * @return the zone offset, if this temporal has a zone offset.
     * @throws UnsupportedTemporalUnitException if this does not have a offset
     */
    abstract ZoneOffset getZoneOffset();

    abstract boolean supportsTimeZone();

    abstract boolean hasTime();

    abstract V replacement(T temporal);

    @Override
    public final T asObjectCopy() {
        return temporal();
    }

    @Override
    public long updateHash(HashFunction hashFunction, long hash) {
        // todo Good enough? Or do subclasses need to implement each their own?
        return hashFunction.update(hash, hashCode());
    }

    @Override
    @SuppressWarnings("unchecked")
    public final V with(TemporalAdjuster adjuster) {
        return replacement((T) temporal().with(adjuster));
    }

    @Override
    @SuppressWarnings("unchecked")
    public final V plus(TemporalAmount amount) {
        return replacement((T) temporal().plus(amount));
    }

    @Override
    @SuppressWarnings("unchecked")
    public final V minus(TemporalAmount amount) {
        return replacement((T) temporal().minus(amount));
    }

    @Override
    @SuppressWarnings("unchecked")
    public final V minus(long amountToSubtract, TemporalUnit unit) {
        return replacement((T) temporal().minus(amountToSubtract, unit));
    }

    @Override
    public final boolean isSupported(TemporalUnit unit) {
        return temporal().isSupported(unit);
    }

    @Override
    @SuppressWarnings("unchecked")
    public final V with(TemporalField field, long newValue) {
        return replacement((T) temporal().with(field, newValue));
    }

    @Override
    @SuppressWarnings("unchecked")
    public final V plus(long amountToAdd, TemporalUnit unit) {
        return replacement((T) temporal().plus(amountToAdd, unit));
    }

    @Override
    public final long until(Temporal endExclusive, TemporalUnit unit) {
        if (!(endExclusive instanceof TemporalValue to)) {
            throw InvalidArgumentException.durationBetweenNonTemporalValues(
                    endExclusive.toString(),
                    List.of("DATE", "LOCAL DATETIME", "LOCAL TIME", "ZONED DATETIME", "ZONED TIME"),
                    Temporal.class.getName());
        }
        TemporalValue from = this;

        if (unit.isTimeBased()) {
            from = attachTime(from);
            to = attachTime(to);
        } else if (from.isSupported(ChronoField.SECOND_OF_DAY) && !to.isSupported(ChronoField.SECOND_OF_DAY)) {
            to = attachTime(to);
        } else if (to.isSupported(ChronoField.SECOND_OF_DAY) && !from.isSupported(ChronoField.SECOND_OF_DAY)) {
            from = attachTime(from);
        }

        if (from.isSupported(ChronoField.MONTH_OF_YEAR) && !to.isSupported(ChronoField.MONTH_OF_YEAR)) {
            to = attachDate(to, from.getDatePart());
        } else if (to.isSupported(ChronoField.MONTH_OF_YEAR) && !from.isSupported(ChronoField.MONTH_OF_YEAR)) {
            from = attachDate(from, to.getDatePart());
        }

        if (from.supportsTimeZone() && !to.supportsTimeZone()) {
            to = attachTimeZone(to, from.getZoneId(from::getZoneOffset));
        } else if (to.supportsTimeZone() && !from.supportsTimeZone()) {
            from = attachTimeZone(from, to.getZoneId(to::getZoneOffset));
        }
        long until;
        try {
            until = from.temporal().until(to, unit);
        } catch (UnsupportedTemporalTypeException e) {
            String prettyVal = unit instanceof Value v ? v.prettyPrint() : String.valueOf(unit);
            throw UnsupportedTemporalUnitException.cannotProcess(prettyVal, e);
        }
        return until;
    }

    public final String format(String pattern) {
        try {
            DateTimeFormatter formatter = DateTimeFormatter.ofPattern(pattern);
            return formatter.format(temporal());
        } catch (DateTimeException | IllegalArgumentException e) {
            throw InvalidArgumentException.invalidPatternCharacter(getTemporalCypherTypeName());
        }
    }

    private static TemporalValue attachTime(TemporalValue temporal) {
        boolean supportsTime = temporal.isSupported(ChronoField.SECOND_OF_DAY);

        if (supportsTime) {
            return temporal;
        } else {
            LocalDate datePart = temporal.getDatePart();
            LocalTime timePart = LocalTimeValue.DEFAULT_LOCAL_TIME;
            return localDateTime(LocalDateTime.of(datePart, timePart));
        }
    }

    private static TemporalValue attachDate(TemporalValue temporal, LocalDate dateToAttach) {
        LocalTime timePart = temporal.getLocalTimePart();

        if (temporal.supportsTimeZone()) {
            // turn time into date time
            return datetime(ZonedDateTime.of(dateToAttach, timePart, temporal.getZoneOffset()));
        } else {
            // turn local time into local date time
            return localDateTime(LocalDateTime.of(dateToAttach, timePart));
        }
    }

    private static TemporalValue attachTimeZone(TemporalValue temporal, ZoneId zoneIdToAttach) {
        if (temporal.isSupported(ChronoField.MONTH_OF_YEAR)) {
            // turn local date time into date time
            return datetime(ZonedDateTime.of(temporal.getDatePart(), temporal.getLocalTimePart(), zoneIdToAttach));
        } else {
            // turn local time into time
            if (zoneIdToAttach instanceof ZoneOffset) {
                return time(OffsetTime.of(temporal.getLocalTimePart(), (ZoneOffset) zoneIdToAttach));
            } else {
                throw new IllegalStateException("Should only attach offsets to local times, not zone ids.");
            }
        }
    }

    @Override
    public final ValueRange range(TemporalField field) {
        return temporal().range(field);
    }

    @Override
    public final int get(TemporalField field) {
        int accessor;
        try {
            accessor = temporal().get(field);
        } catch (UnsupportedTemporalTypeException e) {
            String prettyVal = field instanceof Value v ? v.prettyPrint() : String.valueOf(field);
            throw UnsupportedTemporalUnitException.cannotProcess(prettyVal, e);
        }
        return accessor;
    }

    public final AnyValue get(String fieldName) {
        TemporalFields field = TemporalFields.fields.get(fieldName.toLowerCase(Locale.ROOT));
        if (field == TemporalFields.epochSeconds || field == TemporalFields.epochMillis) {
            T temp = temporal();
            if (temp instanceof ChronoZonedDateTime zdt) {
                if (field == TemporalFields.epochSeconds) {
                    return Values.longValue(zdt.toInstant().toEpochMilli() / 1000);
                } else {
                    return Values.longValue(zdt.toInstant().toEpochMilli());
                }
            } else {
                throw UnsupportedTemporalUnitException.epochNotSupported(fieldName, String.valueOf(temp));
            }
        }
        if (field == TemporalFields.timezone) {
            return Values.stringValue(getZoneId(this::getZoneOffset).toString());
        }
        if (field == TemporalFields.offset) {
            return Values.stringValue(getZoneOffset().toString());
        }
        if (field == TemporalFields.offsetMinutes) {
            return Values.intValue(getZoneOffset().getTotalSeconds() / 60);
        }
        if (field == TemporalFields.offsetSeconds) {
            return Values.intValue(getZoneOffset().getTotalSeconds());
        }
        if (field == null || field.field == null) {
            throw UnsupportedTemporalUnitException.noSuchField(fieldName, "temporal");
        }
        return Values.intValue(get(field.field));
    }

    @Override
    public <R> R query(TemporalQuery<R> query) {
        return temporal().query(query);
    }

    @Override
    public final boolean isSupported(TemporalField field) {
        return temporal().isSupported(field);
    }

    @Override
    public final long getLong(TemporalField field) {
        return temporal().getLong(field);
    }

    @Override
    public final boolean equals(boolean x) {
        return false;
    }

    @Override
    public final boolean equals(long x) {
        return false;
    }

    @Override
    public final boolean equals(double x) {
        return false;
    }

    @Override
    public final boolean equals(char x) {
        return false;
    }

    @Override
    public final boolean equals(String x) {
        return false;
    }

    @Override
    public String toString() {
        return prettyPrint();
    }

    static <VALUE> VALUE parse(Class<VALUE> type, Pattern pattern, Function<Matcher, VALUE> parser, CharSequence text) {
        Matcher matcher = pattern.matcher(text);
        VALUE result = matcher.matches() ? parser.apply(matcher) : null;
        if (result == null) {
            throw TemporalParseException.cannotParseText(valueName(type), text.toString());
        }
        return result;
    }

    static <VALUE> VALUE parse(Class<VALUE> type, Pattern pattern, Function<Matcher, VALUE> parser, TextValue text) {
        Matcher matcher = text.matcher(pattern);
        VALUE result = matcher != null && matcher.matches() ? parser.apply(matcher) : null;
        if (result == null) {
            throw TemporalParseException.cannotParseText(valueName(type), text.stringValue());
        }
        return result;
    }

    static <VALUE> VALUE parse(
            Class<VALUE> type,
            Pattern pattern,
            BiFunction<Matcher, Supplier<ZoneId>, VALUE> parser,
            CharSequence text,
            Supplier<ZoneId> defaultZone) {
        Matcher matcher = pattern.matcher(text);
        VALUE result = matcher.matches() ? parser.apply(matcher, defaultZone) : null;
        if (result == null) {
            throw TemporalParseException.cannotParseText(valueName(type), text.toString());
        }
        return result;
    }

    static <VALUE> VALUE parse(
            Class<VALUE> type,
            Pattern pattern,
            BiFunction<Matcher, Supplier<ZoneId>, VALUE> parser,
            TextValue text,
            Supplier<ZoneId> defaultZone) {
        Matcher matcher = text.matcher(pattern);
        VALUE result = matcher != null && matcher.matches() ? parser.apply(matcher, defaultZone) : null;
        if (result == null) {
            throw TemporalParseException.cannotParseText(valueName(type), text.stringValue());
        }
        return result;
    }

    private static <VALUE> String valueName(Class<VALUE> type) {
        String name = type.getSimpleName();
        return name.substring(0, name.length() - /*"Value" is*/ 5 /*characters*/);
    }

    public static TimeCSVHeaderInformation parseHeaderInformation(String text) {
        return parseHeaderInformation(Value.parseStringMap(text));
    }

    public static TimeCSVHeaderInformation parseHeaderInformation(Map<String, String> options) {
        TimeCSVHeaderInformation fields = new TimeCSVHeaderInformation();
        options.forEach(fields::assign);
        return fields;
    }

    abstract static class Builder<Result> implements StructureBuilder<AnyValue, Result> {
        private final Supplier<ZoneId> defaultZone;
        private DateTimeBuilder state;
        private final String valueType;
        protected AnyValue timezone;

        protected Map<TemporalFields, AnyValue> fields = new EnumMap<>(TemporalFields.class);

        Builder(Supplier<ZoneId> defaultZone, String valueType) {
            this.defaultZone = defaultZone;
            this.valueType = valueType;
        }

        @Override
        public final Result build() {
            if (state == null) {
                throw InvalidArgumentException.emptyBuilderState();
            }
            state.checkAssignments(this.supportsDate());
            return buildInternal();
        }

        <Temp extends Temporal> Temp assignAllFields(Temp temp) {
            Temp result = temp;
            // year and month are resolved together against the pre-existing day of month (see
            // assignYearAndMonthPreservingDay) whenever the day itself is not also being (re)assigned, so that
            // e.g. overriding the year of a 29 Feb date together with its month is validated against the final
            // combination instead of failing (or silently clamping) on a transient intermediate date.
            boolean dayIsAlsoAssigned = fields.containsKey(TemporalFields.day)
                    || fields.containsKey(TemporalFields.week)
                    || fields.containsKey(TemporalFields.ordinalDay)
                    || fields.containsKey(TemporalFields.dayOfQuarter)
                    || fields.containsKey(TemporalFields.dayOfWeek);
            boolean resolveYearAndMonthTogether = !dayIsAlsoAssigned
                    && (fields.containsKey(TemporalFields.year) || fields.containsKey(TemporalFields.month))
                    && result.isSupported(ChronoField.DAY_OF_MONTH);
            if (resolveYearAndMonthTogether) {
                result = assignYearAndMonthPreservingDay(result);
            }
            for (Map.Entry<TemporalFields, AnyValue> entry : fields.entrySet()) {
                TemporalFields f = entry.getKey();
                var tmpResult = result;
                if (resolveYearAndMonthTogether && (f == TemporalFields.year || f == TemporalFields.month)) {
                    // already applied together above
                } else if (f == TemporalFields.year && fields.containsKey(TemporalFields.week)) {
                    // Year can mean week-based year, if a week is specified.
                    result = assertValidArgument(f.toString(), () -> (Temp) tmpResult.with(
                            IsoFields.WEEK_BASED_YEAR,
                            safeCastAssignableIntegral(f.name(), entry.getValue(), f.defaultValue)));
                } else if (!f.isGroupSelector()
                        && f != TemporalFields.timezone
                        && f != TemporalFields.millisecond
                        && f != TemporalFields.microsecond
                        && f != TemporalFields.nanosecond) {
                    TemporalField temporalField = f.field;

                    result = assertValidArgument(f.toString(), () -> (Temp) tmpResult.with(
                            temporalField, safeCastAssignableIntegral(f.name(), entry.getValue(), f.defaultValue)));
                }
            }
            // Assign all sub-second parts in one step
            if (supportsTime()
                    && (fields.containsKey(TemporalFields.millisecond)
                            || fields.containsKey(TemporalFields.microsecond)
                            || fields.containsKey(TemporalFields.nanosecond))) {
                result = (Temp) result.with(
                        TemporalFields.nanosecond.field,
                        validNano(
                                fields.get(TemporalFields.millisecond),
                                fields.get(TemporalFields.microsecond),
                                fields.get(TemporalFields.nanosecond)));
            }
            return result;
        }

        /**
         * {@link java.time.LocalDate#with(TemporalField, long)} resolves an out-of-range day-of-month by
         * clamping it to the last valid day of the month for {@link ChronoField#YEAR} and
         * {@link ChronoField#MONTH_OF_YEAR} (e.g. 1984-02-29 with year 1983 silently becomes 1983-02-28), instead
         * of throwing like direct construction via {@link java.time.LocalDate#of(int, int, int)} does. Applying
         * year and month one at a time, as {@link #assignAllFields} otherwise does, would therefore either throw
         * on a transient invalid date that the other field goes on to fix (e.g. year 1983 with month 3, which
         * only clamps because month hasn't been applied yet) or silently accept a date that only looks valid
         * because of that same clamping. Instead, resolve the final year, month, and pre-existing day together
         * in one step, exactly like direct construction, and transplant the result via
         * {@link ChronoField#EPOCH_DAY}, which every date-based {@link Temporal} here supports.
         */
        private <Temp extends Temporal> Temp assignYearAndMonthPreservingDay(Temp result) {
            boolean yearOverridden = fields.containsKey(TemporalFields.year);
            boolean monthOverridden = fields.containsKey(TemporalFields.month);
            long year = yearOverridden
                    ? safeCastAssignableIntegral(
                            TemporalFields.year.name(),
                            fields.get(TemporalFields.year),
                            TemporalFields.year.defaultValue)
                    : result.getLong(ChronoField.YEAR);
            long month = monthOverridden
                    ? safeCastAssignableIntegral(
                            TemporalFields.month.name(),
                            fields.get(TemporalFields.month),
                            TemporalFields.month.defaultValue)
                    : result.getLong(ChronoField.MONTH_OF_YEAR);
            long day = result.getLong(ChronoField.DAY_OF_MONTH);
            // Check year/month individually first, so an out-of-range value assigned to just one of them is
            // blamed on that field rather than on the combination check below.
            if (yearOverridden) {
                checkValidValue(TemporalFields.year.toString(), ChronoField.YEAR, year);
            }
            if (monthOverridden) {
                checkValidValue(TemporalFields.month.toString(), ChronoField.MONTH_OF_YEAR, month);
            }
            String combinationArgument = (yearOverridden ? TemporalFields.year : TemporalFields.month).toString();
            return assertValidArgument(combinationArgument, () -> (Temp) result.with(
                    ChronoField.EPOCH_DAY,
                    LocalDate.of((int) year, (int) month, (int) day).toEpochDay()));
        }

        private static void checkValidValue(String argument, ChronoField field, long value) {
            try {
                field.checkValidValue(value);
            } catch (DateTimeException e) {
                throw InvalidArgumentException.cannotProcessTemporal(argument, e);
            }
        }

        @Override
        public final StructureBuilder<AnyValue, Result> add(String fieldName, AnyValue value) {
            TemporalFields field = TemporalFields.fields.get(fieldName.toLowerCase(Locale.ROOT));
            if (field == null) {
                throw InvalidArgumentException.noSuchTemporalField(fieldName);
            }
            // Change state
            field.assign(this, value, valueType);

            // Set field for this builder
            fields.put(field, value);
            return this;
        }

        @SuppressWarnings("BooleanMethodIsAlwaysInverted")
        private boolean supports(TemporalField field) {
            if (field.isDateBased()) {
                return supportsDate();
            }
            if (field.isTimeBased()) {
                return supportsTime();
            }
            throw new IllegalStateException("Fields should be either date based or time based");
        }

        protected abstract boolean supportsDate();

        protected abstract boolean supportsTime();

        protected abstract boolean supportsTimeZone();

        protected abstract boolean supportsEpoch();

        protected ZoneId timezone(AnyValue timezone) {
            return timezone == null ? defaultZone.get() : timezoneOf(timezone);
        }

        // Construction

        protected abstract Result buildInternal();

        // Timezone utilities

        protected final ZoneId optionalTimezone() {
            return timezone == null ? null : timezone();
        }

        protected final ZoneId timezone() {
            return timezone(timezone);
        }
    }

    /**
     * All fields that can be assigned to or read from temporals.
     * Make sure that writable fields are defined in "decreasing" order between year and nanosecond.
     */
    public enum TemporalFields {
        year(ChronoField.YEAR, 0),
        quarter(IsoFields.QUARTER_OF_YEAR, 1),
        month(ChronoField.MONTH_OF_YEAR, 1),
        week(IsoFields.WEEK_OF_WEEK_BASED_YEAR, 1),
        ordinalDay(ChronoField.DAY_OF_YEAR, 1),
        dayOfQuarter(IsoFields.DAY_OF_QUARTER, 1),
        dayOfWeek(ChronoField.DAY_OF_WEEK, 1),
        day(ChronoField.DAY_OF_MONTH, 1),
        hour(ChronoField.HOUR_OF_DAY, 0),
        minute(ChronoField.MINUTE_OF_HOUR, 0),
        second(ChronoField.SECOND_OF_MINUTE, 0),
        millisecond(ChronoField.MILLI_OF_SECOND, 0),
        microsecond(ChronoField.MICRO_OF_SECOND, 0),
        nanosecond(ChronoField.NANO_OF_SECOND, 0),
        // Read only accessors (not assignable)
        weekYear(IsoFields.WEEK_BASED_YEAR, 0) // <pre>
        { // </pre>

            @Override
            void assign(Builder<?> builder, AnyValue value, String valueType) {
                throw UnsupportedTemporalUnitException.notSupported(name(), valueType);
            }
        },
        offset // <pre>
        { // </pre>

            @Override
            void assign(Builder<?> builder, AnyValue value, String valueType) {
                throw UnsupportedTemporalUnitException.notSupported(name(), valueType);
            }
        },
        offsetMinutes // <pre>
        { // </pre>

            @Override
            void assign(Builder<?> builder, AnyValue value, String valueType) {
                throw UnsupportedTemporalUnitException.notSupported(name(), valueType);
            }
        },
        offsetSeconds // <pre>
        { // </pre>

            @Override
            void assign(Builder<?> builder, AnyValue value, String valueType) {
                throw UnsupportedTemporalUnitException.notSupported(name(), valueType);
            }
        },
        // time zone
        timezone // <pre>
        { // </pre>

            @Override
            void assign(Builder<?> builder, AnyValue value, String valueType) {
                if (!builder.supportsTimeZone()) {
                    throw UnsupportedTemporalUnitException.cannotAssignTimezone(name(), valueType);
                }
                if (builder.timezone != null) {
                    throw InvalidArgumentException.assignTimezoneTwice(builder.timezone.prettyPrint());
                }
                builder.timezone = value;
            }
        },
        // group selectors
        date // <pre>
        { // </pre>

            @Override
            void assign(Builder<?> builder, AnyValue value, String valueType) {
                if (!builder.supportsDate()) {
                    throw UnsupportedTemporalUnitException.notSupported(name(), valueType);
                }
                if (builder.state == null) {
                    builder.state = new DateTimeBuilder();
                }
                builder.state = builder.state.assign(this, value);
            }

            @Override
            boolean isGroupSelector() {
                return true;
            }
        },
        time // <pre>
        { // </pre>

            @Override
            void assign(Builder<?> builder, AnyValue value, String valueType) {
                if (!builder.supportsTime()) {
                    throw UnsupportedTemporalUnitException.notSupported(name(), valueType);
                }
                if (builder.state == null) {
                    builder.state = new DateTimeBuilder();
                }
                builder.state = builder.state.assign(this, value);
            }

            @Override
            boolean isGroupSelector() {
                return true;
            }
        },
        datetime // <pre>
        { // </pre>

            @Override
            void assign(Builder<?> builder, AnyValue value, String valueType) {
                if (!builder.supportsDate() || !builder.supportsTime()) {
                    throw UnsupportedTemporalUnitException.notSupported(name(), valueType);
                }
                if (builder.state == null) {
                    builder.state = new DateTimeBuilder();
                }
                builder.state = builder.state.assign(this, value);
            }

            @Override
            boolean isGroupSelector() {
                return true;
            }
        },
        epochSeconds // <pre>
        { // <pre>

            @Override
            void assign(Builder<?> builder, AnyValue value, String valueType) {
                if (!builder.supportsEpoch()) {
                    throw UnsupportedTemporalUnitException.notSupported(name(), valueType);
                }
                if (builder.state == null) {
                    builder.state = new DateTimeBuilder();
                }
                builder.state = builder.state.assign(this, value);
            }

            @Override
            boolean isGroupSelector() {
                return true;
            }
        },
        epochMillis // <pre>
        { // <pre>

            @Override
            void assign(Builder<?> builder, AnyValue value, String valueType) {
                if (!builder.supportsEpoch()) {
                    throw UnsupportedTemporalUnitException.notSupported(name(), valueType);
                }
                if (builder.state == null) {
                    builder.state = new DateTimeBuilder();
                }
                builder.state = builder.state.assign(this, value);
            }

            @Override
            boolean isGroupSelector() {
                return true;
            }
        };
        private static final Map<String, TemporalFields> fields = new HashMap<>();

        static {
            for (TemporalFields field : values()) {
                fields.put(field.name().toLowerCase(Locale.ROOT), field);
            }
            // aliases
            fields.put("weekday", dayOfWeek);
            fields.put("quarterday", dayOfQuarter);
        }

        final TemporalField field;
        final int defaultValue;

        TemporalFields(TemporalField field, int defaultValue) {
            this.field = field;
            this.defaultValue = defaultValue;
        }

        TemporalFields() {
            this.field = null;
            this.defaultValue = -1;
        }

        boolean isGroupSelector() {
            return false;
        }

        void assign(Builder<?> builder, AnyValue value, String valueType) {
            assert field != null : "method should have been overridden";
            if (!builder.supports(field)) {
                throw UnsupportedTemporalUnitException.notSupported(name(), valueType);
            }
            if (builder.state == null) {
                builder.state = new DateTimeBuilder();
            }
            builder.state = builder.state.assign(this, value);
        }

        public static Set<String> allFields() {
            return fields.keySet();
        }
    }

    private static class DateTimeBuilder {
        protected DateBuilder date;
        protected ConstructTime time;

        DateTimeBuilder() {}

        DateTimeBuilder(DateBuilder date, ConstructTime time) {
            this.date = date;
            this.time = time;
        }

        void checkAssignments(boolean requiresDate) {
            if (date != null) {
                date.checkAssignments();
            }
            if (time != null) {
                if (requiresDate) {
                    if (date != null) {
                        date.assertFullyAssigned();
                    } else {
                        throw InvalidArgumentException.mustSpecifyField(TemporalFields.year.name());
                    }
                }
                time.checkAssignments();
            }
        }

        DateTimeBuilder assign(TemporalFields field, AnyValue value) {
            if (field == TemporalFields.datetime
                    || field == TemporalFields.epochSeconds
                    || field == TemporalFields.epochMillis) {
                return new SelectDateTimeDTBuilder(date, time).assign(field, value);
            } else if (field == TemporalFields.time || field == TemporalFields.date) {
                return new SelectDateOrTimeDTBuilder(date, time).assign(field, value);
            } else {
                return assignToSubBuilders(field, value);
            }
        }

        DateTimeBuilder assignToSubBuilders(TemporalFields field, AnyValue value) {
            if (field == TemporalFields.date || field.field != null && field.field.isDateBased()) {
                if (date == null) {
                    date = new ConstructDate();
                }
                date = date.assign(field, value);
            } else if (field == TemporalFields.time || field.field != null && field.field.isTimeBased()) {
                if (time == null) {
                    time = new ConstructTime();
                }
                time.assign(field, value);
            } else {
                throw new IllegalStateException(
                        "This method should not be used for any fields the DateBuilder or TimeBuilder can't handle");
            }
            return this;
        }
    }

    private static class SelectDateTimeDTBuilder extends DateTimeBuilder {
        private AnyValue datetime;
        private AnyValue epochSeconds;
        private AnyValue epochMillis;

        SelectDateTimeDTBuilder(DateBuilder date, ConstructTime time) {
            super(date, time);
        }

        @Override
        void checkAssignments(boolean requiresDate) {
            // Nothing to do
        }

        @Override
        DateTimeBuilder assign(TemporalFields field, AnyValue value) {
            if (field == TemporalFields.date || field == TemporalFields.time) {
                throw InvalidArgumentException.temporalSelectionConflict(
                        field.name(), "datetime or epochSeconds or epochMillis");
            } else if (field == TemporalFields.datetime) {
                if (epochSeconds != null) {
                    throw InvalidArgumentException.temporalSelectionConflict(field.name(), "epochSeconds");
                } else if (epochMillis != null) {
                    throw InvalidArgumentException.temporalSelectionConflict(field.name(), "epochMillis");
                }
                datetime = assignment(TemporalFields.datetime, datetime, value);
            } else if (field == TemporalFields.epochSeconds) {
                if (epochMillis != null) {
                    throw InvalidArgumentException.temporalSelectionConflict(field.name(), "epochMillis");
                } else if (datetime != null) {
                    throw InvalidArgumentException.temporalSelectionConflict(field.name(), "datetime");
                }
                epochSeconds = assignment(TemporalFields.epochSeconds, epochSeconds, value);
            } else if (field == TemporalFields.epochMillis) {
                if (epochSeconds != null) {
                    throw InvalidArgumentException.temporalSelectionConflict(field.name(), "epochSeconds");
                } else if (datetime != null) {
                    throw InvalidArgumentException.temporalSelectionConflict(field.name(), "datetime");
                }
                epochMillis = assignment(TemporalFields.epochMillis, epochMillis, value);
            } else {
                return assignToSubBuilders(field, value);
            }
            return this;
        }
    }

    private static class SelectDateOrTimeDTBuilder extends DateTimeBuilder {
        SelectDateOrTimeDTBuilder(DateBuilder date, ConstructTime time) {
            super(date, time);
        }

        @Override
        DateTimeBuilder assign(TemporalFields field, AnyValue value) {
            if (field == TemporalFields.datetime
                    || field == TemporalFields.epochSeconds
                    || field == TemporalFields.epochMillis) {
                throw InvalidArgumentException.temporalSelectionConflict(field.name(), "date or time");
            } else {
                return assignToSubBuilders(field, value);
            }
        }
    }

    private abstract static class DateBuilder {
        abstract DateBuilder assign(TemporalFields field, AnyValue value);

        abstract void checkAssignments();

        abstract void assertFullyAssigned();
    }

    private static final class ConstructTime {
        private AnyValue hour;
        private AnyValue minute;
        private AnyValue second;
        private AnyValue millisecond;
        private AnyValue microsecond;
        private AnyValue nanosecond;
        private AnyValue time;

        ConstructTime() {}

        void assign(TemporalFields field, AnyValue value) {
            switch (field) {
                case hour:
                    hour = assignment(field, hour, value);
                    break;
                case minute:
                    minute = assignment(field, minute, value);
                    break;
                case second:
                    second = assignment(field, second, value);
                    break;
                case millisecond:
                    millisecond = assignment(field, millisecond, value);
                    break;
                case microsecond:
                    microsecond = assignment(field, microsecond, value);
                    break;
                case nanosecond:
                    nanosecond = assignment(field, nanosecond, value);
                    break;
                case time:
                case datetime:
                    time = assignment(field, time, value);
                    break;
                default:
                    throw new IllegalStateException("Not a time field: " + field);
            }
        }

        void checkAssignments() {
            if (time == null) {
                assertDefinedInOrder(
                        Pair.of(hour, "hour"),
                        Pair.of(minute, "minute"),
                        Pair.of(second, "second"),
                        Pair.of(oneOf(millisecond, microsecond, nanosecond), "subsecond"));
            }
        }
    }

    private static class ConstructDate extends DateBuilder {
        AnyValue year;
        AnyValue date;

        @Override
        ConstructDate assign(TemporalFields field, AnyValue value) {
            switch (field) {
                case year:
                    year = assignment(field, year, value);
                    return this;
                case quarter:
                case dayOfQuarter:
                    return new QuarterDate(year, date).assign(field, value);
                case month:
                case day:
                    return new CalendarDate(year, date).assign(field, value);
                case week:
                case dayOfWeek:
                    return new WeekDate(year, date).assign(field, value);
                case ordinalDay:
                    return new OrdinalDate(year, date).assign(field, value);
                case date:
                case datetime:
                    date = assignment(field, date, value);
                    return this;
                default:
                    throw new IllegalStateException("Not a date field: " + field);
            }
        }

        @Override
        void checkAssignments() {
            // Nothing to do
        }

        @Override
        void assertFullyAssigned() {
            if (date == null) {
                throw InvalidArgumentException.mustSpecifyField(TemporalFields.month.name());
            }
        }
    }

    private static final class CalendarDate extends ConstructDate {
        private AnyValue month;
        private AnyValue day;

        CalendarDate(AnyValue year, AnyValue date) {
            this.year = year;
            this.date = date;
        }

        @Override
        ConstructDate assign(TemporalFields field, AnyValue value) {
            switch (field) {
                case year:
                    year = assignment(field, year, value);
                    return this;
                case month:
                    month = assignment(field, month, value);
                    return this;
                case day:
                    day = assignment(field, day, value);
                    return this;
                case date:
                case datetime:
                    date = assignment(field, date, value);
                    return this;
                default:
                    throw UnsupportedTemporalUnitException.cannotAssignToCalendarDate(String.valueOf(field));
            }
        }

        @Override
        void checkAssignments() {
            if (date == null) {
                assertDefinedInOrder(Pair.of(year, "year"), Pair.of(month, "month"), Pair.of(day, "day"));
            }
        }

        @Override
        void assertFullyAssigned() {
            if (date == null) {
                assertAllDefined(Pair.of(year, "year"), Pair.of(month, "month"), Pair.of(day, "day"));
            }
        }
    }

    private static final class WeekDate extends ConstructDate {
        private AnyValue week;
        private AnyValue dayOfWeek;

        WeekDate(AnyValue year, AnyValue date) {
            this.year = year;
            this.date = date;
        }

        @Override
        ConstructDate assign(TemporalFields field, AnyValue value) {
            switch (field) {
                case year:
                    year = assignment(field, year, value);
                    return this;
                case week:
                    week = assignment(field, week, value);
                    return this;
                case dayOfWeek:
                    dayOfWeek = assignment(field, dayOfWeek, value);
                    return this;
                case date:
                case datetime:
                    date = assignment(field, date, value);
                    return this;
                default:
                    throw UnsupportedTemporalUnitException.cannotAssignToWeekDate(String.valueOf(field));
            }
        }

        @Override
        void checkAssignments() {
            if (date == null) {
                assertDefinedInOrder(Pair.of(year, "year"), Pair.of(week, "week"), Pair.of(dayOfWeek, "dayOfWeek"));
            }
        }

        @Override
        void assertFullyAssigned() {
            if (date == null) {
                assertAllDefined(Pair.of(year, "year"), Pair.of(week, "week"), Pair.of(dayOfWeek, "dayOfWeek"));
            }
        }
    }

    private static final class QuarterDate extends ConstructDate {
        private AnyValue quarter;
        private AnyValue dayOfQuarter;

        QuarterDate(AnyValue year, AnyValue date) {
            this.year = year;
            this.date = date;
        }

        @Override
        ConstructDate assign(TemporalFields field, AnyValue value) {
            switch (field) {
                case year:
                    year = assignment(field, year, value);
                    return this;
                case quarter:
                    quarter = assignment(field, quarter, value);
                    return this;
                case dayOfQuarter:
                    dayOfQuarter = assignment(field, dayOfQuarter, value);
                    return this;
                case date:
                case datetime:
                    date = assignment(field, date, value);
                    return this;
                default:
                    throw UnsupportedTemporalUnitException.cannotAssignToQuarterDate(String.valueOf(field));
            }
        }

        @Override
        void checkAssignments() {
            if (date == null) {
                assertDefinedInOrder(
                        Pair.of(year, "year"), Pair.of(quarter, "quarter"), Pair.of(dayOfQuarter, "dayOfQuarter"));
            }
        }

        @Override
        void assertFullyAssigned() {
            if (date == null) {
                assertAllDefined(
                        Pair.of(year, "year"), Pair.of(quarter, "quarter"), Pair.of(dayOfQuarter, "dayOfQuarter"));
            }
        }
    }

    private static final class OrdinalDate extends ConstructDate {
        private AnyValue ordinalDay;

        OrdinalDate(AnyValue year, AnyValue date) {
            this.year = year;
            this.date = date;
        }

        @Override
        ConstructDate assign(TemporalFields field, AnyValue value) {
            switch (field) {
                case year:
                    year = assignment(field, year, value);
                    return this;
                case ordinalDay:
                    ordinalDay = assignment(field, ordinalDay, value);
                    return this;
                case date:
                case datetime:
                    date = assignment(field, date, value);
                    return this;
                default:
                    throw UnsupportedTemporalUnitException.cannotAssignToOrdinalDate(String.valueOf(field));
            }
        }

        @Override
        void assertFullyAssigned() {
            if (date == null) {
                assertAllDefined(Pair.of(year, "year"), Pair.of(ordinalDay, "ordinalDay"));
            }
        }
    }

    private static AnyValue assignment(TemporalFields field, AnyValue oldValue, AnyValue newValue) {
        if (oldValue != null) {
            String prettyVal = newValue instanceof Value v ? v.prettyPrint() : String.valueOf(newValue);
            throw InvalidArgumentException.cannotReassign(prettyVal, String.valueOf(field));
        }
        return newValue;
    }

    @SafeVarargs
    static void assertDefinedInOrder(Pair<org.neo4j.values.AnyValue, String>... values) {
        if (values[0].first() == null) {
            throw InvalidArgumentException.mustSpecifyField(values[0].other());
        }

        String firstNotAssigned = null;

        for (Pair<org.neo4j.values.AnyValue, String> value : values) {
            if (value.first() == null) {
                if (firstNotAssigned == null) {
                    firstNotAssigned = value.other();
                }
            } else if (firstNotAssigned != null) {
                throw InvalidArgumentException.cannotSpecifyWithout(value.other(), firstNotAssigned);
            }
        }
    }

    @SafeVarargs
    static void assertAllDefined(Pair<org.neo4j.values.AnyValue, String>... values) {
        for (Pair<org.neo4j.values.AnyValue, String> value : values) {
            if (value.first() == null) {
                throw InvalidArgumentException.mustSpecifyField(value.other());
            }
        }
    }

    static org.neo4j.values.AnyValue oneOf(
            org.neo4j.values.AnyValue a, org.neo4j.values.AnyValue b, org.neo4j.values.AnyValue c) {
        return a != null ? a : b != null ? b : c;
    }

    static ZoneId timezoneOf(AnyValue timezone) {
        if (timezone instanceof TextValue) {
            return parseZoneName(((TextValue) timezone).stringValue());
        }
        throw UnsupportedTemporalUnitException.cannotAssignTemporalField(
                TemporalFields.timezone.name(), ValueTypeNames.nameOfType(timezone), null);
    }

    /**
     * Casts an assignable temporal field value to an integral, turning the type mismatch reported by
     * {@link IntegralValue#safeCastIntegral} into a proper (non-internal) error.
     */
    static long safeCastAssignableIntegral(String field, AnyValue value, long defaultValue) {
        try {
            return safeCastIntegral(field, value, defaultValue);
        } catch (IllegalArgumentException e) {
            throw UnsupportedTemporalUnitException.cannotAssignTemporalField(
                    field, ValueTypeNames.nameOfType(value), e);
        }
    }

    private static int validNano(AnyValue millisecond, AnyValue microsecond, AnyValue nanosecond) {
        long ms = safeCastAssignableIntegral("millisecond", millisecond, TemporalFields.millisecond.defaultValue);
        long us = safeCastAssignableIntegral("microsecond", microsecond, TemporalFields.microsecond.defaultValue);
        long ns = safeCastAssignableIntegral("nanosecond", nanosecond, TemporalFields.nanosecond.defaultValue);
        final long milliLimit = 1000L;
        if (ms < 0 || ms >= milliLimit) {
            throw InvalidArgumentException.invalidMillisecondValue(milliLimit - 1, ms);
        }
        final long microLimit = (millisecond != null ? 1000L : 1000_000L);
        if (us < 0 || us >= microLimit) {
            throw InvalidArgumentException.invalidMicrosecondValue(microLimit - 1, us);
        }
        final long nanoLimit = (microsecond != null ? 1000L : millisecond != null ? 1000_000L : 1000_000_000L);
        if (ns < 0 || ns >= nanoLimit) {
            throw InvalidArgumentException.invalidNanosecondValue(nanoLimit - 1, ns);
        }
        return (int) (ms * 1000_000 + us * 1000 + ns);
    }

    static <TEMP extends Temporal, VALUE> VALUE updateFieldMapWithConflictingSubseconds(
            MapValue fields, TemporalUnit unit, TEMP temporal, BiFunction<MapValue, TEMP, VALUE> mapFunction) {
        boolean conflictingMilliSeconds =
                unit == ChronoUnit.MILLIS && (fields.containsKey("microsecond") || fields.containsKey("nanosecond"));
        boolean conflictingMicroSeconds = unit == ChronoUnit.MICROS && fields.containsKey("nanosecond");

        if (conflictingMilliSeconds) {
            AnyValue millis = Values.intValue(temporal.get(ChronoField.MILLI_OF_SECOND));
            AnyValue micros = fields.get("microsecond");
            AnyValue nanos = fields.get("nanosecond");

            int newNanos = validNano(millis, micros, nanos);
            TEMP newTemporal = (TEMP) temporal.with(ChronoField.NANO_OF_SECOND, newNanos);
            MapValue filtered = fields.filter((k, ignore) -> !k.equals("microsecond") && !k.equals("nanosecond"));
            return mapFunction.apply(filtered, newTemporal);
        } else if (conflictingMicroSeconds) {
            AnyValue micros = Values.intValue(temporal.get(ChronoField.MICRO_OF_SECOND));
            AnyValue nanos = fields.get("nanosecond");
            int newNanos = validNano(null, micros, nanos);
            TEMP newTemporal = (TEMP) temporal.with(ChronoField.NANO_OF_SECOND, newNanos);
            MapValue filtered = fields.filter((k, ignore) -> !k.equals("nanosecond"));

            return mapFunction.apply(filtered, newTemporal);
        } else {
            return mapFunction.apply(fields, temporal);
        }
    }

    static <TEMP extends Temporal> TEMP assertValidArgument(String argument, Supplier<TEMP> func) {
        try {
            return func.get();
        } catch (DateTimeException e) {
            throw InvalidArgumentException.cannotProcessTemporal(argument, e);
        }
    }

    static <TEMP extends Temporal> TEMP assertValidUnit(TemporalUnit unit, Supplier<TEMP> func) {
        try {
            return func.get();
        } catch (DateTimeException e) {
            String prettyVal = unit instanceof Value v ? v.prettyPrint() : String.valueOf(unit);
            throw UnsupportedTemporalUnitException.cannotProcess(prettyVal, e);
        }
    }

    static <OFFSET extends ZoneId> OFFSET assertValidZone(Supplier<OFFSET> func) {
        try {
            return func.get();
        } catch (DateTimeException e) {
            throw InvalidArgumentException.cannotProcessTemporal("timezone", e);
        }
    }

    static <TEMP extends Temporal> TEMP assertParsable(String input, Supplier<TEMP> func) {
        try {
            return func.get();
        } catch (DateTimeException e) {
            throw TemporalParseException.cannotProcessDateTime(input, e);
        }
    }

    static String assertPrintable(String input, Supplier<String> func) {
        try {
            return func.get();
        } catch (DateTimeException e) {
            throw TemporalParseException.cannotProcessDateTime(input, e);
        }
    }

    static <TEMP extends Temporal> TEMP assertValidArithmetic(Supplier<TEMP> func, String value, String operation) {
        try {
            return func.get();
        } catch (DateTimeException | ArithmeticException e) {
            throw org.neo4j.exceptions.ArithmeticException.wrappedArithmeticException(value, operation, e);
        }
    }

    static Pair<LocalDate, LocalTime> getTruncatedDateAndTime(
            TemporalUnit unit, TemporalValue input, String type, String prettifiedType) {
        if (unit.isTimeBased() && !(input instanceof DateTimeValue || input instanceof LocalDateTimeValue)) {
            throw UnsupportedTemporalUnitException.cannotTruncateWithTimeBasedUnit(
                    String.valueOf(input), type, prettifiedType);
        }
        LocalDate localDate = input.getDatePart();
        LocalTime localTime = input.hasTime() ? input.getLocalTimePart() : LocalTimeValue.DEFAULT_LOCAL_TIME;

        LocalTime truncatedTime;
        LocalDate truncatedDate;
        if (unit.isDateBased()) {
            truncatedDate = DateValue.truncateTo(localDate, unit);
            truncatedTime = LocalTimeValue.DEFAULT_LOCAL_TIME;
        } else {
            truncatedDate = localDate;
            truncatedTime = localTime.truncatedTo(unit);
        }
        return Pair.of(truncatedDate, truncatedTime);
    }

    static class TimeCSVHeaderInformation implements CSVHeaderInformation {
        String timezone;

        @Override
        public void assign(String key, Object valueObj) {
            if (!(valueObj instanceof String value)) {
                String prettyVal = valueObj instanceof Value v ? v.prettyPrint() : String.valueOf(valueObj);
                throw InvalidArgumentException.cannotAssignNonStringTimezone(String.valueOf(valueObj), key, prettyVal);
            }
            if ("timezone".equalsIgnoreCase(key)) {
                if (timezone == null) {
                    timezone = value;
                } else {
                    throw InvalidArgumentException.setTimeZoneTwice(value);
                }
            } else {
                throw InvalidArgumentException.unsupportedHeader(key, value);
            }
        }

        Supplier<ZoneId> zoneSupplier(Supplier<ZoneId> defaultSupplier) {
            if (timezone != null) {
                ZoneId tz = DateTimeValue.parseZoneName(timezone);
                // Override defaultZone
                return () -> tz;
            }
            return defaultSupplier;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (o == null || getClass() != o.getClass()) {
                return false;
            }
            TimeCSVHeaderInformation that = (TimeCSVHeaderInformation) o;
            return Objects.equals(timezone, that.timezone);
        }

        @Override
        public int hashCode() {
            return Objects.hash(timezone);
        }
    }
}
