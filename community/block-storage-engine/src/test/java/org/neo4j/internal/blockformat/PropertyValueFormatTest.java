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
package org.neo4j.internal.blockformat;

import static java.time.temporal.ChronoUnit.DAYS;
import static java.time.temporal.ChronoUnit.MONTHS;
import static java.time.temporal.ChronoUnit.NANOS;
import static java.time.temporal.ChronoUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.InstanceOfAssertFactories.LONG_ARRAY;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyByte;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.neo4j.internal.blockformat.PropertyCodec.NUM_LONG_BYTES_8;
import static org.neo4j.internal.blockformat.PropertyCodec.STRING_LENGTH_4;
import static org.neo4j.internal.helpers.TimeUtil.zoneOffsetOfTotalSeconds;
import static org.neo4j.io.IOUtils.uncheckedConsumer;
import static org.neo4j.values.storable.CoordinateReferenceSystem.CARTESIAN_3D;
import static org.neo4j.values.storable.VectorValue.MAX_VECTOR_DIMENSIONS;
import static org.neo4j.values.utils.TemporalUtil.AVG_SECONDS_PER_MONTH;
import static org.neo4j.values.utils.TemporalUtil.NANOS_PER_SECOND;
import static org.neo4j.values.utils.TemporalUtil.SECONDS_PER_DAY;

import java.io.IOException;
import java.lang.reflect.Array;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.Arrays;
import java.util.stream.DoubleStream;
import java.util.stream.IntStream;
import java.util.stream.LongStream;
import java.util.stream.Stream;
import org.apache.commons.lang3.mutable.MutableObject;
import org.assertj.core.api.InstanceOfAssertFactories;
import org.assertj.core.api.InstanceOfAssertFactory;
import org.assertj.core.api.ObjectArrayAssert;
import org.assertj.core.api.ObjectAssert;
import org.eclipse.collections.api.block.function.primitive.ByteToByteFunction;
import org.junit.jupiter.api.Named;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.neo4j.common.EntityType;
import org.neo4j.internal.blockformat.PropertyValueFormat.BigPropertyReadPointerValue;
import org.neo4j.internal.blockformat.PropertyValueFormat.PointerValue;
import org.neo4j.internal.blockformat.PropertyValueFormat.ReadPointerValue;
import org.neo4j.internal.blockformat.PropertyValueFormat.VectorPointerArrayReadValue;
import org.neo4j.internal.blockformat.PropertyValueFormat.WritePointerValue;
import org.neo4j.internal.blockformat.VectorValueReaders.VectorValueReader;
import org.neo4j.internal.codec.ShortStringCodec;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.memory.EmptyMemoryTracker;
import org.neo4j.test.RandomSupport;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.RandomSupportExtension;
import org.neo4j.values.storable.AbstractFloat16Vector;
import org.neo4j.values.storable.BFloat16Vector;
import org.neo4j.values.storable.BooleanValue;
import org.neo4j.values.storable.CoordinateReferenceSystem;
import org.neo4j.values.storable.DateTimeValue;
import org.neo4j.values.storable.DateValue;
import org.neo4j.values.storable.DurationValue;
import org.neo4j.values.storable.Float16Format;
import org.neo4j.values.storable.Float16Vector;
import org.neo4j.values.storable.Float32Vector;
import org.neo4j.values.storable.Float64Vector;
import org.neo4j.values.storable.Int16Vector;
import org.neo4j.values.storable.Int32Vector;
import org.neo4j.values.storable.Int64Vector;
import org.neo4j.values.storable.Int8Vector;
import org.neo4j.values.storable.LocalDateTimeValue;
import org.neo4j.values.storable.LocalTimeValue;
import org.neo4j.values.storable.NoValue;
import org.neo4j.values.storable.PointValue;
import org.neo4j.values.storable.TextValue;
import org.neo4j.values.storable.TimeValue;
import org.neo4j.values.storable.Value;
import org.neo4j.values.storable.ValueType;
import org.neo4j.values.storable.ValueWriter;
import org.neo4j.values.storable.Values;
import org.neo4j.values.storable.VectorArray;

@RandomSupportExtension
class PropertyValueFormatTest extends PropertyValueFormatTestBase {
    // assertion helper constants
    private static final InstanceOfAssertFactory<String[], ObjectArrayAssert<String>> STRING_ARRAY =
            InstanceOfAssertFactories.array(String[].class);
    private static final InstanceOfAssertFactory<ZonedDateTime[], ObjectArrayAssert<ZonedDateTime>>
            ZONED_DATE_TIME_ARRAY = InstanceOfAssertFactories.array(ZonedDateTime[].class);
    private static final InstanceOfAssertFactory<ReadPointerValue, ObjectAssert<ReadPointerValue>> READ_POINTER =
            InstanceOfAssertFactories.type(ReadPointerValue.class);

    @Inject
    protected RandomSupport random;

    void setupWithoutValue() {
        // should be more than enough data for such tests
        setupWithSize(PageCache.PAGE_SIZE);
    }

    void assertInline() {
        assertThat(writeBuffer.capacity()).isLessThanOrEqualTo(Properties.MAX_INLINED_VALUE_SIZE);
    }

    @ParameterizedTest
    @MethodSource
    void shouldWriteAndReadShorts(short s) {
        Value v = Values.shortValue(s);
        setupForValue(v);
        v.writeTo(propertyValueFormat);
        assertThat(readValue()).isEqualTo(v);
    }

    private static Stream<Short> shouldWriteAndReadShorts() {
        return Stream.of(new Short[] {0, 1, 56, 212, 541, 10022, 31000, -1, -56, -212, -541, -10022, -31000});
    }

    @ParameterizedTest
    @MethodSource
    void shouldWriteAndReadIntegers(int i) {
        Value v = Values.intValue(i);
        setupForValue(v);
        v.writeTo(propertyValueFormat);
        assertThat(readValue()).isEqualTo(v);
    }

    private static IntStream shouldWriteAndReadIntegers() {
        return IntStream.of(
                // Positives
                0,
                1,
                56,
                212,
                541,
                Short.MAX_VALUE,
                (int) Short.MAX_VALUE + 1,
                Integer.MAX_VALUE,
                10022,
                321_123,
                4_323_425,
                9_000_000,
                312_314_512,
                2_073_432_112,
                // Negatives
                -0,
                -16_022_681,
                -4_123_001,
                -5,
                Short.MIN_VALUE,
                -150,
                -6_452,
                -31_223,
                -87_667,
                Integer.MIN_VALUE);
    }

    @ParameterizedTest
    @MethodSource
    void shouldWriteAndReadLongs(long l) {
        Value v = Values.longValue(l);
        setupForValue(v);
        v.writeTo(propertyValueFormat);
        assertThat(readValue()).isEqualTo(v);
    }

    private static LongStream shouldWriteAndReadLongs() {
        return LongStream.of(
                0L,
                10L,
                -1_000L,
                7_123_456L,
                10_000_000_000L,
                (1L << 39) - 1,
                -(1L << 39),
                (1L << 47) - 1,
                -(1L << 47),
                300_123_456_789L,
                123_456_789_012_345L,
                -300_123_456_789L,
                -123_456_789_012_345L,
                -100_000_000_000_000L,
                1_000_000_000_000_000_000L,
                Long.MAX_VALUE,
                Long.MIN_VALUE);
    }

    @ParameterizedTest
    @MethodSource
    void shouldReadAndWriteFloats(float f) {
        Value v = Values.floatValue(f);
        setupForValue(v);
        v.writeTo(propertyValueFormat);
        assertThat(readValue()).isEqualTo(v);
    }

    private static Stream<Float> shouldReadAndWriteFloats() {
        return Stream.of(1.2345f, -51235.234f, 12345678.9f, -50000f, -1f, 0f);
    }

    @ParameterizedTest
    @MethodSource
    void shouldPackIntegerScalarsTightly(int scalar, int size) {
        setupWithoutValue();

        // Type takes 1B, rest is packed in 0-4B
        propertyValueFormat.writeInteger(scalar);
        assertThat(writeBuffer.position()).isEqualTo(size);
        writeBuffer.clear();

        // Negative value should be packed on equal size
        propertyValueFormat.writeInteger(-scalar);
        assertThat(writeBuffer.position()).isEqualTo(size);
        writeBuffer.clear();
    }

    private static Stream<Arguments> shouldPackIntegerScalarsTightly() {
        return Stream.of(
                Arguments.of(0, 1),
                Arguments.of(6, 2),
                Arguments.of(127, 2),
                Arguments.of(200, 3),
                Arguments.of(10_000, 3),
                Arguments.of(100_000, 4),
                Arguments.of(500_000_000, 5));
    }

    @ParameterizedTest
    @MethodSource
    void shouldPackLongScalarsTightly(long scalar, int size) {
        setupWithoutValue();

        // Type takes 1B, rest is packed in 0-4B
        propertyValueFormat.writeInteger(scalar);
        assertThat(writeBuffer.position()).isEqualTo(size);
        writeBuffer.clear();

        // Negative value should be packed on equal size
        propertyValueFormat.writeInteger(-scalar);
        assertThat(writeBuffer.position()).isEqualTo(size);
        writeBuffer.clear();
    }

    private static Stream<Arguments> shouldPackLongScalarsTightly() {
        return Stream.of(
                Arguments.of(0L, 1),
                Arguments.of(6L, 2),
                Arguments.of(127L, 2),
                Arguments.of(200L, 3),
                Arguments.of(10_000L, 3),
                Arguments.of(100_000L, 4),
                Arguments.of(500_000_000L, 5),
                Arguments.of(520_000_000_000L, 6),
                Arguments.of(120_520_000_000_000L, 7),
                Arguments.of(320_520_000_000_000L, 9));
    }

    @Test
    void shouldWriteAndReadStrings() {
        setupWithoutValue();

        int n = random.nextInt(10, 20);
        for (int i = 0; i < n; i++) {
            String s = random.nextString();
            Value v = Values.stringValue(s);
            setupForValue(v);
            v.writeTo(propertyValueFormat);
            Value readValue = readValue();
            assertThat(readValue).isEqualTo(v);
        }
    }

    @Test
    void shouldWriteAndReadStringArrays() {
        // given
        String[] array = new String[random.nextInt(20)];
        for (int i = 0; i < array.length; i++) {
            array[i] = random.nextString();
        }
        Value v = Values.stringArray(array);
        setupForValue(v);

        // when
        v.writeTo(propertyValueFormat);

        // then
        assertThat(readValue()).isEqualTo(v);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void shouldWriteAndReadBooleans(boolean b) {
        final var value = Values.booleanValue(b);
        setupForValue(value);

        propertyValueFormat.writeBoolean(b);
        assertThat(readValue()).isEqualTo(value);
    }

    @Test
    void shouldFitBooleansInSingleByte() {
        final var value = BooleanValue.TRUE;
        setupForValue(value);

        propertyValueFormat.writeBoolean(true);
        assertThat(readValue()).isEqualTo(value);
        assertThat(writeBuffer.position()).isEqualTo(1);
    }

    @ParameterizedTest
    @MethodSource
    void shouldPackShortScalarsTightly(short scalar, int size) {
        setupWithoutValue();

        // Type takes 1B, rest is packed in 1-2B
        propertyValueFormat.writeInteger(scalar);
        assertThat(writeBuffer.position()).isEqualTo(size);
        writeBuffer.clear();

        // Negative value should be packed on equal size
        propertyValueFormat.writeInteger((short) -scalar);
        assertThat(writeBuffer.position()).isEqualTo(size);
        writeBuffer.clear();
    }

    private static Stream<Arguments> shouldPackShortScalarsTightly() {
        return Stream.of(
                Arguments.of((short) 0, 1),
                Arguments.of((short) 10, 2),
                Arguments.of((short) 100, 2),
                Arguments.of((short) 10000, 3));
    }

    @Test
    void shouldWriteAndReadBytes() {
        setupWithoutValue();

        // Given
        final byte[] values = {1, -5, 100, -128};

        // When
        for (byte value : values) {
            propertyValueFormat.writeInteger(value);
        }

        // Then
        for (byte value : values) {
            assertThat(readValue()).isEqualTo(Values.byteValue(value));
        }
    }

    @ParameterizedTest
    @MethodSource
    void shouldReadAndWriteDoubleValues(double d) {
        final var value = Values.doubleValue(d);
        setupForValue(value);
        value.writeTo(propertyValueFormat);
        assertThat(readValue()).isEqualTo(value);
    }

    private static DoubleStream shouldReadAndWriteDoubleValues() {
        return DoubleStream.of(
                1.2345,
                -51235.234,
                12345678.9,
                -50000.321,
                9090909090909090909090909090909090909090909090909090909090909090900.90909090909090d);
    }

    @Test
    void shouldWriteAndReadChars() {
        setupWithoutValue();

        // When
        propertyValueFormat.writeString('1');
        propertyValueFormat.writeString('a');
        propertyValueFormat.writeString('&');
        propertyValueFormat.writeString(' ');

        // Then
        assertThat(readValue()).isEqualTo(Values.charValue('1'));
        assertThat(readValue()).isEqualTo(Values.charValue('a'));
        assertThat(readValue()).isEqualTo(Values.charValue('&'));
        assertThat(readValue()).isEqualTo(Values.charValue(' '));
    }

    @Test
    void shouldWriteAndReadCharArrays() {
        setupWithoutValue();

        char[] array = {'a', 'b', 'c'};
        propertyValueFormat.beginArray(array.length, ValueWriter.ArrayType.CHAR);
        for (char c : array) {
            propertyValueFormat.writeString(c);
        }
        propertyValueFormat.endArray();

        assertThat(readValue()).isEqualTo(Values.charArray(array));
        assertThat(writeBuffer.position()).isEqualTo(9); // type(1) + length(2) + data(6)
    }

    @Test
    void shouldWriteAndReadByteArrays() {
        setupWithoutValue();

        byte[] array = {5, -2, 100, -50};
        propertyValueFormat.writeByteArray(array);
        assertThat(readValue()).isEqualTo(Values.byteArray(array));
        assertThat(writeBuffer.position()).isEqualTo(7); // type(1) + length(2) + data(4)

        propertyValueFormat.prepare(writeBuffer);
        propertyValueFormat.beginArray(array.length, ValueWriter.ArrayType.BYTE);
        for (byte b : array) {
            propertyValueFormat.writeInteger(b);
        }
        propertyValueFormat.endArray();

        assertThat(readValue()).isEqualTo(Values.byteArray(array));
        assertThat(writeBuffer.position()).isEqualTo(14); // prev + type(1) + length(2) + data(4)
    }

    @Test
    void shouldWriteAndReadShortArrays() {
        setupWithoutValue();

        short[] array = {Byte.MAX_VALUE, Byte.MIN_VALUE, Short.MAX_VALUE, Short.MIN_VALUE, 0, -1000, +1001};

        propertyValueFormat.beginArray(array.length, ValueWriter.ArrayType.SHORT);
        for (short s : array) {
            propertyValueFormat.writeInteger(s);
        }
        propertyValueFormat.endArray();

        assertThat(readValue()).isEqualTo(Values.shortArray(array));
        //           Header    Control bits                      Array entries
        assertThat(writeBuffer.position()).isEqualTo(1 + 2 + ((array.length + 7) / 8) + 1 + 1 + 2 + 2 + 1 + 2 + 2);
    }

    @Test
    void shouldWriteAndReadIntArrays() {
        setupWithoutValue();

        int[] array = {Byte.MAX_VALUE, Integer.MAX_VALUE, Integer.MIN_VALUE, Short.MIN_VALUE, 0};

        propertyValueFormat.beginArray(array.length, ValueWriter.ArrayType.INT);
        for (int i : array) {
            propertyValueFormat.writeInteger(i);
        }
        propertyValueFormat.endArray();

        assertThat(readValue()).isEqualTo(Values.intArray(array));
        //           Header    Control bits                    Array entries
        //           1 + 2     (((array.length * 2) + 7) / 8)  1 + 4 + 4 + 2 + 0
        final var expectedPosition = 3 + (((array.length * 2) + 7) / 8) + 11;
        assertThat(writeBuffer.position()).isEqualTo(expectedPosition);
    }

    @Test
    void shouldWriteAndReadLongArrays() {
        setupWithoutValue();

        long[] array = {Long.MAX_VALUE, Integer.MAX_VALUE, Byte.MAX_VALUE, Long.MIN_VALUE, Short.MIN_VALUE, 0};

        propertyValueFormat.beginArray(array.length, ValueWriter.ArrayType.LONG);
        for (long l : array) {
            propertyValueFormat.writeInteger(l);
        }
        propertyValueFormat.endArray();

        // Pointer to big value store
        assertThat(readValue().asObjectCopy()).asInstanceOf(LONG_ARRAY).containsExactly(array);
        // Harder to check actual size in big value store...
    }

    // INT8VECTOR

    @ParameterizedTest
    @MethodSource("int8Vectors")
    void shouldWriteAndReadInt8Vectors(Int8Vector vector) throws IOException {
        setupForValue(vector);
        writeVector(vector);
        assertThat(readValue(true)).isEqualTo(vector);
    }

    @Test
    void shouldWriteAndReadRandomInt8Vectors() {
        // Not using @ParameterizedTest because `random` is not accessible in a static method.
        Arrays.stream(random.randomValues().nextValuesOfTypes(100, ValueType.INT8_VECTOR))
                .map(Int8Vector.class::cast)
                .forEach(uncheckedConsumer(this::shouldWriteAndReadInt8Vectors));
    }

    public static Stream<Int8Vector> int8Vectors() {
        return Stream.of(
                Values.int8Vector(incrementingBytes(1)),
                Values.int8Vector(incrementingBytes(3)),
                Values.int8Vector(incrementingBytes(100)),
                Values.int8Vector(incrementingBytes(MAX_VECTOR_DIMENSIONS)));
    }

    // Will overflow, but that's ok.
    private static byte[] incrementingBytes(int n) {
        byte[] bytes = new byte[n];
        for (int i = 0; i < n; i++) {
            bytes[i] = (byte) i;
        }
        return bytes;
    }

    @Test
    void shouldFailToReadTooBigInt8Vector() {
        Int8Vector vector = Values.int8Vector(incrementingBytes(MAX_VECTOR_DIMENSIONS));
        setupForValue(vector);
        vector.writeTo(propertyValueFormat);

        WritePointerValue pointer = propertyValueFormat.createVectorPropertyPointer(
                random.nextLong(BlockLimitations.MAX_NODE_ID), MAX_VECTOR_DIMENSIONS + 1);
        setupForValue(pointer);
        pointer.writeTo(propertyValueFormat);

        MutableObject<Value> ref = new MutableObject<>();
        assertThatThrownBy(
                        () -> ref.setValue(readValue(true)),
                        "Successfully read " + ref.getValue() + ". That was not supposed to happen.")
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Invalid vector dimensions:");
    }

    // INT16VECTOR

    @ParameterizedTest
    @MethodSource("int16Vectors")
    void shouldWriteAndReadInt16Vectors(Int16Vector vector) throws IOException {
        setupForValue(vector);
        writeVector(vector);
        assertThat(readValue(true)).isEqualTo(vector);
    }

    @Test
    void shouldWriteAndReadRandomInt16Vectors() {
        // Not using @ParameterizedTest because `random` is not accessible in a static method.
        Arrays.stream(random.randomValues().nextValuesOfTypes(100, ValueType.INT16_VECTOR))
                .map(Int16Vector.class::cast)
                .forEach(uncheckedConsumer(this::shouldWriteAndReadInt16Vectors));
    }

    public static Stream<Int16Vector> int16Vectors() {
        return Stream.of(
                Values.int16Vector(incrementingShorts(1)),
                Values.int16Vector(incrementingShorts(3)),
                Values.int16Vector(incrementingShorts(100)),
                Values.int16Vector(incrementingShorts(MAX_VECTOR_DIMENSIONS)));
    }

    private static short[] incrementingShorts(int n) {
        short[] shorts = new short[n];
        for (int i = 0; i < n; i++) {
            shorts[i] = (short) i;
        }
        return shorts;
    }

    @Test
    void shouldFailToReadTooBigInt16Vector() {
        Int16Vector vector = Values.int16Vector(incrementingShorts(MAX_VECTOR_DIMENSIONS));
        setupForValue(vector);
        vector.writeTo(propertyValueFormat);

        WritePointerValue pointer = propertyValueFormat.createVectorPropertyPointer(
                random.nextLong(BlockLimitations.MAX_NODE_ID), MAX_VECTOR_DIMENSIONS + 1);
        setupForValue(pointer);
        pointer.writeTo(propertyValueFormat);

        MutableObject<Value> ref = new MutableObject<>();
        assertThatThrownBy(
                        () -> ref.setValue(readValue(true)),
                        "Successfully read " + ref.getValue() + ". That was not supposed to happen.")
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Invalid vector dimensions:");
    }

    // INT32VECTOR

    @ParameterizedTest
    @MethodSource("int32Vectors")
    void shouldWriteAndReadInt32Vectors(Int32Vector vector) throws IOException {
        setupForValue(vector);
        writeVector(vector);
        assertThat(readValue(true)).isEqualTo(vector);
    }

    @Test
    void shouldWriteAndReadRandomInt32Vectors() {
        // Not using @ParameterizedTest because `random` is not accessible in a static method.
        Arrays.stream(random.randomValues().nextValuesOfTypes(100, ValueType.INT32_VECTOR))
                .map(Int32Vector.class::cast)
                .forEach(uncheckedConsumer(this::shouldWriteAndReadInt32Vectors));
    }

    public static Stream<Int32Vector> int32Vectors() {
        return Stream.of(
                Values.int32Vector(incrementingIntegers(1)),
                Values.int32Vector(incrementingIntegers(3)),
                Values.int32Vector(incrementingIntegers(100)),
                Values.int32Vector(incrementingIntegers(MAX_VECTOR_DIMENSIONS)));
    }

    private static int[] incrementingIntegers(int n) {
        int[] ints = new int[n];
        for (int i = 0; i < n; i++) {
            ints[i] = i;
        }
        return ints;
    }

    @Test
    void shouldFailToReadTooBigInt32Vector() {
        Int32Vector vector = Values.int32Vector(incrementingIntegers(MAX_VECTOR_DIMENSIONS));
        setupForValue(vector);
        vector.writeTo(propertyValueFormat);

        WritePointerValue pointer = propertyValueFormat.createVectorPropertyPointer(
                random.nextLong(BlockLimitations.MAX_NODE_ID), MAX_VECTOR_DIMENSIONS + 1);
        setupForValue(pointer);
        pointer.writeTo(propertyValueFormat);

        MutableObject<Value> ref = new MutableObject<>();
        assertThatThrownBy(
                        () -> ref.setValue(readValue(true)),
                        "Successfully read " + ref.getValue() + ". That was not supposed to happen.")
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Invalid vector dimensions:");
    }

    // INT64VECTOR

    @ParameterizedTest
    @MethodSource("int64Vectors")
    void shouldWriteAndReadInt64Vectors(Int64Vector vector) throws IOException {
        setupForValue(vector);
        writeVector(vector);
        assertThat(readValue(true)).isEqualTo(vector);
    }

    @Test
    void shouldWriteAndReadRandomInt64Vectors() {
        // Not using @ParameterizedTest because `random` is not accessible in a static method.
        Arrays.stream(random.randomValues().nextValuesOfTypes(100, ValueType.INT64_VECTOR))
                .map(Int64Vector.class::cast)
                .forEach(uncheckedConsumer(this::shouldWriteAndReadInt64Vectors));
    }

    public static Stream<Int64Vector> int64Vectors() {
        return Stream.of(
                Values.int64Vector(incrementingLongs(1)),
                Values.int64Vector(incrementingLongs(3)),
                Values.int64Vector(incrementingLongs(100)),
                Values.int64Vector(incrementingLongs(MAX_VECTOR_DIMENSIONS)));
    }

    private static long[] incrementingLongs(int n) {
        long[] longs = new long[n];
        for (int i = 0; i < n; i++) {
            longs[i] = i;
        }
        return longs;
    }

    @Test
    void shouldFailToReadTooBigInt64Vector() {
        Int64Vector vector = Values.int64Vector(incrementingLongs(MAX_VECTOR_DIMENSIONS));
        setupForValue(vector);
        vector.writeTo(propertyValueFormat);

        WritePointerValue pointer = propertyValueFormat.createVectorPropertyPointer(
                random.nextLong(BlockLimitations.MAX_NODE_ID), MAX_VECTOR_DIMENSIONS + 1);
        setupForValue(pointer);
        pointer.writeTo(propertyValueFormat);

        MutableObject<Value> ref = new MutableObject<>();
        assertThatThrownBy(
                        () -> ref.setValue(readValue(true)),
                        "Successfully read " + ref.getValue() + ". That was not supposed to happen.")
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Invalid vector dimensions:");
    }

    // FLOAT16VECTOR

    @ParameterizedTest
    @MethodSource("float16Vectors")
    void shouldWriteAndReadFloat16Vectors(Float16Vector vector) throws IOException {
        setupForValue(vector);
        writeVector(vector);
        assertThat(readValue(true)).isEqualTo(vector);
    }

    @Test
    void shouldWriteAndReadRandomFloat16Vectors() {
        // Not using @ParameterizedTest because `random` is not accessible in a static method.
        Arrays.stream(random.randomValues().nextValuesOfTypes(100, ValueType.FLOAT16_VECTOR))
                .map(Float16Vector.class::cast)
                .forEach(uncheckedConsumer(this::shouldWriteAndReadFloat16Vectors));
    }

    @ParameterizedTest
    @MethodSource("bfloat16Vectors")
    void shouldWriteAndReadBFloat16Vectors(AbstractFloat16Vector vector) throws IOException {
        setupForValue(vector);
        writeVector(vector);
        assertThat(readValue(true)).isEqualTo(vector);
    }

    @Test
    void shouldWriteAndReadRandomBFloat16Vectors() {
        // Not using @ParameterizedTest because `random` is not accessible in a static method.
        Arrays.stream(random.randomValues().nextValuesOfTypes(100, ValueType.BFLOAT16_VECTOR))
                .map(BFloat16Vector.class::cast)
                .forEach(uncheckedConsumer(this::shouldWriteAndReadBFloat16Vectors));
    }

    private static Stream<AbstractFloat16Vector> float16Vectors() {
        return float16VectorsBase(Float16Format.FLOAT16);
    }

    private static Stream<AbstractFloat16Vector> bfloat16Vectors() {
        return float16VectorsBase(Float16Format.BFLOAT16);
    }

    private static Stream<AbstractFloat16Vector> float16VectorsBase(Float16Format format) {
        return Stream.of(
                Values.float16Vector(format, format.toFloat16(incrementingFloats(1))),
                Values.float16Vector(format, format.toFloat16(incrementingFloats(3))),
                Values.float16Vector(format, format.toFloat16(incrementingFloats(100))),
                Values.float16Vector(format, format.toFloat16(incrementingFloats(MAX_VECTOR_DIMENSIONS))));
    }

    // FLOAT32VECTOR

    @ParameterizedTest
    @MethodSource("float32Vectors")
    void shouldWriteAndReadFloat32Vectors(Float32Vector vector) throws IOException {
        setupForValue(vector);
        writeVector(vector);
        assertThat(readValue(true)).isEqualTo(vector);
    }

    @Test
    void shouldWriteAndReadRandomFloat32Vectors() {
        // Not using @ParameterizedTest because `random` is not accessible in a static method.
        Arrays.stream(random.randomValues().nextValuesOfTypes(100, ValueType.FLOAT32_VECTOR))
                .map(Float32Vector.class::cast)
                .forEach(uncheckedConsumer(this::shouldWriteAndReadFloat32Vectors));
    }

    public static Stream<Float32Vector> float32Vectors() {
        return Stream.of(
                Values.float32Vector(incrementingFloats(1)),
                Values.float32Vector(incrementingFloats(3)),
                Values.float32Vector(incrementingFloats(100)),
                Values.float32Vector(incrementingFloats(MAX_VECTOR_DIMENSIONS)));
    }

    private static float[] incrementingFloats(int n) {
        float[] floats = new float[n];
        for (int i = 0; i < n; i++) {
            floats[i] = i;
        }
        return floats;
    }

    @Test
    void shouldFailToReadTooBigFloat32Vector() {
        Float32Vector vector = Values.float32Vector(incrementingFloats(MAX_VECTOR_DIMENSIONS));
        setupForValue(vector);
        vector.writeTo(propertyValueFormat);

        WritePointerValue pointer = propertyValueFormat.createVectorPropertyPointer(
                random.nextLong(BlockLimitations.MAX_NODE_ID), MAX_VECTOR_DIMENSIONS + 1);
        setupForValue(pointer);
        pointer.writeTo(propertyValueFormat);

        MutableObject<Value> ref = new MutableObject<>();
        assertThatThrownBy(
                        () -> ref.setValue(readValue(true)),
                        "Successfully read " + ref.getValue() + ". That was not supposed to happen.")
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Invalid vector dimensions:");
    }

    // FLOAT64VECTOR

    @ParameterizedTest
    @MethodSource("float64Vectors")
    void shouldWriteAndReadFloat64Vectors(Float64Vector vector) throws IOException {
        setupForValue(vector);
        writeVector(vector);
        assertThat(readValue(true)).isEqualTo(vector);
    }

    @Test
    void shouldWriteAndReadRandomFloat64Vectors() {
        // Not using @ParameterizedTest because `random` is not accessible in a static method.
        Arrays.stream(random.randomValues().nextValuesOfTypes(100, ValueType.FLOAT64_VECTOR))
                .map(Float64Vector.class::cast)
                .forEach(uncheckedConsumer(this::shouldWriteAndReadFloat64Vectors));
    }

    public static Stream<Float64Vector> float64Vectors() {
        return Stream.of(
                Values.float64Vector(incrementingDoubles(1)),
                Values.float64Vector(incrementingDoubles(3)),
                Values.float64Vector(incrementingDoubles(100)),
                Values.float64Vector(incrementingDoubles(MAX_VECTOR_DIMENSIONS)));
    }

    private static double[] incrementingDoubles(int n) {
        double[] doubles = new double[n];
        for (int i = 0; i < n; i++) {
            doubles[i] = i;
        }
        return doubles;
    }

    @Test
    void shouldFailToReadTooBigFloat64Vector() {
        Float64Vector vector = Values.float64Vector(incrementingDoubles(MAX_VECTOR_DIMENSIONS));
        setupForValue(vector);
        vector.writeTo(propertyValueFormat);

        WritePointerValue pointer = propertyValueFormat.createVectorPropertyPointer(
                random.nextLong(BlockLimitations.MAX_NODE_ID), MAX_VECTOR_DIMENSIONS + 1);
        setupForValue(pointer);
        pointer.writeTo(propertyValueFormat);

        MutableObject<Value> ref = new MutableObject<>();
        assertThatThrownBy(
                        () -> ref.setValue(readValue(true)),
                        "Successfully read " + ref.getValue() + ". That was not supposed to happen.")
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Invalid vector dimensions:");
    }

    // ---

    @Test
    void shouldWriteAndReadPointer() {
        // the 1B header values will be good enough to avoid vectors
        byte externalType;
        do {
            externalType = (byte) random.nextInt(0, Byte.MAX_VALUE);
        } while (externalType >= PropertyValueFormat.EXTERNAL_TYPE_RESERVED);

        long pointer = random.nextLong(0, Byte.MAX_VALUE);
        boolean isArray = random.nextBoolean();
        setupWithSize((int) PropertyValueFormat.WorstCaseSizeEstimator.SIZE_OF_RAW_POINTER);
        propertyValueFormat.writePointer(externalType, isArray, pointer);

        Value value = readValue();
        assertThat(value.getTypeName()).isEqualTo(PropertyValueFormat.POINTER_VALUE_TYPE);
        assertThat(value)
                .asInstanceOf(READ_POINTER)
                .extracting(PointerValue::pointer)
                .isEqualTo(pointer);

        // Peeking at the buffer should indicate that it is a pointer
        assertThat(PropertyValueFormat.isPointerType(readBuffer.get(0))).isTrue();
        assertThat(PropertyValueFormat.isPointerValue(readBuffer.position(0))).isTrue();
    }

    @Test
    void pointerValidationShouldFailWithoutBigStore() {
        long pointer = random.nextLong();
        setupWithSize((int) PropertyValueFormat.WorstCaseSizeEstimator.SIZE_OF_RAW_POINTER);
        propertyValueFormat.writePointer((byte) 0, pointer);

        Value value = readValue();
        assertThat(value).isInstanceOf(BigPropertyReadPointerValue.class);

        final var pointerValue = (BigPropertyReadPointerValue) value;
        assertThatThrownBy(pointerValue::isValid, "validation requires a big value store")
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("No big value store present");
    }

    @Test
    void pointerValidationShouldIdentifyNonPointerValues() {
        setupWithSize((int) PropertyValueFormat.WorstCaseSizeEstimator.SIZE_OF_RAW_POINTER);
        propertyValueFormat.writeBoolean(true);

        final var buffer = writeBuffer.position(0);
        assertThat(PropertyValueFormat.getPointer(
                        42L, EntityType.NODE, buffer, bigValueStore, vectorStores, storeCursors, reusedBuffer))
                .isNull();
    }

    @Test
    void pointerValidationShouldFailForInvalidTypeFlags() {
        long pointer = random.nextLong();
        setupWithSize((int) PropertyValueFormat.WorstCaseSizeEstimator.SIZE_OF_RAW_POINTER);
        propertyValueFormat.writePointer((byte) 0, pointer);

        // zero out pointer type flags
        writeBuffer.put(1, (byte) 0);
        final var buffer = writeBuffer.position(0);
        assertThatThrownBy(() -> PropertyValueFormat.getPointer(
                        42L, EntityType.NODE, buffer, bigValueStore, vectorStores, storeCursors, reusedBuffer))
                .hasMessage("Should be a pointer(long)");
    }

    @Test
    void pointerValidation() throws IOException {
        final long ownerId = 42;
        final var entityType = EntityType.NODE;

        long pointer = random.nextLong();
        setupWithSize((int) PropertyValueFormat.WorstCaseSizeEstimator.SIZE_OF_RAW_POINTER);
        propertyValueFormat.writePointer((byte) 0, pointer);

        bigValueStore = mock(BigPropertyValueStore.class);
        vectorStores = mock(VectorStoreHolder.class);
        when(bigValueStore.validate(eq(ownerId), eq(entityType), eq(storeCursors), eq(pointer), anyByte(), anyByte()))
                .thenReturn(true);

        final var buffer = writeBuffer.position(0);
        assertThat(PropertyValueFormat.getPointer(
                        ownerId, EntityType.NODE, buffer, bigValueStore, vectorStores, storeCursors, reusedBuffer))
                .isNotNull()
                .satisfies(PropertyValueFormat.ValidityCheckPointer::isValid)
                .extracting(PropertyValueFormat.ValidityCheckPointer::getPointerType)
                .isEqualTo(PropertyValueFormat.PointerType.BIG_PROPERTY);
    }

    @Test
    void pointerValidationShouldFailWhenStoreValidateFails() throws IOException {
        final long ownerId = 42;
        final var entityType = EntityType.NODE;

        long pointer = random.nextLong();
        setupWithSize((int) PropertyValueFormat.WorstCaseSizeEstimator.SIZE_OF_RAW_POINTER);
        propertyValueFormat.writePointer((byte) 0, pointer);

        bigValueStore = mock(BigPropertyValueStore.class);
        vectorStores = mock(VectorStoreHolder.class);
        when(bigValueStore.validate(eq(ownerId), eq(entityType), eq(storeCursors), eq(pointer), anyByte(), anyByte()))
                .thenReturn(false);

        final var buffer = writeBuffer.position(0);
        assertThat(PropertyValueFormat.getPointer(
                        ownerId, EntityType.NODE, buffer, bigValueStore, vectorStores, storeCursors, reusedBuffer))
                .isNotNull()
                .doesNotMatch(validityCheckPointer -> {
                    try {
                        return validityCheckPointer.isValid();
                    } catch (IOException e) {
                        throw new RuntimeException(e);
                    }
                });
    }

    @Test
    void shouldWriteAndReadMultipleArraysOfSameType() {
        setupWithoutValue();

        int[][] arrays = {{1, 2, 3}, {4, 5, 6, 7}};
        for (int[] array : arrays) {
            propertyValueFormat.prepare(writeBuffer);
            propertyValueFormat.beginArray(array.length, ValueWriter.ArrayType.INT);
            for (int i : array) {
                propertyValueFormat.writeInteger(i);
            }
            propertyValueFormat.endArray();
        }

        assertThat(readValue()).isEqualTo(Values.intArray(arrays[0]));
        assertThat(readValue()).isEqualTo(Values.intArray(arrays[1]));
    }

    @Test
    void shouldReadAndWriteEmptyArray() {
        setupWithoutValue();

        propertyValueFormat.beginArray(0, ValueWriter.ArrayType.INT);
        propertyValueFormat.endArray();

        assertThat(readValue()).isEqualTo(Values.intArray(new int[0]));
    }

    @Test
    void shouldFailWhenWritingArraysWithMismatchingTypes() {
        setupWithoutValue();

        propertyValueFormat.beginArray(2, ValueWriter.ArrayType.FLOAT);
        assertThatThrownBy(() -> propertyValueFormat.writeInteger(5)).isInstanceOf(UnsupportedOperationException.class);
    }

    @Test
    void shouldFailWhenInterleavingArrays() {
        setupWithoutValue();

        propertyValueFormat.beginArray(2, ValueWriter.ArrayType.FLOAT);
        assertThatThrownBy(() -> propertyValueFormat.beginArray(7, ValueWriter.ArrayType.LONG))
                .isInstanceOf(AssertionError.class);
    }

    @Test
    void shouldFailWhenNotFillingArray() {
        setupWithoutValue();

        propertyValueFormat.beginArray(2, ValueWriter.ArrayType.INT);
        propertyValueFormat.writeInteger(5);

        assertThatThrownBy(propertyValueFormat::endArray).isInstanceOf(IllegalStateException.class);
    }

    @Test
    void shouldFailWhenOverflowingArray() {
        setupWithoutValue();

        propertyValueFormat.beginArray(2, ValueWriter.ArrayType.INT);
        propertyValueFormat.writeInteger(5);
        propertyValueFormat.writeInteger(10);
        assertThatThrownBy(() -> propertyValueFormat.writeInteger(5)).isInstanceOf(IndexOutOfBoundsException.class);
    }

    @Test
    void shouldSupportArraysOfPropertiesUsingNestedProperties() {
        setupWithoutValue();

        propertyValueFormat.beginArray(
                2, ValueWriter.ArrayType.ZONED_DATE_TIME); // ZonedTime currently writes multiple int properties
        propertyValueFormat.writeDateTime(867000000000000L, 123456789, -3600);
        propertyValueFormat.writeDateTime(541235431L, 984345, "Europe/Stockholm");
        propertyValueFormat.endArray();

        assertThat(readValue().asObjectCopy())
                .asInstanceOf(ZONED_DATE_TIME_ARRAY)
                .containsExactly(
                        DateTimeValue.datetimeRaw(867000000000000L, 123456789, zoneOffsetOfTotalSeconds(-3600)),
                        DateTimeValue.datetimeRaw(541235431L, 984345, ZoneId.of("Europe/Stockholm")));
    }

    @ParameterizedTest
    @MethodSource
    void shouldWriteAndReadDuration(DurationValue d) {
        setupForValue(d);
        assertInline();
        propertyValueFormat.writeDuration(d.get(MONTHS), d.get(DAYS), d.get(SECONDS), (int) d.get(NANOS));
        assertThat(readValue()).isEqualTo(d);
    }

    private static Stream<DurationValue> shouldWriteAndReadDuration() {
        return Stream.of(
                DurationValue.duration(1, 0, 0, 0),
                DurationValue.duration(2, 3, 0, 0),
                DurationValue.duration(4, 0, 5, 0),
                DurationValue.duration(0, 6, 5, 7),
                DurationValue.duration(0, 0, 0, 0),
                DurationValue.duration(13, 14, 432, 999),
                DurationValue.duration(13, 14, 100000, 999));
    }

    @ParameterizedTest
    @MethodSource
    void shouldWriteAndReadPoints(PointValue point) {
        setupForValue(point);
        assertInline();
        propertyValueFormat.writePoint(point.getCoordinateReferenceSystem(), point.coordinate());
        assertThat(readValue()).isEqualTo(point);
    }

    private static Stream<PointValue> shouldWriteAndReadPoints() {
        return Stream.of(
                Values.pointValue(CoordinateReferenceSystem.CARTESIAN, 1.0, 32.2d),
                Values.pointValue(CARTESIAN_3D, -213.d, 102.2d, 60),
                Values.pointValue(CoordinateReferenceSystem.WGS_84, 30, 45),
                Values.pointValue(CoordinateReferenceSystem.WGS_84_3D, 30, 60, 90));
    }

    @ParameterizedTest
    @MethodSource
    void shouldWriteAndReadDate(int epochDay) {
        final var date = DateValue.epochDate(epochDay);
        setupForValue(date);
        propertyValueFormat.writeDate(epochDay);
        assertThat(readValue()).isEqualTo(date);
    }

    private static IntStream shouldWriteAndReadDate() {
        return IntStream.of(100, 18250);
    }

    @ParameterizedTest
    @MethodSource
    void shouldWriteAndReadLocalTime(long nanoOfDay) {
        final var time = LocalTimeValue.localTime(nanoOfDay);
        setupForValue(time);
        propertyValueFormat.writeLocalTime(nanoOfDay);
        assertThat(readValue()).isEqualTo(time);
    }

    private static LongStream shouldWriteAndReadLocalTime() {
        return LongStream.of(0L, 5_000_000_000_000L);
    }

    @ParameterizedTest
    @MethodSource
    void shouldWriteAndReadTime(long nanosOfDayUTC, int offsetSeconds) {
        final var time = TimeValue.time(nanosOfDayUTC, zoneOffsetOfTotalSeconds(offsetSeconds));
        setupForValue(time);
        propertyValueFormat.writeTime(nanosOfDayUTC, offsetSeconds);
        assertThat(readValue()).isEqualTo(time);
    }

    private static Stream<Arguments> shouldWriteAndReadTime() {
        return Stream.of(Arguments.of(0, 7200), Arguments.of(2000, -3600));
    }

    @Test
    void shouldWriteAndReadLocalDateTime() {
        final var datetime = LocalDateTimeValue.localDateTime(867000000000000L, 123456789);
        setupForValue(datetime);

        propertyValueFormat.writeLocalDateTime(867000000000000L, 123456789);
        assertThat(readValue()).isEqualTo(datetime);
    }

    @ParameterizedTest
    @MethodSource
    void shouldWriteAndReadLocalDateTimes(LocalDateTime datetime) {
        final var value = LocalDateTimeValue.localDateTime(datetime);
        setupForValue(value);
        propertyValueFormat.writeLocalDateTime(datetime);
        assertThat(readValue()).isEqualTo(value);
    }

    private static Stream<Named<LocalDateTime>> shouldWriteAndReadLocalDateTimes() {
        return Stream.of(
                Named.of("min", LocalDateTime.MIN),
                Named.of("pre-epoch", LocalDateTime.of(1901, 11, 13, 23, 59, 59, 3)),
                Named.of("post-epoch", LocalDateTime.of(2041, 11, 13, 23, 59, 59, 3)),
                Named.of("sec", LocalDateTime.of(1978, 11, 13, 23, 59, 59)),
                Named.of("nanos", LocalDateTime.of(2019, 11, 13, 23, 59, 59, 1345)),
                Named.of("nanos+", LocalDateTime.of(2019, 11, 13, 23, 59, 59, 0b1111_1111_1111_1111)),
                Named.of("millis", LocalDateTime.of(2019, 11, 13, 23, 59, 59, 13 * 1_000_000)),
                Named.of("millis+", LocalDateTime.of(2019, 11, 13, 23, 59, 59, 999 * 1_000_000)),
                Named.of("now", LocalDateTime.now()),
                Named.of("max", LocalDateTime.MAX));
    }

    @ParameterizedTest
    @MethodSource
    void shouldWriteAndReadDateTime(long epochSecondUTC, int nano, Zone zone) {
        final var datetime =
                switch (zone) {
                    case SecondsOffset(int seconds) ->
                        DateTimeValue.datetime(epochSecondUTC, nano, zoneOffsetOfTotalSeconds(seconds));
                    case NamedZone(String name) -> DateTimeValue.datetime(epochSecondUTC, nano, ZoneId.of(name));
                };

        setupForValue(datetime);

        switch (zone) {
            case SecondsOffset(int seconds) -> propertyValueFormat.writeDateTime(epochSecondUTC, nano, seconds);
            case NamedZone(String name) -> propertyValueFormat.writeDateTime(epochSecondUTC, nano, name);
        }

        assertThat(readValue()).isEqualTo(datetime);
    }

    private static Stream<Arguments> shouldWriteAndReadDateTime() {
        return Stream.of(
                Arguments.of(867000000000000L, 123456789, Zone.of(-3600)),
                Arguments.of(867000000000000L, 123456789, Zone.of(3600 * 2)),
                Arguments.of(867000000000000L, 123456789, Zone.of(1)),
                Arguments.of(867000000000000L, 123456789, Zone.of(-1)),
                Arguments.of(867000000000000L, 123456789, Zone.of(0b11_1111_1111)),
                Arguments.of(867000000000000L, 123456789, Zone.of(-0b11_1111_1111)),
                Arguments.of(867000000000000L, 0, Zone.of(-0b11_1111_1111)),
                Arguments.of(541235431L, 984345, Zone.of("Europe/Stockholm")),
                Arguments.of(541235431L, 984345, Zone.of("America/Nuuk")),
                Arguments.of(541235431L, 984345, Zone.of("Etc/GMT+9")));
    }

    private sealed interface Zone {
        static Zone of(int seconds) {
            return new SecondsOffset(seconds);
        }

        static Zone of(String name) {
            return new NamedZone(name);
        }
    }

    private record SecondsOffset(int seconds) implements Zone {}

    private record NamedZone(String name) implements Zone {}

    @Test
    void shouldReadAndWriteLongStrings() {
        setupWithoutValue();

        String longString =
                "A B C D E F G H I J K L M N O P Q R S T U V W X Y Z 1 2 3 4 5 6 7 8 9 10"; // should be big enough to
        // end up in BigValueStore
        propertyValueFormat.writeString(longString);

        Value value = readValue();
        assertThat(value).isInstanceOf(TextValue.class);

        Object actual = value.asObject();
        assertThat(actual).isEqualTo(longString); // should be correct
        assertThat(value.asObjectCopy()).isSameAs(actual); // should be lazy and cached
    }

    // Creates a string that should be put in big value store if stored on its own.
    private String bigString() {
        // Build it large enough so that length is at least larger than 8 bits.
        return "A B C D E F G H I J K L M N O P Q R S T U V W X Y Z 1 2 3 4 5 6 7 8 9 10".repeat(20);
    }

    @Test
    void shouldReadAndWriteReallyLongStrings() throws IOException {
        // Given
        String longString = bigString();

        // When
        final var value = Values.stringValue(longString);
        setupForValue(value);
        writeValue(value);

        // Then
        Value read = readValue(true);
        assertThat(read).isInstanceOf(TextValue.class);
        Object actual = read.asObject();
        assertThat(actual).isEqualTo(longString);
    }

    @Test
    void shouldReadAndWriteBigArraysOfLongStrings() throws IOException {
        // Write a big array of strings. The array itself should be stored in
        // big value store each big string in the array should be inlined.
        int length = Short.MAX_VALUE / 4;
        String[] array = new String[length];
        for (int i = 0; i < length; i++) {
            array[i] = bigString();
        }
        Value value = Values.of(array);
        setupForValue(value);

        // when
        writeValue(value);

        // then
        Value readValue = readValue();
        assertThat(readValue.asObject()).asInstanceOf(STRING_ARRAY).containsExactly(array);
    }

    @Test
    void shouldReadAndWriteRandomBigArraysOfRandomStrings() throws IOException {
        // Write a big array of strings. The array itself should be stored in
        // big value store each big string in the array should be inlined.
        int length = random.intBetween(LIMIT_BIG_PROPERTY, 10_000);
        String[] array = new String[length];
        for (int i = 0; i < length; i++) {
            // Randomized strings are pretty small by configuration so make
            // it a bit more challenging by duplicating the string a random
            // number of times as well.
            String s = random.nextString();
            array[i] = s.repeat(random.intBetween(0, 30));
        }
        Value value = Values.of(array);
        setupForValue(value);

        // when
        writeValue(value);

        // then
        assertThat(readValue().asObject()).asInstanceOf(STRING_ARRAY).containsExactly(array);
    }

    @Test
    void shouldReadAndWriteLongStringArrays() {
        setupWithoutValue();

        // Given
        String longString = "A B C D E F G H I J K L M N O P Q R S T U V W X Y Z 1 2 3 4 5 6 7 8 9 10";
        String shortString = "foo";
        String anotherLongString = new StringBuilder(longString).reverse().toString();

        // When
        propertyValueFormat.beginArray(3, ValueWriter.ArrayType.STRING);
        propertyValueFormat.writeString(longString);
        propertyValueFormat.writeString(shortString);
        propertyValueFormat.writeString(anotherLongString);
        propertyValueFormat.endArray();

        // Then
        Value value = readValue();
        assertThat(value.asObject())
                .asInstanceOf(STRING_ARRAY)
                .containsExactly(longString, shortString, anotherLongString);
    }

    @Test
    void shouldCorrectlyIdentifyValueEquality() {
        for (ValueType valueType : ValueType.ALL_TYPES) {
            // given
            Value originalValue = random.randomValues().nextValueOfType(valueType);
            Value value = originalValue;
            if (value instanceof VectorArray vectorArray) {
                value = convertToVectorPointerArray(vectorArray);
            }

            BlockByteBuffer buffer = BlockByteBuffer.allocate((int) propertyValueFormat.worstCaseSize(value));
            propertyValueFormat.prepare(buffer);

            value.writeTo(propertyValueFormat);
            buffer.flip();
            BlockByteBuffer otherBuffer = buffer.duplicate();

            // when
            boolean areEqual =
                    PropertyValueFormat.valuesAreEqual(buffer, buffer.limit(), otherBuffer, otherBuffer.limit());

            // then
            assertThat(areEqual).as(originalValue.toString()).isTrue();
        }
    }

    @Test
    void shouldCorrectlyIdentifyValueInequality() {
        for (ValueType valueType : ValueType.ALL_TYPES) {
            Value value = random.randomValues().nextValueOfType(valueType);
            Value otherValue = random.randomValues().nextValueOfType(valueType);

            BlockByteBuffer buffer = BlockByteBuffer.allocate((int) propertyValueFormat.worstCaseSize(value));
            propertyValueFormat.prepare(buffer);
            if (value.equalTo(otherValue)) {
                // For the hopefully rare occasions when random actually generates the same value
                break;
            }
            value.writeTo(propertyValueFormat);

            BlockByteBuffer otherBuffer = BlockByteBuffer.allocate((int) propertyValueFormat.worstCaseSize(otherValue));
            propertyValueFormat.prepare(otherBuffer);
            otherValue.writeTo(propertyValueFormat);
            buffer.flip();
            otherBuffer.flip();

            assertThat(PropertyValueFormat.valuesAreEqual(buffer, buffer.limit(), otherBuffer, otherBuffer.limit()))
                    .isFalse();
        }
    }

    @Test
    void shouldWriteAndReadLongArrayWithIntLengthAndLargeValues() throws IOException {
        // given
        long baseValue = 356864421437327293L;
        int length = Short.MAX_VALUE + 1;
        long[] array = new long[length];
        for (int i = 0; i < length; i++) {
            array[i] = baseValue + i * 3;
        }
        Value value = Values.of(array);
        setupForValue(value);

        // when
        writeValue(value);

        // then
        Value readValue = readValue(true);
        assertThat(readValue).isEqualTo(value);
    }

    @Test
    void shouldWriteAndReadUsingEuropeanEncoding() {
        // given
        var value = Values.stringValue("abcÅÄÖ áëùø");
        setupForValue(value);

        // when
        value.writeTo(propertyValueFormat);

        // then
        assertThat(PropertyCodec.readShortStringCodec(readBuffer.duplicate())).isEqualTo(ShortStringCodec.EUROPEAN);
        var readValue = readValue();
        assertThat(readValue).isEqualTo(value);
    }

    @ValueSource(strings = {"0123456789abcdef", "0123456789ABCDEF"})
    @ParameterizedTest
    void shouldUseMostEfficientCodecForHexStringValue(String possibleChars) {
        // given
        var string = new StringBuilder();
        for (int i = 0; i < 20; i++) {
            string.append(possibleChars.charAt(random.nextInt(possibleChars.length())));
        }
        var value = Values.stringValue(string.toString());
        setupForValue(value);

        // when
        value.writeTo(propertyValueFormat);

        // then
        var readValue = readValue();
        assertThat(readValue).isEqualTo(value);
        // we're after the hex-based codecs here which we know has 4 bits per char i.e. 2 chars per byte
        assertThat(writeBuffer.position()).isEqualTo(2 + string.length() / 2);
    }

    @Test
    void shouldDetectStringLengthLongerThanBuffer() throws IOException {
        var value = Values.stringValue("abc".repeat(300));
        setupForValue(value);

        // when
        writeValue(value);

        // Then corrupt header saying that string is very long!
        corruptBigValueHeader(0, header -> (byte) (header | STRING_LENGTH_4));

        // then
        assertThatThrownBy(() -> readValue(true))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Too long string of length:1650525060");
    }

    @Test
    void shouldDetectArrayLengthLongerThanBuffer() throws IOException {
        var value = Values.intArray(IntStream.range(0, 1000).toArray());
        setupForValue(value);

        // when
        writeValue(value);

        // Then corrupt header saying that array is very long!
        corruptBigValueHeader(1, header -> (byte) (header | NUM_LONG_BYTES_8));

        // then
        assertThatThrownBy(() -> readValue(true))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Too long array of length:336593896");
    }

    @Test
    void shouldWriteAndReadNullValue() throws IOException {
        // given
        var nullValue = NoValue.NO_VALUE;
        setupForValue(nullValue);

        // when
        writeValue(nullValue);

        // then
        assertThat(readValue()).isEqualTo(nullValue);
    }

    private static Stream<Value> bestCaseValues() {
        return Stream.of(
                Values.booleanValue(true),
                Values.booleanArray(new boolean[] {true, true, true, true, true}),
                Values.byteValue((byte) 0),
                Values.byteArray(new byte[] {0, 0, 0, 0, 0}),
                Values.shortValue((short) 0),
                Values.shortArray(new short[] {0, 0, 0, 0, 0}),
                Values.intValue(0),
                Values.intArray(new int[] {0, 0, 0, 0, 0}),
                Values.longValue(0),
                Values.longArray(new long[] {0, 0, 0, 0, 0}),
                Values.floatValue(0),
                Values.floatArray(new float[] {0, 0, 0, 0, 0}),
                Values.doubleValue(0),
                Values.doubleArray(new double[] {0, 0, 0, 0, 0}),
                Values.stringValue(""),
                Values.stringArray("", "", ""),
                Values.stringValue("123456789"),
                Values.stringArray("123456789", "123456789", "123456789"),
                Values.charValue((char) 0),
                Values.charArray(new char[] {0, 0, 0, 0}),
                Values.temporalValue(ZonedDateTime.ofInstant(Instant.EPOCH, ZoneOffset.ofHours(0))),
                Values.dateTimeArray(arr(ZonedDateTime.ofInstant(Instant.EPOCH, ZoneOffset.ofHours(0)))),
                Values.temporalValue(LocalDateTime.ofInstant(Instant.EPOCH, ZoneOffset.ofHours(0))),
                Values.localDateTimeArray(arr(LocalDateTime.ofInstant(Instant.EPOCH, ZoneOffset.ofHours(0)))),
                Values.temporalValue(LocalDate.ofInstant(Instant.EPOCH, ZoneOffset.ofHours(0))),
                Values.dateArray(arr(LocalDate.ofInstant(Instant.EPOCH, ZoneOffset.ofHours(0)))),
                Values.temporalValue(OffsetTime.of(0, 0, 0, 0, ZoneOffset.ofHours(0))),
                Values.timeArray(arr(OffsetTime.of(0, 0, 0, 0, ZoneOffset.ofHours(0)))),
                Values.temporalValue(LocalTime.of(0, 0)),
                Values.localTimeArray(arr(LocalTime.of(0, 0))),
                Values.durationValue(Duration.ZERO),
                Values.durationArray(arr(Duration.ZERO)),
                Values.pointValue(CoordinateReferenceSystem.CARTESIAN, 0, 0),
                Values.pointArray(arr(Values.pointValue(CoordinateReferenceSystem.CARTESIAN, 0, 0))));
    }

    @ParameterizedTest
    @MethodSource("bestCaseValues")
    void shouldEstimateBestCasePropertySizeCorrectly(Value bestCaseValue) {
        // Given
        long actualBestCaseSize = getActualSize(bestCaseValue);
        long estimatedBestCaseSize = propertyValueFormat.bestCaseSize(bestCaseValue);
        // Then
        assertThat(actualBestCaseSize).isEqualTo(estimatedBestCaseSize);
    }

    private static Stream<Value> worstCaseValues() {
        return Stream.of(
                Values.booleanValue(false),
                Values.booleanArray(new boolean[] {false, false, false, false, false}),
                Values.byteValue(Byte.MAX_VALUE),
                Values.byteArray(new byte[] {Byte.MAX_VALUE, Byte.MAX_VALUE, Byte.MAX_VALUE}),
                Values.shortValue(Short.MAX_VALUE),
                Values.shortArray(new short[] {Short.MAX_VALUE, Short.MAX_VALUE, Short.MAX_VALUE}),
                Values.intValue(Integer.MAX_VALUE),
                Values.intArray(new int[] {Integer.MAX_VALUE, Integer.MAX_VALUE, Integer.MAX_VALUE}),
                Values.longValue(Long.MAX_VALUE),
                Values.longArray(new long[] {Long.MAX_VALUE, Long.MAX_VALUE, Long.MAX_VALUE}),
                Values.floatValue(Float.MAX_VALUE),
                Values.floatArray(new float[] {Float.MAX_VALUE, Float.MAX_VALUE, Float.MAX_VALUE}),
                Values.doubleValue(Double.MAX_VALUE),
                Values.doubleArray(new double[] {Double.MAX_VALUE, Double.MAX_VALUE, Double.MAX_VALUE}),
                Values.stringValue("হ্যালো".repeat(5)),
                Values.stringArray("হ্যালো", "হ্যালো", "হ্যালো"),
                Values.charValue('\uFFFD'),
                Values.charArray(new char[] {'�', '�', '�'}),
                Values.temporalValue(
                        ZonedDateTime.of(999999999, 12, 31, 23, 59, 59, 999999999, ZoneOffset.ofTotalSeconds(64799))),
                Values.dateTimeArray(arr(
                        ZonedDateTime.of(999999999, 12, 31, 23, 59, 59, 999999999, ZoneOffset.ofTotalSeconds(64799)))),
                Values.temporalValue(LocalDateTime.of(999999999, 12, 31, 23, 59, 59, 999999999)),
                Values.localDateTimeArray(arr(LocalDateTime.of(999999999, 12, 31, 23, 59, 59, 999999999))),
                Values.temporalValue(LocalDate.of(999999999, 12, 31)),
                Values.dateArray(arr(LocalDate.of(999999999, 12, 31))),
                Values.temporalValue(OffsetTime.of(23, 59, 59, 999999999, ZoneOffset.ofTotalSeconds(-64799))),
                Values.timeArray(arr(OffsetTime.of(23, 59, 59, 999999999, ZoneOffset.ofTotalSeconds(-64799)))),
                Values.temporalValue(LocalTime.of(23, 59, 59, 999999999)),
                Values.localTimeArray(arr(LocalTime.of(23, 59, 59, 999999999))),
                Values.durationValue(DurationValue.duration(
                        Long.MAX_VALUE / AVG_SECONDS_PER_MONTH,
                        -(Long.MAX_VALUE / SECONDS_PER_DAY),
                        Long.MAX_VALUE - 1,
                        NANOS_PER_SECOND - 1)), // This way of encoding a duration is absurd!
                Values.durationArray(arr(DurationValue.duration(
                        Long.MAX_VALUE / AVG_SECONDS_PER_MONTH,
                        -(Long.MAX_VALUE / SECONDS_PER_DAY),
                        Long.MAX_VALUE - 1,
                        NANOS_PER_SECOND - 1))),
                Values.pointValue(CARTESIAN_3D, Double.MAX_VALUE, Double.MAX_VALUE, Double.MAX_VALUE),
                Values.pointArray(
                        arr(Values.pointValue(CARTESIAN_3D, Double.MAX_VALUE, Double.MAX_VALUE, Double.MAX_VALUE))));
    }

    @ParameterizedTest
    @MethodSource("worstCaseValues")
    void shouldEstimateWorstCasePropertySizeCorrectly(Value worstCaseValue) {
        // Given
        long actualWorstCaseSize = getActualSize(worstCaseValue);
        long estimatedWorstCaseSize = propertyValueFormat.worstCaseSize(worstCaseValue);
        // Then
        assertThat(actualWorstCaseSize).isEqualTo(estimatedWorstCaseSize);
    }

    @Test
    void shouldEstimateRandomPropertySizeCorrectly() {
        for (int i = 0; i < 1000; i++) {
            // Given
            Value originalValue = random.nextValue();
            Value value = originalValue;
            if (value instanceof VectorArray vectorArray) {
                value = convertToVectorPointerArray(vectorArray);
            }

            // When
            long actualSize = getActualSize(value);
            long bestCase = propertyValueFormat.bestCaseSize(value);
            long worstCase = propertyValueFormat.worstCaseSize(value);

            // Then
            assertThat(actualSize)
                    .as(originalValue.prettyPrint())
                    .isGreaterThanOrEqualTo(bestCase)
                    .isLessThanOrEqualTo(worstCase);
        }
    }

    @Test
    void shouldWriteAndReadUIDValue() throws IOException {
        // given
        Value uid = random.nextValue(ValueType.UUID);
        setupForValue(uid);

        // when
        writeValue(uid);

        // then
        Value readValue = readValue();
        assertThat(readValue).isEqualTo(uid);
    }

    @Test
    void shouldWriteAndReadUUIDArrayValue() throws IOException {
        // given
        Value uid = random.nextValue(ValueType.UUID_ARRAY);
        setupForValue(uid);

        // when
        writeValue(uid);

        // then
        Value readValue = readValue();
        assertThat(readValue).isEqualTo(uid);
    }

    @ParameterizedTest
    @ValueSource(ints = {2, 100})
    void shouldReadAndWriteVectorArray(int arrayLength) throws IOException {
        // given
        var vectorArray = random.randomValues().nextVectorArray(arrayLength, arrayLength);
        var vectorPointerArray = convertToVectorPointerArray(vectorArray);
        setupForValue(vectorPointerArray);

        // when
        writeValue(vectorPointerArray);

        // then
        vectorStores = mock(VectorStoreHolder.class);
        var vectorValueReader = mock(VectorValueReader.class);
        when(vectorStores.readerFor(any(VectorStoreIdType.class))).thenReturn(vectorValueReader);
        when(vectorValueReader.validate(anyLong(), anyLong(), any(), any())).thenReturn(true);
        var readValue = readValue(false);
        if (readValue instanceof BigPropertyReadPointerValue bigValue) {
            readValue = bigValue.value(EmptyMemoryTracker.INSTANCE);
        }
        assertThat(readValue).isInstanceOf(VectorPointerArrayReadValue.class);
        var readVectorPointerArray = (VectorPointerArrayReadValue) readValue;
        assertThat(readVectorPointerArray.vectorIds()).isEqualTo(vectorPointerArray.vectorIds());
        assertThat(readVectorPointerArray.isValid()).isTrue();
        var inOrder = inOrder(vectorStores, vectorValueReader);
        VectorStoreIdType currentIdType = null;
        for (var vectorRecordId : vectorPointerArray.vectorIds()) {
            if (!vectorRecordId.idType().equals(currentIdType)) {
                currentIdType = vectorRecordId.idType();
                inOrder.verify(vectorStores).readerFor(currentIdType);
            }
            inOrder.verify(vectorValueReader).validate(eq(vectorRecordId.id()), anyLong(), any(), any());
        }
        inOrder.verifyNoMoreInteractions();
    }

    private long getActualSize(Value value) {
        setupForValue(value);
        value.writeTo(propertyValueFormat);
        return writeBuffer.position();
    }

    protected void corruptBigValueHeader(int offset, ByteToByteFunction corruptor) {
        byte header = bigValueBuffer.get(offset);
        bigValueBuffer.put(offset, corruptor.valueOf(header));
    }

    private static <T> T[] arr(T t) {
        @SuppressWarnings("unchecked")
        T[] a = (T[]) Array.newInstance(t.getClass(), 5);
        Arrays.fill(a, t);
        return a;
    }
}
