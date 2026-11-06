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

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.neo4j.values.storable.RandomValues.newConfigurationBuilder;

import java.io.IOException;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.neo4j.internal.schema.constraints.SchemaValueType;
import org.neo4j.internal.schema.constraints.TypeRepresentation;
import org.neo4j.internal.schema.constraints.VectorArrayType;
import org.neo4j.internal.schema.constraints.VectorType;
import org.neo4j.values.storable.ByteArray;
import org.neo4j.values.storable.Float16Format;
import org.neo4j.values.storable.Value;
import org.neo4j.values.storable.ValueType;
import org.neo4j.values.storable.Values;
import org.neo4j.values.storable.VectorArray;
import org.neo4j.values.storable.VectorValue;

class PropertyValueFormatVanillaTest extends PropertyValueFormatTest {
    /**
     * This test uses a lot of heap so it's therefor placed in a separate class. Otherwise, if this test
     * would exist in a base class with inheritors then parallel test execution may align such that
     * multiple concurrent threads would run this memory-hungry test at the same time, causing OOMs.
     */
    @Test
    void shouldReadMegaBigArrayValue() throws IOException {
        // given
        int length = Integer.MAX_VALUE / 8 + 1;
        byte[] bigByteArray = new byte[length];
        Value value = Values.of(bigByteArray);
        setupForValue(value);
        int hashCode = value.hashCode();

        // when
        writeValue(value);
        // This value is quite large, so null it so that we won't have two of them (the other from reading it)
        value = null;
        bigByteArray = null;

        // then
        Value readValue = readValue(true);
        assertThat(readValue).isInstanceOf(ByteArray.class);
        ByteArray readByteArrayValue = (ByteArray) readValue;
        assertThat(readByteArrayValue.intSize()).isEqualTo(length);
        assertThat(readValue.hashCode()).isEqualTo(hashCode);
    }

    @ParameterizedTest
    @MethodSource("bigValueTypes")
    void shouldProvideTypeRepresentationForBigPointerValueWithoutEagerlyReadingIt(
            ValueType valueType, TypeRepresentation expectedTypeRepresentation) throws IOException {
        // given
        random.withConfiguration(newConfigurationBuilder()
                        .stringLength(50)
                        .arrayLength(50)
                        .build())
                .reset();
        Value value = random.nextValue(valueType);
        setupForValue(value);

        // when
        writeValue(value, true);
        Value readValue = readValue(false);

        // then
        assertThat(readValue).isInstanceOf(PropertyValueFormat.ReadPointerValue.class);
        PropertyValueFormat.ReadPointerValue pointerValue = (PropertyValueFormat.ReadPointerValue) readValue;
        assertThat(pointerValue.typeRepresentation()).isEqualTo(expectedTypeRepresentation);
        verifyNoInteractions(bigValueStore);
    }

    @ParameterizedTest
    @MethodSource("vectorValueTypes")
    void shouldProvideTypeRepresentationForVectorPointerValueWithoutEagerlyReadingIt(
            ValueType valueType, VectorType expectedTypeRepresentation) throws IOException {
        // given
        random.withConfiguration(newConfigurationBuilder()
                        .vectorDimensions(
                                expectedTypeRepresentation.dimensions(), expectedTypeRepresentation.dimensions())
                        .build())
                .reset();
        Value value = random.nextValue(valueType);
        setupForValue(value);

        // when
        VectorValueReaders.VectorValueReader vectorValueReader = mock(VectorValueReaders.VectorValueReader.class);
        writeVector((VectorValue) value);
        when(vectorStores.readerFor(any())).thenReturn(vectorValueReader);
        when(vectorStores.readerFor(any(), anyInt())).thenReturn(vectorValueReader);
        Value readValue = readValue(false);

        // then
        assertThat(readValue).isInstanceOf(PropertyValueFormat.ReadPointerValue.class);
        PropertyValueFormat.ReadPointerValue pointerValue = (PropertyValueFormat.ReadPointerValue) readValue;
        assertThat(pointerValue.typeRepresentation()).isEqualTo(expectedTypeRepresentation);
        verifyNoInteractions(vectorValueReader);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void shouldProvideTypeRepresentationForVectorArrayPointerValueWithoutEagerlyReadingIt(boolean forceBig)
            throws IOException {
        // given
        random.withConfiguration(newConfigurationBuilder()
                        .arrayLength(10)
                        .vectorDimensions(10, 10)
                        .build())
                .reset();
        VectorArray vectorArray = (VectorArray) random.nextValue(ValueType.VECTOR_ARRAY);
        var vectorPointerArray = convertToVectorPointerArray(vectorArray);
        setupForValue(vectorPointerArray);

        // when
        writeValue(vectorPointerArray, forceBig);
        Value readValue = readValue(false);

        // then
        assertThat(readValue).isInstanceOf(PropertyValueFormat.ReadPointerValue.class);
        PropertyValueFormat.ReadPointerValue pointerValue = (PropertyValueFormat.ReadPointerValue) readValue;
        assertThat(pointerValue.typeRepresentation()).isEqualTo(VectorArrayType.INSTANCE);
        if (forceBig) {
            verifyNoInteractions(bigValueStore);
        }
        // and for vectorStores interactions: this test is setup in such a way that if this vector array
        // (the individual vectors in it) would be attempted to be read it would fail with null VectorValueReader.
    }

    private static Stream<Arguments> bigValueTypes() {
        return Stream.of(
                Arguments.of(ValueType.STRING, SchemaValueType.STRING),
                Arguments.of(ValueType.BOOLEAN_ARRAY, SchemaValueType.LIST_BOOLEAN),
                Arguments.of(ValueType.BYTE_ARRAY, SchemaValueType.LIST_INTEGER),
                Arguments.of(ValueType.SHORT_ARRAY, SchemaValueType.LIST_INTEGER),
                Arguments.of(ValueType.INT_ARRAY, SchemaValueType.LIST_INTEGER),
                Arguments.of(ValueType.LONG_ARRAY, SchemaValueType.LIST_INTEGER),
                Arguments.of(ValueType.FLOAT_ARRAY, SchemaValueType.LIST_FLOAT),
                Arguments.of(ValueType.DOUBLE_ARRAY, SchemaValueType.LIST_FLOAT),
                Arguments.of(ValueType.STRING_ARRAY, SchemaValueType.LIST_STRING),
                Arguments.of(ValueType.CHAR_ARRAY, SchemaValueType.LIST_STRING),
                Arguments.of(ValueType.DATE_TIME_ARRAY, SchemaValueType.LIST_ZONED_DATETIME),
                Arguments.of(ValueType.LOCAL_DATE_TIME_ARRAY, SchemaValueType.LIST_LOCAL_DATETIME),
                Arguments.of(ValueType.DATE_ARRAY, SchemaValueType.LIST_DATE),
                Arguments.of(ValueType.TIME_ARRAY, SchemaValueType.LIST_ZONED_TIME),
                Arguments.of(ValueType.LOCAL_TIME_ARRAY, SchemaValueType.LIST_LOCAL_TIME),
                Arguments.of(ValueType.DURATION_ARRAY, SchemaValueType.LIST_DURATION),
                Arguments.of(ValueType.CARTESIAN_POINT_3D_ARRAY, SchemaValueType.LIST_POINT),
                Arguments.of(ValueType.UUID_ARRAY, SchemaValueType.LIST_UUID));
    }

    private static Stream<Arguments> vectorValueTypes() {
        return Stream.of(
                Arguments.of(ValueType.INT8_VECTOR, VectorType.int8Vector(8)),
                Arguments.of(ValueType.INT16_VECTOR, VectorType.int16Vector(16)),
                Arguments.of(ValueType.INT32_VECTOR, VectorType.int32Vector(32)),
                Arguments.of(ValueType.INT64_VECTOR, VectorType.int64Vector(64)),
                Arguments.of(ValueType.FLOAT16_VECTOR, VectorType.float16Vector(Float16Format.FLOAT16, 16)),
                Arguments.of(ValueType.BFLOAT16_VECTOR, VectorType.float16Vector(Float16Format.BFLOAT16, 16)),
                Arguments.of(ValueType.FLOAT32_VECTOR, VectorType.float32Vector(32)),
                Arguments.of(ValueType.FLOAT64_VECTOR, VectorType.float64Vector(32)));
    }
}
