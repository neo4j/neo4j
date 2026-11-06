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
package org.neo4j.internal.blockformat.importer.parsers;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.neo4j.internal.blockformat.importer.exceptions.NotParsableValueException;

class LongParserTest {

    @Test
    void shouldParsePositiveInteger() throws NotParsableValueException {
        assertParsedValue("123", 123L);
        assertParsedValue("00000123", 123L);
        assertParsedValue("0000000000000000000000000000000000000000123", 123L);
    }

    @Test
    void shouldParseNegativeInteger() throws NotParsableValueException {
        assertParsedValue("-123", -123L);
        assertParsedValue("-00000123", -123L);
        assertParsedValue("-0000000000000000000000000000000000000000123", -123L);
    }

    @Test
    void shouldParseZero() throws NotParsableValueException {
        assertParsedValue("0", 0L);
        assertParsedValue("00000", 0L);
        assertParsedValue("0000000000000000000000000000000000000000", 0L);
    }

    @Test
    void shouldParseNegativeZero() throws NotParsableValueException {
        assertParsedValue("-0", 0L);
        assertParsedValue("-00000", 0L);
        assertParsedValue("-0000000000000000000000000000000000000000", 0L);
    }

    @Test
    void shouldParseLargePositiveNumber() throws NotParsableValueException {
        assertParsedValue(String.valueOf(Long.MAX_VALUE), Long.MAX_VALUE);
    }

    @ParameterizedTest
    @ValueSource(longs = {Long.MIN_VALUE, Long.MIN_VALUE + 1, Long.MIN_VALUE + 10})
    void shouldParseLargeNegativeNumbers(long value) throws NotParsableValueException {
        assertParsedValue(String.valueOf(value), value);
    }

    @Test
    void shouldParseWithLeadingWhitespace() throws NotParsableValueException {
        assertParsedValue("  123", 123L);
        assertParsedValue("  0000123", 123L);
        assertParsedValue("  0000000000000000000000000000000000000000123", 123L);
        assertParsedValue("\t456", 456L);
        assertParsedValue(" \t 789", 789L);
        assertParsedValue("  -0000000000000000000000000000000000000000123", -123L);
    }

    @Test
    void shouldParseWithTrailingWhitespace() throws NotParsableValueException {
        assertParsedValue("123  ", 123L);
        assertParsedValue("0000123  ", 123L);
        assertParsedValue("0000000000000000000000000000000000000000123  ", 123L);
        assertParsedValue("456\t", 456L);
        assertParsedValue("789 \t ", 789L);
        assertParsedValue("123456789 \t \r", 123456789L);
        assertParsedValue("-0000000000000000000000000000000000000000123  ", -123L);
    }

    @Test
    void shouldParseWithLeadingAndTrailingWhitespace() throws NotParsableValueException {
        assertParsedValue("  123  ", 123L);
        assertParsedValue("  0000123  ", 123L);
        assertParsedValue("  0000000000000000000000000000000000000000123  ", 123L);
        assertParsedValue("\t-456\t", -456L);
        assertParsedValue("  -0000000000000000000000000000000000000000123  ", -123L);
    }

    @Test
    void shouldThrowOnEmptyString() {
        assertThrowsNotParsableValue("");
    }

    @Test
    void shouldThrowOnWhitespaceOnly() {
        assertThrowsNotParsableValue("   ");
        assertThrowsNotParsableValue(" \t \r \n");
    }

    @Test
    void shouldThrowOnMinusSignOnly() {
        assertThrowsNotParsableValue("-");
    }

    @Test
    void shouldThrowOnMinusSignWithWhitespace() {
        assertThrowsNotParsableValue("- ");
        assertThrowsNotParsableValue(" - ");
    }

    @Test
    void shouldThrowOnNonNumericCharacters() {
        assertThrowsNotParsableValue("abc");
        assertThrowsNotParsableValue("12a34");
        assertThrowsNotParsableValue("1.23");
    }

    @Test
    void shouldThrowOnMultipleMinusSigns() {
        assertThrowsNotParsableValue("--123");
    }

    @Test
    void shouldThrowOnPlusSign() {
        assertThrowsNotParsableValue("+123");
    }

    @ParameterizedTest
    @MethodSource
    void numberOverflows(String input) {
        assertThatThrownBy(() -> parse(input)).isInstanceOf(NotParsableValueException.class);
    }

    private void assertParsedValue(String input, long expected) throws NotParsableValueException {
        assertThat(parse(input)).isEqualTo(expected);
    }

    private void assertThrowsNotParsableValue(String input) {
        assertThatThrownBy(() -> parse(input)).isInstanceOf(NotParsableValueException.class);
    }

    private static Stream<String> numberOverflows() {
        var longMin = BigInteger.valueOf(Long.MIN_VALUE);
        var longMax = BigInteger.valueOf(Long.MAX_VALUE);
        return Stream.of(
                longMax.add(BigInteger.ONE).toString(),
                longMax.add(BigInteger.TEN).toString(),
                // 2^64 + 5 wraps twice around zero and lands back on a small positive value, bypassing a sign-only
                // overflow check.
                BigInteger.TWO.pow(64).add(BigInteger.valueOf(5)).toString(),
                Long.MAX_VALUE + "0",
                Long.MAX_VALUE + "0000",
                Long.MAX_VALUE + "0000000000000000000000000000000000000000000000000000",
                longMin.subtract(BigInteger.ONE).toString(),
                longMin.subtract(BigInteger.TEN).toString());
    }

    private static long parse(String input) throws NotParsableValueException {
        var buffer = ByteBuffer.wrap(input.getBytes(UTF_8));
        return LongParser.parse(buffer, 0, buffer.capacity());
    }
}
