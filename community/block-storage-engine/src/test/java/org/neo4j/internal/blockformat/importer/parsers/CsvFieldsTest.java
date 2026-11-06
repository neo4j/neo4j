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

import java.nio.ByteBuffer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class CsvFieldsTest {

    private static final char QUOTE = '"';

    @ParameterizedTest
    @ValueSource(strings = {"", "\r", "\"\"", "\"\"\r"})
    void shouldRecognizeFieldWithoutValue(String field) {
        assertThat(hasNoValue(field, false)).isTrue();
        assertThat(hasNoValue(field, true)).isTrue();
    }

    @ParameterizedTest
    @ValueSource(strings = {"0", "-1", "abc", "\"0\"", " 0 ", "\" \"", "\"\"\"\""})
    void shouldRecognizeFieldWithValue(String field) {
        assertThat(hasNoValue(field, false)).isFalse();
        assertThat(hasNoValue(field, true)).isFalse();
    }

    @ParameterizedTest
    @ValueSource(strings = {" ", "\t", " \t ", " \r", " \"\" "})
    void shouldOnlyIgnoreSurroundingWhitespaceWhenTrimming(String field) {
        assertThat(hasNoValue(field, false)).isFalse();
        assertThat(hasNoValue(field, true)).isTrue();
    }

    @Test
    void shouldReportValueBoundsWithoutTrimming() {
        ByteBuffer buffer = utf8(" a \r");
        int start = CsvFields.valueStart(buffer, 0, buffer.capacity(), false);
        assertThat(start).isZero();
        // Only the '\r' is not part of the value.
        assertThat(CsvFields.valueEnd(buffer, start, buffer.capacity(), false)).isEqualTo(3);
    }

    @Test
    void shouldReportValueBoundsWhenTrimming() {
        ByteBuffer buffer = utf8(" a \r");
        int start = CsvFields.valueStart(buffer, 0, buffer.capacity(), true);
        assertThat(start).isOne();
        assertThat(CsvFields.valueEnd(buffer, start, buffer.capacity(), true)).isEqualTo(2);
    }

    private static boolean hasNoValue(String field, boolean trimStrings) {
        ByteBuffer buffer = utf8(field);
        return CsvFields.hasNoValue(buffer, 0, buffer.capacity(), QUOTE, trimStrings);
    }

    private static ByteBuffer utf8(String field) {
        return ByteBuffer.wrap(field.getBytes(UTF_8));
    }
}
