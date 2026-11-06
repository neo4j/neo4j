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

import java.nio.ByteBuffer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.neo4j.internal.blockformat.importer.exceptions.NotParsableValueException;

class IntParserTest {

    @Test
    void shouldParseIntegers() throws NotParsableValueException {
        assertThat(parse("0")).isEqualTo(0);
        assertThat(parse("123")).isEqualTo(123);
        assertThat(parse("-123")).isEqualTo(-123);
        assertThat(parse(String.valueOf(Integer.MAX_VALUE))).isEqualTo(Integer.MAX_VALUE);
        assertThat(parse(String.valueOf(Integer.MIN_VALUE))).isEqualTo(Integer.MIN_VALUE);
    }

    @Test
    void shouldThrowOnNonNumericCharacters() {
        assertThatThrownBy(() -> parse("abc")).isInstanceOf(NotParsableValueException.class);
    }

    @ParameterizedTest
    @ValueSource(strings = {"3000000000", "-3000000000"})
    void shouldThrowWithValueInMessageOnIntOverflow(String input) {
        assertThatThrownBy(() -> parse(input))
                .isInstanceOf(NotParsableValueException.class)
                .hasMessage("Value " + input + " is too big to be represented as int");
    }

    private static int parse(String input) throws NotParsableValueException {
        var buffer = ByteBuffer.wrap(input.getBytes(UTF_8));
        return IntParser.parse(buffer, 0, buffer.capacity());
    }
}
