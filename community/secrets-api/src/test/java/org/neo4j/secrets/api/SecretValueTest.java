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
package org.neo4j.secrets.api;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Test;

class SecretValueTest {
    @Test
    void shouldHoldCharValue() {
        SecretValue value = SecretValue.fromChars("s3cret".toCharArray());
        assertThat(value.isZeroed()).isFalse();
        assertThat(value.valueAsChars()).isEqualTo("s3cret".toCharArray());
        value.close();
    }

    @Test
    void shouldHoldByteValue() {
        SecretValue value = SecretValue.fromBytes(new byte[] {1, 2, 3});
        assertThat(value.valueAsBytes()).isEqualTo(new byte[] {1, 2, 3});
        value.close();
    }

    @Test
    void shouldReadCharsAndBytesFromACharsValue() {
        SecretValue value = SecretValue.fromChars("s3crët".toCharArray());

        assertThat(value.valueAsChars()).isEqualTo("s3crët".toCharArray());
        assertThat(value.valueAsBytes()).isEqualTo("s3crët".getBytes(StandardCharsets.UTF_8));

        value.close();
    }

    @Test
    void shouldReadCharsAndBytesFromABytesValue() {
        SecretValue value = SecretValue.fromBytes("s3crët".getBytes(StandardCharsets.UTF_8));

        assertThat(value.valueAsChars()).isEqualTo("s3crët".toCharArray());
        assertThat(value.valueAsBytes()).isEqualTo("s3crët".getBytes(StandardCharsets.UTF_8));

        value.close();
    }

    @Test
    void shouldGiveACopySoTheCallerCanZeroIt() {
        SecretValue value = SecretValue.fromChars("s3cret".toCharArray());
        char[] copy = value.valueAsChars();
        copy[0] = 'X';
        assertThat(value.valueAsChars()).isEqualTo("s3cret".toCharArray());
        value.close();
    }

    @Test
    void shouldZeroOnClose() {
        char[] chars = "s3cret".toCharArray();
        SecretValue value = SecretValue.fromChars(chars);

        value.close();

        assertThat(value.isZeroed()).isTrue();
        assertThat(chars).containsOnly('\0');
    }

    @Test
    void shouldThrowWhenReadingAZeroedValue() {
        SecretValue value = SecretValue.fromBytes(new byte[] {1, 2, 3});
        value.close();

        assertThatThrownBy(value::valueAsChars).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(value::valueAsBytes).isInstanceOf(IllegalStateException.class);
    }

    @Test
    void shouldTolerateClosingTwice() {
        SecretValue value = SecretValue.fromChars("s3cret".toCharArray());

        value.close();
        value.close();

        assertThat(value.isZeroed()).isTrue();
    }

    @Test
    void shouldNeverPrintTheContents() {
        SecretValue value = SecretValue.fromChars("s3cret".toCharArray());

        assertThat(value).hasToString("***");

        value.close();
    }
}
