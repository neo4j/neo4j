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
package org.neo4j.internal.batchimport.cache.idmapping.string;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;

import org.junit.jupiter.api.Test;

class LongEncoderTest {
    @Test
    void shouldProperlyEncodeLength() {
        // GIVEN
        Encoder encoder = new LongEncoder();

        // WHEN
        long a = encoder.encode(1L << 25);
        long b = encoder.encode(1L << 28);

        // THEN
        assertThat(b).isNotEqualTo(a);
    }

    @Test
    void shouldThrowOnEncodingTooLargeID() {
        // GIVEN
        Encoder encoder = new LongEncoder();

        // WHEN
        long invalidValue = 0x01ABC123_4567890FL;

        // THEN
        assertThatExceptionOfType(ArithmeticException.class)
                .isThrownBy(() -> encoder.encode(invalidValue))
                .withMessageContaining("0 <= id <=");
    }

    @Test
    void shouldThrowOnEncodingNegativeID() {
        // GIVEN
        Encoder encoder = new LongEncoder();

        // WHEN
        long invalidValue = -1;

        // THEN
        assertThatExceptionOfType(ArithmeticException.class)
                .isThrownBy(() -> encoder.encode(invalidValue))
                .withMessageContaining("0 <= id <=");
    }

    @Test
    void shouldEncodeMaxUsableIdButRejectFirstReservedId() {
        // GIVEN
        Encoder encoder = new LongEncoder();

        // WHEN/THEN the largest value that fits in the id bits encodes, the next one steals a reserved bit
        assertThatCode(() -> encoder.encode(LongEncoder.ID_BITS)).doesNotThrowAnyException();
        assertThatExceptionOfType(ArithmeticException.class)
                .isThrownBy(() -> encoder.encode(LongEncoder.ID_BITS + 1))
                .withMessage("Invalid integer ID %d, it must be 0 <= id <= %d"
                        .formatted(LongEncoder.ID_BITS + 1, LongEncoder.ID_BITS));
    }
}
