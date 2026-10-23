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
package org.neo4j.importing.sleipnir.csv;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Test;

class CsvStreamFactoryTest {
    @Test
    void handsOutADualBitmaskStreamThatCountsRows() {
        DualBitmaskCsvStream stream = CsvStreamFactory.createDualBitmask(Dialect.defaults());
        byte[] data = "a\nb\n".getBytes(StandardCharsets.UTF_8);

        stream.indexBitmasks(
                ByteBuffer.wrap(data).order(ByteOrder.LITTLE_ENDIAN),
                new long[stream.destinationCapacityFor(data.length)]);

        assertThat(stream.rowCount()).isEqualTo(2);
    }

    @Test
    void emitsInterleavedSeparatorAndLineEndingMasks() {
        // The dual-mask layout is a contract with the cursor, so assert the shape, not just the type.
        DualBitmaskCsvStream stream = CsvStreamFactory.createDualBitmask(Dialect.defaults());
        byte[] data = "a,b\n".getBytes(StandardCharsets.UTF_8);
        long[] destination = new long[stream.destinationCapacityFor(data.length)];

        int count = stream.indexBitmasks(ByteBuffer.wrap(data).order(ByteOrder.LITTLE_ENDIAN), destination);

        assertThat(count).isEqualTo(2);
        assertThat(destination[0]).isEqualTo(1L << 1);
        assertThat(destination[1]).isEqualTo(1L << 3);
        assertThat(stream.rowCount()).isEqualTo(1);
    }

    @Test
    void namesTheScanItActuallyBuilds() {
        // The provider can load and still decline its vector path, so compare against a built stream.
        String name = CsvStreamFactory.scanName();
        CsvStream stream = CsvStreamFactory.createDualBitmask(Dialect.defaults());

        if (stream instanceof SWARDualBitmaskCsvStream) {
            assertThat(name).startsWith(CsvStreamFactory.SWAR);
            assertThat(name)
                    .as("a fallback that does not say why is the bug this method exists to prevent")
                    .contains(" - ");
        } else {
            assertThat(name)
                    .as(
                            "built %s, so it must not report the fallback",
                            stream.getClass().getSimpleName())
                    .doesNotStartWith(CsvStreamFactory.SWAR);
            assertThat(stream.getClass().getSimpleName()).contains(name);
        }
    }

    @Test
    void rejectsMultiByteSeparators() {
        assertThatThrownBy(() -> CsvStreamFactory.createDualBitmask(new Dialect('√', '"', false)))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
