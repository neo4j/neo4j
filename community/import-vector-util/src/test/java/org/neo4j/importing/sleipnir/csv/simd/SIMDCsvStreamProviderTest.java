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
package org.neo4j.importing.sleipnir.csv.simd;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import org.neo4j.importing.sleipnir.csv.CsvStream;
import org.neo4j.importing.sleipnir.csv.CsvStreamFactory;
import org.neo4j.importing.sleipnir.csv.Dialect;
import org.neo4j.importing.sleipnir.csv.DualBitmaskCsvStream;
import org.neo4j.importing.sleipnir.csv.SWARCsvStream;
import org.neo4j.importing.sleipnir.csv.SWARDualBitmaskCsvStream;

class SIMDCsvStreamProviderTest {
    @Test
    void loadsTheBestAvailableOffsetStream() {
        CsvStream csvStream = CsvStreamFactory.create(Dialect.defaults());

        switch (SIMDCsvStreamProvider.WIDTH) {
            case SIMD512 -> assertThat(csvStream).isInstanceOf(SIMD512CsvStream.class);
            case SIMD256 -> assertThat(csvStream).isInstanceOf(SIMD256CsvStream.class);
            case null -> assertThat(csvStream).isExactlyInstanceOf(SWARCsvStream.class);
        }
    }

    @Test
    void loadsTheBestAvailableDualBitmaskStream() {
        DualBitmaskCsvStream csvStream = CsvStreamFactory.createDualBitmask(Dialect.defaults());

        switch (SIMDCsvStreamProvider.WIDTH) {
            case SIMD512 -> assertThat(csvStream).isInstanceOf(SIMD512DualBitmaskCsvStream.class);
            case SIMD256 -> assertThat(csvStream).isInstanceOf(SIMD256DualBitmaskCsvStream.class);
            case null -> assertThat(csvStream).isInstanceOf(SWARDualBitmaskCsvStream.class);
        }
    }
}
