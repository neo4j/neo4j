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

import jdk.incubator.vector.ByteVector;
import org.neo4j.importing.sleipnir.csv.CsvStreamProvider;
import org.neo4j.importing.sleipnir.csv.Dialect;
import org.neo4j.importing.sleipnir.csv.DualBitmaskCsvStream;
import org.neo4j.importing.sleipnir.csv.OffsetCsvStream;

public class SIMDCsvStreamProvider implements CsvStreamProvider {
    enum Width {
        SIMD512,
        SIMD256
    }

    /**
     * The widest vectors the JIT maps onto native instructions, rather than synthesizing from narrower ones, or
     * null if none of them is 256 bits or more.
     */
    static final Width WIDTH = nativeWidth();

    private static Width nativeWidth() {
        int bits = ByteVector.SPECIES_PREFERRED.vectorBitSize();
        if (bits >= ByteVector.SPECIES_512.vectorBitSize()) {
            return Width.SIMD512;
        }
        return bits >= ByteVector.SPECIES_256.vectorBitSize() ? Width.SIMD256 : null;
    }

    public SIMDCsvStreamProvider() {
        if (WIDTH == null) {
            throw new UnsupportedOperationException("no native 256-bit datapath");
        }
    }

    @Override
    public OffsetCsvStream create(Dialect dialect) {
        return switch (WIDTH) {
            case SIMD512 -> new SIMD512CsvStream(dialect);
            case SIMD256 -> new SIMD256CsvStream(dialect);
        };
    }

    @Override
    public DualBitmaskCsvStream createDualBitmask(Dialect dialect) {
        return switch (WIDTH) {
            case SIMD512 -> new SIMD512DualBitmaskCsvStream(dialect);
            case SIMD256 -> new SIMD256DualBitmaskCsvStream(dialect);
        };
    }

    @Override
    public String scanName() {
        return WIDTH.name();
    }
}
