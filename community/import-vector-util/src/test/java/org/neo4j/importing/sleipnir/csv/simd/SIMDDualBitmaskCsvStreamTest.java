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

import static org.junit.jupiter.api.Named.named;

import java.util.stream.Stream;
import org.junit.jupiter.api.Named;
import org.neo4j.importing.sleipnir.csv.DualBitmaskCsvStream;
import org.neo4j.importing.sleipnir.csv.testing.DualBitmaskCsvStreamContract;
import org.neo4j.importing.sleipnir.csv.testing.StreamConstructor;

class SIMDDualBitmaskCsvStreamTest extends DualBitmaskCsvStreamContract {
    @Override
    protected Stream<Named<StreamConstructor<DualBitmaskCsvStream>>> streams() {
        return Stream.of(
                named("SIMD256", SIMD256DualBitmaskCsvStream::new), named("SIMD512", SIMD512DualBitmaskCsvStream::new));
    }
}
