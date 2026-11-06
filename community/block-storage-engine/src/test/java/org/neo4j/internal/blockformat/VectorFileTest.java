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
import static org.assertj.core.api.Assumptions.assumeThat;
import static org.neo4j.graphdb.Vector.CoordinateType.FLOAT32;
import static org.neo4j.graphdb.Vector.CoordinateType.FLOAT64;
import static org.neo4j.graphdb.Vector.CoordinateType.INTEGER16;
import static org.neo4j.graphdb.Vector.CoordinateType.INTEGER32;
import static org.neo4j.graphdb.Vector.CoordinateType.INTEGER64;
import static org.neo4j.graphdb.Vector.CoordinateType.INTEGER8;

import java.util.Optional;
import java.util.stream.Stream;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

@SuppressWarnings("OptionalUsedAsFieldOrParameterType")
class VectorFileTest {

    private static Stream<Arguments> fileNamesAndVectors() {
        return Stream.of(
                Arguments.of("block.vector_int8_1.db", Optional.of(new VectorFile(INTEGER8, 1))),
                Arguments.of("block.vector_int8_10.db", Optional.of(new VectorFile(INTEGER8, 10))),
                Arguments.of("block.vector_int8_4096.db", Optional.of(new VectorFile(INTEGER8, 4096))),
                Arguments.of("block.vector_int8_10000.db", Optional.empty()),
                Arguments.of("block.vector_int16_1.db", Optional.of(new VectorFile(INTEGER16, 1))),
                Arguments.of("block.vector_int32_1.db", Optional.of(new VectorFile(INTEGER32, 1))),
                Arguments.of("block.vector_int64_1.db", Optional.of(new VectorFile(INTEGER64, 1))),
                Arguments.of("block.vector_float32_1.db", Optional.of(new VectorFile(FLOAT32, 1))),
                Arguments.of("block.vector_float64_1.db", Optional.of(new VectorFile(FLOAT64, 1))),
                Arguments.of("block.vector_FLOAT64_1.db", Optional.empty()),
                Arguments.of("block.vector_double_1.db", Optional.empty()),
                Arguments.of("block.vector_integer8_1.db", Optional.empty()),
                Arguments.of("block.vector_float64_1", Optional.empty()),
                Arguments.of("vector_float64_1.db", Optional.empty()));
    }

    @SuppressWarnings("OptionalGetWithoutIsPresent")
    @ParameterizedTest
    @MethodSource("fileNamesAndVectors")
    void getName(String expectedFileName, Optional<VectorFile> maybeVectorFile) {
        assumeThat(maybeVectorFile).isPresent();
        assertThat(maybeVectorFile.get().getName()).isEqualTo(expectedFileName);
    }
}
