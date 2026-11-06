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

import java.util.Arrays;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;
import org.neo4j.graphdb.Vector;
import org.neo4j.values.storable.VectorValue;

class VectorStoreIdTypeTest {

    @Test
    void uniqueIdChecksOut() {
        var actualIds = Arrays.stream(Vector.CoordinateType.values())
                .flatMap(coordinateType -> IntStream.range(
                                VectorValue.MIN_VECTOR_DIMENSIONS, VectorValue.MAX_VECTOR_DIMENSIONS + 1)
                        .mapToObj(dimension -> new VectorStoreIdType(coordinateType, dimension).uniqueId()))
                .toList();
        var allExpectedIds = IntStream.range(0, actualIds.size()).boxed().toList();

        assertThat(actualIds).containsExactlyInAnyOrderElementsOf(allExpectedIds);
    }
}
