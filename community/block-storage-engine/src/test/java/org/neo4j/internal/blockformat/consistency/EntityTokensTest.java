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
package org.neo4j.internal.blockformat.consistency;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.stream.LongStream;
import org.eclipse.collections.api.factory.Sets;
import org.junit.jupiter.api.Test;
import org.neo4j.common.EntityType;
import org.neo4j.internal.blockformat.BlockStorageIndexingBehaviour;
import org.neo4j.internal.blockformat.consistency.IndexValuesConsistencyChecker.EntityTokens;
import org.neo4j.kernel.impl.index.schema.EntityTokenRangeImpl;
import org.neo4j.kernel.impl.index.schema.TokenIndexFormatFactory;

class EntityTokensTest {
    @Test
    void additionalIndexTokensAreFilteredToThePartitionRegardlessOfIterationOrder() {
        var idLayout = TokenIndexFormatFactory.select(
                        Sets.immutable.empty(), EntityType.NODE, new BlockStorageIndexingBehaviour(64))
                .idLayout();
        int range = 1;
        long rangeStart = idLayout.firstIdOfRange(range);
        long rangeEnd = idLayout.firstIdOfRange(range + 1);
        long partitionEnd = rangeStart + (rangeEnd - rangeStart) / 2;

        int[][] tokens = new int[Math.toIntExact(rangeEnd - rangeStart)][];
        for (var i = 0; i < tokens.length; i++) {
            tokens[i] = new int[] {1};
        }
        var tokenRange = new EntityTokenRangeImpl(range, tokens, EntityType.NODE, idLayout);
        assertThat(tokenRange.covers(partitionEnd - 1) && tokenRange.covers(partitionEnd))
                .as("the partition end lies inside the token range")
                .isTrue();

        assertThat(new EntityTokens(tokenRange)
                        .additionalIndexTokens(0, partitionEnd)
                        .toSortedArray())
                .containsExactly(LongStream.range(rangeStart, partitionEnd).toArray());
        assertThat(new EntityTokens(tokenRange)
                        .additionalIndexTokens(partitionEnd, 2 * partitionEnd)
                        .toSortedArray())
                .containsExactly(LongStream.range(partitionEnd, rangeEnd).toArray());
    }
}
