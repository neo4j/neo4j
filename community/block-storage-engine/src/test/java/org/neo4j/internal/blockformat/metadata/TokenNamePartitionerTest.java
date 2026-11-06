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
package org.neo4j.internal.blockformat.metadata;

import static org.assertj.core.api.Assertions.assertThat;
import static org.neo4j.internal.blockformat.metadata.TokenLayout.BYTES_PER_PARTITION;
import static org.neo4j.internal.blockformat.metadata.TokenNamePartitioner.needsPartitioning;
import static org.neo4j.internal.blockformat.metadata.TokenNamePartitioner.numberOfPartitions;

import org.junit.jupiter.api.Test;
import org.neo4j.string.UTF8;

class TokenNamePartitionerTest {
    @Test
    void shouldHandlePartitionBorders() {
        for (int i = 1; i < TokenLayout.MAX_PARTITIONS; i++) {
            String name = "a".repeat(BYTES_PER_PARTITION * i);
            int numberOfPartitions = numberOfPartitions(name);
            assertThat(numberOfPartitions).isEqualTo(i);
            assertThat(numberOfPartitions(name + "a")).isEqualTo(numberOfPartitions + 1);
        }
    }

    @Test
    void threeByteUTF8CorrectlyPartitioned() {
        String chineseCodePoint = "中"; // 3 bytes in UTF-8, 1 char

        int numberOfCodePoints = BYTES_PER_PARTITION / 3 + 1;
        assertThat(numberOfCodePoints).isLessThan(BYTES_PER_PARTITION / Character.BYTES);
        String string = chineseCodePoint.repeat(numberOfCodePoints);
        byte[] bytes = UTF8.encode(string);

        assertThat(string.length()).isLessThan(BYTES_PER_PARTITION / Character.BYTES);
        assertThat(bytes.length).isGreaterThan(BYTES_PER_PARTITION);

        assertThat(numberOfPartitions(string)).isEqualTo(2);
    }

    @Test
    void emptyAndSingleCharacterStrings() {
        assertThat(numberOfPartitions("")).isEqualTo(1);
        assertThat(needsPartitioning("")).isFalse();

        assertThat(numberOfPartitions("a")).isEqualTo(1);
        assertThat(needsPartitioning("a")).isFalse();

        assertThat(numberOfPartitions("д")).isEqualTo(1);
        assertThat(needsPartitioning("д")).isFalse();

        assertThat(numberOfPartitions("中")).isEqualTo(1);
        assertThat(needsPartitioning("中")).isFalse();

        assertThat(numberOfPartitions("😀")).isEqualTo(1);
        assertThat(needsPartitioning("😀")).isFalse();
    }

    @Test
    void utf8CodePointsWithDifferentByteSizesArePartitionedCorrectly() {
        // ASCII
        testPartitioning("a", 1);
        // Cyrillic
        testPartitioning("ї", 2);
        // Chinese
        testPartitioning("中", 3);
        // Emoji
        testPartitioning("😀", 4);
    }

    private void testPartitioning(String codePoint, int bytesPerCodePoint) {
        assertThat(UTF8.encode(codePoint).length).isEqualTo(bytesPerCodePoint);

        int count = BYTES_PER_PARTITION / bytesPerCodePoint;

        // Fits in 1 partition
        String s1 = codePoint.repeat(count);
        assertThat(numberOfPartitions(s1)).isEqualTo(1);
        assertThat(needsPartitioning(s1)).isFalse();

        // Needs 2 partitions
        String s2 = codePoint.repeat(count + 1);
        assertThat(numberOfPartitions(s2)).isEqualTo(2);
        assertThat(needsPartitioning(s2)).isTrue();

        // Fits in 2 partitions
        String s3 = codePoint.repeat(count * 2);
        assertThat(numberOfPartitions(s3)).isEqualTo(2);

        // Needs 3 partitions
        String s4 = codePoint.repeat(count * 3);
        assertThat(numberOfPartitions(s4)).isEqualTo(3);
    }
}
