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
package org.neo4j.collection;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Arrays;
import java.util.concurrent.ThreadLocalRandom;
import org.eclipse.collections.api.factory.primitive.IntLists;
import org.eclipse.collections.api.list.primitive.MutableIntList;
import org.eclipse.collections.impl.block.factory.Comparators;
import org.junit.jupiter.api.Test;
import org.neo4j.function.ThrowingSupplier;

class LoserTreeMergeSortTest {
    @Test
    void shouldCorrectlyExposeWinnerIndex() {
        // given
        int[][] partData = new int[][] {
            {1, 5, 7},
            {6, 8, 10},
            {3, 4, 12}
        };
        LoserTree<Integer, RuntimeException> mergeSort = new LoserTree<>(
                Comparators.naturalOrder(),
                Arrays.stream(partData).map(LoserTreeMergeSortTest::asSource).toList());

        // when/then
        assertNextValueAndWinnerIndex(mergeSort, 1, 0);
        assertNextValueAndWinnerIndex(mergeSort, 3, 2);
        assertNextValueAndWinnerIndex(mergeSort, 4, 2);
        assertNextValueAndWinnerIndex(mergeSort, 5, 0);
        assertNextValueAndWinnerIndex(mergeSort, 6, 1);
        assertNextValueAndWinnerIndex(mergeSort, 7, 0);
        assertNextValueAndWinnerIndex(mergeSort, 8, 1);
        assertNextValueAndWinnerIndex(mergeSort, 10, 1);
        assertNextValueAndWinnerIndex(mergeSort, 12, 2);
        assertThat(mergeSort.get()).isNull();
    }

    private void assertNextValueAndWinnerIndex(
            LoserTree<Integer, RuntimeException> mergeSort, int expectedValue, int expectedWinnerIndex) {
        assertThat(mergeSort.get()).isEqualTo(expectedValue);
        assertThat(mergeSort.winnerIndex()).isEqualTo(expectedWinnerIndex);
    }

    @Test
    void shouldMergeMultipleSources() {
        // given
        var rng = ThreadLocalRandom.current();
        int numParts = rng.nextInt(30, 50);
        int[][] partData = new int[numParts][];
        for (int i = 0; i < numParts; i++) {
            int[] part = new int[rng.nextInt(10, 100)];
            for (int j = 0; j < part.length; j++) {
                part[j] = rng.nextInt();
            }
            Arrays.sort(part);
            partData[i] = part;
        }

        // when
        LoserTree<Integer, RuntimeException> mergeSort = new LoserTree<>(
                Comparators.naturalOrder(),
                Arrays.stream(partData).map(LoserTreeMergeSortTest::asSource).toList());

        // then
        Integer prev = null;
        Integer next;
        MutableIntList expected = IntLists.mutable.empty();
        for (int[] part : partData) {
            expected.addAll(IntLists.mutable.of(part));
        }
        MutableIntList actual = IntLists.mutable.empty();
        while ((next = mergeSort.get()) != null) {
            if (prev != null) {
                assertThat(next).isGreaterThanOrEqualTo(prev);
            }
            prev = next;
            actual.add(next);
        }
        assertThat(actual.toArray()).isEqualTo(expected.toSortedArray());
    }

    private static ThrowingSupplier<Integer, RuntimeException> asSource(int[] part) {
        return new ThrowingSupplier<>() {
            private int index = 0;

            @Override
            public Integer get() throws RuntimeException {
                if (index >= part.length) {
                    return null;
                }
                return part[index++];
            }
        };
    }
}
