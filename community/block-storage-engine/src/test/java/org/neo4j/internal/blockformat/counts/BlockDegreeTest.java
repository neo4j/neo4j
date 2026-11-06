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
package org.neo4j.internal.blockformat.counts;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.Map;
import java.util.TreeMap;
import org.junit.jupiter.api.Test;
import org.neo4j.internal.blockformat.counts.BlockDegree.DegreeDelta;
import org.neo4j.test.RandomSupport;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.RandomSupportExtension;

@RandomSupportExtension
class BlockDegreeTest {

    @Inject
    private RandomSupport random;

    @Test
    void fusedIncrementAndCompactionMatchesTheTwoStepEquivalent() {
        for (int round = 0; round < 500; round++) {
            var degree = randomDegree();
            long transactionId = random.nextLong(1, 40);
            long chunkId = random.nextLong(0, 5);
            long delta = random.nextLong(-10, 10);
            long horizon = random.nextLong(0, transactionId);

            var fused = degree.with(transactionId, chunkId, delta, horizon);
            var twoStep = degree.with(transactionId, chunkId, delta).compact(horizon);

            assertThat(fused.asMap())
                    .as(
                            "increment tx=%d chunk=%d delta=%d at horizon %d of %s",
                            transactionId, chunkId, delta, horizon, degree)
                    .isEqualTo(twoStep.asMap());
            assertThat(fused.isOrdered()).isTrue();
        }
    }

    @Test
    void fusedIncrementKeepsASingleEntryPerVisibleTransaction() {
        var degree = BlockDegree.FullDegree.EMPTY;
        long horizon = 0;
        for (long transactionId = 1; transactionId <= 1_000; transactionId++) {
            degree = degree.with(transactionId, transactionId, 1, horizon);
            horizon = transactionId;
        }

        assertThat(degree.size()).isEqualTo(2);
        assertThat(degree.totalSum()).isEqualTo(1_000);
    }

    @Test
    void fusedIncrementDoesNotCompactWhatIsStillVisible() {
        var degree = BlockDegree.FullDegree.EMPTY;
        for (long transactionId = 1; transactionId <= 10; transactionId++) {
            degree = degree.with(transactionId, transactionId, 1, 0);
        }

        assertThat(degree.size()).isEqualTo(10);
        assertThat(degree.totalSum()).isEqualTo(10);
    }

    @Test
    void fusedIncrementCombinesIntoAnExistingTransaction() {
        var degree = BlockDegree.FullDegree.of(new TreeMap<>(Map.of(
                10L, new DegreeDelta(1, 5, false),
                20L, new DegreeDelta(2, 7, false))));

        var updated = degree.with(20L, 5L, 3L, 10L);

        assertThat(updated.asMap()).containsOnlyKeys(10L, 20L);
        assertThat(updated.asMap().get(10L)).isEqualTo(new DegreeDelta(1, 5, true));
        assertThat(updated.asMap().get(20L)).isEqualTo(new DegreeDelta(5, 10, false));
    }

    @Test
    void fusedIncrementRejectsATransactionThatTheHorizonHasPassed() {
        var degree = BlockDegree.FullDegree.single(10, 0, 1, false);

        assertThatThrownBy(() -> degree.with(10, 0, 1, 10)).isInstanceOf(IllegalStateException.class);
    }

    private BlockDegree.FullDegree randomDegree() {
        var deltas = new TreeMap<Long, DegreeDelta>();
        int entries = random.nextInt(0, 8);
        long transactionId = 0;
        for (int i = 0; i < entries; i++) {
            transactionId += random.nextLong(1, 6);
            deltas.put(
                    transactionId,
                    new DegreeDelta(random.nextLong(0, 5), random.nextLong(-10, 10), i == 0 && random.nextBoolean()));
        }
        return BlockDegree.FullDegree.of(deltas);
    }
}
