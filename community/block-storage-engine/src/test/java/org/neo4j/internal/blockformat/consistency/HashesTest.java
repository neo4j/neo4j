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

import java.util.Random;
import org.junit.jupiter.api.Test;
import org.neo4j.io.ByteUnit;
import org.neo4j.test.Race;
import org.neo4j.test.RandomSupport;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.RandomSupportExtension;

@RandomSupportExtension
class HashesTest {
    @Inject
    private RandomSupport random;

    @Test
    void batchedHashingHasSameEndResultAsIndividualHashing() {
        // given
        var maxNumberOfRanges = 10;
        var hashes = new Hashes(2, maxNumberOfRanges * 1_000, maxNumberOfRanges);

        // when
        var numberOfUpdates = 1_000;
        batchOfUpdates(maxNumberOfRanges, hashes, numberOfUpdates, random.seed(), 0);

        var rng = new Random(random.seed());
        var client = hashes.newClient();
        for (var i = 0; i < numberOfUpdates; i++) {
            client.update(1, rng.nextInt(maxNumberOfRanges), rng.nextLong(), rng.nextLong());
            // use random, not rng... we want same rng as above
            if (random.nextFloat() < 0.1) {
                client.close();
                client = hashes.newClient();
            }
        }
        client.close();

        // then
        assertHashesMatches(hashes, 0, 1);
    }

    @Test
    void concurrentUpdatesHasSameEndResultAsSingleThreadedUpdates() {
        // given
        var maxNumberOfRanges = 10;
        var hashes = new Hashes(2, maxNumberOfRanges * 1_000, maxNumberOfRanges);
        var numberOfUpdatesPerThread = 1_000;
        var numThreads = 4;

        // when
        var race = new Race();
        race.addContestants(
                numThreads,
                c -> () -> batchOfUpdates(maxNumberOfRanges, hashes, numberOfUpdatesPerThread, random.seed() + c, 0));
        race.goUnchecked();

        // and when
        for (var i = 0; i < numThreads; i++) {
            batchOfUpdates(maxNumberOfRanges, hashes, numberOfUpdatesPerThread, random.seed() + i, 1);
        }

        // then
        assertHashesMatches(hashes, 0, 1);
    }

    @Test
    void shouldSuggestNumberOrRangesBasedOnMemory() {
        int desiredMaxNumberOfRanges = 10000;
        int numTypes = 4;
        int numThreads = 5;
        int suggested = Hashes.numRanges(desiredMaxNumberOfRanges, numTypes, numThreads, ByteUnit.mebiBytes(10));
        assertThat(suggested).isLessThanOrEqualTo(desiredMaxNumberOfRanges);
        int suggestedManyThreads =
                Hashes.numRanges(desiredMaxNumberOfRanges, numTypes, numThreads * 2, ByteUnit.mebiBytes(10));
        assertThat(suggestedManyThreads).isLessThanOrEqualTo(suggested);
        int suggestedMuchMemory =
                Hashes.numRanges(desiredMaxNumberOfRanges, numTypes, numThreads, ByteUnit.gibiBytes(1));
        assertThat(suggestedMuchMemory).isEqualTo(desiredMaxNumberOfRanges);
        int suggestedNoMemory = Hashes.numRanges(desiredMaxNumberOfRanges, numTypes, numThreads, 0);
        assertThat(suggestedNoMemory).isGreaterThanOrEqualTo(50);
    }

    private static void assertHashesMatches(Hashes hashes, int type1, int type2) {
        for (int rangeIndex = 0; rangeIndex < hashes.numRanges; rangeIndex++) {
            assertThat(hashes.hashesMatch(type1, type2, rangeIndex)).isTrue();
        }
    }

    private void batchOfUpdates(int maxNumberOfRanges, Hashes hashes, int numberOfUpdates, long seed, int type) {
        var rng = new Random(seed);
        for (var i = 0; i < numberOfUpdates; i++) {
            hashes.update(type, rng.nextInt(maxNumberOfRanges), rng.nextLong(), rng.nextLong());
        }
    }
}
