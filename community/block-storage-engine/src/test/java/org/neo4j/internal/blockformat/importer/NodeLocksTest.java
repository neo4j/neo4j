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
package org.neo4j.internal.blockformat.importer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.neo4j.test.Race.throwing;

import java.util.Arrays;
import java.util.concurrent.ThreadLocalRandom;
import org.apache.commons.lang3.mutable.MutableLong;
import org.junit.jupiter.api.Test;
import org.neo4j.test.Race;

class NodeLocksTest {
    @Test
    void shouldLockAndUnlockConcurrently() {
        // given
        var highId = 1_000;
        MutableLong[] counters = createMutableArray(highId);
        // resulting in only 64 tracked locks, anything over that will modulo 64
        var locks = new NodeLocks(highId, Long.BYTES);
        var race = new Race();
        race.addContestants(4, throwing(() -> {
            var rng = ThreadLocalRandom.current();
            for (var i = 0; i < 10_000; i++) {
                var id = rng.nextInt(highId);
                locks.lock(id);
                counters[id].add(1);
                locks.unlock(id);
            }
        }));

        // when
        race.goUnchecked();

        long sum = Arrays.stream(counters).mapToLong(MutableLong::longValue).sum();
        assertThat(sum).isEqualTo(40000);
    }

    private static MutableLong[] createMutableArray(int highId) {
        MutableLong[] counters = new MutableLong[highId];
        for (int i = 0; i < counters.length; i++) {
            counters[i] = new MutableLong();
        }
        return counters;
    }
}
