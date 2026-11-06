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

import java.util.concurrent.TimeUnit;
import org.apache.commons.lang3.mutable.MutableInt;
import org.junit.jupiter.api.Test;
import org.neo4j.test.Race;
import org.neo4j.time.FakeClock;

class ThrottledOldestLivingTxSupplierTest {
    private final long LIMIT = 1_000L;
    private final long INITIAL = -1L;
    private final long ACCESSED = 123L;
    private final FakeClock clock = new FakeClock(10, TimeUnit.DAYS);

    @Test
    void usesSupplierAtFirst() {
        var throttled = new ThrottledOldestLivingTxSupplier(clock, LIMIT, INITIAL);
        var value = throttled.get(() -> ACCESSED);

        assertThat(value).isEqualTo(ACCESSED);
    }

    @Test
    void doesNotUseSupplierWhenWithinLimit() {
        var throttled = new ThrottledOldestLivingTxSupplier(clock, LIMIT, INITIAL);

        throttled.get(() -> ACCESSED);
        clock.forward(1, TimeUnit.MILLISECONDS);
        var value = throttled.get(() -> ACCESSED + 1);

        assertThat(value).isEqualTo(ACCESSED);
    }

    @Test
    void usesSupplierWhenBeyondLimit() {
        var throttled = new ThrottledOldestLivingTxSupplier(clock, LIMIT, INITIAL);

        throttled.get(() -> ACCESSED);
        clock.forward(LIMIT + 1, TimeUnit.MILLISECONDS);
        var value = throttled.get(() -> ACCESSED + 1);

        assertThat(value).isEqualTo(ACCESSED + 1);
    }

    @Test
    void supplyClockOnMaxValue() {
        var throttled = new ThrottledOldestLivingTxSupplier(clock, LIMIT, INITIAL);
        long value = throttled.get(() -> Long.MAX_VALUE);
        assertThat(value).isEqualTo(clock.millis());
    }

    @Test
    void throttlesBetweenThreads() {
        var throttled = new ThrottledOldestLivingTxSupplier(clock, LIMIT, INITIAL);
        var race = new Race();
        MutableInt[] accessesPerThread = {new MutableInt(0), new MutableInt(), new MutableInt(), new MutableInt()};

        race.addContestants(
                accessesPerThread.length - 1,
                x -> () -> {
                    for (var i = 0; i < 20; i++) {
                        throttled.get(() -> {
                            accessesPerThread[x].increment();
                            return 0L;
                        });
                    }
                },
                1);
        // Access the initial throttled value to make the test simpler
        throttled.get(() -> 0L);
        // Tick the clock
        final int NUMBER_OF_TICKS = 10;
        race.addContestant(() -> {
            for (int i = 0; i < NUMBER_OF_TICKS; i++) {
                // Add one to be less dependant on exact boundary
                clock.forward(LIMIT + 1, TimeUnit.MILLISECONDS);
                // Accessing here means that we know that every value will be accessed
                throttled.get(() -> {
                    accessesPerThread[accessesPerThread.length - 1].increment();
                    return 0L;
                });
            }
        });
        race.goUnchecked();
        // Sum of all accesses from all threads should not exceed the number
        // of ticks with limit.
        int sumOfAccesses = 0;
        for (var i = 0; i < accessesPerThread.length; i++) {
            sumOfAccesses += accessesPerThread[i].intValue();
        }
        assertThat(sumOfAccesses).isEqualTo(NUMBER_OF_TICKS);
    }
}
