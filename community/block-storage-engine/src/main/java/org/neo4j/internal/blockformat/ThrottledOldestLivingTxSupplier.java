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

import java.time.Clock;
import java.util.function.LongSupplier;

class ThrottledOldestLivingTxSupplier {
    private final Clock clock;
    private final long limit;
    private volatile long lastAccess;
    private volatile long value;

    ThrottledOldestLivingTxSupplier(Clock clock, long limitInMilliseconds, long initial) {
        this.clock = clock;
        this.limit = limitInMilliseconds;
        this.lastAccess = Long.MIN_VALUE;
        this.value = initial;
    }

    private boolean isDue(long currentAccess) {
        return lastAccess == Long.MIN_VALUE || (currentAccess - lastAccess) > limit;
    }

    private synchronized void access(LongSupplier oldestLivingTxSupplier, long curr) {
        // Check again when lock held to avoid threads that waited for the
        // operation to complete trigger the expensive supplier work again.
        if (!isDue(curr)) {
            return;
        }
        this.lastAccess = clock.millis();
        this.value = oldestLivingTxSupplier.getAsLong();
        if (this.value == Long.MAX_VALUE) {
            // No living transactions at all gives MAX_VALUE. Let's use current time, as future transactions can not be
            // older than this
            this.value = lastAccess;
        }
    }

    long get(LongSupplier oldestLivingTxSupplier) {
        long currentAccess = clock.millis();
        if (isDue(currentAccess)) {
            access(oldestLivingTxSupplier, currentAccess);
        }
        return value;
    }
}
