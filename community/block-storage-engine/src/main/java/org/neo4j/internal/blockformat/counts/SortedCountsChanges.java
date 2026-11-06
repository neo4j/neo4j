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

import java.util.Collections;
import java.util.Comparator;
import java.util.Iterator;
import java.util.Map;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.atomic.AtomicLong;
import org.neo4j.index.internal.gbptree.Seeker;
import org.neo4j.internal.counts.CountsChanges;
import org.neo4j.internal.counts.CountsKey;

class SortedCountsChanges extends CountsChanges {
    private final Comparator<CountsKey> comparator;

    SortedCountsChanges(Comparator<CountsKey> comparator) {
        super(new ConcurrentSkipListMap<>(comparator));
        this.comparator = comparator;
    }

    @Override
    protected CountsChanges fork() {
        return new SortedCountsChanges(comparator);
    }

    ChangesSeeker seek(CountsKey fromInclusive, CountsKey toExclusive) {
        var prev = (ConcurrentSkipListMap<CountsKey, AtomicLong>) this.previousChanges;
        var changes = (ConcurrentSkipListMap<CountsKey, AtomicLong>) this.changes;
        Iterator<Map.Entry<CountsKey, AtomicLong>> prevItr =
                prev != null ? toItr(prev, fromInclusive, toExclusive) : Collections.emptyIterator();
        var currItr = toItr(changes, fromInclusive, toExclusive);
        return new ChangesSeeker(currItr, prevItr, comparator);
    }

    private Iterator<Map.Entry<CountsKey, AtomicLong>> toItr(
            ConcurrentSkipListMap<CountsKey, AtomicLong> changes, CountsKey fromInclusive, CountsKey toExclusive) {
        return changes.subMap(fromInclusive, true, toExclusive, false)
                .entrySet()
                .iterator();
    }

    static class ChangesSeeker implements Seeker<CountsKey, Long> {
        private final Iterator<Map.Entry<CountsKey, AtomicLong>> iterator;
        private final Iterator<Map.Entry<CountsKey, AtomicLong>> prevIterator;
        private final Comparator<CountsKey> comparator;
        private Map.Entry<CountsKey, AtomicLong> currentEntry;
        private Map.Entry<CountsKey, AtomicLong> entry;
        private Map.Entry<CountsKey, AtomicLong> prevEntry;

        ChangesSeeker(
                Iterator<Map.Entry<CountsKey, AtomicLong>> iterator,
                Iterator<Map.Entry<CountsKey, AtomicLong>> prevIterator,
                Comparator<CountsKey> comparator) {
            this.iterator = iterator;
            this.prevIterator = prevIterator;
            this.comparator = comparator;
        }

        @Override
        public boolean next() {
            if (entry == null && iterator.hasNext()) {
                entry = iterator.next();
            }
            if (prevEntry == null && prevIterator.hasNext()) {
                prevEntry = prevIterator.next();
            }

            if (prevEntry != null && entry != null) {
                int compare = comparator.compare(prevEntry.getKey(), entry.getKey());
                if (compare == 0) {
                    // Same key, skip prev set
                    currentEntry = entry;
                    prevEntry = null;
                    entry = null;
                } else if (compare > 0) {
                    currentEntry = entry;
                    entry = null;
                } else {
                    currentEntry = prevEntry;
                    prevEntry = null;
                }
            } else {
                currentEntry = prevEntry != null ? prevEntry : entry;
                prevEntry = null;
                entry = null;
            }

            return currentEntry != null;
        }

        @Override
        public CountsKey key() {
            return currentEntry != null ? currentEntry.getKey() : null;
        }

        @Override
        public Long value() {
            return unboxedValue();
        }

        public long unboxedValue() {
            return currentEntry != null ? currentEntry.getValue().get() : 0;
        }

        @Override
        public void close() {}
    }
}
