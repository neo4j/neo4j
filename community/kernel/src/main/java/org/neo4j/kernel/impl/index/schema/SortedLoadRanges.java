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
package org.neo4j.kernel.impl.index.schema;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.PriorityQueue;

/**
 * Splits the key space of sorted, sampled, parts into contiguous ranges of roughly as many entries each, for building an
 * index tree range by range, see {@link org.neo4j.index.internal.gbptree.SortedLoad}.
 */
final class SortedLoadRanges {
    private SortedLoadRanges() {}

    /**
     * Picks up to {@code ranges - 1} splitters, in ascending order, from the samples of all parts ordered by key, where each
     * sample stands for the entries up to the next sample of its part. A splitter is the value of a sampled key with the
     * lowest entity id, so that all entries with the same value fall in the same range: range {@code i} holds the entries
     * from splitter {@code i - 1}, inclusive, up to splitter {@code i}, exclusive. Several splitters landing on the same
     * value, or on the lowest value, are only kept once, or not at all, so there can be fewer ranges than asked for, and no
     * splitter at all.
     */
    static <KEY extends NativeIndexKey<KEY>> List<KEY> splitters(
            IndexLayout<KEY> layout, List<BlockEntrySamples<KEY>> parts, int ranges) {
        if (ranges <= 1) {
            return Collections.emptyList();
        }

        long total = 0;
        PriorityQueue<SampleCursor<KEY>> queue = new PriorityQueue<>((a, b) -> layout.compare(a.key, b.key));
        for (BlockEntrySamples<KEY> part : parts) {
            total += part.entryCount();
            if (part.size() > 0) {
                SampleCursor<KEY> cursor = new SampleCursor<>(part, layout.newKey());
                part.key(0, cursor.key);
                queue.add(cursor);
            }
        }

        List<KEY> splitters = new ArrayList<>();
        KEY previous = null;
        long before = 0;
        int nextRange = 1;
        while (!queue.isEmpty() && nextRange < ranges) {
            SampleCursor<KEY> cursor = queue.poll();
            if (previous == null) {
                // The lowest key of all, which a splitter with its value would only split an empty range off
                previous = layout.copyKey(cursor.key, layout.newKey());
            }
            if (before * ranges >= nextRange * total) {
                if (layout.compareValue(cursor.key, previous) > 0) {
                    KEY splitter = layout.copyKey(cursor.key, layout.newKey());
                    splitter.initialize(Long.MIN_VALUE);
                    splitters.add(splitter);
                    previous = splitter;
                }
                while (nextRange < ranges && before * ranges >= nextRange * total) {
                    nextRange++;
                }
            }
            before += cursor.samples.weight(cursor.sample);
            if (++cursor.sample < cursor.samples.size()) {
                cursor.samples.key(cursor.sample, cursor.key);
                queue.add(cursor);
            }
        }
        return splitters;
    }

    private static class SampleCursor<KEY> {
        private final BlockEntrySamples<KEY> samples;
        private final KEY key;
        private int sample;

        private SampleCursor(BlockEntrySamples<KEY> samples, KEY key) {
            this.samples = samples;
            this.key = key;
        }
    }
}
