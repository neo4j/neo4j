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
package org.neo4j.kernel.impl.api.security.visibility;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiConsumer;
import java.util.function.IntPredicate;
import org.neo4j.token.api.TokenConstants;

/**
 * Committed node counts per (label, visibility class) and per (any label, visibility class). A filtered
 * {@code count(n:L)} is the sum over the classes the caller may see.
 *
 * <p>If an update ever meets a node whose class was not known, the counts become unreliable and stop answering
 * until the next rebuild; callers then count the normal way.
 */
final class ClassCounts {
    private final ConcurrentHashMap<Long, AtomicLong> cells = new ConcurrentHashMap<>();
    private volatile boolean reliable = true;

    private static long cell(int label, int classId) {
        return ((long) (label + 1) << 32) | (classId & 0xFFFFFFFFL);
    }

    void add(int[] labels, int classId, long delta) {
        if (classId == ClassTable.UNKNOWN) {
            reliable = false;
            return;
        }
        add(TokenConstants.ANY_LABEL, classId, delta);
        for (int label : labels) {
            add(label, classId, delta);
        }
    }

    void add(int label, int classId, long delta) {
        cells.computeIfAbsent(cell(label, classId), k -> new AtomicLong()).addAndGet(delta);
    }

    void markUnreliable() {
        reliable = false;
    }

    boolean isReliable() {
        return reliable;
    }

    /**
     * @return the number of nodes with {@code label} whose class is visible, summed over {@code classCount} class
     *         ids; or -1 if the counts are unreliable.
     */
    long count(int label, int classCount, IntPredicate visible) {
        if (!reliable) {
            return -1;
        }
        long total = 0;
        for (int classId = ClassTable.INVALID; classId < classCount; classId++) {
            AtomicLong c = cells.get(cell(label, classId));
            if (c != null && c.get() != 0 && visible.test(classId)) {
                total += c.get();
            }
        }
        return total;
    }

    void forEach(BiConsumer<Long, Long> action) {
        for (Map.Entry<Long, AtomicLong> e : cells.entrySet()) {
            if (e.getValue().get() != 0) {
                action.accept(e.getKey(), e.getValue().get());
            }
        }
    }

    void restore(long cellKey, long value) {
        cells.computeIfAbsent(cellKey, k -> new AtomicLong()).set(value);
    }
}
