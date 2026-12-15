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
import java.util.function.IntPredicate;
import org.neo4j.token.api.TokenConstants;

/**
 * Committed relationship counts per (type, relationship class, start node class, end node class), and per (any
 * type, ...). A relationship is visible only if it and both its end nodes are, so a filtered
 * {@code count(()-[:T]->())} is the sum over the cells whose three classes the caller may see.
 *
 * <p>The end node classes are part of the cell, so a node whose class changes moves the cells of its
 * relationships. If an update ever meets an unknown class, the counts become unreliable and stop answering until
 * the next rebuild; callers then count the normal way.
 */
final class RelationshipClassCounts {
    /** One count cell. */
    record Cell(int type, int relationshipClass, int startClass, int endClass) {}

    private final ConcurrentHashMap<Cell, AtomicLong> cells = new ConcurrentHashMap<>();
    private volatile boolean reliable = true;

    void add(int type, int relationshipClass, int startClass, int endClass, long delta) {
        if (relationshipClass == ClassTable.UNKNOWN
                || startClass == ClassTable.UNKNOWN
                || endClass == ClassTable.UNKNOWN) {
            reliable = false;
            return;
        }
        add(new Cell(type, relationshipClass, startClass, endClass), delta);
        add(new Cell(TokenConstants.ANY_RELATIONSHIP_TYPE, relationshipClass, startClass, endClass), delta);
    }

    private void add(Cell cell, long delta) {
        cells.computeIfAbsent(cell, k -> new AtomicLong()).addAndGet(delta);
    }

    boolean isReliable() {
        return reliable;
    }

    /**
     * @param relationshipVisible whether a relationship class is visible, or {@code null} if the type is out of the
     *        filter's scope (every relationship of it passes the relationship check).
     * @return the number of relationships of {@code type} that pass, or -1 if the counts are unreliable.
     */
    long count(int type, IntPredicate relationshipVisible, IntPredicate nodeVisible) {
        if (!reliable) {
            return -1;
        }
        long total = 0;
        for (Map.Entry<Cell, AtomicLong> e : cells.entrySet()) {
            Cell cell = e.getKey();
            long count = e.getValue().get();
            if (cell.type() == type
                    && count != 0
                    && (relationshipVisible == null || relationshipVisible.test(cell.relationshipClass()))
                    && nodeVisible.test(cell.startClass())
                    && nodeVisible.test(cell.endClass())) {
                total += count;
            }
        }
        return total;
    }

    /** Visits the non-zero cells. */
    void forEach(java.util.function.ObjLongConsumer<Cell> action) {
        for (Map.Entry<Cell, AtomicLong> e : cells.entrySet()) {
            long count = e.getValue().get();
            if (count != 0) {
                action.accept(e.getKey(), count);
            }
        }
    }

    void restore(Cell cell, long count) {
        cells.computeIfAbsent(cell, k -> new AtomicLong()).set(count);
    }
}
