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
 * the next rebuild; callers then count the normal way. The number of cells grows with the cube of the number of
 * classes, up to the number of relationships; past a limit the counts turn off for good, for this binding.
 */
final class RelationshipClassCounts {
    /** One count cell. */
    record Cell(int type, int relationshipClass, int startClass, int endClass) {}

    /** Whether the counts answer, and if not, why. */
    enum State {
        RELIABLE,
        /** An update met an unknown class: a rebuild brings the counts back. */
        UNKNOWN_CLASS,
        /** More cells than the limit: the counts stay off for this binding. */
        TOO_MANY_CELLS
    }

    private final ConcurrentHashMap<Cell, AtomicLong> cells = new ConcurrentHashMap<>();
    private final long maxCells;
    private volatile State state = State.RELIABLE;

    RelationshipClassCounts(long maxCells) {
        this.maxCells = maxCells;
    }

    void add(int type, int relationshipClass, int startClass, int endClass, long delta) {
        if (state != State.RELIABLE) {
            return;
        }
        if (relationshipClass == ClassTable.UNKNOWN
                || startClass == ClassTable.UNKNOWN
                || endClass == ClassTable.UNKNOWN) {
            turnOff(State.UNKNOWN_CLASS);
            return;
        }
        add(new Cell(type, relationshipClass, startClass, endClass), delta);
        add(new Cell(TokenConstants.ANY_RELATIONSHIP_TYPE, relationshipClass, startClass, endClass), delta);
        if (cells.size() > maxCells) {
            turnOff(State.TOO_MANY_CELLS);
        }
    }

    private void add(Cell cell, long delta) {
        cells.computeIfAbsent(cell, k -> new AtomicLong()).addAndGet(delta);
    }

    private void turnOff(State reason) {
        state = reason;
        cells.clear();
    }

    State state() {
        return state;
    }

    boolean isReliable() {
        return state == State.RELIABLE;
    }

    /** Restores a state written on shutdown. */
    void restoreState(State restored) {
        if (restored != State.RELIABLE) {
            turnOff(restored);
        }
    }

    /**
     * @param relationshipVisible whether a relationship class is visible, or {@code null} if the type is out of the
     *        filter's scope (every relationship of it passes the relationship check).
     * @return the number of relationships of {@code type} that pass, or -1 if the counts are unreliable.
     */
    long count(int type, IntPredicate relationshipVisible, IntPredicate nodeVisible) {
        if (state != State.RELIABLE) {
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
