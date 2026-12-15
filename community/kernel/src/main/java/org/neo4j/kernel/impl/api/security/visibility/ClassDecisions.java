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

import java.util.concurrent.atomic.AtomicIntegerArray;
import org.neo4j.kernel.api.security.visibility.BoundFilter;
import org.neo4j.kernel.api.security.visibility.VisibilityClass;

/**
 * The bound filter's decisions per visibility class, for one transaction. Each class is decided at most once
 * (twice under a race, harmlessly), never per entity. Thread-safe, for the parallel runtime.
 */
final class ClassDecisions {
    private static final int UNDECIDED = 0;
    private static final int VISIBLE = 1;
    private static final int HIDDEN = 2;

    private final BoundFilter bound;
    private final ClassTable table;
    private volatile AtomicIntegerArray states = new AtomicIntegerArray(64);

    ClassDecisions(BoundFilter bound, ClassTable table) {
        this.bound = bound;
        this.table = table;
    }

    boolean visible(int classId) {
        if (classId < ClassTable.FIRST) {
            return false; // INVALID is always hidden; UNKNOWN must never get here
        }
        AtomicIntegerArray current = states;
        if (classId < current.length()) {
            int state = current.get(classId);
            if (state != UNDECIDED) {
                return state == VISIBLE;
            }
        }
        boolean visible = evaluate(classId);
        record(classId, visible ? VISIBLE : HIDDEN);
        return visible;
    }

    private boolean evaluate(int classId) {
        VisibilityClass visibilityClass = table.get(classId);
        if (visibilityClass == null) {
            return false;
        }
        try {
            return bound.acceptClass(visibilityClass);
        } catch (RuntimeException e) {
            return false; // fail closed
        }
    }

    private void record(int classId, int state) {
        AtomicIntegerArray current = states;
        if (classId >= current.length()) {
            synchronized (this) {
                current = states;
                if (classId >= current.length()) {
                    int length = current.length();
                    while (length <= classId) {
                        length *= 2;
                    }
                    AtomicIntegerArray grown = new AtomicIntegerArray(length);
                    for (int i = 0; i < current.length(); i++) {
                        grown.set(i, current.get(i));
                    }
                    states = grown;
                    current = grown;
                }
            }
        }
        current.set(classId, state);
    }
}
