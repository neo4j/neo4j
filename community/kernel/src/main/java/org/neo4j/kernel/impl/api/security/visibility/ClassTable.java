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

import java.util.Arrays;
import java.util.concurrent.ConcurrentHashMap;
import org.neo4j.kernel.api.security.visibility.DeclaredInputs;
import org.neo4j.kernel.api.security.visibility.VisibilityClass;
import org.neo4j.values.storable.Value;
import org.neo4j.values.storable.Values;

/**
 * Maps each distinct class key of declared input values to a small integer, the visibility class id. Ids are never
 * reused or removed; an unused class costs a few bytes. Lookups by id take no lock.
 *
 * <p>Reserved ids: {@link #UNKNOWN} (no class known, decide from the properties) and {@link #INVALID} (inputs the
 * filter rejected or could not canonicalize, always hidden).
 */
final class ClassTable {
    static final int UNKNOWN = 0;
    static final int INVALID = 1;
    static final int FIRST = 2;

    private final boolean node;
    private final String[] keys;
    private final DeclaredInputs declaredInputs;
    private final ConcurrentHashMap<Object, Integer> idsByKey = new ConcurrentHashMap<>();
    private volatile Clazz[] classes = new Clazz[16];
    private volatile int size = FIRST;

    ClassTable(boolean node, String[] keys, DeclaredInputs declaredInputs) {
        this.node = node;
        this.keys = keys.clone();
        this.declaredInputs = declaredInputs;
    }

    String[] keys() {
        return keys.clone();
    }

    int keyCount() {
        return keys.length;
    }

    /**
     * @return the class id of these inputs, creating the class on first sight; {@link #INVALID} if the filter
     *         rejects them.
     */
    int idFor(Value[] inputs) {
        Object key;
        try {
            key = declaredInputs.classKey(inputs);
        } catch (RuntimeException e) {
            return INVALID;
        }
        if (key == null) {
            return INVALID;
        }
        Integer id = idsByKey.get(key);
        return id != null ? id : create(key, inputs);
    }

    private synchronized int create(Object key, Value[] inputs) {
        Integer existing = idsByKey.get(key);
        if (existing != null) {
            return existing;
        }
        int id = size;
        Clazz[] current = classes;
        if (id >= current.length) {
            current = Arrays.copyOf(current, current.length * 2);
        }
        current[id] = new Clazz(node, keys, inputs.clone());
        classes = current;
        size = id + 1;
        idsByKey.put(key, id);
        return id;
    }

    /** @return the class, or {@code null} for a reserved or unassigned id. */
    VisibilityClass get(int id) {
        Clazz[] current = classes;
        return id >= FIRST && id < size && id < current.length ? current[id] : null;
    }

    /** @return one more than the highest assigned id. */
    int size() {
        return size;
    }

    /** Restores a class with a known id, used when loading a persisted table. */
    synchronized void restore(int id, Value[] inputs) {
        if (id != size) {
            throw new IllegalStateException("Classes must be restored in id order, expected " + size + " got " + id);
        }
        Object key = declaredInputs.classKey(inputs);
        Clazz[] current = classes;
        if (id >= current.length) {
            current = Arrays.copyOf(current, Math.max(current.length * 2, id + 1));
        }
        current[id] = new Clazz(node, keys, inputs.clone());
        classes = current;
        size = id + 1;
        if (key != null) {
            idsByKey.putIfAbsent(key, id);
        }
    }

    Value[] inputs(int id) {
        Clazz c = (Clazz) get(id);
        return c == null ? null : c.inputs.clone();
    }

    private record Clazz(boolean node, String[] keys, Value[] inputs) implements VisibilityClass {
        @Override
        public boolean isNode() {
            return node;
        }

        @Override
        public int size() {
            return inputs.length;
        }

        @Override
        public Value input(int index) {
            return inputs[index];
        }

        @Override
        public Value input(String key) {
            for (int i = 0; i < keys.length; i++) {
                if (keys[i].equals(key)) {
                    return inputs[i];
                }
            }
            return Values.NO_VALUE;
        }

        @Override
        public String toString() {
            return "VisibilityClass" + Arrays.toString(inputs);
        }
    }
}
