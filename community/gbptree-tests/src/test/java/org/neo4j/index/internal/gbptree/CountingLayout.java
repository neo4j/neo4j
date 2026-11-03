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
package org.neo4j.index.internal.gbptree;

import org.neo4j.io.pagecache.PageCursor;

class CountingLayout<KEY, VALUE> extends TestLayout<KEY, VALUE> {
    private final TestLayout<KEY, VALUE> actual;
    long keyReads;
    private long poisonedKeySeed = Long.MIN_VALUE;

    CountingLayout(TestLayout<KEY, VALUE> actual) {
        super(actual.fixedSize(), actual.identifier(), actual.majorVersion(), actual.minorVersion());
        this.actual = actual;
    }

    void poisonKeySeed(long seed) {
        if (poisonedKeySeed != Long.MIN_VALUE) {
            throw new IllegalStateException("Already poisoned " + poisonedKeySeed);
        }
        poisonedKeySeed = seed;
    }

    @Override
    public void readKey(PageCursor cursor, KEY into, int keySize) {
        keyReads++;
        actual.readKey(cursor, into, keySize);
    }

    @Override
    protected int compareValue(VALUE v1, VALUE v2) {
        return actual.compareValue(v1, v2);
    }

    @Override
    public KEY newKey() {
        return actual.newKey();
    }

    @Override
    public KEY copyKey(KEY key, KEY into) {
        return actual.copyKey(key, into);
    }

    @Override
    public KEY copyKeyAsStored(KEY key, KEY into) {
        return actual.copyKeyAsStored(key, into);
    }

    @Override
    public int keySize(KEY key) {
        return actual.keySize(key);
    }

    @Override
    public void writeKey(PageCursor cursor, KEY key) {
        if (poisonedKeySeed != Long.MIN_VALUE && actual.keySeed(key) == poisonedKeySeed) {
            throw new IllegalStateException("Poisoned key " + key);
        }
        actual.writeKey(cursor, key);
    }

    @Override
    public void minimalSplitter(KEY left, KEY right, KEY into) {
        actual.minimalSplitter(left, right, into);
    }

    @Override
    public boolean fixedValueSize() {
        return actual.fixedValueSize();
    }

    @Override
    public VALUE newValue() {
        return actual.newValue();
    }

    @Override
    public int valueSize(VALUE value) {
        return actual.valueSize(value);
    }

    @Override
    public void writeValue(PageCursor cursor, VALUE value) {
        actual.writeValue(cursor, value);
    }

    @Override
    public void readValue(PageCursor cursor, VALUE into, int valueSize) {
        actual.readValue(cursor, into, valueSize);
    }

    @Override
    public void initializeAsLowest(KEY key) {
        actual.initializeAsLowest(key);
    }

    @Override
    public void initializeAsHighest(KEY key) {
        actual.initializeAsHighest(key);
    }

    @Override
    public int compare(KEY o1, KEY o2) {
        return actual.compare(o1, o2);
    }

    @Override
    public KEY key(long seed) {
        return actual.key(seed);
    }

    @Override
    public long keySeed(KEY key) {
        return actual.keySeed(key);
    }

    @Override
    public VALUE value(long seed) {
        return actual.value(seed);
    }

    @Override
    public long valueSeed(VALUE value) {
        return actual.valueSeed(value);
    }

    @Override
    public boolean valueDeleted(VALUE value) {
        return actual.valueDeleted(value);
    }
}
