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

import static org.neo4j.memory.HeapEstimator.shallowSizeOfInstance;

import java.util.Arrays;
import org.neo4j.io.pagecache.PageCursor;

public class RelationshipTypeBloomFilter {
    private static final long SHALLOW_SIZE = shallowSizeOfInstance(RelationshipTypeBloomFilter.class);
    private static final int NUM_HASHES = 4;

    private final long[] data;
    private boolean modified;

    public static RelationshipTypeBloomFilter empty(int numLongs) {
        return new RelationshipTypeBloomFilter(new long[numLongs]);
    }

    public static RelationshipTypeBloomFilter from(long[] longs) {
        return new RelationshipTypeBloomFilter(longs);
    }

    static long size(long numLongs) {
        return SHALLOW_SIZE + numLongs * Long.BYTES;
    }

    private RelationshipTypeBloomFilter(long[] data) {
        this.data = data;
    }

    public RelationshipTypeBloomFilter deserialize(BlockByteBuffer buffer) {
        for (int i = 0; i < data.length; i++) {
            data[i] = buffer.getLong();
        }
        return this;
    }

    public RelationshipTypeBloomFilter deserialize(PageCursor buffer) {
        for (int i = 0; i < data.length; i++) {
            data[i] = buffer.getLong();
        }
        return this;
    }

    RelationshipTypeBloomFilter copy() {
        return new RelationshipTypeBloomFilter(Arrays.copyOf(data, data.length));
    }

    public void add(int type) {
        long hash = hash64(type);
        long a = (hash >>> 32) | (hash << 32);
        for (int i = 0; i < NUM_HASHES; i++) {
            data[reduce((int) (a >>> 32))] |= 1L << a;
            a += hash;
        }
        modified = true;
    }

    public boolean mayHaveType(int type) {
        long hash = hash64(type);
        long a = (hash >>> 32) | (hash << 32);
        for (int i = 0; i < NUM_HASHES; i++) {
            if ((data[reduce((int) (a >>> 32))] & 1L << a) == 0) {
                return false;
            }
            a += hash;
        }
        return true;
    }

    public boolean isModified() {
        return modified;
    }

    public void serialize(BlockByteBuffer buffer) {
        for (long piece : data) {
            buffer.putLong(piece);
        }
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        RelationshipTypeBloomFilter that = (RelationshipTypeBloomFilter) o;
        return Arrays.equals(data, that.data);
    }

    @Override
    public int hashCode() {
        return Arrays.hashCode(data);
    }

    private static long hash64(long x) {
        x += 5653741133630908297L;
        x = (x ^ (x >>> 33)) * 0xff51afd7ed558ccdL;
        x = (x ^ (x >>> 33)) * 0xc4ceb9fe1a85ec53L;
        x = x ^ (x >>> 33);
        return x;
    }

    private int reduce(int hash) {
        return (int) (((hash & 0xffffffffL) * data.length) >>> 32); // fast mod FILTER_SIZE
    }

    public RelationshipTypeBloomFilter intersect(RelationshipTypeBloomFilter other) {
        long[] result = data.clone();
        for (int i = 0; i < other.data.length; i++) {
            result[i] &= other.data[i];
        }
        return new RelationshipTypeBloomFilter(result);
    }

    public static int numFilterLongs(int x1RelationshipDataSizeWithXd) {
        assert x1RelationshipDataSizeWithXd >= Long.BYTES;
        return x1RelationshipDataSizeWithXd / Long.BYTES;
    }

    public long[] raw() {
        return data;
    }
}
