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

import java.util.function.LongSupplier;
import org.eclipse.collections.api.factory.primitive.LongLists;
import org.eclipse.collections.api.list.primitive.LongList;
import org.eclipse.collections.api.list.primitive.MutableLongList;

/**
 * Tombstones keep the local relationship ids of deleted relationships reserved, stored after the sparse relationships
 * of a node. An implementation decides, for the transaction using it, which tombstones still reserve their ids.
 */
public interface Tombstones {
    /**
     * Reserves nothing and writes nothing, dropping existing tombstones on a rewrite.
     */
    Tombstones NONE = new Tombstones() {
        @Override
        public void beginTransaction(
                long transactionSequenceNumber, LongSupplier startTimeOfOldestExecutingTransaction) {}

        @Override
        public Reader newReader() {
            return new Reader() {
                @Override
                public boolean initialize(ReadBuffer source) {
                    return false;
                }

                @Override
                public boolean next(int type) {
                    return false;
                }

                @Override
                public int localId() {
                    throw new IllegalStateException();
                }
            };
        }

        @Override
        public boolean write(
                BlockByteBuffer existing,
                LongList added,
                RelationshipTypeBloomFilter denseTypes,
                BlockByteBuffer target) {
            target.clear();
            target.flip();
            return true;
        }

        @Override
        public LongList reserving(BlockByteBuffer existing, LongList added, RelationshipTypeBloomFilter denseTypes) {
            return LongLists.immutable.empty();
        }
    };

    void beginTransaction(long transactionSequenceNumber, LongSupplier startTimeOfOldestExecutingTransaction);

    Reader newReader();

    /**
     * Writes the existing tombstones that still reserve their ids together with the added ones into the target and
     * flips it. Tombstones of dense types are dropped, the relationship id cache considers the ids of those taken.
     *
     * @param existing the existing tombstones, or null if there are none.
     * @param added tombstones in any order, see {@link #tombstone(int, int)}.
     * @param denseTypes the dense types of the node, or null if it has none.
     * @return false if the tombstones don't fit in the target, which is then partially written and not flipped.
     */
    boolean write(
            BlockByteBuffer existing, LongList added, RelationshipTypeBloomFilter denseTypes, BlockByteBuffer target);

    /**
     * @return the tombstones that {@link #write(BlockByteBuffer, LongList, RelationshipTypeBloomFilter, BlockByteBuffer)}
     * would write, in any order.
     */
    LongList reserving(BlockByteBuffer existing, LongList added, RelationshipTypeBloomFilter denseTypes);

    // Natural order of these is type, then local id
    static long tombstone(int type, int localId) {
        return ((long) type << Integer.SIZE) | localId;
    }

    static int type(long tombstone) {
        return (int) (tombstone >>> Integer.SIZE);
    }

    static int localId(long tombstone) {
        return (int) tombstone;
    }

    static boolean isDense(RelationshipTypeBloomFilter denseTypes, int type) {
        return denseTypes != null && denseTypes.mayHaveType(type);
    }

    static MutableLongList sparse(LongList tombstones, RelationshipTypeBloomFilter denseTypes) {
        return tombstones.reject(tombstone -> isDense(denseTypes, type(tombstone)), LongLists.mutable.empty());
    }

    interface Reader {
        /**
         * @return whether there can be tombstones to read.
         */
        boolean initialize(ReadBuffer source);

        /**
         * Moves to the next tombstone of the type that still reserves its id.
         */
        boolean next(int type);

        int localId();
    }
}
