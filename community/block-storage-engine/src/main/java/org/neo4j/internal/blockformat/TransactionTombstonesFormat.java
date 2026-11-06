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
import org.eclipse.collections.api.list.primitive.LongList;
import org.eclipse.collections.api.list.primitive.MutableLongList;

/**
 * Tombstones for multi-versioned stores. They keep the local relationship ids that a multi-chunk transaction has
 * deleted reserved for the rest of that transaction. Other transactions read stable snapshots and may reuse the ids,
 * so a record only holds the tombstones of one transaction, identified by a stamp derived from its sequence number.
 * A stamp shared with another transaction only reserves some extra ids.
 *
 * Layout as a bit stream, widths in bits:
 *
 *   +-------+---+-------+---+-------+-----+---+---------+
 *   | stamp | p | group | p | group | ... | p | padding |
 *   +-------+---+-------+---+-------+-----+---+---------+
 *     15      1           1                 1   to whole byte
 *
 *   group, one per type in ascending order:
 *   +------+-------+----+---+----+-----+---+----+---+
 *   | size | delta | id | p | id | ... | p | id | p |
 *   +------+-------+----+---+----+-----+---+----+---+
 *     2     0..32   9    1   9          1   9    1
 *
 * A presence bit p is set when another group, or another id of the group, follows and cleared when none does.
 *
 * The delta is the type minus the type of the previous group, or minus 0 for the first group. Size 0 means a delta
 * of 0 with nothing written for it, and sizes 1, 2 and 3 mean 8, 16 and 32 bits. The ids of a group are ascending.
 *
 * For example stamp 1234 with tombstones (type 3, id 4), (type 3, id 7) and (type 5, id 2) is 68 bits in 9 bytes:
 *
 *   1234 | 1 | 1 3 4 1 7 0 | 1 | 1 2 2 0 | 0
 */
class TransactionTombstonesFormat implements Tombstones {
    static final int STAMP_BITS = 15;
    private static final int STAMP_MASK = (1 << STAMP_BITS) - 1;
    private static final int LOCAL_ID_BITS = Integer.SIZE - Integer.numberOfLeadingZeros(RelationshipId.MAX_LOCAL_ID);
    private static final int FLAG_BITS = 1;
    private static final int FLAG_SET = 1;
    private static final int FLAG_CLEARED = 0;

    private int stamp;

    static int stamp(long transactionSequenceNumber) {
        return (int) (transactionSequenceNumber & STAMP_MASK);
    }

    @Override
    public void beginTransaction(long transactionSequenceNumber, LongSupplier startTimeOfOldestExecutingTransaction) {
        stamp = stamp(transactionSequenceNumber);
    }

    @Override
    public Reader newReader() {
        return new Reader(this);
    }

    // Existing tombstones of other transactions are dropped
    @Override
    public boolean write(
            BlockByteBuffer existing, LongList added, RelationshipTypeBloomFilter denseTypes, BlockByteBuffer target) {
        MutableLongList tombstones = reserving(existing, added, denseTypes);
        tombstones.sortThis();
        Writer writer = new Writer();
        writer.initialize(target, stamp);
        for (int i = 0; i < tombstones.size(); i++) {
            long tombstone = tombstones.get(i);
            if (!writer.write(Tombstones.type(tombstone), Tombstones.localId(tombstone))) {
                return false;
            }
        }
        if (!writer.done()) {
            return false;
        }
        target.flip();
        return true;
    }

    @Override
    public MutableLongList reserving(BlockByteBuffer existing, LongList added, RelationshipTypeBloomFilter denseTypes) {
        MutableLongList tombstones = Tombstones.sparse(added, denseTypes);
        if (existing != null) {
            Reader reader = newReader();
            if (reader.initialize(existing)) {
                while (reader.next()) {
                    if (!Tombstones.isDense(denseTypes, reader.type)) {
                        tombstones.add(Tombstones.tombstone(reader.type, reader.localId));
                    }
                }
            }
        }
        return tombstones;
    }

    static class Reader implements Tombstones.Reader {
        private final TransactionTombstonesFormat format;
        private final Bits bits = new Bits();
        private ReadBuffer buffer;
        private boolean inGroup;
        private boolean ended;

        int type;
        int localId;

        Reader(TransactionTombstonesFormat format) {
            this.format = format;
        }

        /**
         * @return whether the tombstones carry the stamp of the format, otherwise none of them are read.
         */
        @Override
        public boolean initialize(ReadBuffer source) {
            buffer = source;
            bits.reset();
            inGroup = false;
            type = 0;
            ended = bits.readRaw(buffer, STAMP_BITS) != format.stamp;
            return !ended;
        }

        @Override
        public boolean next(int type) {
            while (next()) {
                if (this.type == type) {
                    return true;
                }
                if (this.type > type) {
                    return false;
                }
            }
            return false;
        }

        @Override
        public int localId() {
            return localId;
        }

        boolean next() {
            if (ended) {
                return false;
            }
            if (inGroup && bits.readRaw(buffer, FLAG_BITS) == FLAG_CLEARED) {
                inGroup = false;
            }
            if (!inGroup) {
                if (bits.readRaw(buffer, FLAG_BITS) == FLAG_CLEARED) {
                    ended = true;
                    return false;
                }
                type += BitStream.readInteger(bits, buffer);
                inGroup = true;
            }
            localId = (int) bits.readRaw(buffer, LOCAL_ID_BITS);
            return true;
        }
    }

    static class Writer {
        private final Bits bits = new Bits();
        private BlockByteBuffer buffer;
        private int stamp;
        private boolean writtenSomething;
        private int prevType;
        private int prevLocalId;

        void initialize(BlockByteBuffer target, int stamp) {
            assert stamp == (stamp & STAMP_MASK);
            buffer = target;
            this.stamp = stamp;
            bits.reset();
            writtenSomething = false;
            prevType = 0;
            prevLocalId = 0;
        }

        // Must be called in ascending order of type and local id, a repeated tombstone is written once.
        // Returns false if the tombstone doesn't fit, the buffer is then partially written.
        boolean write(int type, int localId) {
            assert localId >= 0 && localId <= RelationshipId.MAX_LOCAL_ID : localId;
            if (!writtenSomething) {
                if (!bits.fits(buffer, STAMP_BITS + groupBits(type, 0) + LOCAL_ID_BITS)) {
                    return false;
                }
                bits.writeRaw(buffer, stamp, STAMP_BITS);
                beginGroup(type, 0);
                writtenSomething = true;
            } else if (type != prevType) {
                assert type > prevType : "type:" + type + ", prevType:" + prevType;
                if (!bits.fits(buffer, FLAG_BITS + groupBits(type, prevType) + LOCAL_ID_BITS)) {
                    return false;
                }
                bits.writeRaw(buffer, FLAG_CLEARED, FLAG_BITS);
                beginGroup(type, prevType);
            } else if (localId == prevLocalId) {
                return true;
            } else {
                assert localId > prevLocalId : "localId:" + localId + ", prevLocalId:" + prevLocalId;
                if (!bits.fits(buffer, FLAG_BITS + LOCAL_ID_BITS)) {
                    return false;
                }
                bits.writeRaw(buffer, FLAG_SET, FLAG_BITS);
            }
            bits.writeRaw(buffer, localId, LOCAL_ID_BITS);
            prevType = type;
            prevLocalId = localId;
            return true;
        }

        private static int groupBits(int type, int prevType) {
            return FLAG_BITS + BitStream.numberOfBitsForInteger(type - prevType);
        }

        private void beginGroup(int type, int prevType) {
            bits.writeRaw(buffer, FLAG_SET, FLAG_BITS);
            BitStream.writeInteger(type - prevType, bits, buffer);
        }

        // Returns false if the end doesn't fit
        boolean done() {
            if (!writtenSomething) {
                return true;
            }
            if (!bits.fits(buffer, 2 * FLAG_BITS)) {
                return false;
            }
            bits.writeRaw(buffer, FLAG_CLEARED, FLAG_BITS);
            bits.writeRaw(buffer, FLAG_CLEARED, FLAG_BITS);
            bits.flush(buffer);
            return true;
        }
    }
}
