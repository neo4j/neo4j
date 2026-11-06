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

import java.time.Clock;
import java.util.function.LongSupplier;
import org.eclipse.collections.api.list.primitive.LongList;
import org.eclipse.collections.api.list.primitive.MutableLongList;
import org.neo4j.util.VisibleForTesting;

/**
 * Tombstones for stores that are not multi-versioned, stamped with the commit time of the transaction that wrote them.
 * A tombstone keeps its id reserved until the oldest executing transaction started after that time.
 */
class TimestampTombstonesFormat implements Tombstones {
    // Precision of stored timestamps in milliseconds
    static final long TICK = 1_000L;
    private static final long MAX_TIME_BEFORE_APPLY_MILLIS = 1_000L;

    private static final byte NUM_IDS_CTRL_BITS = 2;
    private static final byte IDS_CTRL_IDS = 0;
    private static final byte IDS_CTRL_OFFSET = 1;
    private static final byte IDS_CTRL_END = 2;
    private static final byte IDS_CTRL_END_EVERYTHING = 3;

    private static final byte NUM_IDS_END_BITS = 1;
    private static final byte IDS_END_TYPE = 0;
    private static final byte IDS_END_TIMESTAMP = 1;

    private final ThrottledOldestLivingTxSupplier sharedThrottledAccess;
    private final Clock clock;
    private LongSupplier startTimeOfOldestTxMillis;
    private long maxTimeApply;
    private long commitTime;
    private long obsoleteTime;

    TimestampTombstonesFormat(Clock clock, ThrottledOldestLivingTxSupplier sharedThrottledAccess) {
        this.clock = clock;
        this.sharedThrottledAccess = sharedThrottledAccess;
    }

    private TimestampTombstonesFormat(long obsoleteTime, long commitTime) {
        this.clock = null;
        this.sharedThrottledAccess = null;
        this.obsoleteTime = obsoleteTime;
        this.commitTime = commitTime;
    }

    @VisibleForTesting
    static TimestampTombstonesFormat forTesting(long obsoleteTime, long commitTime) {
        return new TimestampTombstonesFormat(obsoleteTime, commitTime);
    }

    @Override
    public void beginTransaction(long transactionSequenceNumber, LongSupplier startTimeOfOldestExecutingTransaction) {
        initialize(startTimeOfOldestExecutingTransaction, MAX_TIME_BEFORE_APPLY_MILLIS);
    }

    @Override
    public Reader newReader() {
        return new Reader(this);
    }

    // Existing tombstones that are obsolete are dropped
    @Override
    public boolean write(
            BlockByteBuffer existing, LongList added, RelationshipTypeBloomFilter denseTypes, BlockByteBuffer target) {
        LongList sortedAdded = Tombstones.sparse(added, denseTypes).sortThis();
        long addedTimestamp = sortedAdded.isEmpty() ? 0 : commitTime();
        Writer writer = new Writer();
        writer.initialize(target);
        Reader reader = null;
        boolean hasExisting = false;
        if (existing != null) {
            reader = newReader();
            reader.initialize(existing);
            hasExisting = nextReserving(reader, denseTypes);
        }
        int addedIndex = 0;
        while (hasExisting || addedIndex < sortedAdded.size()) {
            if (hasExisting
                    && (addedIndex == sortedAdded.size()
                            || compare(reader, addedTimestamp, sortedAdded.get(addedIndex)) < 0)) {
                if (!writer.write(reader.timestamp, reader.type, reader.localId)) {
                    return false;
                }
                hasExisting = nextReserving(reader, denseTypes);
            } else {
                long tombstone = sortedAdded.get(addedIndex++);
                if (!writer.write(addedTimestamp, Tombstones.type(tombstone), Tombstones.localId(tombstone))) {
                    return false;
                }
            }
        }
        if (!writer.done()) {
            return false;
        }
        target.flip();
        return true;
    }

    @Override
    public LongList reserving(BlockByteBuffer existing, LongList added, RelationshipTypeBloomFilter denseTypes) {
        MutableLongList tombstones = Tombstones.sparse(added, denseTypes);
        if (existing != null) {
            Reader reader = newReader();
            reader.initialize(existing);
            while (nextReserving(reader, denseTypes)) {
                tombstones.add(Tombstones.tombstone(reader.type, reader.localId));
            }
        }
        return tombstones;
    }

    void initialize(LongSupplier startTimeOfOldestTx, long maxTimeApplyMillis) {
        this.startTimeOfOldestTxMillis = startTimeOfOldestTx;
        this.maxTimeApply = maxTimeApplyMillis / TICK;
        this.maxTimeApply += maxTimeApplyMillis % TICK != 0 ? 1 : 0;
        this.commitTime = -1;
        this.obsoleteTime = -1;
    }

    boolean isObsolete(long tombstoneTimestamp) {
        if (obsoleteTime == -1) {
            // Retrieve start time of oldest tx through shared throttler to reduce number
            // of times that oldest transaction is evaluated.
            //
            // Use the worst case time it takes from start of commit to applied to store to keep
            // the tomstone alive a bit more.
            var millisUTC = sharedThrottledAccess.get(startTimeOfOldestTxMillis);
            obsoleteTime = (millisUTC / TICK) - maxTimeApply;
            obsoleteTime -= millisUTC % TICK != 0 ? 1 : 0;
        }
        return tombstoneTimestamp < obsoleteTime;
    }

    long commitTime() {
        if (commitTime == -1) {
            var millisUTC = clock.millis();
            commitTime = millisUTC / TICK;
        }
        return commitTime;
    }

    private boolean nextReserving(Reader reader, RelationshipTypeBloomFilter denseTypes) {
        while (reader.next()) {
            if (!isObsolete(reader.timestamp) && !Tombstones.isDense(denseTypes, reader.type)) {
                return true;
            }
        }
        return false;
    }

    private static int compare(Reader reader, long timestamp, long tombstone) {
        int comparison = Long.compare(reader.timestamp, timestamp);
        if (comparison == 0) {
            comparison = Integer.compare(reader.type, Tombstones.type(tombstone));
        }
        if (comparison == 0) {
            comparison = Integer.compare(reader.localId, Tombstones.localId(tombstone));
        }
        return comparison;
    }

    static class Reader implements Tombstones.Reader {
        private static final byte READ_TIMESTAMP = 0;
        private static final byte READ_TYPE = 1;
        private static final byte READ_IDS_CTRL = 2;
        private static final byte READ_IDS = 3;
        private static final byte HAS_IDS = 4;
        private static final byte READ_IDS_END = 5;
        private static final byte REACHED_END = 6;

        private final TimestampTombstonesFormat format;
        private ReadBuffer buffer;
        private byte state;
        private final Bits bits = new Bits();
        private byte ids;
        private byte numberOfIds;
        private int offset;

        long timestamp;
        int type;
        int localId;

        Reader(TimestampTombstonesFormat format) {
            this.format = format;
        }

        @Override
        public boolean initialize(ReadBuffer source) {
            buffer = source;
            bits.reset();
            state = READ_TIMESTAMP;
            timestamp = 0;
            type = 0;
            return true;
        }

        // Only tombstones older than the start of the oldest living transaction are obsolete
        @Override
        public boolean next(int type) {
            while (next()) {
                if (this.type == type && !format.isObsolete(timestamp)) {
                    return true;
                }
            }
            return false;
        }

        @Override
        public int localId() {
            return localId;
        }

        boolean next() {
            while (true) {
                switch (state) {
                    case READ_TIMESTAMP -> {
                        timestamp = BitStream.readLong(bits, buffer) + timestamp;
                        type = 0;
                        state = READ_TYPE;
                    }
                    case READ_TYPE -> {
                        type = BitStream.readInteger(bits, buffer) + type;
                        state = READ_IDS_CTRL;
                        offset = 0;
                    }
                    case READ_IDS_CTRL -> {
                        var control = (byte) bits.readRaw(buffer, NUM_IDS_CTRL_BITS);
                        switch (control) {
                            case IDS_CTRL_IDS -> {
                                state = READ_IDS;
                            }
                            case IDS_CTRL_OFFSET -> {
                                offset += (bits.readByte(buffer) & 0xff) * 8;
                                state = READ_IDS;
                            }
                            case IDS_CTRL_END -> {
                                // End of ids for this type
                                state = READ_IDS_END;
                            }
                            case IDS_CTRL_END_EVERYTHING -> {
                                state = REACHED_END;
                                return false;
                            }
                        }
                    }
                    case READ_IDS -> {
                        ids = bits.readByte(buffer);
                        numberOfIds = 8;
                        state = HAS_IDS;
                    }
                    case HAS_IDS -> {
                        var found = false;
                        while (!found && numberOfIds > 0) {
                            if (ids < 0) {
                                // Found a tombstone
                                localId = offset;
                                found = true;
                            }
                            offset++;
                            ids <<= 1;
                            numberOfIds--;
                        }
                        if (numberOfIds == 0) {
                            state = READ_IDS_CTRL;
                        }
                        if (found) {
                            return true;
                        }
                    }
                    case READ_IDS_END -> {
                        var control = (byte) bits.readRaw(buffer, NUM_IDS_END_BITS);
                        switch (control) {
                            case IDS_END_TYPE -> {
                                state = READ_TYPE;
                            }
                            case IDS_END_TIMESTAMP -> {
                                // End of timestamp
                                state = READ_TIMESTAMP;
                            }
                        }
                    }
                    case REACHED_END -> {
                        return false;
                    }
                }
            }
        }
    }

    static class Writer {
        private BlockByteBuffer buffer;
        private long prevTimestamp;
        private int prevType;
        private long prevLocalId;
        private Bits bits;
        private byte ids;
        private byte numberOfIds;
        private boolean firstTimestamp;
        private boolean writtenSomething;

        void initialize(BlockByteBuffer target) {
            buffer = target;
            firstTimestamp = true;
            prevTimestamp = 0;
            prevType = 0;
            prevLocalId = 0;
            bits = new Bits();
            ids = 0;
            numberOfIds = 0;
            writtenSomething = false;
        }

        // Writer must write in ascending order of timestamp, type and local id.
        // Returns false if the tombstone doesn't fit, the buffer is then partially written.
        boolean write(long timestamp, int type, int localId) {
            writtenSomething = true;
            var firstType = false;
            // New timestamp?
            assert timestamp >= prevTimestamp;
            if (timestamp > prevTimestamp || firstTimestamp) {
                var delta = timestamp - prevTimestamp;
                if (!bits.fits(buffer, endIdsBits() + BitStream.numberOfBitsForLong(delta))) {
                    return false;
                }
                firstTimestamp = false;
                // Flush any pending ids
                if (flushIds()) {
                    endIds(IDS_END_TIMESTAMP);
                }
                // Write the delta timestamp
                BitStream.writeLong(delta, bits, buffer);
                prevTimestamp = timestamp;
                firstType = true;
                prevType = 0;
            }

            // New type?
            assert type >= prevType;
            var firstId = false;
            if (type > prevType || firstType) {
                var delta = type - prevType;
                if (!bits.fits(buffer, endIdsBits() + BitStream.numberOfBitsForInteger(delta))) {
                    return false;
                }
                // Flush any pending ids for previous type
                if (flushIds()) {
                    endIds(IDS_END_TYPE);
                }
                // Write the delta type
                BitStream.writeInteger(delta, bits, buffer);
                prevType = type;
                // Reset local id
                prevLocalId = 0;
                firstId = true;
            }

            // Determine if tombstone is in current 8 bits
            assert firstId || localId > prevLocalId
                    : "firstId:" + firstId + ", localId:" + localId + ", prevLocalId:" + prevLocalId;
            var prevOffset = prevLocalId / 8;
            prevLocalId = localId;
            var offset = localId / 8;
            if (prevOffset != offset || firstId) {
                var delta = offset - prevOffset;
                if (!firstId) { // First id is always absolute
                    delta--;
                }
                if (!bits.fits(buffer, pendingIdsBits() + NUM_IDS_CTRL_BITS + (delta == 0 ? 0 : Byte.SIZE))) {
                    return false;
                }
                flushIds();
                if (delta == 0) {
                    bits.writeRaw(buffer, IDS_CTRL_IDS, NUM_IDS_CTRL_BITS);
                } else {
                    // This should be sufficient for 9 bits of local ids currently used
                    assert delta <= 0xff;
                    bits.writeRaw(buffer, IDS_CTRL_OFFSET, NUM_IDS_CTRL_BITS);
                    bits.writeByte(buffer, (byte) delta);
                }
            }
            // Set the tombstone bit
            var bitIndex = localId % 8;
            ids |= (1 << (7 - bitIndex));
            numberOfIds++;
            return true;
        }

        private int pendingIdsBits() {
            return numberOfIds > 0 ? Byte.SIZE : 0;
        }

        private int endIdsBits() {
            return numberOfIds > 0 ? Byte.SIZE + NUM_IDS_CTRL_BITS + NUM_IDS_END_BITS : 0;
        }

        private boolean flushIds() {
            if (numberOfIds == 0) {
                return false;
            }
            bits.writeByte(buffer, ids);
            numberOfIds = 0;
            ids = 0;
            return true;
        }

        private void endIds(byte endType) {
            bits.writeRaw(buffer, IDS_CTRL_END, NUM_IDS_CTRL_BITS);
            bits.writeRaw(buffer, endType, NUM_IDS_END_BITS);
        }

        // Returns false if the end doesn't fit
        boolean done() {
            if (!writtenSomething) {
                return true;
            }
            if (!bits.fits(buffer, pendingIdsBits() + NUM_IDS_CTRL_BITS)) {
                return false;
            }
            if (!flushIds()) {
                throw new IllegalStateException();
            }
            bits.writeRaw(buffer, IDS_CTRL_END_EVERYTHING, NUM_IDS_CTRL_BITS);
            bits.flush(buffer);
            return true;
        }
    }
}
