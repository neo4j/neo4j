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

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import org.apache.commons.lang3.mutable.MutableLong;
import org.eclipse.collections.api.factory.primitive.LongLists;
import org.eclipse.collections.api.factory.primitive.LongSets;
import org.junit.jupiter.api.Test;
import org.neo4j.test.RandomSupport;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.RandomSupportExtension;
import org.neo4j.time.Clocks;

@RandomSupportExtension
class TimestampTombstonesFormatTest {
    @Inject
    private RandomSupport random;

    @Test
    void shouldWriteAndReadSingleTombstone() {
        var expectations = List.of(
                // All zeroes
                List.of(new Tombstone(0, 0, 0)),
                // Numbers less than 8
                List.of(new Tombstone(3, 5, 7)),
                // Numbers right above 8
                List.of(new Tombstone(10, 11, 9)));
        for (var expected : expectations) {
            var actual = read(write(expected));
            assertThat(expected).isEqualTo(actual);
        }
    }

    @Test
    void shouldWriteAndReadManyTombstones() {
        // Different sequence, type and id
        var expected = List.of(
                new Tombstone(7_000, 1_000, 3),
                new Tombstone(7_001, 1_002, 4),
                new Tombstone(7_002, 1_003, 5),
                new Tombstone(7_003, 1_004, 9));
        var actual = read(write(expected));
        assertThat(expected).isEqualTo(actual);
    }

    @Test
    void shouldWriteAndReadManyTombstonesSameSequenceDifferentTypes() {
        var expected = List.of(
                new Tombstone(7_000, 1_000, 3),
                new Tombstone(7_000, 1_001, 4),
                new Tombstone(7_000, 1_002, 3),
                new Tombstone(7_000, 1_004, 9));
        var actual = read(write(expected));
        assertThat(expected).isEqualTo(actual);
    }

    @Test
    void shouldWriteAndReadManyTombstonesSameSequenceSameType() {
        var expected = List.of(
                new Tombstone(11_000, 7_000, 3),
                new Tombstone(11_000, 7_000, 4),
                new Tombstone(11_000, 7_000, 7),
                new Tombstone(11_000, 7_000, 9),
                new Tombstone(11_000, 7_000, 20),
                new Tombstone(11_000, 7_000, 30));
        var actual = read(write(expected));
        assertThat(expected).isEqualTo(actual);
    }

    @Test
    void shouldWriteAndReadRandomTombstones() {
        var expected = randomTombstones(random.nextLong(0, 100_000));
        var actual = read(write(expected));
        assertThat(expected).isEqualTo(actual);
    }

    @Test
    void shouldNotWriteTombstonesThatDontFit() {
        var existingTombstones = randomTombstones(random.nextLong(0, Long.MAX_VALUE / 2));
        var existing = write(existingTombstones);
        var distinctAdded = LongSets.mutable.empty();
        for (int i = random.nextInt(0, 50); i > 0; i--) {
            distinctAdded.add(
                    Tombstones.tombstone(random.nextInt(0, 1_000), random.nextInt(0, RelationshipId.MAX_LOCAL_ID + 1)));
        }
        var added = distinctAdded.toList();
        var commitTime = existingTombstones.getLast().timestamp() + 1;
        var format = TimestampTombstonesFormat.forTesting(0, commitTime);

        var unbounded = BlockByteBuffer.allocate(8192);
        assertThat(format.write(existing, added, null, unbounded)).isTrue();
        int size = unbounded.limit();
        for (int capacity = 0; capacity < size; capacity++) {
            existing.position(0);
            assertThat(format.write(existing, added, null, BlockByteBuffer.allocate(capacity)))
                    .isFalse();
        }
        existing.position(0);
        var exact = BlockByteBuffer.allocate(size);
        assertThat(format.write(existing, added, null, exact)).isTrue();
        assertThat(read(exact)).isEqualTo(read(unbounded));
    }

    @Test
    void timestampsTombstonePreservation() {
        // Tick is the precision of time on persisted tombstones
        final var TICK = TimestampTombstonesFormat.TICK;
        final var OLDEST_TX_START_MILLIS = 5 * TICK;
        final var APPLY_TIME_MILLIS = 100;
        // Throttling and clock does not really matter here
        var clock = Clocks.fakeClock();
        var throttledSupplier = new ThrottledOldestLivingTxSupplier(clock, 0L, 0L);
        var tombstones = new TimestampTombstonesFormat(clock, throttledSupplier);
        tombstones.initialize(() -> OLDEST_TX_START_MILLIS, APPLY_TIME_MILLIS);

        // Should consider a tombstone clearly older than the oldest tx obsolete
        // Note that the unit for tombstones is number of ticks.
        var tombstoneTimestampTicks = 3;
        assertThat(tombstones.isObsolete(tombstoneTimestampTicks)).isTrue();
        // Should not consider a tombstone as old as the oldest tx obsolete
        tombstoneTimestampTicks = 5;
        assertThat(tombstones.isObsolete(tombstoneTimestampTicks)).isFalse();
        // Should not consider a tombstone much younger thatn the oldest tx obsolete
        tombstoneTimestampTicks = 10;
        assertThat(tombstones.isObsolete(tombstoneTimestampTicks)).isFalse();
    }

    @Test
    void tombstoneWrittenAtCommitBecomesObsoleteOnceAllOlderTransactionsHaveFinished() {
        var clock = Clocks.fakeClock(Instant.parse("2026-09-30T12:00:00.250Z"));
        var throttledSupplier = new ThrottledOldestLivingTxSupplier(clock, 0L, 0L);
        var applyTimeMillis = 1_000L;

        var writing = new TimestampTombstonesFormat(clock, throttledSupplier);
        var oldestTxStartMillis = new MutableLong(clock.millis());
        writing.initialize(oldestTxStartMillis::longValue, applyTimeMillis);
        var tombstoneTimestamp = writing.commitTime();

        var reading = new TimestampTombstonesFormat(clock, throttledSupplier);
        reading.initialize(oldestTxStartMillis::longValue, applyTimeMillis);
        assertThat(reading.isObsolete(tombstoneTimestamp)).isFalse();

        clock.forward(Duration.ofSeconds(3));
        oldestTxStartMillis.setValue(clock.millis());
        reading.initialize(oldestTxStartMillis::longValue, applyTimeMillis);
        assertThat(reading.isObsolete(tombstoneTimestamp)).isTrue();
    }

    @Test
    void shouldDropObsoleteTombstonesAndAddNewOnesAtCommitTime() {
        var existing = write(List.of(new Tombstone(5, 1, 1), new Tombstone(10, 1, 2), new Tombstone(30, 2, 3)));
        var target = BlockByteBuffer.allocate(1024);
        TimestampTombstonesFormat.forTesting(10, 20)
                .write(
                        existing,
                        LongLists.immutable.of(Tombstones.tombstone(2, 1), Tombstones.tombstone(1, 5)),
                        null,
                        target);
        assertThat(read(target))
                .containsExactly(
                        new Tombstone(10, 1, 2),
                        new Tombstone(20, 1, 5),
                        new Tombstone(20, 2, 1),
                        new Tombstone(30, 2, 3));
    }

    @Test
    void shouldDropTombstonesOfDenseTypes() {
        var existing = write(List.of(new Tombstone(10, 1, 1), new Tombstone(10, 2, 2), new Tombstone(10, 3, 3)));
        var added = LongLists.immutable.of(Tombstones.tombstone(4, 1), Tombstones.tombstone(5, 1));
        var denseTypes = RelationshipTypeBloomFilter.empty(7);
        denseTypes.add(2);
        denseTypes.add(4);
        var format = TimestampTombstonesFormat.forTesting(0, 20);

        var target = BlockByteBuffer.allocate(1024);
        format.write(existing, added, denseTypes, target);
        assertThat(read(target))
                .containsExactly(new Tombstone(10, 1, 1), new Tombstone(10, 3, 3), new Tombstone(20, 5, 1));

        existing.position(0);
        assertThat(format.reserving(existing, added, denseTypes).toSortedArray())
                .containsExactly(Tombstones.tombstone(1, 1), Tombstones.tombstone(3, 3), Tombstones.tombstone(5, 1));
    }

    @Test
    void shouldReadTombstonesOfTypeThatAreNotObsolete() {
        var buffer = write(List.of(
                new Tombstone(5, 1, 1), new Tombstone(10, 1, 2), new Tombstone(10, 2, 3), new Tombstone(30, 1, 4)));
        var reader = TimestampTombstonesFormat.forTesting(10, 20).newReader();
        assertThat(reader.initialize(buffer)).isTrue();
        var localIds = new ArrayList<Integer>();
        while (reader.next(1)) {
            localIds.add(reader.localId());
        }
        assertThat(localIds).containsExactly(2, 4);
    }

    private record Tombstone(long timestamp, int type, int id) {}

    private List<Tombstone> randomTombstones(long firstTimestamp) {
        int numberOfTombstones = random.nextInt(1, 100);
        var tombstones = new ArrayList<Tombstone>();
        var timestamp = firstTimestamp;
        var type = random.nextInt(0, 1_000);
        var id = random.nextInt(0, 1_000);
        while (numberOfTombstones > 0) {
            numberOfTombstones--;
            // Switch timestamp?
            if (random.nextFloat() < 0.1) {
                timestamp += random.nextLong(1, 100_000);
                type = random.nextInt(0, 1_000);
                id = random.nextInt(0, 1_000);
            }
            // Switch type?
            else if (random.nextFloat() < 0.1) {
                type += random.nextInt(1, 100);
                id = random.nextInt(0, 1_000);
            } else {
                id += random.nextLong(1, 100);
            }
            tombstones.add(new Tombstone(timestamp, type, id));
        }
        return tombstones;
    }

    private List<Tombstone> read(BlockByteBuffer buffer) {
        var reader = TimestampTombstonesFormat.forTesting(0L, 0L).newReader();
        var tombstones = new ArrayList<Tombstone>();
        reader.initialize(buffer);
        while (reader.next()) {
            tombstones.add(new Tombstone(reader.timestamp, reader.type, reader.localId));
        }
        return tombstones;
    }

    private BlockByteBuffer write(List<Tombstone> tombstones) {
        var buffer = BlockByteBuffer.allocate(4096);
        var writer = new TimestampTombstonesFormat.Writer();
        writer.initialize(buffer);
        for (var tombstone : tombstones) {
            assertThat(writer.write(tombstone.timestamp(), tombstone.type(), tombstone.id()))
                    .isTrue();
        }
        assertThat(writer.done()).isTrue();
        buffer.flip();
        return buffer;
    }
}
