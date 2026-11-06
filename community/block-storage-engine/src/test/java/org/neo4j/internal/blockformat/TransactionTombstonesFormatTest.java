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

import java.util.ArrayList;
import java.util.List;
import java.util.TreeSet;
import org.eclipse.collections.api.factory.primitive.LongLists;
import org.junit.jupiter.api.Test;
import org.neo4j.test.RandomSupport;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.RandomSupportExtension;

@RandomSupportExtension
class TransactionTombstonesFormatTest {
    private static final int STAMP = 1234;

    @Inject
    private RandomSupport random;

    @Test
    void shouldWriteNothingWithoutTombstones() {
        assertThat(write(STAMP, List.of()).limit()).isZero();
    }

    @Test
    void shouldWriteAndReadSingleTombstone() {
        for (var tombstone : List.of(
                new Tombstone(0, 0),
                new Tombstone(5, 7),
                new Tombstone(1 << 20, RelationshipId.MAX_LOCAL_ID),
                new Tombstone(BlockLimitations.MAX_RELATIONSHIP_TYPE_TOKEN_ID, 300))) {
            assertThat(read(write(STAMP, List.of(tombstone)), STAMP)).containsExactly(tombstone);
        }
    }

    @Test
    void shouldWriteAndReadTombstonesOfManyTypes() {
        var expected = List.of(
                new Tombstone(0, 3),
                new Tombstone(0, 4),
                new Tombstone(0, 511),
                new Tombstone(1, 0),
                new Tombstone(1_000, 9),
                new Tombstone(70_000, 2),
                new Tombstone(70_000, 5));
        assertThat(read(write(STAMP, expected), STAMP)).isEqualTo(expected);
    }

    @Test
    void shouldWriteRepeatedTombstoneOnce() {
        var written = List.of(new Tombstone(2, 3), new Tombstone(2, 3), new Tombstone(2, 4), new Tombstone(2, 4));
        assertThat(read(write(STAMP, written), STAMP)).containsExactly(new Tombstone(2, 3), new Tombstone(2, 4));
    }

    @Test
    void shouldIgnoreTombstonesOfOtherStamps() {
        var buffer = write(STAMP, List.of(new Tombstone(1, 1)));
        var reader = format(STAMP + 1).newReader();
        assertThat(reader.initialize(buffer)).isFalse();
        assertThat(reader.next()).isFalse();
        assertThat(reader.next(1)).isFalse();
    }

    @Test
    void shouldStampWithLowBitsOfSequenceNumber() {
        int max = (1 << TransactionTombstonesFormat.STAMP_BITS) - 1;
        assertThat(TransactionTombstonesFormat.stamp(max)).isEqualTo(max);
        assertThat(TransactionTombstonesFormat.stamp(max + 1L)).isZero();
        assertThat(TransactionTombstonesFormat.stamp(Long.MAX_VALUE)).isEqualTo(max);
    }

    @Test
    void shouldWriteAndReadRandomTombstonesFollowedByGarbage() {
        var expected = new TreeSet<Tombstone>();
        int count = random.nextInt(1, 200);
        for (int i = 0; i < count; i++) {
            expected.add(new Tombstone(random.nextInt(0, 2_000), random.nextInt(0, RelationshipId.MAX_LOCAL_ID + 1)));
        }
        int stamp = random.nextInt(0, 1 << TransactionTombstonesFormat.STAMP_BITS);
        var written = write(stamp, List.copyOf(expected));
        var withGarbage = BlockByteBuffer.allocate(written.limit() + 64);
        withGarbage.put(written);
        while (withGarbage.position() < withGarbage.limit()) {
            withGarbage.put((byte) random.nextInt());
        }
        withGarbage.flip();
        assertThat(read(withGarbage, stamp)).isEqualTo(List.copyOf(expected));
    }

    @Test
    void shouldNotWriteTombstonesThatDontFit() {
        var expected = new TreeSet<Tombstone>();
        int count = random.nextInt(1, 200);
        for (int i = 0; i < count; i++) {
            int type = random.nextBoolean()
                    ? random.nextInt(0, 300)
                    : random.nextInt(0, BlockLimitations.MAX_RELATIONSHIP_TYPE_TOKEN_ID + 1);
            expected.add(new Tombstone(type, random.nextInt(0, RelationshipId.MAX_LOCAL_ID + 1)));
        }
        var format = format(STAMP);
        var tombstones = LongLists.mutable.empty();
        expected.forEach(tombstone -> tombstones.add(Tombstones.tombstone(tombstone.type, tombstone.localId)));

        var unbounded = BlockByteBuffer.allocate(4096);
        assertThat(format.write(null, tombstones, null, unbounded)).isTrue();
        int size = unbounded.limit();
        for (int capacity = 0; capacity < size; capacity++) {
            assertThat(format.write(null, tombstones, null, BlockByteBuffer.allocate(capacity)))
                    .isFalse();
        }
        var exact = BlockByteBuffer.allocate(size);
        assertThat(format.write(null, tombstones, null, exact)).isTrue();
        assertThat(read(exact, STAMP)).isEqualTo(List.copyOf(expected));
    }

    @Test
    void shouldKeepOwnExistingTombstonesAndDropThoseOfOtherStamps() {
        var existing = write(STAMP, List.of(new Tombstone(1, 5), new Tombstone(3, 2)));
        var added = LongLists.immutable.of(Tombstones.tombstone(3, 1), Tombstones.tombstone(0, 9));

        var target = BlockByteBuffer.allocate(4096);
        format(STAMP).write(existing, added, null, target);
        assertThat(read(target, STAMP))
                .containsExactly(new Tombstone(0, 9), new Tombstone(1, 5), new Tombstone(3, 1), new Tombstone(3, 2));

        existing.position(0);
        target.clear();
        format(STAMP + 1).write(existing, added, null, target);
        assertThat(read(target, STAMP + 1)).containsExactly(new Tombstone(0, 9), new Tombstone(3, 1));
    }

    @Test
    void shouldDropTombstonesOfDenseTypes() {
        var existing = write(STAMP, List.of(new Tombstone(1, 1), new Tombstone(2, 2), new Tombstone(3, 3)));
        var added = LongLists.immutable.of(Tombstones.tombstone(4, 1), Tombstones.tombstone(5, 1));
        var denseTypes = RelationshipTypeBloomFilter.empty(7);
        denseTypes.add(2);
        denseTypes.add(4);

        var target = BlockByteBuffer.allocate(4096);
        format(STAMP).write(existing, added, denseTypes, target);
        assertThat(read(target, STAMP)).containsExactly(new Tombstone(1, 1), new Tombstone(3, 3), new Tombstone(5, 1));

        existing.position(0);
        assertThat(format(STAMP).reserving(existing, added, denseTypes).toSortedArray())
                .containsExactly(Tombstones.tombstone(1, 1), Tombstones.tombstone(3, 3), Tombstones.tombstone(5, 1));
    }

    @Test
    void shouldWriteNothingWithoutExistingOrAddedTombstones() {
        var target = BlockByteBuffer.allocate(4096);
        format(STAMP).write(write(STAMP + 1, List.of(new Tombstone(1, 1))), LongLists.immutable.empty(), null, target);
        assertThat(target.limit()).isZero();
    }

    @Test
    void shouldReadTombstonesOfType() {
        var buffer = write(
                STAMP, List.of(new Tombstone(1, 3), new Tombstone(2, 4), new Tombstone(2, 6), new Tombstone(3, 1)));
        var reader = format(STAMP).newReader();
        assertThat(reader.initialize(buffer)).isTrue();
        var localIds = new ArrayList<Integer>();
        while (reader.next(2)) {
            localIds.add(reader.localId());
        }
        assertThat(localIds).containsExactly(4, 6);
    }

    private static BlockByteBuffer write(int stamp, List<Tombstone> tombstones) {
        var buffer = BlockByteBuffer.allocate(4096);
        var writer = new TransactionTombstonesFormat.Writer();
        writer.initialize(buffer, stamp);
        for (var tombstone : tombstones) {
            assertThat(writer.write(tombstone.type, tombstone.localId)).isTrue();
        }
        assertThat(writer.done()).isTrue();
        buffer.flip();
        return buffer;
    }

    private static TransactionTombstonesFormat format(int stamp) {
        var format = new TransactionTombstonesFormat();
        format.beginTransaction(stamp, () -> 0);
        return format;
    }

    private static List<Tombstone> read(BlockByteBuffer buffer, int stamp) {
        var reader = format(stamp).newReader();
        var tombstones = new ArrayList<Tombstone>();
        if (reader.initialize(buffer)) {
            while (reader.next()) {
                tombstones.add(new Tombstone(reader.type, reader.localId));
            }
        }
        return tombstones;
    }

    private record Tombstone(int type, int localId) implements Comparable<Tombstone> {
        @Override
        public int compareTo(Tombstone other) {
            int typeComparison = Integer.compare(type, other.type);
            return typeComparison != 0 ? typeComparison : Integer.compare(localId, other.localId);
        }
    }
}
