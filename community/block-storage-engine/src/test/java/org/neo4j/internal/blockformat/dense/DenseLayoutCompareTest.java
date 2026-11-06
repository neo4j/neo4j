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
package org.neo4j.internal.blockformat.dense;

import static org.assertj.core.api.Assertions.assertThat;
import static org.neo4j.internal.blockformat.BlockLimitations.MAX_NODE_ID;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.neo4j.index.internal.gbptree.Layout;
import org.neo4j.internal.blockformat.BlockLayoutVersion_V1;
import org.neo4j.io.pagecache.ByteArrayPageCursor;
import org.neo4j.test.RandomSupport;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.RandomExtension;

@ExtendWith(RandomExtension.class)
class DenseLayoutCompareTest {
    private static final int[] CONCRETE_DIRECTIONS = {
        DenseStoreUtil.DIRECTION_BIT_OUTGOING, DenseStoreUtil.DIRECTION_BITS_LOOP, DenseStoreUtil.DIRECTION_BIT_INCOMING
    };
    private static final long[] NODE_ID_WIDTH_BOUNDARIES = {
        0, 0xFF_FFFF, 0x100_0000, 0xFFFF_FFFFL, 0x1_0000_0000L, (1L << 40) - 1, 1L << 40, MAX_NODE_ID
    };
    private static final int[] TYPE_ID_WIDTH_BOUNDARIES = {0, 0xFF, 0x100, 0xFFFF, 0x1_0000, 0xFF_FFFF, 0x100_0000};
    private static final long[] COMPACT_RELATIONSHIP_ID_WIDTH_BOUNDARIES = {
        0,
        1,
        0xFF,
        0x100,
        0xFFFF,
        0x1_0000,
        0xFF_FFFF,
        0x100_0000,
        0xFFFF_FFFFL,
        0x1_0000_0000L,
        (1L << 40) - 1,
        1L << 40,
        (1L << 48) - 1,
        1L << 48,
        (1L << 56) - 1
    };

    @Inject
    private RandomSupport random;

    private final OneRootDenseLayout oneRootLayout = new OneRootDenseLayout(BlockLayoutVersion_V1.INSTANCE);
    private final DenseLayout multiRootLayout = new DenseLayout(BlockLayoutVersion_V1.INSTANCE);

    @Test
    void oneRootCompareIsATotalOrder() {
        var keys = randomKeys(this::oneRootKey);
        for (long node = 0; node < 4; node++) {
            keys.add(nodeIdOnlyKey(node));
        }
        assertTotalOrder(oneRootLayout, keys);
    }

    @Test
    void multiRootCompareIsATotalOrder() {
        assertTotalOrder(multiRootLayout, randomKeys(this::multiRootKey));
    }

    @Test
    void oneRootNodeIdOnlyKeySortsBeforeAllKeysOfItsNode() {
        long node = 5;
        var keysOfNode = List.of(
                oneRootKey(node, Integer.MIN_VALUE, DenseStoreUtil.DIRECTION_BIT_OUTGOING, Long.MIN_VALUE, 0),
                oneRootKey(node, 0, DenseStoreUtil.DIRECTION_BIT_OUTGOING, 0, Long.MIN_VALUE),
                oneRootKey(node, 3, DenseStoreUtil.DIRECTION_BITS_LOOP, node, 7),
                oneRootKey(
                        node,
                        Integer.MAX_VALUE,
                        DenseStoreUtil.DIRECTION_BIT_INCOMING,
                        Long.MAX_VALUE,
                        Long.MAX_VALUE));
        var lowest = oneRootLayout.newKey();
        var highest = oneRootLayout.newKey();
        oneRootLayout.initializeAsLowest(lowest);
        oneRootLayout.initializeAsHighest(highest);
        var ordered = List.of(lowest, nodeIdOnlyKey(node), nodeIdOnlyKey(node + 1), highest);

        for (int i = 0; i < ordered.size() - 1; i++) {
            assertThat(oneRootLayout.compare(ordered.get(i), ordered.get(i + 1)))
                    .isNegative();
        }
        for (var key : keysOfNode) {
            assertThat(oneRootLayout.compare(nodeIdOnlyKey(node), key))
                    .as("%s", key)
                    .isNegative();
            assertThat(oneRootLayout.compare(key, nodeIdOnlyKey(node + 1)))
                    .as("%s", key)
                    .isNegative();
        }
        assertThat(oneRootLayout.compare(nodeIdOnlyKey(node), nodeIdOnlyKey(node)))
                .isZero();
    }

    @Test
    void oneRootMinimalSplitterSeparatesLeftFromRight() {
        var splitter = oneRootLayout.newKey();
        for (int i = 0; i < 1_000; i++) {
            var a = randomWidthKey();
            var b = randomWidthKey();
            int comparison = oneRootLayout.compare(a, b);
            if (comparison == 0) {
                continue;
            }
            var left = comparison < 0 ? a : b;
            var right = comparison < 0 ? b : a;

            oneRootLayout.minimalSplitter(left, right, splitter);

            assertThat(oneRootLayout.compare(left, splitter))
                    .as("%s < %s", left, splitter)
                    .isNegative();
            assertThat(oneRootLayout.compare(splitter, right))
                    .as("%s <= %s", splitter, right)
                    .isLessThanOrEqualTo(0);
            assertThat(splitter.nodeIdOnly).isEqualTo(left.nodeId != right.nodeId);
            assertRoundTrip(oneRootLayout, splitter, oneRootLayout.newKey(), oneRootLayout.newKey());
        }
    }

    @Test
    void oneRootKeysRoundTripIntoReusedKeys() {
        var read = oneRootLayout.newKey();
        var copy = oneRootLayout.newKey();
        assertRoundTrip(
                oneRootLayout, oneRootKey(1L << 40, 1, DenseStoreUtil.DIRECTION_BITS_LOOP, 1L << 40, 3), read, copy);
        assertRoundTrip(oneRootLayout, nodeIdOnlyKey(7), read, copy);
        assertThat(read.nodeIdOnly).isTrue();
        assertRoundTrip(oneRootLayout, nodeIdOnlyKey(1L << 40), read, copy);
        assertRoundTrip(
                oneRootLayout, oneRootKey(7, 1, DenseStoreUtil.DIRECTION_BIT_INCOMING, 1L << 20, 3), read, copy);
        assertThat(read.nodeIdOnly).isFalse();
        assertRoundTrip(
                oneRootLayout, oneRootKey(7, 1, DenseStoreUtil.DIRECTION_BIT_INCOMING, 1L << 20, 0), read, copy);
        assertThat(read.compactRelationshipId).isZero();
    }

    @Test
    void oneRootKeysRoundTripAtEveryWidthBoundary() {
        var read = oneRootLayout.newKey();
        var copy = oneRootLayout.newKey();
        for (long node : NODE_ID_WIDTH_BOUNDARIES) {
            assertRoundTrip(oneRootLayout, nodeIdOnlyKey(node), read, copy);
            for (int type : TYPE_ID_WIDTH_BOUNDARIES) {
                for (long neighbour : NODE_ID_WIDTH_BOUNDARIES) {
                    for (long rel : COMPACT_RELATIONSHIP_ID_WIDTH_BOUNDARIES) {
                        var key = oneRootKey(node, type, random.among(CONCRETE_DIRECTIONS), neighbour, rel);
                        assertRoundTrip(oneRootLayout, key, read, copy);
                        assertThat(read.nodeId).isEqualTo(node);
                        assertThat(read.typeId).isEqualTo(type);
                        assertThat(read.directionBits).isEqualTo(key.directionBits);
                        assertThat(read.neighbourNodeId).isEqualTo(neighbour);
                        assertThat(read.compactRelationshipId).isEqualTo(rel);
                    }
                }
            }
        }
    }

    @Test
    void oneRootKeySizes() {
        int outgoing = DenseStoreUtil.DIRECTION_BIT_OUTGOING;
        assertThat(oneRootLayout.keySize(nodeIdOnlyKey(0))).isEqualTo(1 + 3);
        assertThat(oneRootLayout.keySize(nodeIdOnlyKey(MAX_NODE_ID))).isEqualTo(1 + 6);
        assertThat(oneRootLayout.keySize(oneRootKey(0xFF_FFFF, 1, outgoing, 0x100_0000, 0)))
                .isEqualTo(1 + 3 + 1 + 4);
        assertThat(oneRootLayout.keySize(oneRootKey(0xFF_FFFF, 1, outgoing, 0xFF_FFFF, 0xFF)))
                .isEqualTo(1 + 3 + 1 + 3 + 1);
        assertThat(oneRootLayout.keySize(oneRootKey(1L << 40, 0x100, outgoing, MAX_NODE_ID, (1L << 56) - 1)))
                .isEqualTo(1 + 6 + 2 + 6 + 7);
    }

    @Test
    void oneRootOrdersDirectionsOutgoingLoopIncoming() {
        assertDirectionOrder(oneRootLayout, this::oneRootKey);
    }

    @Test
    void multiRootOrdersDirectionsOutgoingLoopIncoming() {
        assertDirectionOrder(multiRootLayout, this::multiRootKey);
    }

    @Test
    void oneRootGroupBracketSelectsRequestedDirectionAndLoops() {
        assertGroupBracketSelectsDirectionAndLoops(oneRootLayout, this::oneRootKey);
    }

    @Test
    void multiRootGroupBracketSelectsRequestedDirectionAndLoops() {
        assertGroupBracketSelectsDirectionAndLoops(multiRootLayout, this::multiRootKey);
    }

    @Test
    void oneRootGroupBracketForBothDirectionsSelectsEverything() {
        assertGroupBracketForBothDirectionsSelectsEverything(oneRootLayout, this::oneRootKey);
    }

    @Test
    void multiRootGroupBracketForBothDirectionsSelectsEverything() {
        assertGroupBracketForBothDirectionsSelectsEverything(multiRootLayout, this::multiRootKey);
    }

    @Test
    void oneRootKeysRoundTripThroughWriteAndRead() {
        assertRoundTrip(oneRootLayout, this::oneRootKey);
    }

    @Test
    void multiRootKeysRoundTripThroughWriteAndRead() {
        assertRoundTrip(multiRootLayout, this::multiRootKey);
    }

    private <KEY> List<KEY> randomKeys(KeyFactory<KEY> factory) {
        var keys = new ArrayList<KEY>();
        for (int i = 0; i < 40; i++) {
            keys.add(factory.create(
                    random.nextLong(0, 4),
                    random.nextInt(0, 4),
                    random.among(CONCRETE_DIRECTIONS),
                    random.nextLong(0, 4),
                    random.nextLong(0, 4)));
        }
        return keys;
    }

    private <KEY> void assertTotalOrder(Layout<KEY, ?> layout, List<KEY> keys) {
        for (KEY a : keys) {
            assertThat(layout.compare(a, a)).as("reflexive").isZero();
            for (KEY b : keys) {
                assertThat(Integer.signum(layout.compare(a, b)))
                        .as("antisymmetric %s vs %s", a, b)
                        .isEqualTo(-Integer.signum(layout.compare(b, a)));
                for (KEY c : keys) {
                    if (layout.compare(a, b) <= 0 && layout.compare(b, c) <= 0) {
                        assertThat(layout.compare(a, c))
                                .as("transitive %s <= %s <= %s", a, b, c)
                                .isLessThanOrEqualTo(0);
                    }
                }
            }
        }
    }

    private <KEY> void assertDirectionOrder(Layout<KEY, ?> layout, KeyFactory<KEY> factory) {
        var outgoing = factory.create(1, 1, DenseStoreUtil.DIRECTION_BIT_OUTGOING, 2, 3);
        var loop = factory.create(1, 1, DenseStoreUtil.DIRECTION_BITS_LOOP, 2, 3);
        var incoming = factory.create(1, 1, DenseStoreUtil.DIRECTION_BIT_INCOMING, 2, 3);
        assertThat(layout.compare(outgoing, loop)).as("OUTGOING < LOOP").isNegative();
        assertThat(layout.compare(loop, incoming)).as("LOOP < INCOMING").isNegative();
        assertThat(layout.compare(outgoing, incoming)).as("OUTGOING < INCOMING").isNegative();
    }

    private <KEY> void assertGroupBracketSelectsDirectionAndLoops(Layout<KEY, ?> layout, KeyFactory<KEY> factory) {
        long node = 1;
        int type = 1;
        var stored = new ArrayList<KEY>();
        for (int direction : CONCRETE_DIRECTIONS) {
            for (long neighbour = 0; neighbour < 3; neighbour++) {
                stored.add(factory.create(node, type, direction, neighbour, 0));
            }
        }

        assertInRange(
                layout,
                factory,
                node,
                type,
                DenseStoreUtil.DIRECTION_BIT_OUTGOING,
                DenseStoreUtil.DIRECTION_BITS_LOOP,
                stored,
                DenseStoreUtil.DIRECTION_BIT_OUTGOING);
        assertInRange(
                layout,
                factory,
                node,
                type,
                DenseStoreUtil.DIRECTION_BITS_LOOP,
                DenseStoreUtil.DIRECTION_BIT_INCOMING,
                stored,
                DenseStoreUtil.DIRECTION_BIT_INCOMING);
    }

    private <KEY> void assertGroupBracketForBothDirectionsSelectsEverything(
            Layout<KEY, ?> layout, KeyFactory<KEY> factory) {
        long node = 1;
        int type = 1;
        var stored = new ArrayList<KEY>();
        for (int direction : CONCRETE_DIRECTIONS) {
            for (long neighbour = 0; neighbour < 3; neighbour++) {
                stored.add(factory.create(node, type, direction, neighbour, 0));
            }
        }

        var from = factory.create(node, type, DenseStoreUtil.DIRECTION_BIT_OUTGOING, Long.MIN_VALUE, Long.MIN_VALUE);
        var to = factory.create(node, type, DenseStoreUtil.DIRECTION_BIT_INCOMING, Long.MAX_VALUE, Long.MAX_VALUE);
        for (KEY key : stored) {
            assertThat(layout.compare(from, key) <= 0 && layout.compare(key, to) <= 0)
                    .as("direction %d in range [OUTGOING..INCOMING] for %s", directionOf(key), key)
                    .isTrue();
        }
    }

    private <KEY> void assertInRange(
            Layout<KEY, ?> layout,
            KeyFactory<KEY> factory,
            long node,
            int type,
            int fromDirection,
            int toDirection,
            List<KEY> stored,
            int requestedDirection) {
        var from = factory.create(node, type, fromDirection, Long.MIN_VALUE, Long.MIN_VALUE);
        var to = factory.create(node, type, toDirection, Long.MAX_VALUE, Long.MAX_VALUE);
        for (KEY key : stored) {
            boolean inRange = layout.compare(from, key) <= 0 && layout.compare(key, to) <= 0;
            boolean shouldMatch =
                    directionOf(key) == requestedDirection || directionOf(key) == DenseStoreUtil.DIRECTION_BITS_LOOP;
            assertThat(inRange)
                    .as("direction %d in range [%d..%d] for %s", directionOf(key), fromDirection, toDirection, key)
                    .isEqualTo(shouldMatch);
        }
    }

    private <KEY> void assertRoundTrip(Layout<KEY, ?> layout, KeyFactory<KEY> factory) {
        for (int direction : CONCRETE_DIRECTIONS) {
            var key = factory.create(1L << 40, 12345, direction, 1L << 20, 42);
            assertRoundTrip(layout, key, layout.newKey(), layout.newKey());
        }
    }

    private static <KEY> void assertRoundTrip(Layout<KEY, ?> layout, KEY key, KEY read, KEY copy) {
        byte[] written = write(layout, key);

        var cursor = new ByteArrayPageCursor(ByteBuffer.wrap(written));
        cursor.next(0);
        layout.readKey(cursor, read, written.length);
        assertThat(cursor.getOffset()).as("bytes read equal keySize").isEqualTo(written.length);
        assertThat(layout.compare(read, key))
                .as("round-tripped key compares equal")
                .isZero();
        assertThat(write(layout, read)).as("read key writes the same bytes").isEqualTo(written);

        layout.copyKey(key, copy);
        assertThat(write(layout, copy)).as("copied key writes the same bytes").isEqualTo(written);
    }

    private static <KEY> byte[] write(Layout<KEY, ?> layout, KEY key) {
        int keySize = layout.keySize(key);
        var buffer = ByteBuffer.allocate(keySize);
        var cursor = new ByteArrayPageCursor(buffer);
        cursor.next(0);
        layout.writeKey(cursor, key);
        assertThat(cursor.getOffset()).as("bytes written equal keySize").isEqualTo(keySize);
        return buffer.array();
    }

    private NodeRelationshipKey oneRootKey(long node, int type, int directionBits, long neighbour, long rel) {
        return new NodeRelationshipKey().initializeWithDirectionBits(node, type, directionBits, neighbour, rel);
    }

    private static NodeRelationshipKey nodeIdOnlyKey(long node) {
        return new NodeRelationshipKey().initializeNodeIdOnly(node);
    }

    private NodeRelationshipKey randomWidthKey() {
        return oneRootKey(
                random.among(NODE_ID_WIDTH_BOUNDARIES),
                random.among(TYPE_ID_WIDTH_BOUNDARIES),
                random.among(CONCRETE_DIRECTIONS),
                random.among(NODE_ID_WIDTH_BOUNDARIES),
                random.among(COMPACT_RELATIONSHIP_ID_WIDTH_BOUNDARIES));
    }

    private DenseKey multiRootKey(long node, int type, int directionBits, long neighbour, long rel) {
        return new DenseKey().initializeWithDirectionBits(type, directionBits, neighbour, rel);
    }

    private static int directionOf(Object key) {
        return key instanceof NodeRelationshipKey nrk ? nrk.directionBits : ((DenseKey) key).directionBits;
    }

    @FunctionalInterface
    private interface KeyFactory<KEY> {
        KEY create(long node, int type, int directionBits, long neighbour, long rel);
    }
}
