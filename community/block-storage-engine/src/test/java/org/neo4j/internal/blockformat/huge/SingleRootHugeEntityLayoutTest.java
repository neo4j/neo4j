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
package org.neo4j.internal.blockformat.huge;

import static org.assertj.core.api.Assertions.assertThat;
import static org.neo4j.internal.blockformat.huge.HugeEntityKey.TYPE_NODE_LABELS;
import static org.neo4j.internal.blockformat.huge.HugeEntityKey.TYPE_NODE_PROPERTIES;
import static org.neo4j.internal.blockformat.huge.HugeEntityKey.TYPE_RELATIONSHIP_PROPERTIES;

import java.nio.ByteBuffer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.neo4j.internal.blockformat.BlockLayoutVersion_V1;
import org.neo4j.io.pagecache.ByteArrayPageCursor;
import org.neo4j.test.RandomSupport;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.RandomExtension;

@ExtendWith(RandomExtension.class)
class SingleRootHugeEntityLayoutTest {
    private static final byte[] TYPES = {TYPE_NODE_PROPERTIES, TYPE_RELATIONSHIP_PROPERTIES, TYPE_NODE_LABELS};
    private static final long[] ENTITY_ID_WIDTH_BOUNDARIES = {
        0,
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
        (1L << 56) - 1,
        1L << 56,
        Long.MAX_VALUE
    };
    private static final int[] ELEMENT_KEY_WIDTH_BOUNDARIES = {
        0, 1, 0xFF, 0x100, 0xFFFF, 0x1_0000, 0xFF_FFFF, 0x100_0000, Integer.MAX_VALUE
    };

    @Inject
    private RandomSupport random;

    private final SingleRootHugeEntityLayout layout = new SingleRootHugeEntityLayout(BlockLayoutVersion_V1.INSTANCE);

    @Test
    void keysRoundTripAtEveryWidthBoundary() {
        var read = layout.newKey();
        var copy = layout.newKey();
        for (byte type : TYPES) {
            for (long entityId : ENTITY_ID_WIDTH_BOUNDARIES) {
                for (int elementKey : ELEMENT_KEY_WIDTH_BOUNDARIES) {
                    assertRoundTrip(new HugeEntityKey(type, entityId, elementKey), read, copy);
                    assertThat(read.type).isEqualTo(type);
                    assertThat(read.entityId).isEqualTo(entityId);
                    assertThat(read.elementKey).isEqualTo(elementKey);
                }
            }
        }
    }

    @Test
    void keySizes() {
        assertThat(layout.keySize(new HugeEntityKey(TYPE_NODE_LABELS, 0, 0))).isEqualTo(1 + 1);
        assertThat(layout.keySize(new HugeEntityKey(TYPE_NODE_PROPERTIES, 0x123456, 5)))
                .isEqualTo(1 + 3 + 1);
        assertThat(layout.keySize(new HugeEntityKey(TYPE_RELATIONSHIP_PROPERTIES, 1L << 60, 0x100)))
                .isEqualTo(1 + 8 + 2);
        assertThat(layout.keySize(new HugeEntityKey(TYPE_NODE_PROPERTIES, Long.MAX_VALUE, Integer.MAX_VALUE)))
                .isEqualTo(1 + 8 + 4);
    }

    @Test
    void minimalSplitterSeparatesLeftFromRight() {
        var splitter = layout.newKey();
        for (int i = 0; i < 1_000; i++) {
            var a = randomWidthKey();
            var b = randomWidthKey();
            int comparison = layout.compare(a, b);
            if (comparison == 0) {
                continue;
            }
            var left = comparison < 0 ? a : b;
            var right = comparison < 0 ? b : a;

            layout.minimalSplitter(left, right, splitter);

            assertThat(layout.compare(left, splitter)).isNegative();
            assertThat(layout.compare(splitter, right)).isLessThanOrEqualTo(0);
            assertThat(splitter.type).isEqualTo(right.type);
            assertThat(splitter.entityId).isEqualTo(right.entityId);
            boolean sameEntity = left.type == right.type && left.entityId == right.entityId;
            assertThat(splitter.elementKey).isEqualTo(sameEntity ? right.elementKey : 0);
            assertRoundTrip(splitter, layout.newKey(), layout.newKey());
        }
    }

    private HugeEntityKey randomWidthKey() {
        return new HugeEntityKey(
                TYPES[random.nextInt(TYPES.length)],
                random.among(ENTITY_ID_WIDTH_BOUNDARIES),
                random.among(ELEMENT_KEY_WIDTH_BOUNDARIES));
    }

    private void assertRoundTrip(HugeEntityKey key, HugeEntityKey read, HugeEntityKey copy) {
        byte[] written = write(key);

        var cursor = new ByteArrayPageCursor(ByteBuffer.wrap(written));
        cursor.next(0);
        layout.readKey(cursor, read, written.length);
        assertThat(cursor.getOffset()).as("bytes read equal keySize").isEqualTo(written.length);
        assertThat(layout.compare(read, key))
                .as("round-tripped key compares equal")
                .isZero();
        assertThat(write(read)).as("read key writes the same bytes").isEqualTo(written);

        layout.copyKey(key, copy);
        assertThat(write(copy)).as("copied key writes the same bytes").isEqualTo(written);
    }

    private byte[] write(HugeEntityKey key) {
        int keySize = layout.keySize(key);
        var buffer = ByteBuffer.allocate(keySize);
        var cursor = new ByteArrayPageCursor(buffer);
        cursor.next(0);
        layout.writeKey(cursor, key);
        assertThat(cursor.getOffset()).as("bytes written equal keySize").isEqualTo(keySize);
        return buffer.array();
    }
}
