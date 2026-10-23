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

import static org.assertj.core.api.Assertions.assertThat;
import static org.neo4j.index.internal.gbptree.DataTree.W_BATCHED_SINGLE_THREADED;
import static org.neo4j.index.internal.gbptree.DataTree.W_SORTED_LOAD;
import static org.neo4j.io.pagecache.context.CursorContext.NULL_CONTEXT;

import java.io.IOException;
import java.nio.ByteBuffer;
import org.apache.commons.lang3.mutable.MutableInt;
import org.junit.jupiter.api.Test;

/**
 * Keys which compare byte by byte and share long runs of leading zeros, some of them too large to be inlined, so that
 * both leaves and internal nodes get offloaded keys.
 */
class GBPTreeSortedLoadWriterLargeKeysTest extends GBPTreeSortedLoadWriterTestBase<RawBytes, RawBytes> {
    private int inlineCap;
    private int maxPrefix;

    @Override
    TestLayout<RawBytes, RawBytes> createLayout() {
        return new SimpleByteArrayLayout(false);
    }

    @Override
    void configure(GBPTree<RawBytes, RawBytes> tree) {
        inlineCap = tree.inlineKeyValueSizeCap();
        maxPrefix = Math.min(tree.keyValueSizeCap() - 2 * Long.BYTES, 2 * inlineCap);
    }

    @Override
    RawBytes key(long seed) {
        int prefix = seed % 5 == 0 ? inlineCap + (int) ((seed / 5) % (maxPrefix - inlineCap)) : (int) (seed % 24);
        return new RawBytes(ByteBuffer.allocate(prefix + Long.BYTES)
                .position(prefix)
                .putLong(seed)
                .array());
    }

    @Override
    RawBytes value(long seed) {
        return new RawBytes(ByteBuffer.allocate(Long.BYTES).putLong(seed).array());
    }

    @Override
    int manyKeys() {
        return 3_000;
    }

    @Test
    void shouldOffloadLargeKeysInLeavesAndInternalNodes() throws IOException {
        var entries = randomSortedEntries(manyKeys(), false);
        try (var tree = createTree()) {
            try (var writer = tree.writer(W_BATCHED_SINGLE_THREADED | W_SORTED_LOAD, NULL_CONTEXT)) {
                for (var entry : entries) {
                    writer.put(entry.key(), entry.value());
                }
            }
            MutableInt offloadedInLeaves = new MutableInt();
            MutableInt offloadedInInternalNodes = new MutableInt();
            tree.visit(
                    new GBPTreeVisitor.Adaptor<>() {
                        @Override
                        public void key(RawBytes key, boolean isLeaf, long offloadId) {
                            if (offloadId != TreeNodeUtil.NO_OFFLOAD_ID) {
                                (isLeaf ? offloadedInLeaves : offloadedInInternalNodes).increment();
                            }
                        }
                    },
                    NULL_CONTEXT);
            assertThat(offloadedInLeaves.intValue()).isGreaterThan(0);
            assertThat(offloadedInInternalNodes.intValue()).isGreaterThan(0);
            assertThat(GBPTreeConsistencyCheckerTestBase.inspect(tree).single().nodesPerLevel())
                    .hasSizeGreaterThanOrEqualTo(3);
            verify(tree, toMap(entries));
        }
    }
}
