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

import java.io.IOException;
import java.nio.ByteBuffer;

// Long shared prefixes and keys too large to inline, so that leaves get offloaded keys
class GBPTreeAppendFastPathLargeKeysTest extends GBPTreeAppendFastPathTestBase<RawBytes, RawBytes> {
    private int inlineCap;
    private int maxPrefix;

    @Override
    TestLayout<RawBytes, RawBytes> createLayout() {
        return new SimpleByteArrayLayout(false);
    }

    @Override
    void beforeKeyPool() throws IOException {
        try (var tree = buildTree("caps", true)) {
            // A key with a prefix of at least this many bytes is too large to inline, so it is offloaded
            inlineCap = tree.inlineKeyValueSizeCap();
            // Offloaded prefixes are below twice the inline cap, and leave room in the key-value cap for the key's
            // seed and a value, which is at most two longs
            maxPrefix = Math.min(tree.keyValueSizeCap() - 3 * Long.BYTES, 2 * inlineCap);
        }
    }

    @Override
    RawBytes key(long seed) {
        int prefix = prefixLength(seed);
        // The prefix is zeros, so that keys share long prefixes, and the seed after it keeps them distinct
        return new RawBytes(ByteBuffer.allocate(prefix + Long.BYTES)
                .position(prefix)
                .putLong(seed)
                .array());
    }

    private int prefixLength(long seed) {
        if (seed % 5 == 0) {
            // Too large to inline, so every fifth key is offloaded
            return inlineCap + (int) ((seed / 5) % (maxPrefix - inlineCap));
        }
        // Small enough to inline, and of varying length, so that split keys vary in length too
        return (int) (seed % 24);
    }

    @Override
    int keyPoolSize() {
        return 2_500;
    }
}
