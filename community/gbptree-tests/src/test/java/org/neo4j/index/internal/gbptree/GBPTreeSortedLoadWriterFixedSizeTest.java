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
import org.apache.commons.lang3.mutable.MutableLong;
import org.junit.jupiter.api.Test;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.utils.TestDirectory;

class GBPTreeSortedLoadWriterFixedSizeTest extends GBPTreeSortedLoadWriterTestBase<MutableLong, MutableLong> {
    @Inject
    private TestDirectory testDirectory;

    @Inject
    private FileSystemAbstraction fs;

    @Inject
    private PageCache cache;

    @Override
    TestLayout<MutableLong, MutableLong> createLayout() {
        return SimpleLongLayout.longLayout().withFixedSize(true).build();
    }

    @Override
    MutableLong key(long seed) {
        return layout.key(seed);
    }

    @Override
    MutableLong value(long seed) {
        return layout.value(seed);
    }

    @Override
    int manyKeys() {
        return 10_000;
    }

    @Test
    void shouldLoadOneDataTreeOfAMultiRootTree() throws IOException {
        var rootLayout = new SimpleByteArrayLayout();
        try (var tree =
                new GBPTreeBuilder<>(cache, fs, testDirectory.file("multi"), layout, rootLayout).buildMultiRoot()) {
            var rootKey = rootLayout.key(1);
            tree.create(rootKey, NULL_CONTEXT);
            try (var writer = tree.access(rootKey).writer(W_BATCHED_SINGLE_THREADED | W_SORTED_LOAD, NULL_CONTEXT)) {
                for (long i = 0; i < manyKeys(); i++) {
                    writer.put(key(i), value(i));
                }
            }
            try (var seek = tree.access(rootKey).seek(key(0), key(manyKeys()), NULL_CONTEXT)) {
                for (long i = 0; i < manyKeys(); i++) {
                    assertThat(seek.next()).isTrue();
                    assertThat(seek.key()).isEqualTo(key(i));
                }
                assertThat(seek.next()).isFalse();
            }
            tree.access(rootKey).writer(W_BATCHED_SINGLE_THREADED, NULL_CONTEXT).close();
            assertThat(GBPTreeTestUtil.consistencyCheckStrict(tree)).isTrue();
        }
    }
}
