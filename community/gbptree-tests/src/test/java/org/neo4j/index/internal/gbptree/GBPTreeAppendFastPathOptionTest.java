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
import static org.assertj.core.api.Assertions.assertThatNoException;
import static org.neo4j.index.internal.gbptree.DataTree.W_BATCHED_SINGLE_THREADED;
import static org.neo4j.index.internal.gbptree.GBPTree.NO_HEADER_READER;
import static org.neo4j.index.internal.gbptree.GBPTree.NO_MONITOR;
import static org.neo4j.index.internal.gbptree.GBPTreeTestUtil.consistencyCheckStrict;
import static org.neo4j.index.internal.gbptree.RecoveryCleanupWorkCollector.immediate;
import static org.neo4j.io.async.AsyncBlockAccessor.EMPTY_ASYNC_BLOCK_ACCESSOR;
import static org.neo4j.io.pagecache.context.CursorContext.NULL_CONTEXT;
import static org.neo4j.io.pagecache.context.FixedVersionContextSupplier.EMPTY_CONTEXT_SUPPLIER;

import java.io.IOException;
import java.nio.file.OpenOption;
import org.apache.commons.lang3.mutable.MutableLong;
import org.eclipse.collections.api.factory.Sets;
import org.eclipse.collections.api.set.ImmutableSet;
import org.junit.jupiter.api.Test;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.io.pagecache.context.CursorContextFactory;
import org.neo4j.io.pagecache.impl.muninn.StoreFile;
import org.neo4j.io.pagecache.tracing.FileFlushEvent;
import org.neo4j.io.pagecache.tracing.PageCacheTracer;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.pagecache.PageCacheExtension;
import org.neo4j.test.utils.TestDirectory;

@PageCacheExtension
class GBPTreeAppendFastPathOptionTest {
    private static final int KEYS = 20_000;
    private static final ImmutableSet<OpenOption> NO_APPEND_FAST_PATH =
            Sets.immutable.of(GBPTreeOpenOptions.NO_APPEND_FAST_PATH);

    @Inject
    private TestDirectory directory;

    @Inject
    private FileSystemAbstraction fileSystem;

    @Inject
    private PageCache pageCache;

    @Test
    void shouldOpenAnExistingTreeWithTheOption() throws IOException {
        var layout = SimpleLongLayout.longLayout().build();
        var file = new StoreFile(directory.file("existing"));
        try (var tree = tree(layout, file, Sets.immutable.empty())) {
            write(tree, 0, 100);
        }
        try (var tree = tree(layout, file, NO_APPEND_FAST_PATH)) {
            write(tree, 100, KEYS);
            assertThat(consistencyCheckStrict(tree)).isTrue();
            tree.checkpoint(FileFlushEvent.NULL, EMPTY_ASYNC_BLOCK_ACCESSOR, NULL_CONTEXT);
        }
        assertThatNoException()
                .isThrownBy(() -> MultiRootGBPTree.readHeader(
                        pageCache, file, NO_HEADER_READER, "db", NULL_CONTEXT, NO_APPEND_FAST_PATH));
    }

    private static void write(GBPTree<MutableLong, MutableLong> tree, long from, long to) throws IOException {
        try (var writer = tree.writer(W_BATCHED_SINGLE_THREADED, NULL_CONTEXT)) {
            for (long i = from; i < to; i++) {
                writer.put(new MutableLong(i), new MutableLong(i));
            }
        }
    }

    private GBPTree<MutableLong, MutableLong> tree(
            Layout<MutableLong, MutableLong> layout, StoreFile file, ImmutableSet<OpenOption> openOptions) {
        return new GBPTree<>(
                pageCache,
                fileSystem,
                file,
                layout,
                NO_MONITOR,
                NO_HEADER_READER,
                immediate(),
                false,
                openOptions,
                "db",
                "tree",
                new CursorContextFactory(PageCacheTracer.NULL, EMPTY_CONTEXT_SUPPLIER),
                PageCacheTracer.NULL);
    }
}
