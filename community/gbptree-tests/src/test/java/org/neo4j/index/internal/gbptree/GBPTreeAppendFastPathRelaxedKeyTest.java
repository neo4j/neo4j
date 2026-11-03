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
import static org.neo4j.index.internal.gbptree.DataTree.W_SPLIT_KEEP_ALL_LEFT;
import static org.neo4j.index.internal.gbptree.GBPTreeTestUtil.consistencyCheckStrict;
import static org.neo4j.io.pagecache.context.CursorContext.NULL_CONTEXT;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.io.pagecache.PageCursor;
import org.neo4j.test.RandomSupport;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.RandomSupportExtension;
import org.neo4j.test.extension.pagecache.PageCacheSupportExtension;
import org.neo4j.test.extension.testdirectory.EphemeralTestDirectoryExtension;
import org.neo4j.test.utils.PageCacheConfig;
import org.neo4j.test.utils.TestDirectory;

@EphemeralTestDirectoryExtension
@RandomSupportExtension
class GBPTreeAppendFastPathRelaxedKeyTest {
    @RegisterExtension
    static PageCacheSupportExtension pageCacheExtension =
            new PageCacheSupportExtension(PageCacheConfig.config().withPageSize(1024));

    @Inject
    private TestDirectory directory;

    @Inject
    private FileSystemAbstraction fileSystem;

    @Inject
    private PageCache pageCache;

    @Inject
    private RandomSupport random;

    @Test
    void shouldAppendAfterAKeyWhichWasGivenWithARelaxedComparison() throws IOException {
        RelaxedLayout layout = new RelaxedLayout(true);
        try (var tree = tree(layout, true)) {
            try (var writer = tree.writer(W_BATCHED_SINGLE_THREADED, NULL_CONTEXT)) {
                writer.put(new RelaxedKey(1, 1, true), new RelaxedKey(0, 0, true));
                writer.put(new RelaxedKey(5, 1, false), new RelaxedKey(0, 0, true));
                layout.keyReads = 0;
                writer.put(new RelaxedKey(5, 2, true), new RelaxedKey(0, 0, true));
                assertThat(layout.keyReads).isZero();
            }
            assertThat(contents(tree)).containsExactly("1/1", "5/1", "5/2");
        }
    }

    @Test
    void shouldSearchAfterAKeyWhichWasCopiedWithItsRelaxedComparison() throws IOException {
        RelaxedLayout layout = new RelaxedLayout(false);
        try (var tree = tree(layout, true)) {
            try (var writer = tree.writer(W_BATCHED_SINGLE_THREADED, NULL_CONTEXT)) {
                writer.put(new RelaxedKey(1, 1, true), new RelaxedKey(0, 0, true));
                writer.put(new RelaxedKey(5, 1, false), new RelaxedKey(0, 0, true));
                layout.keyReads = 0;
                writer.put(new RelaxedKey(5, 2, true), new RelaxedKey(0, 0, true));
                // the remembered key compares equal to the new one, which takes the path which searches the leaf
                assertThat(layout.keyReads).isGreaterThan(0);
            }
            assertThat(contents(tree)).containsExactly("1/1", "5/1", "5/2");
        }
    }

    @RepeatedTest(5)
    void shouldBehaveTheSameWithAndWithoutTheFastPath() throws IOException {
        List<RelaxedKey> keys = new ArrayList<>();
        long value = 0;
        long id = 0;
        for (int i = 0; i < 10_000; i++) {
            if (random.nextInt(3) == 0) {
                value++;
            }
            id += random.nextInt(0, 3);
            keys.add(new RelaxedKey(value, id, random.nextInt(4) != 0));
        }
        List<String> with = run(keys, true);
        List<String> without = run(keys, false);
        assertThat(with).containsExactlyElementsOf(without);
    }

    private List<String> run(List<RelaxedKey> keys, boolean appendFastPath) throws IOException {
        List<String> events = new ArrayList<>();
        ValueMerger<RelaxedKey, RelaxedKey> merger = new ValueMerger<>() {
            @Override
            public MergeResult merge(
                    RelaxedKey existingKey, RelaxedKey newKey, RelaxedKey existingValue, RelaxedKey newValue) {
                events.add("conflict " + existingKey + " " + newKey);
                return MergeResult.UNCHANGED;
            }

            @Override
            public void added(RelaxedKey newKey, RelaxedKey newValue) {
                events.add("added " + newKey);
            }
        };
        RelaxedLayout layout = new RelaxedLayout(true);
        try (var tree = tree(layout, appendFastPath)) {
            try (var writer = tree.writer(W_BATCHED_SINGLE_THREADED | W_SPLIT_KEEP_ALL_LEFT, NULL_CONTEXT)) {
                for (RelaxedKey key : keys) {
                    writer.merge(key, new RelaxedKey(key.id, 0, true), merger);
                }
            }
            assertThat(consistencyCheckStrict(tree)).isTrue();
            var inspection = GBPTreeConsistencyCheckerTestBase.inspect(tree).single();
            assertThat(inspection.nodesPerLevel()).hasSizeGreaterThanOrEqualTo(2);
            events.addAll(inspection.nodesPerLevel().stream()
                    .map(level -> level.collect(
                                    node -> node + ":" + inspection.keyCounts().get(node))
                            .makeString())
                    .toList());
            events.addAll(contents(tree));
        }
        return events;
    }

    private GBPTree<RelaxedKey, RelaxedKey> tree(RelaxedLayout layout, boolean appendFastPath) {
        Path file = directory.file("tree-" + random.nextInt());
        return new GBPTreeBuilder<>(pageCache, fileSystem, file, layout)
                .withAppendFastPath(appendFastPath)
                .build();
    }

    private static List<String> contents(GBPTree<RelaxedKey, RelaxedKey> tree) throws IOException {
        List<String> contents = new ArrayList<>();
        try (var seek = tree.seek(
                new RelaxedKey(Long.MIN_VALUE, Long.MIN_VALUE, true),
                new RelaxedKey(Long.MAX_VALUE, Long.MAX_VALUE, true),
                NULL_CONTEXT)) {
            while (seek.next()) {
                contents.add(seek.key().value + "/" + seek.key().id);
            }
        }
        return contents;
    }

    static class RelaxedKey {
        long value;
        long id;
        boolean compareId;

        RelaxedKey(long value, long id, boolean compareId) {
            this.value = value;
            this.id = id;
            this.compareId = compareId;
        }

        @Override
        public String toString() {
            return value + "/" + id + (compareId ? "" : "~");
        }
    }

    // Compares on the second long only when both keys say so, which is not written
    static class RelaxedLayout extends Layout.Adapter<RelaxedKey, RelaxedKey> {
        private final boolean copiesAsStored;
        long keyReads;

        RelaxedLayout(boolean copiesAsStored) {
            super(false, 5_4321, 0, 1);
            this.copiesAsStored = copiesAsStored;
        }

        @Override
        public RelaxedKey newKey() {
            return new RelaxedKey(0, 0, true);
        }

        @Override
        public RelaxedKey copyKey(RelaxedKey key, RelaxedKey into) {
            into.value = key.value;
            into.id = key.id;
            into.compareId = key.compareId;
            return into;
        }

        @Override
        public RelaxedKey copyKeyAsStored(RelaxedKey key, RelaxedKey into) {
            copyKey(key, into);
            if (copiesAsStored) {
                into.compareId = true;
            }
            return into;
        }

        @Override
        public int keySize(RelaxedKey key) {
            return 2 * Long.BYTES;
        }

        @Override
        public void writeKey(PageCursor cursor, RelaxedKey key) {
            cursor.putLong(key.value);
            cursor.putLong(key.id);
        }

        @Override
        public void readKey(PageCursor cursor, RelaxedKey into, int keySize) {
            keyReads++;
            into.value = cursor.getLong();
            into.id = cursor.getLong();
            // compareId is not written, so a key read back compares on its id, like NativeIndexKey
            into.compareId = true;
        }

        @Override
        public RelaxedKey newValue() {
            return new RelaxedKey(0, 0, true);
        }

        @Override
        public int valueSize(RelaxedKey value) {
            return Long.BYTES;
        }

        @Override
        public void writeValue(PageCursor cursor, RelaxedKey value) {
            cursor.putLong(value.value);
        }

        @Override
        public void readValue(PageCursor cursor, RelaxedKey into, int valueSize) {
            into.value = cursor.getLong();
        }

        @Override
        public void initializeAsLowest(RelaxedKey key) {
            key.value = Long.MIN_VALUE;
            key.id = Long.MIN_VALUE;
            key.compareId = true;
        }

        @Override
        public void initializeAsHighest(RelaxedKey key) {
            key.value = Long.MAX_VALUE;
            key.id = Long.MAX_VALUE;
            key.compareId = true;
        }

        @Override
        public int compare(RelaxedKey o1, RelaxedKey o2) {
            int comparison = Long.compare(o1.value, o2.value);
            if (comparison == 0 && o1.compareId && o2.compareId) {
                return Long.compare(o1.id, o2.id);
            }
            return comparison;
        }
    }
}
