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
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.neo4j.index.internal.gbptree.DataTree.W_BATCHED_SINGLE_THREADED;
import static org.neo4j.index.internal.gbptree.DataTree.W_SORTED_LOAD;
import static org.neo4j.index.internal.gbptree.DataTree.W_SPLIT_KEEP_ALL_LEFT;
import static org.neo4j.index.internal.gbptree.GBPTreeTestUtil.consistencyCheckStrict;
import static org.neo4j.io.pagecache.context.CursorContext.NULL_CONTEXT;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.stream.Collectors;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.neo4j.io.async.AsyncBlockAccessor;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.io.pagecache.tracing.DatabaseFlushEvent;
import org.neo4j.io.pagecache.tracing.FileFlushEvent;
import org.neo4j.test.OtherThreadExecutor;
import org.neo4j.test.RandomSupport;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.RandomSupportExtension;
import org.neo4j.test.extension.pagecache.PageCacheSupportExtension;
import org.neo4j.test.extension.testdirectory.EphemeralTestDirectoryExtension;
import org.neo4j.test.utils.PageCacheConfig;
import org.neo4j.test.utils.TestDirectory;

@EphemeralTestDirectoryExtension
@RandomSupportExtension
abstract class GBPTreeSortedLoadWriterTestBase<KEY, VALUE> {
    private static final int PAGE_SIZE = 1024;

    @RegisterExtension
    static PageCacheSupportExtension pageCacheExtension =
            new PageCacheSupportExtension(PageCacheConfig.config().withPageSize(PAGE_SIZE));

    @Inject
    private TestDirectory directory;

    @Inject
    private FileSystemAbstraction fileSystem;

    @Inject
    private PageCache pageCache;

    @Inject
    RandomSupport random;

    TestLayout<KEY, VALUE> layout;
    private Path file;

    abstract TestLayout<KEY, VALUE> createLayout();

    abstract KEY key(long seed);

    abstract VALUE value(long seed);

    /**
     * A number of keys which makes a tree of at least three levels.
     */
    abstract int manyKeys();

    void configure(GBPTree<KEY, VALUE> tree) {}

    @BeforeEach
    void setUp() throws IOException {
        layout = createLayout();
        file = directory.file("index");
        try (var tree = createTree()) {
            configure(tree);
        }
        fileSystem.deleteFile(file);
    }

    @Test
    void shouldLoadNothing() throws IOException {
        try (var tree = createTree()) {
            long rootBefore = tree.rootTreeNodeId(NULL_CONTEXT).orElseThrow();
            sortedLoad(tree, List.of());

            assertThat(tree.rootTreeNodeId(NULL_CONTEXT).orElseThrow()).isEqualTo(rootBefore);
            verify(tree, new TreeMap<>(layout));
            verifyRandomUpdatesAfterLoad(tree, new TreeMap<>(layout));
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 2, 3, 10, 100, 1_000})
    void shouldLoadFewKeys(int count) throws IOException {
        shouldLoad(count);
    }

    @Test
    void shouldLoadManyKeysIntoSeveralLevels() throws IOException {
        TreeMap<KEY, VALUE> expected = shouldLoad(manyKeys());
        try (var tree = createTree()) {
            assertThat(GBPTreeConsistencyCheckerTestBase.inspect(tree).single().nodesPerLevel())
                    .hasSizeGreaterThanOrEqualTo(3);
            verify(tree, expected);
        }
    }

    @Test
    void shouldFillOneLeafExactlyAndThenSplit() throws IOException {
        List<Entry<KEY, VALUE>> entries = randomSortedEntries(manyKeys(), false);
        int leafCapacity;
        try (var tree = createTree()) {
            write(tree, entries, W_BATCHED_SINGLE_THREADED | W_SPLIT_KEEP_ALL_LEFT, ValueMergers.overwrite());
            var inspection = GBPTreeConsistencyCheckerTestBase.inspect(tree).single();
            leafCapacity = inspection.keyCounts().get(inspection.leafNodes().get(0));
        }
        fileSystem.deleteFile(file);

        try (var tree = createTree()) {
            sortedLoad(tree, entries.subList(0, leafCapacity));
            var inspection = GBPTreeConsistencyCheckerTestBase.inspect(tree).single();
            assertThat(inspection.nodesPerLevel()).hasSize(1);
            assertThat(inspection.keyCounts().get(inspection.rootNode())).isEqualTo(leafCapacity);
            verify(tree, toMap(entries.subList(0, leafCapacity)));
        }
        fileSystem.deleteFile(file);

        try (var tree = createTree()) {
            sortedLoad(tree, entries.subList(0, leafCapacity + 1));
            var inspection = GBPTreeConsistencyCheckerTestBase.inspect(tree).single();
            assertThat(inspection.nodesPerLevel()).hasSize(2);
            assertThat(inspection.leafNodes().collect(inspection.keyCounts()::get))
                    .containsExactly(leafCapacity, 1);
            verify(tree, toMap(entries.subList(0, leafCapacity + 1)));
        }
    }

    @Test
    void shouldBuildSameLeavesAsWriterKeepingAllLeft() throws IOException {
        List<Entry<KEY, VALUE>> entries = randomSortedEntries(manyKeys(), false);
        List<List<Integer>> expectedKeyCounts;
        try (var tree = createTree()) {
            write(tree, entries, W_BATCHED_SINGLE_THREADED | W_SPLIT_KEEP_ALL_LEFT, ValueMergers.overwrite());
            expectedKeyCounts = keyCountsPerLevel(tree);
        }
        fileSystem.deleteFile(file);

        try (var tree = createTree()) {
            sortedLoad(tree, entries);
            List<List<Integer>> keyCounts = keyCountsPerLevel(tree);
            assertThat(keyCounts.getLast()).isEqualTo(expectedKeyCounts.getLast());
            assertThat(keyCounts).hasSameSizeAs(expectedKeyCounts);
        }
    }

    @Test
    void shouldSurviveCheckpointAndReopen() throws IOException {
        List<Entry<KEY, VALUE>> entries = randomSortedEntries(manyKeys(), false);
        TreeMap<KEY, VALUE> expected = toMap(entries);
        try (var tree = createTree()) {
            sortedLoad(tree, entries);
            tree.checkpoint(FileFlushEvent.NULL, AsyncBlockAccessor.EMPTY_ASYNC_BLOCK_ACCESSOR, NULL_CONTEXT);
            verify(tree, expected);
        }
        try (var tree = createTree()) {
            verify(tree, expected);
            verifyRandomUpdatesAfterLoad(tree, expected);
            tree.checkpoint(FileFlushEvent.NULL, AsyncBlockAccessor.EMPTY_ASYNC_BLOCK_ACCESSOR, NULL_CONTEXT);
        }
        try (var tree = createTree()) {
            verify(tree, expected);
        }
    }

    @Test
    void shouldAcceptRandomUpdatesAfterLoad() throws IOException {
        List<Entry<KEY, VALUE>> entries = randomSortedEntries(random.nextInt(manyKeys()), false);
        TreeMap<KEY, VALUE> expected = toMap(entries);
        try (var tree = createTree()) {
            sortedLoad(tree, entries);
            verify(tree, expected);
            verifyRandomUpdatesAfterLoad(tree, expected);
        }
    }

    @Test
    void shouldRecoverToEmptyTreeOnCrashBeforeCheckpoint() throws IOException {
        List<Entry<KEY, VALUE>> entries = randomSortedEntries(manyKeys(), false);
        try (var tree = createTree()) {
            tree.checkpoint(FileFlushEvent.NULL, AsyncBlockAccessor.EMPTY_ASYNC_BLOCK_ACCESSOR, NULL_CONTEXT);
            sortedLoad(tree, entries);
            verify(tree, toMap(entries));
            pageCache.flushAndForce(DatabaseFlushEvent.NULL);
            // No checkpoint
        }

        try (var tree = createTree()) {
            verify(tree, new TreeMap<>(layout));
            List<Entry<KEY, VALUE>> otherEntries = randomSortedEntries(manyKeys(), false);
            sortedLoad(tree, otherEntries);
            verify(tree, toMap(otherEntries));
            tree.checkpoint(FileFlushEvent.NULL, AsyncBlockAccessor.EMPTY_ASYNC_BLOCK_ACCESSOR, NULL_CONTEXT);
        }
    }

    @Test
    void shouldMergeEqualKeysLikeTheNormalWriter() throws IOException {
        List<Entry<KEY, VALUE>> entries = randomSortedEntries(manyKeys(), true);
        List<String> expectedEvents = new ArrayList<>();
        TreeMap<KEY, VALUE> expected;
        try (var tree = createTree()) {
            write(tree, entries, W_BATCHED_SINGLE_THREADED | W_SPLIT_KEEP_ALL_LEFT, recordingMerger(expectedEvents));
            expected = contents(tree);
        }
        fileSystem.deleteFile(file);

        List<String> events = new ArrayList<>();
        try (var tree = createTree()) {
            write(tree, entries, W_BATCHED_SINGLE_THREADED | W_SORTED_LOAD, recordingMerger(events));
            verify(tree, expected);
        }
        assertThat(events).isEqualTo(expectedEvents);
        assertThat(events).anyMatch(event -> event.startsWith("merge"));
    }

    @RepeatedTest(10)
    void shouldHaveSameContentsAsNormalWriterForRandomInput() throws IOException {
        List<Entry<KEY, VALUE>> entries = randomSortedEntries(random.nextInt(manyKeys()), random.nextBoolean());
        TreeMap<KEY, VALUE> expected;
        try (var tree = createTree()) {
            write(tree, entries, W_BATCHED_SINGLE_THREADED | W_SPLIT_KEEP_ALL_LEFT, ValueMergers.overwrite());
            expected = contents(tree);
        }
        fileSystem.deleteFile(file);
        try (var tree = createTree()) {
            write(tree, entries, W_BATCHED_SINGLE_THREADED | W_SORTED_LOAD, ValueMergers.overwrite());
            verify(tree, expected);
        }
    }

    @Test
    void shouldThrowOnUnsortedInputAndKeepWhatWasLoadedBefore() throws IOException {
        List<Entry<KEY, VALUE>> entries = randomSortedEntries(1_000, false);
        int failAt = random.nextInt(2, entries.size());
        try (var tree = createTree()) {
            try (var writer = tree.writer(W_BATCHED_SINGLE_THREADED | W_SORTED_LOAD, NULL_CONTEXT)) {
                for (int i = 0; i < failAt; i++) {
                    writer.put(entries.get(i).key, entries.get(i).value);
                }
                Entry<KEY, VALUE> earlier = entries.get(random.nextInt(failAt - 1));
                assertThatThrownBy(() -> writer.put(earlier.key, earlier.value))
                        .isInstanceOf(IllegalArgumentException.class);
            }
            verify(tree, toMap(entries.subList(0, failAt)));
        }
    }

    @Test
    void shouldThrowOnNonEmptyTree() throws IOException {
        try (var tree = createTree()) {
            try (var writer = tree.writer(W_BATCHED_SINGLE_THREADED, NULL_CONTEXT)) {
                writer.put(key(1), value(1));
            }
            assertThatThrownBy(() -> tree.writer(W_BATCHED_SINGLE_THREADED | W_SORTED_LOAD, NULL_CONTEXT))
                    .isInstanceOf(IllegalStateException.class);
            // the locks are released
            try (var writer = tree.writer(W_BATCHED_SINGLE_THREADED, NULL_CONTEXT)) {
                writer.put(key(2), value(2));
            }
            TreeMap<KEY, VALUE> expected = new TreeMap<>(layout);
            expected.put(key(1), value(1));
            expected.put(key(2), value(2));
            verify(tree, expected);
        }
    }

    @Test
    void shouldRequireBatchedSingleThreaded() throws IOException {
        try (var tree = createTree()) {
            assertThatThrownBy(() -> tree.writer(W_SORTED_LOAD, NULL_CONTEXT))
                    .isInstanceOf(IllegalArgumentException.class);
            try (var writer = tree.writer(W_BATCHED_SINGLE_THREADED, NULL_CONTEXT)) {
                writer.put(key(1), value(1));
            }
        }
    }

    @Test
    void shouldBeTheOnlyWriter() throws Exception {
        try (var tree = createTree();
                var t2 = new OtherThreadExecutor("T2")) {
            try (var writer = tree.writer(W_BATCHED_SINGLE_THREADED | W_SORTED_LOAD, NULL_CONTEXT)) {
                writer.put(key(1), value(1));
                assertThatThrownBy(() -> t2.execute(() -> tree.writer(NULL_CONTEXT)))
                        .hasCauseInstanceOf(IllegalStateException.class);
                assertThatThrownBy(() -> t2.execute(() -> tree.writer(W_BATCHED_SINGLE_THREADED, NULL_CONTEXT)))
                        .hasCauseInstanceOf(IllegalStateException.class);
            }
            t2.execute(() -> {
                try (var writer = tree.writer(NULL_CONTEXT)) {
                    writer.put(key(2), value(2));
                }
                return null;
            });
        }
    }

    @Test
    void shouldNotSupportRemovals() throws IOException {
        try (var tree = createTree();
                var writer = tree.writer(W_BATCHED_SINGLE_THREADED | W_SORTED_LOAD, NULL_CONTEXT)) {
            writer.put(key(1), value(1));
            assertThatThrownBy(() -> writer.remove(key(1))).isInstanceOf(UnsupportedOperationException.class);
            assertThatThrownBy(() -> writer.mergeIfExists(key(1), value(1), ValueMergers.overwrite()))
                    .isInstanceOf(UnsupportedOperationException.class);
            assertThatThrownBy(
                            () -> writer.merge(key(1), value(2), (k1, k2, v1, v2) -> ValueMerger.MergeResult.REMOVED))
                    .isInstanceOf(UnsupportedOperationException.class);
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 2, 7, 16})
    void shouldLoadRangesConcurrently(int numberOfRanges) throws Exception {
        List<Entry<KEY, VALUE>> entries = randomSortedEntries(manyKeys(), false);
        List<List<Entry<KEY, VALUE>>> ranges = randomRanges(entries, numberOfRanges);
        TreeMap<KEY, VALUE> expected = toMap(entries);
        try (var tree = createTree()) {
            rangeLoad(tree, ranges, ValueMergers.overwrite());
            assertThat(GBPTreeConsistencyCheckerTestBase.inspect(tree).single().nodesPerLevel())
                    .hasSizeGreaterThanOrEqualTo(3);
            verify(tree, expected);
            tree.checkpoint(FileFlushEvent.NULL, AsyncBlockAccessor.EMPTY_ASYNC_BLOCK_ACCESSOR, NULL_CONTEXT);
        }
        try (var tree = createTree()) {
            verify(tree, expected);
            verifyRandomUpdatesAfterLoad(tree, expected);
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 2, 7, 16})
    void shouldLoadRangesWithTheSameLeavesAsASingleSortedLoad(int numberOfRanges) throws Exception {
        List<Entry<KEY, VALUE>> entries = randomSortedEntries(manyKeys(), true);
        List<String> expectedEvents = new ArrayList<>();
        TreeMap<KEY, VALUE> expected;
        List<List<Integer>> expectedKeyCounts;
        try (var tree = createTree()) {
            write(tree, entries, W_BATCHED_SINGLE_THREADED | W_SORTED_LOAD, recordingMerger(expectedEvents));
            expected = contents(tree);
            expectedKeyCounts = keyCountsPerLevel(tree);
        }
        fileSystem.deleteFile(file);

        try (var tree = createTree()) {
            // one range only, so that the merger sees the same order of events
            rangeLoad(tree, List.of(entries), recordingMerger(new ArrayList<>()));
            assertThat(keyCountsPerLevel(tree)).isEqualTo(expectedKeyCounts);
            verify(tree, expected);
        }
        fileSystem.deleteFile(file);

        try (var tree = createTree()) {
            List<String> events = new ArrayList<>();
            rangeLoad(tree, randomRanges(entries, numberOfRanges), synchronizedRecordingMerger(events));
            verify(tree, expected);
            assertThat(events).containsExactlyInAnyOrderElementsOf(expectedEvents);
        }
    }

    @Test
    void shouldLoadRangesOfOneEntryEmptyRangesAndRangesOfOneLeafExactly() throws Exception {
        List<Entry<KEY, VALUE>> entries = randomSortedEntries(manyKeys(), false);
        int leafCapacity = leafCapacity(entries);
        int[][] patterns = {
            {1, -1},
            {0, 1, -1},
            {leafCapacity, -1},
            {0, 0, leafCapacity, 0, leafCapacity, 1, -1, 0},
            {1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1},
            {1, 0, 1, 0, 1, 0, 1, 0, 1, 0, 1, 0, 1, 0, 1, 0},
            {leafCapacity, leafCapacity, leafCapacity, leafCapacity, leafCapacity, leafCapacity, leafCapacity},
            {leafCapacity + 1, 1, leafCapacity - 1, 1, 2, leafCapacity, -1},
            {-1, 1},
            {-1, leafCapacity},
            {-1, 0, 0, 0, 0, 0, 0},
            {0, 0, 0, 0, 0, 0, 0},
            {1},
            {0},
        };
        for (int[] pattern : patterns) {
            List<List<Entry<KEY, VALUE>>> ranges = ranges(entries, pattern);
            List<Entry<KEY, VALUE>> loaded =
                    ranges.stream().flatMap(List::stream).toList();
            try (var tree = createTree()) {
                long rootBefore = tree.rootTreeNodeId(NULL_CONTEXT).orElseThrow();
                rangeLoad(tree, ranges, ValueMergers.overwrite());
                if (loaded.isEmpty()) {
                    assertThat(tree.rootTreeNodeId(NULL_CONTEXT).orElseThrow()).isEqualTo(rootBefore);
                }
                TreeMap<KEY, VALUE> expected = toMap(loaded);
                verify(tree, expected);
                verifyRandomUpdatesAfterLoad(tree, expected);
            }
            fileSystem.deleteFile(file);
        }
    }

    @Test
    void shouldRecoverToEmptyTreeOnCrashBeforeCheckpointAfterRangeLoad() throws Exception {
        List<Entry<KEY, VALUE>> entries = randomSortedEntries(manyKeys(), false);
        TreeMap<KEY, VALUE> expected;
        try (var tree = createTree()) {
            tree.checkpoint(FileFlushEvent.NULL, AsyncBlockAccessor.EMPTY_ASYNC_BLOCK_ACCESSOR, NULL_CONTEXT);
            rangeLoad(tree, randomRanges(entries, 7), ValueMergers.overwrite());
            verify(tree, toMap(entries));
            pageCache.flushAndForce(DatabaseFlushEvent.NULL);
            // No checkpoint
        }

        try (var tree = createTree()) {
            verify(tree, new TreeMap<>(layout));
            List<Entry<KEY, VALUE>> otherEntries = randomSortedEntries(manyKeys(), false);
            rangeLoad(tree, randomRanges(otherEntries, 16), ValueMergers.overwrite());
            verify(tree, toMap(otherEntries));
            tree.checkpoint(FileFlushEvent.NULL, AsyncBlockAccessor.EMPTY_ASYNC_BLOCK_ACCESSOR, NULL_CONTEXT);
            expected = toMap(otherEntries);
        }
        try (var tree = createTree()) {
            verify(tree, expected);
        }
    }

    @Test
    void shouldPublishNothingWhenARangeFailsAndReleaseTheLocks() throws Exception {
        List<Entry<KEY, VALUE>> entries = randomSortedEntries(manyKeys(), false);
        List<List<Entry<KEY, VALUE>>> ranges = randomRanges(entries, 7);
        List<Integer> candidates = new ArrayList<>();
        for (int i = 0; i < ranges.size(); i++) {
            if (ranges.get(i).size() >= 2) {
                candidates.add(i);
            }
        }
        int failing = candidates.get(random.nextInt(candidates.size()));
        try (var tree = createTree()) {
            long rootBefore = tree.rootTreeNodeId(NULL_CONTEXT).orElseThrow();
            try (var load = tree.sortedLoad(ranges.size(), NULL_CONTEXT)) {
                writeRangesConcurrently(load, ranges, ValueMergers.overwrite(), failing);
                assertThatThrownBy(load::publish).isInstanceOf(IllegalStateException.class);
            }
            assertThat(tree.rootTreeNodeId(NULL_CONTEXT).orElseThrow()).isEqualTo(rootBefore);
            verify(tree, new TreeMap<>(layout));
            // the locks are released and the tree can still be loaded
            rangeLoad(tree, ranges, ValueMergers.overwrite());
            verify(tree, toMap(entries));
        }
    }

    @Test
    void shouldPublishNothingWhenARangeIsStillOpen() throws Exception {
        List<Entry<KEY, VALUE>> entries = randomSortedEntries(100, false);
        try (var tree = createTree()) {
            try (var load = tree.sortedLoad(2, NULL_CONTEXT)) {
                var writer = load.rangeWriter(0, NULL_CONTEXT);
                writer.put(entries.getFirst().key, entries.getFirst().value);
                assertThatThrownBy(load::publish).isInstanceOf(IllegalStateException.class);
                assertThatThrownBy(() -> load.rangeWriter(0, NULL_CONTEXT)).isInstanceOf(IllegalStateException.class);
                writer.close();
            }
            verify(tree, new TreeMap<>(layout));
            try (var writer = tree.writer(W_BATCHED_SINGLE_THREADED, NULL_CONTEXT)) {
                writer.put(entries.get(1).key, entries.get(1).value);
            }
            verify(tree, toMap(entries.subList(1, 2)));
        }
    }

    @Test
    void shouldPublishNothingWhenRangesAreNotInKeyOrder() throws Exception {
        List<Entry<KEY, VALUE>> entries = randomSortedEntries(manyKeys(), false);
        int split = random.nextInt(1, entries.size() - 1);
        List<List<Entry<KEY, VALUE>>> reversed =
                List.of(entries.subList(split, entries.size()), entries.subList(0, split));
        // a range ending with the key which the next one starts with
        List<List<Entry<KEY, VALUE>>> overlapping =
                List.of(entries.subList(0, split + 1), entries.subList(split, entries.size()));
        for (var ranges : List.of(reversed, overlapping)) {
            try (var tree = createTree()) {
                try (var load = tree.sortedLoad(ranges.size(), NULL_CONTEXT)) {
                    writeRangesConcurrently(load, ranges, ValueMergers.overwrite(), -1);
                    assertThatThrownBy(load::publish).isInstanceOf(IllegalArgumentException.class);
                }
                verify(tree, new TreeMap<>(layout));
            }
            fileSystem.deleteFile(file);
        }
    }

    @Test
    void shouldNotStartRangeLoadOnNonEmptyTree() throws IOException {
        try (var tree = createTree()) {
            try (var writer = tree.writer(W_BATCHED_SINGLE_THREADED, NULL_CONTEXT)) {
                writer.put(key(1), value(1));
            }
            assertThatThrownBy(() -> tree.sortedLoad(4, NULL_CONTEXT)).isInstanceOf(IllegalStateException.class);
            try (var writer = tree.writer(W_BATCHED_SINGLE_THREADED, NULL_CONTEXT)) {
                writer.put(key(2), value(2));
            }
            TreeMap<KEY, VALUE> expected = new TreeMap<>(layout);
            expected.put(key(1), value(1));
            expected.put(key(2), value(2));
            verify(tree, expected);
        }
    }

    @Test
    void shouldBeTheOnlyWriterDuringRangeLoad() throws Exception {
        try (var tree = createTree();
                var t2 = new OtherThreadExecutor("T2")) {
            try (var load = tree.sortedLoad(2, NULL_CONTEXT)) {
                assertThatThrownBy(() -> t2.execute(() -> tree.writer(NULL_CONTEXT)))
                        .hasCauseInstanceOf(IllegalStateException.class);
                assertThatThrownBy(() -> t2.execute(() -> tree.sortedLoad(2, NULL_CONTEXT)))
                        .hasCauseInstanceOf(IllegalStateException.class);
                try (var writer = t2.execute(() -> load.rangeWriter(1, NULL_CONTEXT))) {
                    writer.put(key(1), value(1));
                }
                load.publish();
            }
            t2.execute(() -> {
                try (var writer = tree.writer(NULL_CONTEXT)) {
                    writer.put(key(2), value(2));
                }
                return null;
            });
            TreeMap<KEY, VALUE> expected = new TreeMap<>(layout);
            expected.put(key(1), value(1));
            expected.put(key(2), value(2));
            verify(tree, expected);
        }
    }

    private int leafCapacity(List<Entry<KEY, VALUE>> entries) throws IOException {
        try (var tree = createTree()) {
            write(tree, entries, W_BATCHED_SINGLE_THREADED | W_SPLIT_KEEP_ALL_LEFT, ValueMergers.overwrite());
            var inspection = GBPTreeConsistencyCheckerTestBase.inspect(tree).single();
            return inspection.keyCounts().get(inspection.leafNodes().get(0));
        } finally {
            fileSystem.deleteFile(file);
        }
    }

    /**
     * @param sizes the number of entries in each range, taken from the start of the entries, where -1 is the rest of them.
     */
    private List<List<Entry<KEY, VALUE>>> ranges(List<Entry<KEY, VALUE>> entries, int[] sizes) {
        int rest = entries.size();
        for (int size : sizes) {
            rest -= Math.max(size, 0);
        }
        List<List<Entry<KEY, VALUE>>> ranges = new ArrayList<>();
        int from = 0;
        for (int size : sizes) {
            int to = from + (size < 0 ? rest : size);
            ranges.add(entries.subList(from, to));
            from = to;
        }
        return ranges;
    }

    /**
     * Splits the entries into contiguous ranges at random places, never between equal keys, where ranges can be empty.
     */
    private List<List<Entry<KEY, VALUE>>> randomRanges(List<Entry<KEY, VALUE>> entries, int numberOfRanges) {
        List<Integer> cuts = new ArrayList<>();
        for (int i = 0; i < numberOfRanges - 1; i++) {
            int cut = random.nextInt(entries.size() + 1);
            while (cut > 0
                    && cut < entries.size()
                    && layout.compare(entries.get(cut - 1).key, entries.get(cut).key) == 0) {
                cut++;
            }
            cuts.add(cut);
        }
        if (numberOfRanges > 2 && random.nextBoolean()) {
            // make one range empty
            cuts.add(cuts.getFirst());
            cuts.removeFirst();
        }
        cuts.sort(Integer::compare);
        List<List<Entry<KEY, VALUE>>> ranges = new ArrayList<>();
        int from = 0;
        for (int cut : cuts) {
            ranges.add(entries.subList(from, cut));
            from = cut;
        }
        ranges.add(entries.subList(from, entries.size()));
        return ranges;
    }

    private void rangeLoad(
            GBPTree<KEY, VALUE> tree, List<List<Entry<KEY, VALUE>>> ranges, ValueMerger<KEY, VALUE> merger)
            throws Exception {
        try (var load = tree.sortedLoad(ranges.size(), NULL_CONTEXT)) {
            writeRangesConcurrently(load, ranges, merger, -1);
            load.publish();
        }
    }

    /**
     * Writes every range from a thread of its own, where the range {@code failing} gets an entry out of order half-way.
     */
    private void writeRangesConcurrently(
            SortedLoad<KEY, VALUE> load,
            List<List<Entry<KEY, VALUE>>> ranges,
            ValueMerger<KEY, VALUE> merger,
            int failing)
            throws Exception {
        try (ExecutorService executor = Executors.newFixedThreadPool(ranges.size())) {
            List<Future<?>> futures = new ArrayList<>();
            List<Integer> order = new ArrayList<>();
            for (int i = 0; i < ranges.size(); i++) {
                order.add(i);
            }
            Collections.shuffle(order, random.random());
            for (int range : order) {
                List<Entry<KEY, VALUE>> entries = ranges.get(range);
                futures.add(executor.submit(() -> {
                    try (var writer = load.rangeWriter(range, NULL_CONTEXT)) {
                        for (int i = 0; i < entries.size(); i++) {
                            if (range == failing && i == entries.size() / 2 && i > 0) {
                                Entry<KEY, VALUE> earlier = entries.getFirst();
                                assertThatThrownBy(() -> writer.merge(earlier.key, earlier.value, merger))
                                        .isInstanceOf(IllegalArgumentException.class);
                                assertThatThrownBy(() -> writer.merge(earlier.key, earlier.value, merger))
                                        .isInstanceOf(IllegalStateException.class);
                                return null;
                            }
                            writer.merge(entries.get(i).key, entries.get(i).value, merger);
                        }
                    }
                    return null;
                }));
            }
            for (Future<?> future : futures) {
                future.get();
            }
        }
    }

    private ValueMerger<KEY, VALUE> synchronizedRecordingMerger(List<String> events) {
        return recordingMerger(Collections.synchronizedList(events));
    }

    private TreeMap<KEY, VALUE> shouldLoad(int count) throws IOException {
        List<Entry<KEY, VALUE>> entries = randomSortedEntries(count, false);
        TreeMap<KEY, VALUE> expected = toMap(entries);
        try (var tree = createTree()) {
            sortedLoad(tree, entries);
            verify(tree, expected);
            tree.checkpoint(FileFlushEvent.NULL, AsyncBlockAccessor.EMPTY_ASYNC_BLOCK_ACCESSOR, NULL_CONTEXT);
        }
        return expected;
    }

    GBPTree<KEY, VALUE> createTree() {
        return new GBPTreeBuilder<>(pageCache, fileSystem, file, layout)
                .withAppendFastPath(appendFastPath())
                .build();
    }

    boolean appendFastPath() {
        return true;
    }

    private void sortedLoad(GBPTree<KEY, VALUE> tree, List<Entry<KEY, VALUE>> entries) throws IOException {
        write(tree, entries, W_BATCHED_SINGLE_THREADED | W_SORTED_LOAD, ValueMergers.overwrite());
    }

    private static <KEY, VALUE> void write(
            GBPTree<KEY, VALUE> tree, List<Entry<KEY, VALUE>> entries, int flags, ValueMerger<KEY, VALUE> merger)
            throws IOException {
        try (var writer = tree.writer(flags, NULL_CONTEXT)) {
            for (Entry<KEY, VALUE> entry : entries) {
                writer.merge(entry.key, entry.value, merger);
            }
        }
    }

    /**
     * Keeps the value of an equal key when the new value has an even seed and replaces it otherwise, and records every
     * callback it gets.
     */
    private ValueMerger<KEY, VALUE> recordingMerger(List<String> events) {
        return new ValueMerger<>() {
            @Override
            public MergeResult merge(KEY existingKey, KEY newKey, VALUE existingValue, VALUE newValue) {
                events.add("merge " + existingKey + " " + newKey + " " + existingValue + " " + newValue);
                return layout.valueSeed(newValue) % 2 == 0 ? MergeResult.UNCHANGED : MergeResult.REPLACED;
            }

            @Override
            public void added(KEY newKey, VALUE newValue) {
                events.add("added " + newKey + " " + newValue);
            }

            @Override
            public void completed() {
                events.add("completed");
            }

            @Override
            public void reset() {
                events.add("reset");
            }
        };
    }

    List<Entry<KEY, VALUE>> randomSortedEntries(int count, boolean withEqualKeys) {
        List<Entry<KEY, VALUE>> entries = new ArrayList<>(count);
        TreeSet<KEY> seeds = new TreeSet<>(layout);
        while (seeds.size() < count) {
            long seed = random.nextLong(0, Long.MAX_VALUE / 2);
            seeds.add(key(seed));
        }
        for (KEY seed : seeds) {
            int occurrences = withEqualKeys && random.nextInt(4) == 0 ? random.nextInt(2, 5) : 1;
            for (int i = 0; i < occurrences; i++) {
                entries.add(new Entry<>(seed, value(random.nextLong(0, Long.MAX_VALUE / 2))));
            }
        }
        return entries;
    }

    TreeMap<KEY, VALUE> toMap(List<Entry<KEY, VALUE>> entries) {
        TreeMap<KEY, VALUE> map = new TreeMap<>(layout);
        for (Entry<KEY, VALUE> entry : entries) {
            map.put(entry.key, entry.value);
        }
        return map;
    }

    private TreeMap<KEY, VALUE> contents(GBPTree<KEY, VALUE> tree) throws IOException {
        TreeMap<KEY, VALUE> contents = new TreeMap<>(layout);
        try (var seek = tree.seek(lowest(), highest(), NULL_CONTEXT)) {
            while (seek.next()) {
                contents.put(layout.copyKey(seek.key()), copyValue(seek.value()));
            }
        }
        return contents;
    }

    private VALUE copyValue(VALUE value) {
        return value(layout.valueSeed(value));
    }

    private List<List<Integer>> keyCountsPerLevel(GBPTree<KEY, VALUE> tree) throws IOException {
        var inspection = GBPTreeConsistencyCheckerTestBase.inspect(tree).single();
        return inspection.nodesPerLevel().stream()
                .map(level -> level.collect(inspection.keyCounts()::get).castToList())
                .collect(Collectors.toList());
    }

    void verify(GBPTree<KEY, VALUE> tree, TreeMap<KEY, VALUE> expected) throws IOException {
        assertThat(consistencyCheckStrict(tree)).isTrue();
        verifyContents(tree, expected);
    }

    private void verifyContents(GBPTree<KEY, VALUE> tree, TreeMap<KEY, VALUE> expected) throws IOException {

        List<Map.Entry<KEY, VALUE>> expectedEntries = new ArrayList<>(expected.entrySet());
        assertSeek(tree, lowest(), highest(), expectedEntries);
        assertSeek(tree, highest(), lowest(), expectedEntries.reversed());

        for (Map.Entry<KEY, VALUE> entry : expectedEntries) {
            assertSeek(tree, entry.getKey(), entry.getKey(), List.of(entry));
        }
        if (expectedEntries.size() > 1) {
            int from = random.nextInt(expectedEntries.size() - 1);
            int to = random.nextInt(from + 1, expectedEntries.size());
            assertSeek(
                    tree,
                    expectedEntries.get(from).getKey(),
                    expectedEntries.get(to).getKey(),
                    expectedEntries.subList(from, to));
            assertSeek(
                    tree,
                    expectedEntries.get(to).getKey(),
                    expectedEntries.get(from).getKey(),
                    expectedEntries.subList(from + 1, to + 1).reversed());
        }
        assertThat(tree.estimateNumberOfEntriesInTree(NULL_CONTEXT)).isGreaterThanOrEqualTo(0);
    }

    private void assertSeek(GBPTree<KEY, VALUE> tree, KEY from, KEY to, List<Map.Entry<KEY, VALUE>> expected)
            throws IOException {
        try (var seek = tree.seek(from, to, NULL_CONTEXT)) {
            for (Map.Entry<KEY, VALUE> entry : expected) {
                assertThat(seek.next()).isTrue();
                assertThat(layout.compare(seek.key(), entry.getKey()))
                        .as("expected key %s, got %s", entry.getKey(), seek.key())
                        .isZero();
                assertThat(layout.compareValue(seek.value(), entry.getValue()))
                        .as("expected value %s, got %s", entry.getValue(), seek.value())
                        .isZero();
            }
            assertThat(seek.next()).isFalse();
        }
    }

    private void verifyRandomUpdatesAfterLoad(GBPTree<KEY, VALUE> tree, TreeMap<KEY, VALUE> expected)
            throws IOException {
        for (int round = 0; round < 3; round++) {
            try (var writer = tree.writer(random.nextBoolean() ? W_BATCHED_SINGLE_THREADED : 0, NULL_CONTEXT)) {
                int operations = random.nextInt(100, 2_000);
                List<KEY> existing = new ArrayList<>(expected.keySet());
                for (int i = 0; i < operations; i++) {
                    if (!existing.isEmpty() && random.nextInt(3) == 0) {
                        KEY key = existing.get(random.nextInt(existing.size()));
                        writer.remove(key);
                        expected.remove(key);
                    } else {
                        long seed = random.nextLong(0, Long.MAX_VALUE / 2);
                        VALUE value = value(random.nextLong(0, Long.MAX_VALUE / 2));
                        writer.put(key(seed), value);
                        expected.put(key(seed), value);
                    }
                }
            }
            verify(tree, expected);
        }
    }

    private KEY lowest() {
        KEY key = layout.newKey();
        layout.initializeAsLowest(key);
        return key;
    }

    private KEY highest() {
        KEY key = layout.newKey();
        layout.initializeAsHighest(key);
        return key;
    }

    record Entry<KEY, VALUE>(KEY key, VALUE value) {}
}
