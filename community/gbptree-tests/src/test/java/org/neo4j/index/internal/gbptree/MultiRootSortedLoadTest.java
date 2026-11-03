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
import static org.neo4j.index.internal.gbptree.GBPTree.NO_HEADER_READER;
import static org.neo4j.index.internal.gbptree.GBPTree.NO_MONITOR;
import static org.neo4j.index.internal.gbptree.GBPTreeTestUtil.consistencyCheckStrict;
import static org.neo4j.index.internal.gbptree.RecoveryCleanupWorkCollector.immediate;
import static org.neo4j.index.internal.gbptree.RootLayerConfiguration.multipleRoots;
import static org.neo4j.io.async.AsyncBlockAccessor.EMPTY_ASYNC_BLOCK_ACCESSOR;
import static org.neo4j.io.pagecache.context.CursorContext.NULL_CONTEXT;
import static org.neo4j.io.pagecache.context.FixedVersionContextSupplier.EMPTY_CONTEXT_SUPPLIER;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.commons.lang3.mutable.MutableBoolean;
import org.apache.commons.lang3.mutable.MutableInt;
import org.apache.commons.lang3.mutable.MutableLong;
import org.eclipse.collections.api.factory.Sets;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.neo4j.common.EmptyDependencyResolver;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.io.pagecache.context.CursorContextFactory;
import org.neo4j.io.pagecache.impl.muninn.StoreFile;
import org.neo4j.io.pagecache.tracing.DatabaseFlushEvent;
import org.neo4j.io.pagecache.tracing.FileFlushEvent;
import org.neo4j.io.pagecache.tracing.PageCacheTracer;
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
class MultiRootSortedLoadTest {
    private static final int PAGE_SIZE = 1024;
    private static final int MANY_KEYS = 5_000;
    private static final long ROOT_CACHE_SIZE = 1 << 20;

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
    private RandomSupport random;

    private final SimpleLongLayout rootLayout = SimpleLongLayout.longLayout().build();
    private CountingLayout<MutableLong, MutableLong> layout;
    private Path file;

    @BeforeEach
    void setUp() {
        layout = new CountingLayout<>(
                SimpleLongLayout.longLayout().withFixedSize(false).build());
        file = directory.file("tree");
    }

    @Test
    void shouldLoadOneRootAndLeaveTheOthers() throws IOException {
        try (var tree = openTree()) {
            create(tree, 1, 2, 3);
            var other = randomEntries(500);
            write(tree, 1, other, 0);
            var loaded = randomEntries(MANY_KEYS);
            sortedLoad(tree, 2, loaded, W_BATCHED_SINGLE_THREADED);

            verify(tree, Map.of(1L, other, 2L, loaded, 3L, new TreeMap<>()));
        }
    }

    @Test
    void shouldBuildMoreThanOneInternalLevel() throws IOException {
        try (var tree = openTree()) {
            create(tree, 1);
            var loaded = randomEntries(MANY_KEYS);
            sortedLoad(tree, 1, loaded);

            verify(tree, Map.of(1L, loaded));
            assertThat(depth(tree, 1)).isGreaterThanOrEqualTo(3);
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1, 2, 3, MANY_KEYS})
    void shouldBuildInARootCreatedSinceTheLastCheckpoint(int count) throws IOException {
        try (var tree = openTree()) {
            create(tree, 7);
            long rootIdBefore =
                    tree.access(rootKey(7)).rootTreeNodeId(NULL_CONTEXT).orElseThrow();
            var loaded = randomEntries(count);
            sortedLoad(tree, 7, loaded);
            verify(tree, Map.of(7L, loaded));
            long rootIdAfter =
                    tree.access(rootKey(7)).rootTreeNodeId(NULL_CONTEXT).orElseThrow();
            if (count < MANY_KEYS) {
                // one leaf, which is the root
                assertThat(rootIdAfter).isEqualTo(rootIdBefore);
                assertThat(freePages(tree)).doesNotContain(rootIdBefore);
            } else {
                assertThat(rootIdAfter).isNotEqualTo(rootIdBefore);
                // the root was built in place as the first leaf
                assertThat(leftmostLeaf(tree, 7)).isEqualTo(rootIdBefore);
            }
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1, 2, 3, MANY_KEYS})
    void shouldBuildInNewNodesAndFreeTheRootWhenItIsStable(int count) throws IOException {
        try (var tree = openTree()) {
            create(tree, 7);
            tree.checkpoint(FileFlushEvent.NULL, EMPTY_ASYNC_BLOCK_ACCESSOR, NULL_CONTEXT);
            long rootIdBefore =
                    tree.access(rootKey(7)).rootTreeNodeId(NULL_CONTEXT).orElseThrow();
            var loaded = randomEntries(count);
            sortedLoad(tree, 7, loaded);
            verify(tree, Map.of(7L, loaded));
            long rootIdAfter =
                    tree.access(rootKey(7)).rootTreeNodeId(NULL_CONTEXT).orElseThrow();
            if (count == 0) {
                assertThat(rootIdAfter).isEqualTo(rootIdBefore);
            } else {
                assertThat(rootIdAfter).isNotEqualTo(rootIdBefore);
                assertThat(freePages(tree)).contains(rootIdBefore);
            }
            tree.checkpoint(FileFlushEvent.NULL, EMPTY_ASYNC_BLOCK_ACCESSOR, NULL_CONTEXT);
        }
        try (var tree = openTree()) {
            assertThat(consistencyCheckStrict(tree)).isTrue();
        }
    }

    @RepeatedTest(3)
    void shouldLoadRootsConcurrentlyWithOrdinaryWritersOfOtherRoots() throws Exception {
        int numberOfRoots = 200;
        Map<Long, TreeMap<MutableLong, MutableLong>> expected = new ConcurrentHashMap<>();
        List<Long> roots = new ArrayList<>();
        for (long root = 0; root < numberOfRoots; root++) {
            roots.add(root);
        }
        Collections.shuffle(roots, random.random());
        long seed = random.seed();
        try (var tree = openTree()) {
            create(tree, 1_000_000);
            var sharedExpected = new TreeMap<MutableLong, MutableLong>(layout);
            expected.put(1_000_000L, sharedExpected);
            AtomicInteger next = new AtomicInteger();
            int threads = 8;
            try (ExecutorService executor = Executors.newFixedThreadPool(threads)) {
                List<Future<?>> futures = new ArrayList<>();
                for (int t = 0; t < threads; t++) {
                    int thread = t;
                    futures.add(executor.submit(() -> {
                        var threadRandom = new Random(seed + thread);
                        int i;
                        while ((i = next.getAndIncrement()) < roots.size()) {
                            long root = roots.get(i);
                            tree.create(rootKey(root), NULL_CONTEXT);
                            var entries = randomEntries(threadRandom, threadRandom.nextInt(3_000));
                            if (root % 3 != 0) {
                                sortedLoad(tree, root, entries);
                            } else {
                                write(tree, root, entries, threadRandom.nextBoolean() ? 0 : W_SPLIT_KEEP_ALL_LEFT);
                            }
                            expected.put(root, entries);
                            if (thread == 0) {
                                // one thread also keeps writing to a root which exists during all the loads
                                var more = randomEntries(threadRandom, 50);
                                write(tree, 1_000_000, more, 0);
                                sharedExpected.putAll(more);
                            }
                        }
                        return null;
                    }));
                }
                for (Future<?> future : futures) {
                    future.get();
                }
            }
            verify(tree, expected);
            tree.checkpoint(FileFlushEvent.NULL, EMPTY_ASYNC_BLOCK_ACCESSOR, NULL_CONTEXT);
        }
        try (var tree = openTree()) {
            verify(tree, expected);
        }
    }

    @Test
    void shouldSeeTheLoadedRootThroughTheRootMappingCache() throws IOException {
        var rootCache = new SharedMultiRootLfuCache(ROOT_CACHE_SIZE);
        try (var tree = openTree(rootCache)) {
            create(tree, 5);
            DataTree<MutableLong, MutableLong> accessBefore = tree.access(rootKey(5));
            assertThat(contents(accessBefore)).isEmpty();
            long rootIdBefore = accessBefore.rootTreeNodeId(NULL_CONTEXT).orElseThrow();

            var loaded = randomEntries(MANY_KEYS);
            sortedLoad(tree, 5, loaded);

            assertThat(contents(accessBefore)).isEqualTo(loaded);
            assertThat(contents(tree.access(rootKey(5)))).isEqualTo(loaded);
            assertThat(accessBefore.rootTreeNodeId(NULL_CONTEXT).orElseThrow()).isNotEqualTo(rootIdBefore);

            tree.clearCache();
            assertThat(rootCache.estimatedSize()).isZero();
            assertThat(contents(tree.access(rootKey(5)))).isEqualTo(loaded);
            assertThat(contents(accessBefore)).isEqualTo(loaded);

            // And an ordinary writer continues from the loaded tree
            var more = randomEntries(1_000);
            write(tree, 5, more, 0);
            loaded.putAll(more);
            assertThat(contents(tree.access(rootKey(5)))).isEqualTo(loaded);
            assertThat(consistencyCheckStrict(tree)).isTrue();
        }
    }

    @Test
    void shouldSurviveCheckpointAndReopen() throws IOException {
        var loaded = randomEntries(MANY_KEYS);
        var other = randomEntries(MANY_KEYS);
        try (var tree = openTree()) {
            create(tree, 1, 2);
            sortedLoad(tree, 1, loaded);
            write(tree, 2, other, 0);
            tree.checkpoint(FileFlushEvent.NULL, EMPTY_ASYNC_BLOCK_ACCESSOR, NULL_CONTEXT);
        }
        try (var tree = openTree()) {
            verify(tree, Map.of(1L, loaded, 2L, other));
            var more = randomEntries(2_000);
            write(tree, 1, more, W_BATCHED_SINGLE_THREADED);
            loaded.putAll(more);
            verify(tree, Map.of(1L, loaded, 2L, other));
            tree.checkpoint(FileFlushEvent.NULL, EMPTY_ASYNC_BLOCK_ACCESSOR, NULL_CONTEXT);
        }
        try (var tree = openTree()) {
            verify(tree, Map.of(1L, loaded, 2L, other));
        }
    }

    @Test
    void shouldRevertRootsCreatedAndLoadedSinceTheLastCheckpointOnCrash() throws IOException {
        var before = randomEntries(1_000);
        try (var tree = openTree()) {
            create(tree, 3);
            write(tree, 3, before, 0);
            tree.checkpoint(FileFlushEvent.NULL, EMPTY_ASYNC_BLOCK_ACCESSOR, NULL_CONTEXT);
            create(tree, 1, 2);
            sortedLoad(tree, 1, randomEntries(MANY_KEYS));
            sortedLoad(tree, 2, randomEntries(5));
            pageCache.flushAndForce(DatabaseFlushEvent.NULL);
        }
        try (var tree = openTree()) {
            verify(tree, Map.of(3L, before));
            create(tree, 1);
            var loaded = randomEntries(MANY_KEYS);
            sortedLoad(tree, 1, loaded);
            verify(tree, Map.of(1L, loaded, 3L, before));
            tree.checkpoint(FileFlushEvent.NULL, EMPTY_ASYNC_BLOCK_ACCESSOR, NULL_CONTEXT);
        }
    }

    @Test
    void shouldRevertToEmptyRootsOnCrashBeforeCheckpoint() throws IOException {
        var before = randomEntries(1_000);
        try (var tree = openTree()) {
            create(tree, 1, 2, 3);
            write(tree, 3, before, 0);
            tree.checkpoint(FileFlushEvent.NULL, EMPTY_ASYNC_BLOCK_ACCESSOR, NULL_CONTEXT);
            sortedLoad(tree, 1, randomEntries(MANY_KEYS));
            sortedLoad(tree, 2, randomEntries(MANY_KEYS), W_BATCHED_SINGLE_THREADED);
            pageCache.flushAndForce(DatabaseFlushEvent.NULL);
        }
        try (var tree = openTree()) {
            verify(tree, Map.of(1L, new TreeMap<>(), 2L, new TreeMap<>(), 3L, before));
            var loaded = randomEntries(MANY_KEYS);
            sortedLoad(tree, 1, loaded);
            verify(tree, Map.of(1L, loaded, 2L, new TreeMap<>(), 3L, before));
            tree.checkpoint(FileFlushEvent.NULL, EMPTY_ASYNC_BLOCK_ACCESSOR, NULL_CONTEXT);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void shouldPublishNothingWhenTheLoadFailsAndReleaseTheRoot(boolean stableRoot) throws Exception {
        var entries = randomEntries(MANY_KEYS);
        var poisoned = new ArrayList<>(entries.keySet()).get(random.nextInt(1, MANY_KEYS));
        try (var tree = openTree()) {
            create(tree, 1, 2);
            if (stableRoot) {
                tree.checkpoint(FileFlushEvent.NULL, EMPTY_ASYNC_BLOCK_ACCESSOR, NULL_CONTEXT);
            }
            long rootIdBefore =
                    tree.access(rootKey(1)).rootTreeNodeId(NULL_CONTEXT).orElseThrow();
            layout.poisonKeySeed(poisoned.longValue());
            try (var writer = tree.access(rootKey(1)).writer(W_SORTED_LOAD, NULL_CONTEXT)) {
                assertThatThrownBy(() -> {
                            for (var entry : entries.entrySet()) {
                                writer.put(entry.getKey(), entry.getValue());
                            }
                        })
                        .isInstanceOf(IllegalStateException.class)
                        .hasMessageContaining("Poisoned");
            }
            assertThat(tree.access(rootKey(1)).rootTreeNodeId(NULL_CONTEXT).orElseThrow())
                    .isEqualTo(rootIdBefore);
            assertThat(contents(tree.access(rootKey(1)))).isEmpty();

            // The root is free to write, from another thread too, and so is the tree
            var other = randomEntries(500);
            try (var t2 = new OtherThreadExecutor("other")) {
                t2.execute(() -> {
                    write(tree, 2, other, W_BATCHED_SINGLE_THREADED);
                    return null;
                });
            }
            var loaded = randomEntries(MANY_KEYS);
            sortedLoad(tree, 1, loaded);
            assertThat(contents(tree.access(rootKey(1)))).isEqualTo(loaded);
            assertThat(contents(tree.access(rootKey(2)))).isEqualTo(other);
            assertThat(consistencyCheckStrict(tree)).isTrue();
        }
    }

    @Test
    void shouldNotLoadARootWhichHasEntries() throws Exception {
        try (var tree = openTree()) {
            create(tree, 1);
            var existing = randomEntries(10);
            write(tree, 1, existing, 0);
            assertThatThrownBy(() -> tree.access(rootKey(1)).writer(W_SORTED_LOAD, NULL_CONTEXT))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("empty");
            // Nothing is left held: a leaked root latch would fail this before the emptiness check
            assertThatThrownBy(() -> tree.access(rootKey(1)).writer(W_SORTED_LOAD, NULL_CONTEXT))
                    .hasMessageContaining("empty");
            try (var t2 = new OtherThreadExecutor("other")) {
                t2.execute(() -> {
                    write(tree, 1, randomEntries(10), W_BATCHED_SINGLE_THREADED);
                    return null;
                });
            }
            assertThat(consistencyCheckStrict(tree)).isTrue();
        }
    }

    @Test
    void shouldHoldBackAWriterOfTheSameRootUntilPublished() throws Exception {
        try (var tree = openTree()) {
            create(tree, 1, 2);
            var loaded = randomEntries(MANY_KEYS);
            var late = new MutableLong(Long.MAX_VALUE / 2 + 1);
            try (var t2 = new OtherThreadExecutor("other")) {
                Future<Object> lateWrite;
                try (var writer = tree.access(rootKey(1)).writer(W_SORTED_LOAD, NULL_CONTEXT)) {
                    lateWrite = t2.executeDontWait(() -> {
                        try (var other = tree.access(rootKey(1)).writer(0, NULL_CONTEXT)) {
                            other.put(late, late);
                        }
                        return null;
                    });
                    // Writers of other roots are not held back
                    write(tree, 2, randomEntries(100), 0);
                    for (var entry : loaded.entrySet()) {
                        writer.put(entry.getKey(), entry.getValue());
                    }
                    assertThat(lateWrite).isNotDone();
                }
                lateWrite.get();
            }
            loaded.put(late, late);
            assertThat(contents(tree.access(rootKey(1)))).isEqualTo(loaded);
            assertThat(consistencyCheckStrict(tree)).isTrue();
        }
    }

    @Test
    void shouldFailRatherThanWaitForAWriterOfTheSameRoot() throws Exception {
        try (var tree = openTree()) {
            create(tree, 1);
            try (var other = tree.access(rootKey(1)).writer(0, NULL_CONTEXT)) {
                // A parallel writer keeps the latches of its last operation, here the empty root's
                other.remove(new MutableLong(1));
                assertThatThrownBy(() -> tree.access(rootKey(1)).writer(W_SORTED_LOAD, NULL_CONTEXT))
                        .isInstanceOf(IllegalStateException.class)
                        .hasMessageContaining("only writer");
            }
            var loaded = randomEntries(MANY_KEYS);
            sortedLoad(tree, 1, loaded);
            assertThat(contents(tree.access(rootKey(1)))).isEqualTo(loaded);
            assertThat(consistencyCheckStrict(tree)).isTrue();
        }
    }

    @Test
    void shouldBeTheOnlyWriterOfTheTreeWhenBatched() throws Exception {
        try (var tree = openTree()) {
            create(tree, 1, 2);
            try (var ignored = tree.access(rootKey(2)).writer(0, NULL_CONTEXT)) {
                try (var t2 = new OtherThreadExecutor("other")) {
                    assertThatThrownBy(() -> t2.execute(() -> tree.access(rootKey(1))
                                    .writer(W_BATCHED_SINGLE_THREADED | W_SORTED_LOAD, NULL_CONTEXT)))
                            .hasRootCauseInstanceOf(IllegalStateException.class);
                    t2.execute(() -> {
                        try (var writer = tree.access(rootKey(1)).writer(W_SORTED_LOAD, NULL_CONTEXT)) {
                            writer.put(new MutableLong(1), new MutableLong(1));
                        }
                        return null;
                    });
                }
            }
            assertThat(consistencyCheckStrict(tree)).isTrue();
        }
    }

    private MultiRootGBPTree<MutableLong, MutableLong, MutableLong> openTree() {
        return openTree(new RootMappingCacheFactory.LocalRootMappingCacheFactory(ROOT_CACHE_SIZE));
    }

    private MultiRootGBPTree<MutableLong, MutableLong, MutableLong> openTree(
            RootMappingCacheFactory rootMappingCacheFactory) {
        var storeFile = new StoreFile(file);
        return new MultiRootGBPTree<>(
                pageCache,
                fileSystem,
                storeFile,
                layout,
                NO_MONITOR,
                NO_HEADER_READER,
                immediate(),
                false,
                Sets.immutable.empty(),
                "db",
                "multi-root tree",
                new CursorContextFactory(PageCacheTracer.NULL, EMPTY_CONTEXT_SUPPLIER),
                multipleRoots(rootLayout, rootMappingCacheFactory),
                PageCacheTracer.NULL,
                EmptyDependencyResolver.EMPTY_RESOLVER,
                TreeNodeLayoutFactory.getInstance(),
                LoggingStructureWriteLog.forGBPTree(fileSystem, storeFile),
                false);
    }

    private MutableLong rootKey(long root) {
        return new MutableLong(root);
    }

    private void create(MultiRootGBPTree<MutableLong, MutableLong, MutableLong> tree, long... roots)
            throws IOException {
        for (long root : roots) {
            tree.create(rootKey(root), NULL_CONTEXT);
        }
    }

    private TreeMap<MutableLong, MutableLong> randomEntries(int count) {
        return randomEntries(random.random(), count);
    }

    private TreeMap<MutableLong, MutableLong> randomEntries(Random random, int count) {
        TreeMap<MutableLong, MutableLong> entries = new TreeMap<>(layout);
        while (entries.size() < count) {
            long key = random.nextLong(0, Long.MAX_VALUE / 2);
            entries.put(new MutableLong(key), new MutableLong(random.nextLong(0, Long.MAX_VALUE / 2)));
        }
        return entries;
    }

    private static void sortedLoad(
            MultiRootGBPTree<MutableLong, MutableLong, MutableLong> tree,
            long root,
            TreeMap<MutableLong, MutableLong> entries)
            throws IOException {
        sortedLoad(tree, root, entries, 0);
    }

    private static void sortedLoad(
            MultiRootGBPTree<MutableLong, MutableLong, MutableLong> tree,
            long root,
            TreeMap<MutableLong, MutableLong> entries,
            int additionalFlags)
            throws IOException {
        try (var writer = tree.access(new MutableLong(root)).writer(W_SORTED_LOAD | additionalFlags, NULL_CONTEXT)) {
            for (var entry : entries.entrySet()) {
                writer.put(entry.getKey(), entry.getValue());
            }
        }
    }

    private static void write(
            MultiRootGBPTree<MutableLong, MutableLong, MutableLong> tree,
            long root,
            TreeMap<MutableLong, MutableLong> entries,
            int flags)
            throws IOException {
        List<Map.Entry<MutableLong, MutableLong>> shuffled = new ArrayList<>(entries.entrySet());
        Collections.shuffle(shuffled);
        try (var writer = tree.access(new MutableLong(root)).writer(flags, NULL_CONTEXT)) {
            for (var entry : shuffled) {
                writer.put(entry.getKey(), entry.getValue());
            }
        }
    }

    private void verify(
            MultiRootGBPTree<MutableLong, MutableLong, MutableLong> tree,
            Map<Long, TreeMap<MutableLong, MutableLong>> expected)
            throws IOException {
        assertThat(consistencyCheckStrict(tree)).isTrue();
        List<Long> roots = new ArrayList<>();
        tree.visitAllRoots(NULL_CONTEXT, root -> {
            roots.add(root.longValue());
            return false;
        });
        assertThat(roots).containsExactlyInAnyOrderElementsOf(expected.keySet());
        for (var root : expected.entrySet()) {
            assertThat(contents(tree.access(rootKey(root.getKey()))))
                    .as("root %d", root.getKey())
                    .isEqualTo(root.getValue());
        }
    }

    private TreeMap<MutableLong, MutableLong> contents(DataTree<MutableLong, MutableLong> dataTree) throws IOException {
        TreeMap<MutableLong, MutableLong> contents = new TreeMap<>(layout);
        try (var seek = dataTree.seek(new MutableLong(Long.MIN_VALUE), new MutableLong(Long.MAX_VALUE), NULL_CONTEXT)) {
            while (seek.next()) {
                contents.put(
                        new MutableLong(seek.key().longValue()),
                        new MutableLong(seek.value().longValue()));
            }
        }
        return contents;
    }

    private static List<Long> freePages(MultiRootGBPTree<MutableLong, MutableLong, MutableLong> tree)
            throws IOException {
        List<Long> free = new ArrayList<>();
        tree.visit(
                new GBPTreeVisitor.Adaptor<>() {
                    @Override
                    public void freelistEntry(long pageId, long generation, int pos) {
                        free.add(pageId);
                    }

                    @Override
                    public void freelistEntryFromReleaseCache(long pageId) {
                        free.add(pageId);
                    }
                },
                NULL_CONTEXT);
        return free;
    }

    private long leftmostLeaf(MultiRootGBPTree<MutableLong, MutableLong, MutableLong> tree, long root)
            throws IOException {
        long rootId = tree.access(rootKey(root)).rootTreeNodeId(NULL_CONTEXT).orElseThrow();
        MutableLong leaf = new MutableLong(-1);
        MutableBoolean inTree = new MutableBoolean();
        tree.visit(
                new GBPTreeVisitor.Adaptor<>() {
                    @Override
                    public void beginNode(long pageId, boolean isLeaf, long generation, int keyCount) {
                        if (pageId == rootId) {
                            inTree.setTrue();
                        }
                        if (inTree.booleanValue() && isLeaf && leaf.longValue() == -1) {
                            leaf.setValue(pageId);
                        }
                    }

                    @Override
                    public void endTree(boolean dataTree) {
                        inTree.setFalse();
                    }
                },
                NULL_CONTEXT);
        return leaf.longValue();
    }

    private int depth(MultiRootGBPTree<MutableLong, MutableLong, MutableLong> tree, long root) throws IOException {
        long rootId = tree.access(rootKey(root)).rootTreeNodeId(NULL_CONTEXT).orElseThrow();
        MutableInt depth = new MutableInt();
        MutableInt levels = new MutableInt();
        MutableBoolean inDataTree = new MutableBoolean();
        MutableBoolean inTree = new MutableBoolean();
        tree.visit(
                new GBPTreeVisitor.Adaptor<>() {
                    @Override
                    public void beginTree(boolean dataTree) {
                        inDataTree.setValue(dataTree);
                        inTree.setFalse();
                        levels.setValue(0);
                    }

                    @Override
                    public void beginLevel(int level) {
                        levels.setValue(level + 1);
                    }

                    @Override
                    public void beginNode(long pageId, boolean isLeaf, long generation, int keyCount) {
                        if (inDataTree.booleanValue() && pageId == rootId) {
                            inTree.setTrue();
                        }
                    }

                    @Override
                    public void endTree(boolean dataTree) {
                        if (inTree.booleanValue()) {
                            depth.setValue(levels.intValue());
                        }
                    }
                },
                NULL_CONTEXT);
        return depth.intValue();
    }
}
