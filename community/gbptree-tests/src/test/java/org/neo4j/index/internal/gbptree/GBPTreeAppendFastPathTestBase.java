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
import static org.neo4j.index.internal.gbptree.DataTree.W_SPLIT_KEEP_ALL_RIGHT;
import static org.neo4j.index.internal.gbptree.GBPTreeTestUtil.consistencyCheckStrict;
import static org.neo4j.io.pagecache.context.CursorContext.NULL_CONTEXT;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.TreeSet;
import java.util.stream.Collectors;
import org.eclipse.collections.api.list.primitive.MutableIntList;
import org.eclipse.collections.api.set.primitive.MutableIntSet;
import org.eclipse.collections.impl.factory.primitive.IntLists;
import org.eclipse.collections.impl.factory.primitive.IntSets;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.neo4j.io.async.AsyncBlockAccessor;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.io.pagecache.tracing.FileFlushEvent;
import org.neo4j.test.RandomSupport;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.RandomSupportExtension;
import org.neo4j.test.extension.pagecache.PageCacheSupportExtension;
import org.neo4j.test.extension.testdirectory.EphemeralTestDirectoryExtension;
import org.neo4j.test.utils.PageCacheConfig;
import org.neo4j.test.utils.TestDirectory;

@EphemeralTestDirectoryExtension
@RandomSupportExtension
abstract class GBPTreeAppendFastPathTestBase<KEY, VALUE> {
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

    private CountingLayout<KEY, VALUE> layout;
    // In key order, so that a run of pool indices is a run of ascending keys
    private List<Long> poolSeeds;

    abstract TestLayout<KEY, VALUE> createLayout();

    // Enough distinct keys for a tree of at least three levels
    abstract int keyPoolSize();

    KEY key(long seed) {
        return layout.key(seed);
    }

    // Runs before the key pool is generated, for a subclass whose key(seed) depends on the tree, like its size caps
    void beforeKeyPool() throws IOException {}

    GBPTree<KEY, VALUE> buildTree(String name, boolean appendFastPath) {
        return new GBPTreeBuilder<>(pageCache, fileSystem, directory.file(name), layout)
                .withAppendFastPath(appendFastPath)
                .build();
    }

    @BeforeEach
    void setUp() throws IOException {
        layout = new CountingLayout<>(createLayout());
        beforeKeyPool();
        poolSeeds = new ArrayList<>();
        var seen = new TreeSet<>(layout);
        while (poolSeeds.size() < keyPoolSize()) {
            long seed = random.nextLong(0, Long.MAX_VALUE / 2);
            if (seen.add(key(seed))) {
                poolSeeds.add(seed);
            }
        }
        poolSeeds.sort((a, b) -> layout.compare(key(a), key(b)));
    }

    @RepeatedTest(8)
    void shouldBuildTheSameTreeWithAndWithoutTheFastPath() throws IOException {
        List<Session> sessions = randomWorkload();
        Outcome withFastPath = run(sessions, true, "with");
        Outcome withoutFastPath = run(sessions, false, "without");

        assertThat(withFastPath.events).containsExactlyElementsOf(withoutFastPath.events);
        assertThat(withFastPath.structure).isEqualTo(withoutFastPath.structure);
        assertThat(withFastPath.contents).containsExactlyElementsOf(withoutFastPath.contents);
        assertThat(withFastPath.levels).isGreaterThanOrEqualTo(2);
    }

    @Test
    void shouldBuildTheSameTreeFromAscendingInsertsKeepingAllLeft() throws IOException {
        List<Op> ops = new ArrayList<>();
        for (int i = 0; i < keyPoolSize(); i++) {
            ops.add(new Op(Kind.PUT, i, random.nextLong(0, Long.MAX_VALUE / 2)));
        }
        List<Session> sessions = List.of(new Session(W_BATCHED_SINGLE_THREADED | W_SPLIT_KEEP_ALL_LEFT, ops, false));
        Outcome withFastPath = run(sessions, true, "with");
        Outcome withoutFastPath = run(sessions, false, "without");

        assertThat(withFastPath.events).containsExactlyElementsOf(withoutFastPath.events);
        assertThat(withFastPath.structure).isEqualTo(withoutFastPath.structure);
        assertThat(withFastPath.contents).containsExactlyElementsOf(withoutFastPath.contents);
        assertThat(withFastPath.levels).as("levels from keyPoolSize()").isGreaterThanOrEqualTo(3);
        // Keys are only read where the writer gets to a new leaf
        assertThat(withFastPath.keyReads).isLessThan(keyPoolSize() / 4);
        assertThat(withoutFastPath.keyReads).isGreaterThanOrEqualTo(keyPoolSize());
    }

    @Test
    void shouldNotUseTheFastPathForParallelWriters() throws IOException {
        List<Op> ops = new ArrayList<>();
        for (int i = 0; i < keyPoolSize() / 4; i++) {
            ops.add(new Op(Kind.PUT, i, i));
        }
        // Without W_BATCHED_SINGLE_THREADED the writer is parallel, so it gets coordination and no fast path, since
        // other writers could change the remembered leaf. One thread is enough to show that it searches every leaf
        Outcome parallel = run(List.of(new Session(0, ops, false)), true, "parallel");
        assertThat(parallel.keyReads).isGreaterThanOrEqualTo(ops.size());
    }

    private Outcome run(List<Session> sessions, boolean appendFastPath, String name) throws IOException {
        List<String> events = new ArrayList<>();
        ValueMerger<KEY, VALUE> merger = recordingMerger(events);
        try (GBPTree<KEY, VALUE> tree = buildTree(name + "-" + random.nextInt(), appendFastPath)) {
            layout.keyReads = 0;
            for (Session session : sessions) {
                try (Writer<KEY, VALUE> writer = tree.writer(session.flags, NULL_CONTEXT)) {
                    for (Op op : session.ops) {
                        KEY key = keyAt(op.key);
                        VALUE value = layout.value(op.value);
                        switch (op.kind) {
                            case PUT -> {
                                events.add("put " + op.key);
                                writer.put(key, value);
                            }
                            case MERGE -> {
                                events.add("merge " + op.key);
                                writer.merge(key, value, merger);
                            }
                            case MERGE_IF_EXISTS -> {
                                events.add("mergeIfExists " + op.key);
                                writer.mergeIfExists(key, value, merger);
                            }
                            case REMOVE -> {
                                VALUE removed = writer.remove(key);
                                events.add(
                                        "remove " + op.key + " " + (removed == null ? "-" : layout.valueSeed(removed)));
                            }
                        }
                    }
                }
                if (session.checkpointAfter) {
                    tree.checkpoint(FileFlushEvent.NULL, AsyncBlockAccessor.EMPTY_ASYNC_BLOCK_ACCESSOR, NULL_CONTEXT);
                }
            }
            long keyReads = layout.keyReads;
            assertThat(consistencyCheckStrict(tree)).isTrue();
            var inspection = GBPTreeConsistencyCheckerTestBase.inspect(tree).single();
            List<String> structure = inspection.nodesPerLevel().stream()
                    .map(level -> level.collect(
                                    id -> id + ":" + inspection.keyCounts().get(id))
                            .makeString())
                    .collect(Collectors.toList());
            List<String> contents = new ArrayList<>();
            KEY low = layout.newKey();
            KEY high = layout.newKey();
            layout.initializeAsLowest(low);
            layout.initializeAsHighest(high);
            try (var seek = tree.seek(low, high, NULL_CONTEXT)) {
                while (seek.next()) {
                    contents.add(seek.key() + "=" + layout.valueSeed(seek.value()));
                }
            }
            return new Outcome(
                    events, structure, contents, inspection.nodesPerLevel().size(), keyReads);
        }
    }

    private KEY keyAt(int poolIndex) {
        return key(poolSeeds.get(poolIndex));
    }

    private List<Session> randomWorkload() {
        List<Session> sessions = new ArrayList<>();
        Workload workload = new Workload();
        int numberOfSessions = random.nextInt(3, 7);
        for (int s = 0; s < numberOfSessions; s++) {
            int flags =
                    switch (random.nextInt(5)) {
                        case 0 -> W_BATCHED_SINGLE_THREADED;
                        case 1, 2 -> W_BATCHED_SINGLE_THREADED | W_SPLIT_KEEP_ALL_LEFT;
                        case 3 -> W_BATCHED_SINGLE_THREADED | W_SPLIT_KEEP_ALL_RIGHT;
                        default -> 0;
                    };
            List<Op> ops = new ArrayList<>();
            int target = random.nextInt(keyPoolSize() / 4, keyPoolSize());
            while (ops.size() < target) {
                int action = random.nextInt(100);
                if (action < 45) {
                    workload.ascendingRun(ops);
                } else if (action < 60) {
                    workload.randomPuts(ops);
                } else if (action < 70) {
                    workload.mergesOfExistingKeys(ops);
                } else if (action < 85) {
                    workload.removesOfExistingKeys(ops);
                } else if (action < 90) {
                    workload.mergeIfExists(ops);
                } else {
                    workload.descendingRun(ops);
                }
            }
            sessions.add(new Session(flags, ops, random.nextBoolean()));
        }
        sessions.add(workload.appendAboveEverything());
        return sessions;
    }

    private class Workload {
        private final MutableIntSet inserted = IntSets.mutable.empty();
        private int highestInserted = -1;

        // Most often above everything inserted so far
        void ascendingRun(List<Op> ops) {
            int start = random.nextInt(4) != 0 && highestInserted + 1 < keyPoolSize()
                    ? highestInserted + 1
                    : random.nextInt(keyPoolSize());
            int length = random.nextInt(10, 400);
            int step = random.nextInt(3) == 0 ? random.nextInt(1, 4) : 1;
            Kind kind = random.nextBoolean() ? Kind.PUT : Kind.MERGE;
            for (int i = 0, k = start; i < length && k < keyPoolSize(); i++, k += step) {
                insert(ops, kind, k);
                if (random.nextInt(20) == 0) {
                    // the same key again, merged
                    ops.add(new Op(Kind.MERGE, k, randomValue()));
                }
            }
        }

        void randomPuts(List<Op> ops) {
            for (int i = random.nextInt(1, 20); i > 0; i--) {
                insert(ops, Kind.PUT, random.nextInt(keyPoolSize()));
            }
        }

        void mergesOfExistingKeys(List<Op> ops) {
            if (inserted.isEmpty()) {
                return;
            }
            MutableIntList existing = IntLists.mutable.withAll(inserted);
            for (int i = random.nextInt(1, 20); i > 0; i--) {
                ops.add(new Op(Kind.MERGE, existing.get(random.nextInt(existing.size())), randomValue()));
            }
        }

        // Either a run of consecutive keys from an existing one, or scattered existing keys
        void removesOfExistingKeys(List<Op> ops) {
            if (inserted.isEmpty()) {
                return;
            }
            MutableIntList existing = IntLists.mutable.withAll(inserted);
            boolean run = random.nextBoolean();
            int k = existing.get(random.nextInt(existing.size()));
            for (int i = random.nextInt(1, run ? 200 : 20); i > 0 && k < keyPoolSize(); i--) {
                ops.add(new Op(Kind.REMOVE, k, 0));
                inserted.remove(k);
                k = run ? k + 1 : existing.get(random.nextInt(existing.size()));
            }
        }

        void mergeIfExists(List<Op> ops) {
            ops.add(new Op(Kind.MERGE_IF_EXISTS, random.nextInt(keyPoolSize()), randomValue()));
        }

        void descendingRun(List<Op> ops) {
            int start = random.nextInt(keyPoolSize());
            for (int i = random.nextInt(5, 100), k = start; i > 0 && k >= 0; i--, k--) {
                insert(ops, Kind.PUT, k);
            }
        }

        // A long append above everything, so that the trees are deep enough
        Session appendAboveEverything() {
            List<Op> ops = new ArrayList<>();
            for (int k = highestInserted + 1; k < keyPoolSize(); k++) {
                ops.add(new Op(Kind.PUT, k, randomValue()));
            }
            for (int k = 0; k < keyPoolSize(); k += 2) {
                ops.add(new Op(Kind.MERGE, k, randomValue()));
            }
            return new Session(W_BATCHED_SINGLE_THREADED | W_SPLIT_KEEP_ALL_LEFT, ops, false);
        }

        private void insert(List<Op> ops, Kind kind, int k) {
            ops.add(new Op(kind, k, randomValue()));
            inserted.add(k);
            highestInserted = Math.max(highestInserted, k);
        }

        private long randomValue() {
            return random.nextLong(0, Long.MAX_VALUE / 2);
        }
    }

    private ValueMerger<KEY, VALUE> recordingMerger(List<String> events) {
        return new ValueMerger<>() {
            @Override
            public MergeResult merge(KEY existingKey, KEY newKey, VALUE existingValue, VALUE newValue) {
                long seed = layout.valueSeed(newValue);
                MergeResult result =
                        switch ((int) (seed % 5)) {
                            case 0, 1 -> MergeResult.UNCHANGED;
                            case 2, 3 -> MergeResult.REPLACED;
                            default -> MergeResult.REMOVED;
                        };
                events.add("merged " + existingKey + " " + newKey + " " + layout.valueSeed(existingValue) + " " + seed
                        + " " + result);
                return result;
            }

            @Override
            public void added(KEY newKey, VALUE newValue) {
                events.add("added " + newKey + " " + layout.valueSeed(newValue));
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

    enum Kind {
        PUT,
        MERGE,
        MERGE_IF_EXISTS,
        REMOVE
    }

    record Op(Kind kind, int key, long value) {}

    record Session(int flags, List<Op> ops, boolean checkpointAfter) {}

    record Outcome(List<String> events, List<String> structure, List<String> contents, int levels, long keyReads) {}
}
