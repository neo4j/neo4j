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
package org.neo4j.internal.blockformat.counts;

import static org.assertj.core.api.Assertions.assertThat;
import static org.neo4j.index.internal.gbptree.RecoveryCleanupWorkCollector.immediate;
import static org.neo4j.internal.blockformat.BlockLimitations.MAX_RELATIONSHIP_TYPE_TOKEN_ID;
import static org.neo4j.internal.blockformat.counts.BlockDegreesRebuilder.EMPTY_REBUILD;
import static org.neo4j.internal.blockformat.counts.BlockGBPTreeRelationshipDegreesStore.degreeKey;
import static org.neo4j.internal.blockformat.counts.BlockGBPTreeRelationshipDegreesStore.keyToString;
import static org.neo4j.io.async.AsyncBlockAccessor.EMPTY_ASYNC_BLOCK_ACCESSOR;
import static org.neo4j.io.pagecache.context.CursorContext.NULL_CONTEXT;
import static org.neo4j.io.pagecache.context.CursorContextFactory.NULL_CONTEXT_FACTORY;
import static org.neo4j.memory.EmptyMemoryTracker.INSTANCE;
import static org.neo4j.storageengine.api.RelationshipDirection.INCOMING;
import static org.neo4j.storageengine.api.RelationshipDirection.LOOP;
import static org.neo4j.storageengine.api.RelationshipDirection.OUTGOING;
import static org.neo4j.storageengine.api.TransactionIdStore.BASE_TX_ID;
import static org.neo4j.test.Race.throwing;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.file.OpenOption;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.commons.lang3.ArrayUtils;
import org.eclipse.collections.api.set.ImmutableSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.neo4j.configuration.Config;
import org.neo4j.graphdb.Direction;
import org.neo4j.internal.blockformat.Stores;
import org.neo4j.internal.counts.CountsKey;
import org.neo4j.internal.counts.CountsLayout;
import org.neo4j.internal.counts.GBPTreeGenericCountsStore;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.io.pagecache.impl.muninn.StoreFile;
import org.neo4j.io.pagecache.tracing.DatabaseFlushEvent;
import org.neo4j.io.pagecache.tracing.PageCacheTracer;
import org.neo4j.kernel.recovery.RecoveryStartupChecker;
import org.neo4j.logging.NullLogProvider;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.storageengine.api.Degrees;
import org.neo4j.storageengine.api.RelationshipDirection;
import org.neo4j.storageengine.api.RelationshipSelection;
import org.neo4j.storageengine.util.EagerDegrees;
import org.neo4j.storageengine.util.SingleDegree;
import org.neo4j.test.Race;
import org.neo4j.test.RandomSupport;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.RandomSupportExtension;
import org.neo4j.test.extension.pagecache.PageCacheExtension;
import org.neo4j.test.utils.TestDirectory;

@PageCacheExtension
@RandomSupportExtension
class BlockGBPTreeRelationshipDegreesStoreTest {
    static final long NODE_ID_1 = 1;
    static final long NODE_ID_2 = 2;
    static final long NODE_ID_3 = 3;
    static final long NODE_ID_4 = 4;

    static final int RELATIONSHIP_TYPE_ID_1 = 1;
    static final int RELATIONSHIP_TYPE_ID_2 = 2;

    @Inject
    TestDirectory directory;

    @Inject
    PageCache pageCache;

    @Inject
    FileSystemAbstraction fs;

    @Inject
    RandomSupport random;

    BlockRelationshipDegreesStore degreesStore;
    private final ImmutableSet<OpenOption> OPEN_OPTIONS = Stores.openOptions(Config.defaults(), pageCache);

    @BeforeEach
    void openDegreesStore() throws Exception {
        openDegreesStore(EMPTY_REBUILD);
    }

    @AfterEach
    void closeDegreesStore() throws Exception {
        degreesStore.close();
    }

    @Test
    void shouldUpdateAndReadSomeDegrees() throws IOException {
        // given
        long txId = BASE_TX_ID;
        txId++;
        try (BlockDegreeUpdater updater = degreesStore.updater(txId, true, writeContext(txId))) {
            updater.increment(NODE_ID_1, RELATIONSHIP_TYPE_ID_1, OUTGOING, 10);
            updater.increment(NODE_ID_1, RELATIONSHIP_TYPE_ID_1, INCOMING, 3);
            updater.increment(NODE_ID_2, RELATIONSHIP_TYPE_ID_2, OUTGOING, 7);
            updater.increment(NODE_ID_2, RELATIONSHIP_TYPE_ID_2, LOOP, 14);
        }
        txId++;
        try (BlockDegreeUpdater updater = degreesStore.updater(txId, true, writeContext(txId))) {
            updater.increment(NODE_ID_1, RELATIONSHIP_TYPE_ID_1, OUTGOING, 5); // now at 15
            updater.increment(NODE_ID_1, RELATIONSHIP_TYPE_ID_1, INCOMING, 2); // now at 5
        }

        degreesStore.checkpoint(DatabaseFlushEvent.NULL, EMPTY_ASYNC_BLOCK_ACCESSOR, NULL_CONTEXT);

        // when/then
        assertThat(getDegree(NODE_ID_1, RELATIONSHIP_TYPE_ID_1, OUTGOING, NULL_CONTEXT))
                .isEqualTo(15);
        assertThat(getDegree(NODE_ID_1, RELATIONSHIP_TYPE_ID_1, INCOMING, NULL_CONTEXT))
                .isEqualTo(5);
        assertThat(getDegree(NODE_ID_2, RELATIONSHIP_TYPE_ID_2, OUTGOING, NULL_CONTEXT))
                .isEqualTo(7);
        assertThat(getDegree(NODE_ID_2, RELATIONSHIP_TYPE_ID_2, LOOP, NULL_CONTEXT))
                .isEqualTo(14);

        // and when
        txId++;
        try (BlockDegreeUpdater updater = degreesStore.updater(txId, true, writeContext(txId))) {
            updater.increment(NODE_ID_1, RELATIONSHIP_TYPE_ID_1, OUTGOING, -7);
            updater.increment(NODE_ID_1, RELATIONSHIP_TYPE_ID_1, INCOMING, -5);
            updater.increment(NODE_ID_2, RELATIONSHIP_TYPE_ID_2, OUTGOING, -2);
        }

        // then
        assertThat(getDegree(NODE_ID_1, RELATIONSHIP_TYPE_ID_1, OUTGOING, NULL_CONTEXT))
                .isEqualTo(8);
        assertThat(getDegree(NODE_ID_1, RELATIONSHIP_TYPE_ID_1, INCOMING, NULL_CONTEXT))
                .isEqualTo(0);
        assertThat(getDegree(NODE_ID_2, RELATIONSHIP_TYPE_ID_2, OUTGOING, NULL_CONTEXT))
                .isEqualTo(5);
        assertThat(getDegree(NODE_ID_2, RELATIONSHIP_TYPE_ID_2, LOOP, NULL_CONTEXT))
                .isEqualTo(14);
    }

    protected long getDegree(
            long nodeId, int relationshipTypeId, RelationshipDirection relationshipDirection, CursorContext context) {
        var mutator = new Degrees.Mutator() {
            private long counter;

            @Override
            public boolean add(int type, long outgoing, long incoming, long loop) {
                counter += switch (relationshipDirection) {
                    case OUTGOING -> outgoing;
                    case INCOMING -> incoming;
                    case LOOP -> loop;
                };
                return true;
            }

            @Override
            public boolean isSplit() {
                return false;
            }
        };
        degreesStore.degrees(
                nodeId, mutator, RelationshipSelection.selection(relationshipTypeId, Direction.BOTH), context);
        return mutator.counter;
    }

    @Test
    void shouldUpdateAndReadSomeDegreesFromHighNodeIds() throws IOException {
        // given
        long txId = BASE_TX_ID;
        long largeNode1 = NODE_ID_1 << 45;
        long largeNode2 = NODE_ID_2 << 45;
        int largeRelType = MAX_RELATIONSHIP_TYPE_TOKEN_ID - 1;
        txId++;
        try (BlockDegreeUpdater updater = degreesStore.updater(txId, true, writeContext(txId))) {
            updater.increment(largeNode1, largeRelType, OUTGOING, 10);
            updater.increment(largeNode2, largeRelType, OUTGOING, 5);
        }
        degreesStore.checkpoint(DatabaseFlushEvent.NULL, EMPTY_ASYNC_BLOCK_ACCESSOR, NULL_CONTEXT);

        // when/then
        assertThat(getDegree(largeNode1, largeRelType, OUTGOING, NULL_CONTEXT)).isEqualTo(10);
        assertThat(getDegree(largeNode2, largeRelType, OUTGOING, NULL_CONTEXT)).isEqualTo(5);
    }

    @Test
    void shouldUpdateAndScanSomeDegrees() throws IOException {
        // given
        long txId = BASE_TX_ID;
        txId++;
        try (BlockDegreeUpdater updater = degreesStore.updater(txId, true, writeContext(txId))) {
            updater.increment(NODE_ID_1, RELATIONSHIP_TYPE_ID_1, OUTGOING, 10);
            updater.increment(NODE_ID_1, RELATIONSHIP_TYPE_ID_1, INCOMING, 3);
            updater.increment(NODE_ID_2, RELATIONSHIP_TYPE_ID_2, OUTGOING, 7);
            updater.increment(NODE_ID_2, RELATIONSHIP_TYPE_ID_2, LOOP, 14);
            updater.increment(NODE_ID_3, RELATIONSHIP_TYPE_ID_1, INCOMING, 5);
            updater.increment(NODE_ID_3, RELATIONSHIP_TYPE_ID_2, LOOP, 2);
        }
        degreesStore.checkpoint(DatabaseFlushEvent.NULL, EMPTY_ASYNC_BLOCK_ACCESSOR, NULL_CONTEXT);

        // Then
        assertThat(degreesFor(NODE_ID_3).totalDegree()).isEqualTo(7);
        assertThat(degreesFor(NODE_ID_4).totalDegree()).isEqualTo(0);
        assertThat(degreesFor(NODE_ID_2, RELATIONSHIP_TYPE_ID_2).totalDegree()).isEqualTo(21);
        assertThat(degreesFor(NODE_ID_2, RELATIONSHIP_TYPE_ID_1).totalDegree()).isEqualTo(0);
        assertThat(degreesFor(NODE_ID_1).totalDegree()).isEqualTo(13);
        assertThat(degreesFor(NODE_ID_1).degree(RELATIONSHIP_TYPE_ID_1, Direction.INCOMING))
                .isEqualTo(3);

        // When
        txId++;
        try (BlockDegreeUpdater updater = degreesStore.updater(txId, true, writeContext(txId))) {
            updater.increment(NODE_ID_1, RELATIONSHIP_TYPE_ID_1, OUTGOING, 10);
            updater.increment(NODE_ID_1, RELATIONSHIP_TYPE_ID_1, INCOMING, 3);
            updater.increment(NODE_ID_2, RELATIONSHIP_TYPE_ID_2, OUTGOING, 7);
            updater.increment(NODE_ID_2, RELATIONSHIP_TYPE_ID_2, LOOP, 14);
            updater.increment(NODE_ID_3, RELATIONSHIP_TYPE_ID_1, INCOMING, 5);
            updater.increment(NODE_ID_3, RELATIONSHIP_TYPE_ID_2, LOOP, 2);
        }

        // Then (no checkpointDegreeStore();)
        assertThat(degreesFor(NODE_ID_3).totalDegree()).isEqualTo(14);
        assertThat(degreesFor(NODE_ID_4).totalDegree()).isEqualTo(0);
        assertThat(degreesFor(NODE_ID_2, RELATIONSHIP_TYPE_ID_2).totalDegree()).isEqualTo(42);
        assertThat(degreesFor(NODE_ID_2, RELATIONSHIP_TYPE_ID_1).totalDegree()).isEqualTo(0);
        assertThat(degreesFor(NODE_ID_1).totalDegree()).isEqualTo(26);
        assertThat(degreesFor(NODE_ID_1).degree(RELATIONSHIP_TYPE_ID_1, Direction.INCOMING))
                .isEqualTo(6);

        assertThat(degreesFor(NODE_ID_1).types()).containsOnly(RELATIONSHIP_TYPE_ID_1);
        assertThat(degreesFor(NODE_ID_2).types()).containsOnly(RELATIONSHIP_TYPE_ID_2);
        assertThat(degreesFor(NODE_ID_3).types()).containsOnly(RELATIONSHIP_TYPE_ID_1, RELATIONSHIP_TYPE_ID_2);
        assertThat(degreesFor(NODE_ID_4).types()).isEmpty();
    }

    @Test
    void shouldHandleRandomDegrees() throws IOException {
        // <ID <TYPE <DIR, DEGREE>>>
        Map<Long, Map<Integer, Map<RelationshipDirection, Integer>>> nodes = new HashMap<>();
        for (int i = 0; i < 100; i++) {
            nodes.put(random.nextLong(1000), new HashMap<>());
        }
        List<Long> nodeIds = nodes.keySet().stream().toList();

        long txId = BASE_TX_ID;
        for (int i = 0; i < 100; i++) {
            txId++;
            try (BlockDegreeUpdater updater = degreesStore.updater(txId, true, writeContext(txId))) {
                for (int j = 0; j < 10; j++) {
                    long nodeId = random.among(nodeIds);
                    int type = random.nextInt(10);
                    RelationshipDirection dir = random.among(RelationshipDirection.values());
                    int currentDegree =
                            nodes.get(nodeId).getOrDefault(type, Map.of()).getOrDefault(dir, 0);
                    int delta = Math.max(random.nextInt(-20, 100), -currentDegree);
                    updater.increment(nodeId, type, dir, delta);
                    nodes.get(nodeId)
                            .computeIfAbsent(type, ignored -> new HashMap<>())
                            .put(dir, currentDegree + delta);
                }
            }
            if (random.nextBoolean()) {
                degreesStore.checkpoint(DatabaseFlushEvent.NULL, EMPTY_ASYNC_BLOCK_ACCESSOR, NULL_CONTEXT);
            }
            assertStoreHasContent(nodes);
        }
    }

    @Test
    void shouldHandleDegreesWithConcurrentCheckpoint() throws Throwable {
        Race race = new Race();
        AtomicLong txId = new AtomicLong(BASE_TX_ID);
        AtomicBoolean done = new AtomicBoolean();
        AtomicLong nodes = new AtomicLong();
        int maxTx = 100000;
        int numTypes = 10;
        int maxDelta = 100;

        race.addContestants(10, () -> {
            // One thread has the same node always, to make asserting easier
            long nodeId = nodes.incrementAndGet();
            EagerDegrees actualDegrees = new EagerDegrees();
            try {
                long id;
                do {
                    id = txId.incrementAndGet();
                    int type = random.nextInt(numTypes);
                    RelationshipDirection dir = random.among(RelationshipDirection.values());
                    int delta = random.nextInt(maxDelta) + 1;
                    try (BlockDegreeUpdater updater = degreesStore.updater(id, true, writeContext(id))) {
                        updater.increment(nodeId, type, dir, delta);
                    }
                    actualDegrees.add(type, dir, delta);

                    EagerDegrees readDegrees = new EagerDegrees();
                    degreesStore.degrees(nodeId, readDegrees, NULL_CONTEXT);
                    assertThat(readDegrees).isEqualTo(actualDegrees);
                } while (txId.get() < maxTx && !done.get());
            } finally {
                done.set(true);
            }
        });

        race.addContestant(throwing(() -> {
            while (!done.get()) {
                degreesStore.checkpoint(DatabaseFlushEvent.NULL, EMPTY_ASYNC_BLOCK_ACCESSOR, NULL_CONTEXT);
                Thread.sleep(1);
            }
        }));

        race.go();
    }

    @Test
    void shouldAlsoSeekInPrevChanges() {
        // Using ConcurrentSkipListMap since that is what the SortedCountsChanges is using internally
        Comparator<CountsKey> comparator = new CountsLayout();
        var prevChanges = new ConcurrentSkipListMap<CountsKey, AtomicLong>(comparator);
        var changes = new ConcurrentSkipListMap<CountsKey, AtomicLong>(comparator);

        var expected = new HashMap<CountsKey, Long>();

        // Build prev state
        for (long i = 0; i < 10; i++) {
            if (random.nextBoolean()) {
                CountsKey k = degreeKey(random.nextInt(10), 0, OUTGOING);
                prevChanges.put(k, new AtomicLong(i));
                expected.put(k, i);
            }
        }
        // Build current state
        for (long i = 0; i < 10; i++) {
            if (random.nextBoolean()) {
                CountsKey k = degreeKey(random.nextInt(10), 0, OUTGOING);
                changes.put(k, new AtomicLong(i));
                expected.put(k, i);
            }
        }

        // Seek and compare
        var actual = new HashMap<CountsKey, Long>();
        try (SortedCountsChanges.ChangesSeeker seeker = new SortedCountsChanges.ChangesSeeker(
                changes.entrySet().iterator(), prevChanges.entrySet().iterator(), comparator)) {
            while (seeker.next()) {
                actual.put(seeker.key(), seeker.unboxedValue());
            }
        }
        assertThat(actual).isEqualTo(expected);
    }

    private void assertStoreHasContent(Map<Long, Map<Integer, Map<RelationshipDirection, Integer>>> nodes) {
        nodes.forEach((nodeId, typeDirDegree) -> {
            SingleDegree degree = new SingleDegree();
            degreesStore.degrees(nodeId, degree, RelationshipSelection.ALL_RELATIONSHIPS, NULL_CONTEXT);

            int expectedDegree = typeDirDegree.values().stream()
                    .flatMap(m -> m.values().stream())
                    .mapToInt(Integer::intValue)
                    .sum();
            assertThat(degree.getTotal()).as("Node " + nodeId).isEqualTo(expectedDegree);

            if (!typeDirDegree.isEmpty()) {
                for (int i = 0; i < 10; i++) {
                    int[] selectedTypes = random.selection(
                            typeDirDegree.keySet().stream().mapToInt(v -> v).toArray(), 1, typeDirDegree.size(), false);
                    ArrayUtils.shuffle(selectedTypes);
                    expectedDegree = typeDirDegree.keySet().stream()
                            .filter(t -> ArrayUtils.contains(selectedTypes, t))
                            .mapToInt(t -> typeDirDegree.get(t).values().stream()
                                    .mapToInt(Integer::intValue)
                                    .sum())
                            .sum();
                    degree = new SingleDegree();
                    degreesStore.degrees(
                            nodeId,
                            degree,
                            RelationshipSelection.selection(selectedTypes, Direction.BOTH),
                            NULL_CONTEXT);
                    assertThat(degree.getTotal()).as("Node " + nodeId).isEqualTo(expectedDegree);
                }
            }
        });
    }

    private EagerDegrees degreesFor(long nodeId) {
        EagerDegrees degrees = new EagerDegrees();
        degreesStore.degrees(nodeId, degrees, NULL_CONTEXT);
        return degrees;
    }

    private EagerDegrees degreesFor(long nodeId, int relType) {
        EagerDegrees degrees = new EagerDegrees();
        degreesStore.degrees(nodeId, degrees, RelationshipSelection.selection(relType, Direction.BOTH), NULL_CONTEXT);
        return degrees;
    }

    @Test
    void shouldUseDegreesBuilderOnCreation() throws Exception {
        // given
        long rebuiltAtTransactionId = 5;
        long nodeId1 = 3;
        long nodeId2 = 6;
        closeDegreesStore();
        deleteDegreesStore();

        // when
        TestableDegreesBuilder builder = new TestableDegreesBuilder(rebuiltAtTransactionId) {
            @Override
            public void rebuild(BlockDegreeUpdater updater, CursorContext cursorContext, MemoryTracker memoryTracker) {
                super.rebuild(updater, cursorContext, memoryTracker);
                updater.increment(nodeId1, RELATIONSHIP_TYPE_ID_1, OUTGOING, 10);
                updater.increment(nodeId2, RELATIONSHIP_TYPE_ID_2, INCOMING, 14);
            }
        };
        openDegreesStore(builder);
        assertThat(builder.lastCommittedTxIdCalled).isTrue();
        assertThat(builder.rebuildCalled).isTrue();
        assertThat(getDegree(nodeId1, RELATIONSHIP_TYPE_ID_1, OUTGOING, NULL_CONTEXT))
                .isEqualTo(10);
        assertThat(getDegree(nodeId2, RELATIONSHIP_TYPE_ID_2, INCOMING, NULL_CONTEXT))
                .isEqualTo(14);
        assertThat(getDegree(nodeId1, RELATIONSHIP_TYPE_ID_1, INCOMING, NULL_CONTEXT))
                .isEqualTo(0);

        // and when
        checkpointAndRestartDegreesStore();
        // Re-applying a txId below or equal to the "rebuild transaction id" should not apply it
        increment(rebuiltAtTransactionId - 1, nodeId1, RELATIONSHIP_TYPE_ID_1, OUTGOING, 100);
        assertThat(getDegree(nodeId1, RELATIONSHIP_TYPE_ID_1, OUTGOING, NULL_CONTEXT))
                .isEqualTo(10);
        increment(rebuiltAtTransactionId, nodeId1, RELATIONSHIP_TYPE_ID_1, OUTGOING, 100);
        assertThat(getDegree(nodeId1, RELATIONSHIP_TYPE_ID_1, OUTGOING, NULL_CONTEXT))
                .isEqualTo(10);

        // then
        increment(rebuiltAtTransactionId + 1, nodeId1, RELATIONSHIP_TYPE_ID_1, OUTGOING, 100);
        assertThat(getDegree(nodeId1, RELATIONSHIP_TYPE_ID_1, OUTGOING, NULL_CONTEXT))
                .isEqualTo(110);
    }

    @Test
    void shouldDumpDegreesStore() throws Exception {
        // given
        long txId = BASE_TX_ID + 1;
        try (BlockDegreeUpdater updater = degreesStore.updater(txId, true, writeContext(txId))) {
            updater.increment(NODE_ID_1, RELATIONSHIP_TYPE_ID_1, OUTGOING, 10);
            updater.increment(NODE_ID_1, RELATIONSHIP_TYPE_ID_1, INCOMING, 3);
            updater.increment(NODE_ID_2, RELATIONSHIP_TYPE_ID_2, LOOP, 7);
        }
        degreesStore.checkpoint(DatabaseFlushEvent.NULL, EMPTY_ASYNC_BLOCK_ACCESSOR, NULL_CONTEXT);
        closeDegreesStore();

        // when
        ByteArrayOutputStream out = new ByteArrayOutputStream(1024);
        BlockGBPTreeRelationshipDegreesStore.dump(
                pageCache,
                fs,
                degreesStoreFile(),
                new PrintStream(out),
                "testDb",
                NULL_CONTEXT_FACTORY,
                PageCacheTracer.NULL,
                OPEN_OPTIONS);

        // then
        String dump = out.toString();
        assertThat(dump).contains(keyToString(degreeKey(NODE_ID_1, RELATIONSHIP_TYPE_ID_1, OUTGOING)) + " = 10");
        assertThat(dump).contains(keyToString(degreeKey(NODE_ID_1, RELATIONSHIP_TYPE_ID_1, INCOMING)) + " = 3");
        assertThat(dump).contains(keyToString(degreeKey(NODE_ID_2, RELATIONSHIP_TYPE_ID_2, LOOP)) + " = 7");
        assertThat(dump).contains("Highest gap-free txId: " + txId);
    }

    CursorContext writeContext(long txId) {
        return NULL_CONTEXT;
    }

    void increment(long txId, long nodeId, int relationshipType, RelationshipDirection direction, int delta) {
        try (BlockDegreeUpdater updater = degreesStore.updater(txId, true, writeContext(txId))) {
            updater.increment(nodeId, relationshipType, direction, delta);
        }
    }

    private void checkpointAndRestartDegreesStore() throws Exception {
        degreesStore.checkpoint(DatabaseFlushEvent.NULL, EMPTY_ASYNC_BLOCK_ACCESSOR, NULL_CONTEXT);
        closeDegreesStore();
        openDegreesStore();
    }

    private void deleteDegreesStore() throws IOException {
        degreesStoreFile().delete(directory.getFileSystem());
    }

    StoreFile degreesStoreFile() {
        return new StoreFile(directory.file("degrees.db"));
    }

    void openDegreesStore(BlockDegreesRebuilder builder) throws IOException {
        instantiateDegreesStore(builder, false);
        degreesStore.start(NULL_CONTEXT, INSTANCE);
    }

    void instantiateDegreesStore(BlockDegreesRebuilder builder, boolean readOnly) throws IOException {
        degreesStore = new BlockGBPTreeRelationshipDegreesStore(
                pageCache,
                degreesStoreFile(),
                fs,
                immediate(),
                builder,
                readOnly,
                NULL_CONTEXT_FACTORY,
                PageCacheTracer.NULL,
                GBPTreeGenericCountsStore.NO_MONITOR,
                "testDb",
                10000,
                NullLogProvider.getInstance(),
                OPEN_OPTIONS,
                RecoveryStartupChecker.EMPTY_CHECKER);
    }

    static class TestableDegreesBuilder implements BlockDegreesRebuilder {
        private final long rebuiltAtTransactionId;
        boolean lastCommittedTxIdCalled;
        boolean rebuildCalled;

        TestableDegreesBuilder(long rebuiltAtTransactionId) {
            this.rebuiltAtTransactionId = rebuiltAtTransactionId;
        }

        @Override
        public void rebuild(BlockDegreeUpdater updater, CursorContext cursorContext, MemoryTracker memoryTracker) {
            rebuildCalled = true;
        }

        @Override
        public void rebuild(
                long nodeId,
                int typeId,
                RelationshipDirection direction,
                BlockDegreeUpdater updater,
                CursorContext cursorContext,
                MemoryTracker memoryTracker) {}

        @Override
        public long lastCommittedTxId() {
            lastCommittedTxIdCalled = true;
            return rebuiltAtTransactionId;
        }
    }
}
