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
import static org.neo4j.io.pagecache.context.CursorContext.NULL_CONTEXT;
import static org.neo4j.io.pagecache.context.CursorContextFactory.NULL_CONTEXT_FACTORY;
import static org.neo4j.storageengine.api.RelationshipDirection.INCOMING;
import static org.neo4j.storageengine.api.RelationshipDirection.OUTGOING;
import static org.neo4j.storageengine.api.RelationshipSelection.selection;
import static org.neo4j.storageengine.api.TransactionIdStore.BASE_TX_ID;

import java.io.IOException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.eclipse.collections.api.factory.Sets;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.neo4j.common.EmptyDependencyResolver;
import org.neo4j.graphdb.Direction;
import org.neo4j.index.internal.gbptree.GBPTree;
import org.neo4j.index.internal.gbptree.Header;
import org.neo4j.index.internal.gbptree.MultiRootGBPTree;
import org.neo4j.index.internal.gbptree.StructureWriteLog;
import org.neo4j.index.internal.gbptree.TreeNodeLayoutFactory;
import org.neo4j.io.ByteUnit;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.io.pagecache.impl.muninn.StoreFile;
import org.neo4j.io.pagecache.impl.muninn.VersionStorageAccessor;
import org.neo4j.io.pagecache.tracing.PageCacheTracer;
import org.neo4j.logging.NullLog;
import org.neo4j.monitoring.DatabaseHealth;
import org.neo4j.monitoring.HealthEventGenerator;
import org.neo4j.storageengine.api.RelationshipDirection;
import org.neo4j.storageengine.api.RelationshipSelection;
import org.neo4j.storageengine.util.SingleDegree;
import org.neo4j.test.Race;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.pagecache.PageCacheExtension;
import org.neo4j.test.scheduler.ThreadPoolJobScheduler;
import org.neo4j.test.utils.TestDirectory;

@PageCacheExtension
class NodeDegreeCacheTest {

    private static final long NODE_A = 1;
    private static final long NODE_B = 2;
    private static final long NODE_C = 3;
    private static final int TYPE_A = 10;
    private static final int TYPE_B = 20;

    @Inject
    TestDirectory directory;

    @Inject
    PageCache pageCache;

    @Inject
    FileSystemAbstraction fs;

    private GBPTree<BlockDegreeKey, TreeDegreeValue> tree;
    private NodeDegreeCache cache;
    private ThreadPoolJobScheduler jobScheduler;
    private final AtomicLong txId = new AtomicLong(BASE_TX_ID);
    private final DatabaseHealth databaseHealth = new DatabaseHealth(HealthEventGenerator.NO_OP, NullLog.getInstance());

    @BeforeEach
    void open() {
        tree = openTree();
        jobScheduler = new ThreadPoolJobScheduler();
        cache = new NodeDegreeCache(
                tree,
                VersionStorageAccessor.EMPTY_ACCESSOR,
                NULL_CONTEXT_FACTORY,
                databaseHealth,
                jobScheduler,
                ByteUnit.mebiBytes(10));
    }

    @AfterEach
    void close() throws IOException {
        cache.close();
        tree.close();
        jobScheduler.close();
    }

    @Test
    void readsReturnZeroWhenNoDataPresent() {
        assertThat(degree(NODE_A, selection(TYPE_A, Direction.BOTH))).isZero();
    }

    @Test
    void readsSeeIncrementsBeforeFlush() {
        increment(NODE_A, TYPE_A, OUTGOING, 7);
        increment(NODE_A, TYPE_A, OUTGOING, 3);

        assertThat(degree(NODE_A, selection(TYPE_A, Direction.BOTH))).isEqualTo(10);
    }

    @Test
    void rollbackRemovesIncrementOfSameTransaction() {
        long tx = txId.incrementAndGet();
        cache.increment(NODE_A, TYPE_A, OUTGOING, tx, 0, 0, 5, NULL_CONTEXT);
        cache.rollback(NODE_A, TYPE_A, OUTGOING, tx, 0, 0, 5, NULL_CONTEXT);

        assertThat(degree(NODE_A, selection(TYPE_A, Direction.BOTH))).isZero();
    }

    @Test
    void flushDirtyWritesToTree() throws IOException {
        increment(NODE_A, TYPE_A, OUTGOING, 5);
        increment(NODE_B, TYPE_B, INCOMING, 9);

        cache.flushDirty(NULL_CONTEXT);

        assertThat(treeContains(NODE_A, TYPE_A, OUTGOING)).isTrue();
        assertThat(treeContains(NODE_B, TYPE_B, INCOMING)).isTrue();
    }

    @Test
    void flushDirtyIsNoopWhenNoDirtyEntries() {
        increment(NODE_A, TYPE_A, OUTGOING, 5);
        cache.flushDirty(NULL_CONTEXT);
        cache.flushDirty(NULL_CONTEXT);

        assertThat(degree(NODE_A, selection(TYPE_A, Direction.BOTH))).isEqualTo(5);
    }

    @Test
    void readLoadsExistingEntryFromTreeWhenNotInCache() {
        increment(NODE_A, TYPE_A, OUTGOING, 42);
        cache.flushDirty(NULL_CONTEXT);
        cache.close();
        cache = new NodeDegreeCache(
                tree,
                VersionStorageAccessor.EMPTY_ACCESSOR,
                NULL_CONTEXT_FACTORY,
                databaseHealth,
                jobScheduler,
                1L << 20);

        assertThat(degree(NODE_A, selection(TYPE_A, Direction.BOTH))).isEqualTo(42);
    }

    @Test
    void evictedDirtyEntryEventuallyReachesTree() throws IOException {
        cache.close();
        cache = new NodeDegreeCache(
                tree, VersionStorageAccessor.EMPTY_ACCESSOR, NULL_CONTEXT_FACTORY, databaseHealth, jobScheduler, 4096L);

        int nodes = 50;
        for (int n = 0; n < nodes; n++) {
            increment(n, TYPE_A, OUTGOING, 10 + n);
        }

        cache.flushDirty(NULL_CONTEXT);

        for (int n = 0; n < nodes; n++) {
            assertThat(degreeFromTree(n, TYPE_A, OUTGOING))
                    .as("node %d degree after eviction churn", n)
                    .isEqualTo(10 + n);
        }
    }

    @Test
    void claimsEvictedEntryOnReAccess() {
        cache.close();
        cache = new NodeDegreeCache(
                tree, VersionStorageAccessor.EMPTY_ACCESSOR, NULL_CONTEXT_FACTORY, databaseHealth, jobScheduler, 4096L);

        increment(NODE_A, TYPE_A, OUTGOING, 7);
        for (int filler = 100; filler < 150; filler++) {
            increment(filler, TYPE_A, OUTGOING, 1);
        }

        assertThat(degree(NODE_A, selection(TYPE_A, Direction.BOTH))).isEqualTo(7);
    }

    @Test
    void backpressureBlocksWritersWhenInFlightFull() throws Exception {
        cache.close();
        cache = new NodeDegreeCache(
                tree, VersionStorageAccessor.EMPTY_ACCESSOR, NULL_CONTEXT_FACTORY, databaseHealth, jobScheduler, 2048L);

        int nodes = 200;
        for (int n = 0; n < nodes; n++) {
            increment(n, TYPE_A, OUTGOING, 1);
        }

        cache.flushDirty(NULL_CONTEXT);
        for (int n = 0; n < nodes; n++) {
            assertThat(degreeFromTree(n, TYPE_A, OUTGOING)).isEqualTo(1);
        }
    }

    @Test
    void multipleIncrementsOnSameSlotAccumulate() {
        increment(NODE_A, TYPE_A, OUTGOING, 1);
        increment(NODE_A, TYPE_A, OUTGOING, 2);
        increment(NODE_A, TYPE_A, OUTGOING, 3);
        increment(NODE_A, TYPE_A, OUTGOING, 4);

        assertThat(degree(NODE_A, selection(TYPE_A, Direction.BOTH))).isEqualTo(10);
    }

    @Test
    void differentTypeDirectionSlotsAreIndependent() {
        increment(NODE_A, TYPE_A, OUTGOING, 5);
        increment(NODE_A, TYPE_A, INCOMING, 7);
        increment(NODE_A, TYPE_B, OUTGOING, 11);

        assertThat(degree(NODE_A, selection(TYPE_A, Direction.OUTGOING))).isEqualTo(5);
        assertThat(degree(NODE_A, selection(TYPE_A, Direction.INCOMING))).isEqualTo(7);
        assertThat(degree(NODE_A, selection(TYPE_B, Direction.OUTGOING))).isEqualTo(11);
    }

    @Test
    void appliesAllThreeDirectionsInOneCacheAccess() {
        cache.increment(NODE_A, TYPE_A, txId.incrementAndGet(), 0, 0, 5, 7, 11, NULL_CONTEXT);

        assertThat(degree(NODE_A, selection(TYPE_A, Direction.OUTGOING))).isEqualTo(5 + 11);
        assertThat(degree(NODE_A, selection(TYPE_A, Direction.INCOMING))).isEqualTo(7 + 11);
        assertThat(degree(NODE_A, selection(TYPE_A, Direction.BOTH))).isEqualTo(5 + 7 + 11);
    }

    @Test
    void skipsZeroDeltasWhenApplyingAllDirections() throws IOException {
        cache.increment(NODE_A, TYPE_A, txId.incrementAndGet(), 0, 0, 3, 0, 0, NULL_CONTEXT);
        cache.flushDirty(NULL_CONTEXT);

        assertThat(degreeFromTree(NODE_A, TYPE_A, OUTGOING)).isEqualTo(3);
        assertThat(treeContains(NODE_A, TYPE_A, INCOMING)).isFalse();
        assertThat(treeContains(NODE_A, TYPE_A, RelationshipDirection.LOOP)).isFalse();
    }

    @Test
    void skipsIncrementWithoutAnyDelta() throws IOException {
        cache.increment(NODE_A, TYPE_A, txId.incrementAndGet(), 0, 0, 0, 0, 0, NULL_CONTEXT);
        cache.increment(NODE_A, TYPE_A, OUTGOING, txId.incrementAndGet(), 0, 0, 0, NULL_CONTEXT);
        cache.flushDirty(NULL_CONTEXT);

        assertThat(treeContains(NODE_A, TYPE_A, OUTGOING)).isFalse();
        assertThat(treeContains(NODE_A, TYPE_A, INCOMING)).isFalse();
        assertThat(treeContains(NODE_A, TYPE_A, RelationshipDirection.LOOP)).isFalse();
    }

    @Test
    void slotsUntouchedSinceLastFlushSurviveLaterFlushes() throws IOException {
        increment(NODE_A, TYPE_A, OUTGOING, 5);
        increment(NODE_A, TYPE_B, INCOMING, 7);
        cache.flushDirty(NULL_CONTEXT);

        increment(NODE_A, TYPE_A, OUTGOING, 3);
        cache.flushDirty(NULL_CONTEXT);

        assertThat(degreeFromTree(NODE_A, TYPE_A, OUTGOING)).isEqualTo(8);
        assertThat(degreeFromTree(NODE_A, TYPE_B, INCOMING)).isEqualTo(7);
    }

    @Test
    void flushWritesOnlyDirtySlots() throws IOException {
        increment(NODE_A, TYPE_A, OUTGOING, 5);
        increment(NODE_A, TYPE_B, INCOMING, 7);
        cache.flushDirty(NULL_CONTEXT);

        // Written behind the cache's back: a flush that rewrote the whole entry would clobber it.
        writeDirectlyToTree(NODE_A, TYPE_B, INCOMING, 99);

        increment(NODE_A, TYPE_A, OUTGOING, 3);
        cache.flushDirty(NULL_CONTEXT);

        assertThat(degreeFromTree(NODE_A, TYPE_A, OUTGOING)).isEqualTo(8);
        assertThat(degreeFromTree(NODE_A, TYPE_B, INCOMING)).isEqualTo(99);
    }

    @Test
    void concurrentReadsAndSnapshotsAccountForEverySlot() throws Throwable {
        int types = 30;
        int writers = 4;
        int rounds = 300;
        var highestSnapshotted = new ConcurrentHashMap<Integer, Long>();
        var writersDone = new AtomicInteger(writers);
        var reads = new AtomicLong();

        var race = new Race().withEndCondition(() -> writersDone.get() == 0);
        race.addContestants(
                writers,
                () -> {
                    try {
                        for (int round = 0; round < rounds; round++) {
                            long tx = txId.incrementAndGet();
                            long horizon = Math.max(0, tx - 2L * writers);
                            for (int type = 0; type < types; type++) {
                                cache.increment(NODE_A, type, tx, 0, horizon, 1, 1, 1, NULL_CONTEXT);
                            }
                        }
                    } finally {
                        writersDone.decrementAndGet();
                    }
                },
                1);
        race.addContestant(() -> {
            var degree = new SingleDegree();
            cache.degrees(NODE_A, degree, RelationshipSelection.ALL_RELATIONSHIPS, NULL_CONTEXT);
            reads.incrementAndGet();
        });
        race.addContestant(() -> snapshotInto(highestSnapshotted));
        race.go();

        snapshotInto(highestSnapshotted);

        assertThat(reads.get()).isPositive();
        assertThat(highestSnapshotted).hasSize(types * RelationshipDirection.values().length);
        for (var slot : highestSnapshotted.entrySet()) {
            assertThat(slot.getValue())
                    .as("slot %d after concurrent snapshotting", slot.getKey())
                    .isEqualTo((long) writers * rounds);
        }
    }

    /**
     * Takes the dirty slots out of the entry the way the flusher does and keeps the highest sum seen per
     * slot. A slot's sum only grows, and a slot whose marker is no longer set was read after its last
     * increment, so the highest sum seen is that slot's final sum.
     */
    private void snapshotInto(ConcurrentHashMap<Integer, Long> highestSnapshotted) {
        var entry = cache.cachedEntry(NODE_A);
        if (entry == null) {
            return;
        }
        var dirty = entry.snapshotDirtySlots();
        if (dirty == null) {
            return;
        }
        for (int slot = 0; slot < dirty.size(); slot++) {
            int slotKey = dirty.typeIdAt(slot) * RelationshipDirection.values().length
                    + dirty.directionAt(slot).id();
            highestSnapshotted.merge(slotKey, dirty.degreeAt(slot).totalSum(), Long::max);
        }
    }

    @Test
    void readingDifferentNodesDoesNotMixData() {
        increment(NODE_A, TYPE_A, OUTGOING, 5);
        increment(NODE_B, TYPE_A, OUTGOING, 7);
        increment(NODE_C, TYPE_A, OUTGOING, 11);

        assertThat(degree(NODE_A, selection(TYPE_A, Direction.BOTH))).isEqualTo(5);
        assertThat(degree(NODE_B, selection(TYPE_A, Direction.BOTH))).isEqualTo(7);
        assertThat(degree(NODE_C, selection(TYPE_A, Direction.BOTH))).isEqualTo(11);
    }

    private void increment(long nodeId, int type, RelationshipDirection dir, long delta) {
        cache.increment(nodeId, type, dir, txId.incrementAndGet(), 0, 0, delta, NULL_CONTEXT);
    }

    private long degree(long nodeId, RelationshipSelection selection) {
        var degree = new SingleDegree();
        cache.degrees(nodeId, degree, selection, NULL_CONTEXT);
        return degree.getTotal();
    }

    private long degreeFromTree(long nodeId, int type, RelationshipDirection direction) throws IOException {
        try (var seeker = tree.seek(
                new BlockDegreeKey(nodeId, type, direction),
                new BlockDegreeKey(nodeId, type, direction),
                NULL_CONTEXT)) {
            if (!seeker.next()) {
                return 0;
            }
            return DegreeSerialization.deserialize(seeker.value()).totalSum();
        }
    }

    private void writeDirectlyToTree(long nodeId, int type, RelationshipDirection dir, long delta) throws IOException {
        try (var writer = tree.writer(NULL_CONTEXT)) {
            writer.put(
                    new BlockDegreeKey(nodeId, type, dir),
                    DegreeSerialization.wrapSingleDelta(txId.incrementAndGet(), 0, delta));
        }
    }

    private boolean treeContains(long nodeId, int type, RelationshipDirection dir) throws IOException {
        try (var seeker =
                tree.seek(new BlockDegreeKey(nodeId, type, dir), new BlockDegreeKey(nodeId, type, dir), NULL_CONTEXT)) {
            return seeker.next();
        }
    }

    private GBPTree<BlockDegreeKey, TreeDegreeValue> openTree() {
        return new GBPTree<>(
                pageCache,
                fs,
                new StoreFile(directory.file("degrees.db")),
                new BlockDegreeLayout(),
                MultiRootGBPTree.NO_MONITOR,
                new Header.TreeCreationChecker(),
                immediate(),
                false,
                Sets.immutable.empty(),
                "testDb",
                "test degrees",
                NULL_CONTEXT_FACTORY,
                PageCacheTracer.NULL,
                EmptyDependencyResolver.EMPTY_RESOLVER,
                TreeNodeLayoutFactory.getInstance(),
                StructureWriteLog.EMPTY);
    }
}
