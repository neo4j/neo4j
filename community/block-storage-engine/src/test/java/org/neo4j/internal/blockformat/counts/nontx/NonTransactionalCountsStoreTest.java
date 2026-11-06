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
package org.neo4j.internal.blockformat.counts.nontx;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.RETURNS_DEFAULTS;
import static org.mockito.Mockito.mock;
import static org.neo4j.index.internal.gbptree.RecoveryCleanupWorkCollector.immediate;
import static org.neo4j.io.async.AsyncBlockAccessor.EMPTY_ASYNC_BLOCK_ACCESSOR;
import static org.neo4j.io.pagecache.context.CursorContext.NULL_CONTEXT;
import static org.neo4j.io.pagecache.context.CursorContextFactory.NULL_CONTEXT_FACTORY;
import static org.neo4j.storageengine.AppendIndexProvider.UNKNOWN_APPEND_INDEX;
import static org.neo4j.token.api.TokenConstants.ANY_LABEL;
import static org.neo4j.token.api.TokenConstants.ANY_RELATIONSHIP_TYPE;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.function.Supplier;
import org.eclipse.collections.api.factory.Sets;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.neo4j.adversaries.Adversary;
import org.neo4j.adversaries.pagecache.AdversarialPageCache;
import org.neo4j.counts.CountsUpdater;
import org.neo4j.counts.CountsVisitor;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.io.pagecache.impl.muninn.StoreFile;
import org.neo4j.io.pagecache.tracing.DatabaseFlushEvent;
import org.neo4j.io.pagecache.tracing.PageCacheTracer;
import org.neo4j.logging.NullLogProvider;
import org.neo4j.test.OnDemandJobScheduler;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.pagecache.PageCacheExtension;
import org.neo4j.test.utils.TestDirectory;

@PageCacheExtension
class NonTransactionalCountsStoreTest {
    private static final int LABEL = 3;
    private static final int TYPE = 5;

    @Inject
    private TestDirectory directory;

    @Inject
    private PageCache pageCache;

    @Inject
    private FileSystemAbstraction fs;

    private final AtomicLong lastClosedBatch = new AtomicLong();
    private final OnDemandJobScheduler scheduler = new OnDemandJobScheduler();
    private volatile boolean failing;
    private NonTransactionalCountsStore store;

    @AfterEach
    void close() {
        if (store != null) {
            store.close();
        }
    }

    @Test
    void shouldSeeIncrementImmediately() {
        store = open();
        assertThat(store.nodeCount(LABEL, NULL_CONTEXT)).isZero();
        try (var updater = store.updater(2, true, NULL_CONTEXT)) {
            updater.incrementNodeCount(LABEL, 5);
            updater.incrementRelationshipCount(ANY_LABEL, TYPE, LABEL, 2);
        }
        assertThat(store.nodeCount(LABEL, NULL_CONTEXT)).isEqualTo(5);
        assertThat(store.relationshipCount(ANY_LABEL, TYPE, LABEL, NULL_CONTEXT))
                .isEqualTo(2);
        assertThat(store.relationshipCount(LABEL, TYPE, ANY_LABEL, NULL_CONTEXT))
                .isZero();
    }

    @Test
    void shouldClampNegativesOnReadAndMerge() {
        store = open();
        add(LABEL, -3);
        assertThat(store.nodeCount(LABEL, NULL_CONTEXT)).isZero();
        checkpoint();
        assertThat(store.nodeCount(LABEL, NULL_CONTEXT)).isZero();
        add(LABEL, 2);
        assertThat(store.nodeCount(LABEL, NULL_CONTEXT)).isEqualTo(2);

        add(LABEL, 3);
        checkpoint();
        add(LABEL, -8);
        checkpoint();
        assertThat(store.nodeCount(LABEL, NULL_CONTEXT)).isZero();
        add(LABEL, 1);
        assertThat(store.nodeCount(LABEL, NULL_CONTEXT)).isEqualTo(1);
    }

    @Test
    void shouldVisitCheckpointedAndPendingCounts() {
        store = open();
        add(LABEL, 2);
        add(LABEL + 1, 4);
        checkpoint();
        add(LABEL, 3);
        add(LABEL + 2, 1);
        add(LABEL + 3, -1);
        try (var updater = store.updater(2, true, NULL_CONTEXT)) {
            updater.incrementRelationshipCount(LABEL, TYPE, ANY_LABEL, 6);
        }

        assertThat(collect(visitor -> store.accept(visitor, NULL_CONTEXT)))
                .isEqualTo(Map.of(
                        NonTxCountKey.node(LABEL), 5L,
                        NonTxCountKey.node(LABEL + 1), 4L,
                        NonTxCountKey.node(LABEL + 2), 1L,
                        NonTxCountKey.relationship(LABEL, TYPE, ANY_LABEL), 6L));
    }

    @Test
    void shouldKeepTotalsOutOfPendingDeltas() {
        store = open();
        try (var updater = store.updater(2, true, NULL_CONTEXT)) {
            updater.incrementNodeCount(ANY_LABEL, 5);
            updater.incrementRelationshipCount(ANY_LABEL, ANY_RELATIONSHIP_TYPE, ANY_LABEL, 3);
        }
        assertThat(store.nodeCount(ANY_LABEL, NULL_CONTEXT)).isEqualTo(5);
        assertThat(store.relationshipCount(ANY_LABEL, ANY_RELATIONSHIP_TYPE, ANY_LABEL, NULL_CONTEXT))
                .isEqualTo(3);
        assertThat(store.pendingKeys()).isZero();

        var expected = Map.of(
                NonTxCountKey.node(ANY_LABEL), 5L,
                NonTxCountKey.relationship(ANY_LABEL, ANY_RELATIONSHIP_TYPE, ANY_LABEL), 3L);
        assertThat(collect(visitor -> store.accept(visitor, NULL_CONTEXT))).isEqualTo(expected);
        checkpoint();
        assertThat(collect(visitor -> store.accept(visitor, NULL_CONTEXT))).isEqualTo(expected);
    }

    @Test
    void shouldPersistTotalsWithoutTreeChanges() {
        store = open();
        checkpoint();
        add(ANY_LABEL, 4);
        checkpoint();
        store.close();

        store = open();
        assertThat(store.nodeCount(ANY_LABEL, NULL_CONTEXT)).isEqualTo(4);
    }

    @Test
    void shouldPersistCountsAndSelectUpdatersByWatermark() {
        store = open();
        add(LABEL, 7);
        add(ANY_LABEL, 9);
        try (var updater = store.updater(2, true, NULL_CONTEXT)) {
            updater.incrementRelationshipCount(ANY_LABEL, ANY_RELATIONSHIP_TYPE, ANY_LABEL, 4);
        }
        lastClosedBatch.set(17);
        checkpoint();
        add(LABEL, 100);
        add(ANY_LABEL, 100);
        store.close();

        store = open(pageCache, true, Integer.MAX_VALUE);
        assertPersistedCounts();
        store.close();

        store = open();
        assertPersistedCounts();
        assertApplied("updater", () -> store.updater(1, true, NULL_CONTEXT), 1);
        assertApplied("recovery at 17", () -> store.recoveryUpdater(1, 17, true, NULL_CONTEXT), 0);
        assertApplied("recovery at 18", () -> store.recoveryUpdater(1, 18, true, NULL_CONTEXT), 1);
        assertApplied(
                "recovery at unknown", () -> store.recoveryUpdater(1, UNKNOWN_APPEND_INDEX, true, NULL_CONTEXT), 1);
        assertApplied("reverse recovery", () -> store.reverseRecoveryUpdater(1, NULL_CONTEXT), 0);
        assertApplied(
                "incomplete reverse at 17", () -> store.incompleteReverseRecoveryUpdater(1, 17, NULL_CONTEXT), -1);
        assertApplied("incomplete reverse at 18", () -> store.incompleteReverseRecoveryUpdater(1, 18, NULL_CONTEXT), 0);
        assertApplied(
                "incomplete reverse at unknown",
                () -> store.incompleteReverseRecoveryUpdater(1, UNKNOWN_APPEND_INDEX, NULL_CONTEXT),
                0);
        assertApplied("rollback", () -> store.rollbackUpdater(1, NULL_CONTEXT), -1);
    }

    @Test
    void shouldRecreateCorruptFile() throws IOException {
        store = open();
        add(LABEL, 7);
        add(ANY_LABEL, 7);
        checkpoint();
        store.close();
        try (var channel = fs.write(storeFile().baseSegment())) {
            var garbage = new byte[pageCache.pageSize() * 3];
            Arrays.fill(garbage, (byte) 0xFF);
            channel.writeAll(ByteBuffer.wrap(garbage));
        }

        store = open();
        assertThat(store.nodeCount(LABEL, NULL_CONTEXT)).isZero();
        assertThat(store.nodeCount(ANY_LABEL, NULL_CONTEXT)).isZero();
        add(LABEL, 2);
        add(ANY_LABEL, 2);
        checkpoint();
        store.close();

        store = open();
        assertThat(store.nodeCount(LABEL, NULL_CONTEXT)).isEqualTo(2);
        assertThat(store.nodeCount(ANY_LABEL, NULL_CONTEXT)).isEqualTo(2);
    }

    @Test
    void shouldReturnZerosInReadOnlyModeWithoutFile() {
        store = open(pageCache, true, Integer.MAX_VALUE);
        assertThat(store.nodeCount(LABEL, NULL_CONTEXT)).isZero();
        assertThat(collect(visitor -> store.accept(visitor, NULL_CONTEXT))).isEmpty();
        checkpoint();
        assertThat(fs.fileExists(storeFile().baseSegment())).isFalse();
    }

    @Test
    void shouldReturnPendingDeltasWhenTreeReadFails() {
        store = openFailable();
        add(LABEL, 5);
        checkpoint();
        add(LABEL, 3);

        failing = true;
        assertThat(store.nodeCount(LABEL, NULL_CONTEXT)).isEqualTo(3);
        assertThat(collect(visitor -> store.accept(visitor, NULL_CONTEXT)))
                .containsEntry(NonTxCountKey.node(LABEL), 3L);
        failing = false;
    }

    @Test
    void shouldKeepWatermarkWhenDrainFails() {
        store = openFailable();
        lastClosedBatch.set(5);
        checkpoint();
        add(LABEL, 1);
        lastClosedBatch.set(9);

        failing = true;
        checkpoint();
        failing = false;
        assertThat(store.recoveryUpdater(1, 6, true, NULL_CONTEXT)).isNotSameAs(CountsUpdater.NO_OP_UPDATER);

        checkpoint();
        assertThat(store.recoveryUpdater(1, 6, true, NULL_CONTEXT)).isSameAs(CountsUpdater.NO_OP_UPDATER);
    }

    @Test
    void shouldRemoveDrainedCountersOnCheckpoint() {
        store = open();
        add(LABEL, 5);
        add(LABEL + 1, 1);
        assertThat(store.pendingKeys()).isEqualTo(2);
        checkpoint();
        assertThat(store.pendingKeys()).isZero();
        assertThat(store.nodeCount(LABEL, NULL_CONTEXT)).isEqualTo(5);
    }

    @Test
    void shouldScheduleOneBackgroundDrainWhenOverCap() {
        store = open(1);
        add(LABEL, 5);
        checkpoint();
        add(LABEL, 2);
        assertThat(scheduler.getJobs()).isEmpty();
        add(LABEL + 1, 3);
        add(LABEL + 2, -1);
        assertThat(scheduler.getJobs()).hasSize(1);
        var before = collect(visitor -> store.accept(visitor, NULL_CONTEXT));

        scheduler.runJob();
        assertThat(store.pendingKeys()).isZero();
        assertThat(scheduler.getJobs()).isEmpty();
        assertThat(collect(visitor -> store.accept(visitor, NULL_CONTEXT)))
                .isEqualTo(before)
                .isEqualTo(Map.of(NonTxCountKey.node(LABEL), 7L, NonTxCountKey.node(LABEL + 1), 3L));
    }

    @Test
    void shouldDropPendingDeltasAndKeepWatermarkWhenBackgroundDrainFails() {
        store = openFailable(1);
        add(LABEL, 5);
        lastClosedBatch.set(5);
        checkpoint();
        add(LABEL, 3);
        add(LABEL + 1, 1);
        lastClosedBatch.set(9);

        failing = true;
        scheduler.runJob();
        failing = false;
        assertThat(store.pendingKeys()).isZero();
        assertThat(store.nodeCount(LABEL, NULL_CONTEXT)).isEqualTo(5);
        assertThat(store.recoveryUpdater(1, 6, true, NULL_CONTEXT)).isNotSameAs(CountsUpdater.NO_OP_UPDATER);
    }

    @Test
    void shouldNotDrainAfterClose() {
        store = open(1);
        add(LABEL, 1);
        add(LABEL + 1, 1);
        assertThat(scheduler.getJobs()).hasSize(1);
        store.close();

        scheduler.runJob();
        assertThat(store.pendingKeys()).isEqualTo(2);
    }

    private void assertPersistedCounts() {
        assertThat(store.nodeCount(LABEL, NULL_CONTEXT)).isEqualTo(7);
        assertThat(store.nodeCount(ANY_LABEL, NULL_CONTEXT)).isEqualTo(9);
        assertThat(store.relationshipCount(ANY_LABEL, ANY_RELATIONSHIP_TYPE, ANY_LABEL, NULL_CONTEXT))
                .isEqualTo(4);
    }

    private void assertApplied(String description, Supplier<CountsUpdater> updater, int sign) {
        for (int label : new int[] {LABEL, ANY_LABEL}) {
            long before = store.nodeCount(label, NULL_CONTEXT);
            add(label, 100);
            try (var applied = updater.get()) {
                applied.incrementNodeCount(label, 10);
            }
            assertThat(store.nodeCount(label, NULL_CONTEXT) - before)
                    .as(description + ", label " + label)
                    .isEqualTo(100 + sign * 10L);
        }
    }

    private void add(int label, long delta) {
        try (CountsUpdater updater = store.updater(2, true, NULL_CONTEXT)) {
            updater.incrementNodeCount(label, delta);
        }
    }

    private void checkpoint() {
        store.checkpoint(DatabaseFlushEvent.NULL, EMPTY_ASYNC_BLOCK_ACCESSOR, NULL_CONTEXT);
    }

    private NonTransactionalCountsStore open() {
        return open(Integer.MAX_VALUE);
    }

    private NonTransactionalCountsStore open(int maxPendingKeys) {
        return open(pageCache, false, maxPendingKeys);
    }

    private NonTransactionalCountsStore openFailable() {
        return openFailable(Integer.MAX_VALUE);
    }

    private NonTransactionalCountsStore openFailable(int maxPendingKeys) {
        var adversary = mock(Adversary.class, invocation -> {
            if (failing) {
                throw new IOException("injected");
            }
            return RETURNS_DEFAULTS.answer(invocation);
        });
        return open(new AdversarialPageCache(pageCache, adversary), false, maxPendingKeys);
    }

    private NonTransactionalCountsStore open(PageCache pageCache, boolean readOnly, int maxPendingKeys) {
        return new NonTransactionalCountsStore(
                pageCache,
                fs,
                storeFile(),
                immediate(),
                readOnly,
                NULL_CONTEXT_FACTORY,
                PageCacheTracer.NULL,
                "db",
                NullLogProvider.getInstance(),
                Sets.immutable.empty(),
                lastClosedBatch::get,
                scheduler,
                maxPendingKeys);
    }

    private StoreFile storeFile() {
        return new StoreFile(directory.file("counts"));
    }

    private static Map<NonTxCountKey, Long> collect(Consumer<CountsVisitor> source) {
        var result = new HashMap<NonTxCountKey, Long>();
        source.accept(new CountsVisitor() {
            @Override
            public void visitNodeCount(int labelId, long count) {
                assertThat(result.put(NonTxCountKey.node(labelId), count)).isNull();
            }

            @Override
            public void visitRelationshipCount(int startLabelId, int typeId, int endLabelId, long count) {
                assertThat(result.put(NonTxCountKey.relationship(startLabelId, typeId, endLabelId), count))
                        .isNull();
            }
        });
        return result;
    }
}
