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
package org.neo4j.internal.blockformat.consistency;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.neo4j.internal.blockformat.StoreTestUtilities.blockStoresForLatestKernelVersion;
import static org.neo4j.io.pagecache.context.CursorContext.NULL_CONTEXT;

import java.io.IOException;
import java.util.function.BiConsumer;
import org.apache.logging.log4j.util.TriConsumer;
import org.eclipse.collections.api.factory.primitive.LongSets;
import org.eclipse.collections.api.set.primitive.LongSet;
import org.eclipse.collections.api.set.primitive.MutableLongSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.neo4j.configuration.Config;
import org.neo4j.consistency.checking.ConsistencyCheckMonitor;
import org.neo4j.consistency.checking.ConsistencyFlags;
import org.neo4j.consistency.report.ConsistencySummaryStatistics;
import org.neo4j.internal.blockformat.BlockDatabaseLayout;
import org.neo4j.internal.blockformat.Stores;
import org.neo4j.internal.helpers.progress.ProgressMonitorFactory;
import org.neo4j.internal.id.IdGenerator;
import org.neo4j.io.ByteUnit;
import org.neo4j.io.fs.EphemeralFileSystemAbstraction;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.io.pagecache.context.CursorContextFactory;
import org.neo4j.kernel.impl.api.index.IndexProviderMap;
import org.neo4j.logging.NullLog;
import org.neo4j.memory.EmptyMemoryTracker;
import org.neo4j.storageengine.api.cursor.StoreCursors;
import org.neo4j.storageengine.util.IdUpdateListener;
import org.neo4j.test.RandomSupport;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.RandomSupportExtension;
import org.neo4j.test.extension.pagecache.EphemeralPageCacheExtension;
import org.neo4j.test.utils.TestDirectory;
import org.neo4j.token.TokenHolders;
import org.neo4j.values.ElementIdMapper;

@EphemeralPageCacheExtension
@RandomSupportExtension
class IdGeneratorConsistencyCheckerTest {
    @Inject
    TestDirectory directory;

    @Inject
    EphemeralFileSystemAbstraction fs;

    @Inject
    PageCache pageCache;

    @Inject
    RandomSupport random;

    Stores stores;
    ConsistencySummaryStatistics concistency;
    BlockConsistencyChecker.Context context;

    @BeforeEach
    void setUp() throws IOException {
        BlockDatabaseLayout layout = BlockDatabaseLayout.ofFlat(directory.directory("db"));
        stores = blockStoresForLatestKernelVersion(fs, layout, pageCache).build();
        stores.start();
        concistency = new ConsistencySummaryStatistics();
        context = new BlockConsistencyChecker.Context(
                ConsistencyFlags.ALL,
                Config.defaults(),
                stores,
                mock(TokenHolders.class),
                ElementIdMapper.PLACEHOLDER,
                IndexProviderMap.EMPTY,
                BlockConsistencyChecker.configuration().withNumberOfThreads(10).withParallelWorkIdsPerChunk(3),
                NullLog.getInstance(),
                concistency,
                ProgressMonitorFactory.NONE,
                CursorContextFactory.NULL_CONTEXT_FACTORY,
                EmptyMemoryTracker.INSTANCE,
                ConsistencyCheckMonitor.NO_MONITOR);
    }

    @AfterEach
    void tearDown() {
        stores.close();
    }

    @Test
    void shouldFindConsistentX1() throws Exception {
        MutableLongSet usedInIdGenerator = LongSets.mutable.of(1, 5, 10);
        MutableLongSet unusedInStore = unusedFromUsed(usedInIdGenerator);
        testX1(usedInIdGenerator, unusedInStore, true);
    }

    @Test
    void shouldFindConsistentX1WithHigherIds() throws Exception {
        MutableLongSet usedInIdGenerator = LongSets.mutable.of(1, 5000, 30000);
        MutableLongSet unusedInStore = unusedFromUsed(usedInIdGenerator);
        testX1(usedInIdGenerator, unusedInStore, true);
    }

    @Test
    void shouldFindMismatchingX1StoreToGenerator() throws Exception {
        MutableLongSet usedInIdGenerator = LongSets.mutable.of(1, 5, 10);
        MutableLongSet unusedInStore = unusedFromUsed(usedInIdGenerator);
        unusedInStore.add(5);
        testX1(usedInIdGenerator, unusedInStore, false);
    }

    @Test
    void shouldFindMismatchingX1GeneratorToStore() throws Exception {
        MutableLongSet usedInIdGenerator = LongSets.mutable.of(1, 5, 10);
        MutableLongSet unusedInStore = unusedFromUsed(usedInIdGenerator);
        usedInIdGenerator.add(6);
        testX1(usedInIdGenerator, unusedInStore, false);
    }

    @Test
    void shouldFindConsistentXD() throws Exception {
        MutableLongSet usedInIdGenerator = LongSets.mutable.of(1, 5, 10);
        MutableLongSet usedInStore = LongSets.mutable.ofAll(usedInIdGenerator);
        testXD(usedInIdGenerator, usedInStore, true);
    }

    @Test
    void shouldFindConsistentXDWithHigherIds() throws Exception {
        MutableLongSet usedInIdGenerator = LongSets.mutable.of(1, 5000, 30000);
        MutableLongSet usedInStore = LongSets.mutable.ofAll(usedInIdGenerator);
        testXD(usedInIdGenerator, usedInStore, true);
    }

    @Test
    void shouldFindMismatchingXDStoreToGenerator() throws Exception {
        MutableLongSet usedInIdGenerator = LongSets.mutable.of(1, 5, 10);
        MutableLongSet usedInStore = LongSets.mutable.ofAll(usedInIdGenerator);
        usedInStore.add(6);
        testXD(usedInIdGenerator, usedInStore, false);
    }

    @Test
    void shouldFindMismatchingXDGeneratorToStore() throws Exception {
        MutableLongSet usedInIdGenerator = LongSets.mutable.of(1, 5, 10);
        MutableLongSet usedInStore = LongSets.mutable.ofAll(usedInIdGenerator);
        usedInIdGenerator.add(6);
        testXD(usedInIdGenerator, usedInStore, false);
    }

    @Test
    void shouldTestXDWithRandomids() throws Exception {
        MutableLongSet usedInIdGenerator = LongSets.mutable.of();
        MutableLongSet usedInStore = LongSets.mutable.of();
        for (int i = 0; i < 500; i++) {
            // 500 random values with a boundary on 100 seems to create matching sets ~30% of the time
            usedInIdGenerator.add(random.nextLong(100));
            usedInStore.add(random.nextLong(100));
        }
        testXD(usedInIdGenerator, usedInStore, usedInIdGenerator.equals(usedInStore));
    }

    private void testX1(LongSet usedInIdGenerator, LongSet unusedInStore, boolean expectConsistent) throws Exception {
        IdGenerator idGenerator = stores.x1Store.idGenerator();

        setupIdGenerator(idGenerator, usedInIdGenerator, Long.max(usedInIdGenerator.max(), unusedInStore.max()) + 1);
        IdGeneratorConsistencyChecker idChecker = new IdGeneratorConsistencyChecker(context, ByteUnit.mebiBytes(100));

        visitStore(idChecker, idChecker::visitUnusedX1, unusedInStore);

        idChecker.check();

        assertThat(concistency.isConsistent()).as(concistency.toString()).isEqualTo(expectConsistent);
    }

    private void testXD(LongSet usedInIdGenerator, LongSet usedInStore, boolean expectConsistent) throws Exception {
        IdGenerator idGenerator = stores.dynamicNodeStore.idGenerator();

        setupIdGenerator(idGenerator, usedInIdGenerator, Long.max(usedInIdGenerator.max(), usedInStore.max()) + 1);
        IdGeneratorConsistencyChecker idChecker = new IdGeneratorConsistencyChecker(context, ByteUnit.mebiBytes(100));

        visitStore(idChecker, idChecker::visitInUseNodeXD, usedInStore);

        idChecker.check();

        assertThat(concistency.isConsistent()).as(concistency.toString()).isEqualTo(expectConsistent);
    }

    private MutableLongSet unusedFromUsed(LongSet used) {
        long highId = used.max() + 1;
        MutableLongSet unused = LongSets.mutable.empty();
        for (long id = 0; id < highId; id++) {
            if (!used.contains(id)) {
                unused.add(id);
            }
        }
        return unused;
    }

    private void visitStore(
            IdGeneratorConsistencyChecker idChecker,
            TriConsumer<Long, Integer, StoreReader.VisitorContext> visit,
            LongSet ids)
            throws Exception {
        visitStore(idChecker, (id, context) -> visit.accept(id, 1, context), ids);
    }

    private void visitStore(
            IdGeneratorConsistencyChecker idChecker, BiConsumer<Long, StoreReader.VisitorContext> visit, LongSet ids)
            throws Exception {
        StoreReader.VisitorContext mock = mock(StoreReader.VisitorContext.class);
        try (AutoCloseable clients = idChecker.instantiateThreadLocalResource(
                NULL_CONTEXT, StoreCursors.NULL, StoreReader.Visitor.Stage.SPARSE, -1, -1)) {
            doReturn(clients).when(mock).threadLocalResource(any());
            ids.forEach(id -> visit.accept(id, mock));
        }
    }

    void setupIdGenerator(IdGenerator idGenerator, LongSet usedIds, long highId) {
        idGenerator.setHighId(highId);
        idGenerator.markHighestWrittenAtHighId();
        usedIds.forEach(id -> IdUpdateListener.DIRECT.markIdAsUsed(idGenerator, id, 1, NULL_CONTEXT));
        unusedFromUsed(usedIds).forEach(id -> IdUpdateListener.DIRECT.markIdAsUnused(idGenerator, id, 1, NULL_CONTEXT));
        for (long id = usedIds.max() + 1; id < highId; id++) {
            IdUpdateListener.DIRECT.markIdAsUnused(idGenerator, id, 1, NULL_CONTEXT);
        }
    }
}
