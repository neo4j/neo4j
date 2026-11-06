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
package org.neo4j.internal.blockformat;

import static org.assertj.core.api.Assertions.assertThat;
import static org.neo4j.configuration.BlockStorageSettings.dynamic_relationships_record_max_units;
import static org.neo4j.index.internal.gbptree.RecoveryCleanupWorkCollector.ignore;
import static org.neo4j.internal.blockformat.BareBoneSingleFileStore.lowWasteGranularIdSlotSizes;
import static org.neo4j.internal.blockformat.DynamicStore.SLOT_SIZE_GROWTH_FACTOR;
import static org.neo4j.internal.id.IdSequence.FLAG_FAVOR_SAME_PAGE;
import static org.neo4j.internal.id.IdSlotDistribution.slotDistribution;
import static org.neo4j.internal.id.IdUtils.idFromCombinedId;
import static org.neo4j.internal.id.IdUtils.numberOfIdsFromCombinedId;
import static org.neo4j.internal.id.indexed.IndexedIdGenerator.NO_MONITOR;
import static org.neo4j.io.pagecache.context.CursorContext.NULL_CONTEXT;
import static org.neo4j.io.pagecache.context.CursorContextFactory.NULL_CONTEXT_FACTORY;

import java.io.IOException;
import java.util.Arrays;
import java.util.BitSet;
import java.util.Random;
import java.util.stream.LongStream;
import org.eclipse.collections.api.factory.Sets;
import org.eclipse.collections.api.factory.primitive.LongLists;
import org.eclipse.collections.api.list.primitive.MutableLongList;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.neo4j.configuration.Config;
import org.neo4j.internal.id.FreeIds;
import org.neo4j.internal.id.IdGenerator;
import org.neo4j.internal.id.IdUtils;
import org.neo4j.internal.id.IdValidator;
import org.neo4j.internal.id.indexed.IndexedIdGenerator;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.io.pagecache.impl.muninn.StoreFile;
import org.neo4j.io.pagecache.tracing.PageCacheTracer;
import org.neo4j.test.OtherThreadExecutor;
import org.neo4j.test.Race;
import org.neo4j.test.RandomSupport;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.RandomSupportExtension;
import org.neo4j.test.extension.pagecache.EphemeralPageCacheExtension;
import org.neo4j.test.utils.TestDirectory;

@EphemeralPageCacheExtension
@RandomSupportExtension
class InMemoryXdIdGeneratorTest {
    @Inject
    private PageCache pageCache;

    @Inject
    private TestDirectory directory;

    @Inject
    private RandomSupport random;

    @Test
    void shouldMarkSkippedIdsAsDeleted() throws IOException {
        // given
        Config config = Config.defaults();
        int idsPerPage = 64;
        var numThreads = 4;
        MutableLongList[] expectedDeletedIds = new MutableLongList[numThreads];
        for (int i = 0; i < numThreads; i++) {
            expectedDeletedIds[i] = LongLists.mutable.empty();
        }
        long[] highAllocatedId = new long[numThreads];

        // when
        try (var xdIdGenerator =
                new InMemoryXdIdGenerator(instantiateActualIdGenerator(config, idsPerPage), idsPerPage, 50, 0)) {
            var race = new Race();
            race.addContestants(
                    numThreads,
                    c -> () -> {
                        var rng = new Random(random.seed() + c);
                        long prevId = -1;
                        int prevNumIds = 0;
                        int count = rng.nextInt(9000, 11_000);
                        for (int i = 0; i < count; i++) {
                            int numberOfIds = rng.nextInt(1, 10);
                            long id = xdIdGenerator
                                    .nextConsecutiveIdRange(numberOfIds, FLAG_FAVOR_SAME_PAGE, NULL_CONTEXT)
                                    .id();
                            if (prevId != -1 && page(id, idsPerPage) != page(prevId, idsPerPage)) {
                                long skippedId = prevId + prevNumIds;
                                int skippedIdOnPage = (int) (skippedId % idsPerPage);
                                if (skippedIdOnPage > 0) {
                                    int numSkippedIds = idsPerPage - skippedIdOnPage;
                                    expectedDeletedIds[c].add(
                                            IdUtils.combinedIdAndNumberOfIds(skippedId, numSkippedIds, false));
                                }
                            }
                            prevId = id;
                            prevNumIds = numberOfIds;
                        }
                        long leftOverId = prevId + prevNumIds;
                        if (leftOverId % idsPerPage > 0) {
                            int numberOfIds = (int) (idsPerPage - leftOverId % idsPerPage);
                            expectedDeletedIds[c].add(IdUtils.combinedIdAndNumberOfIds(leftOverId, numberOfIds, false));
                        }
                        highAllocatedId[c] = prevId + prevNumIds;
                    },
                    1);
            race.goUnchecked();
        }

        // then
        try (var actualIdGenerator = instantiateActualIdGenerator(config, idsPerPage)) {
            var allExpectedDeletedIds = buildExpectedDeletedIds(expectedDeletedIds, highAllocatedId, idsPerPage);
            try (var actualUnused = actualIdGenerator.notUsedIdsIterator()) {
                while (actualUnused.hasNext()) {
                    long id = actualUnused.next();
                    assertThat(allExpectedDeletedIds.get((int) id)).isTrue();
                    allExpectedDeletedIds.clear((int) id);
                }
            }
            assertThat(allExpectedDeletedIds.cardinality()).isZero();
        }
    }

    @Test
    void shouldAllocateTheReservedId() throws IOException {
        // given
        Config config = Config.defaults();
        int idsPerPage = 128;
        long startPage = (IdValidator.INTEGER_MINUS_ONE / idsPerPage) - 1;
        try (var xdIdGenerator = new InMemoryXdIdGenerator(
                instantiateActualIdGenerator(config, idsPerPage), idsPerPage, 50, startPage)) {
            long id;
            boolean allocatedReservedId = false;
            do {
                // when
                id = xdIdGenerator
                        .nextConsecutiveIdRange(1, FLAG_FAVOR_SAME_PAGE, NULL_CONTEXT)
                        .id();

                // then
                if (IdValidator.isReservedId(id)) {
                    allocatedReservedId = true;
                }
            } while (id < IdValidator.INTEGER_MINUS_ONE + 20);
            assertThat(allocatedReservedId).isTrue();
        }

        try (var actualIdGenerator = instantiateActualIdGenerator(config, idsPerPage)) {
            try (var actualUnused = actualIdGenerator.notUsedIdsIterator()) {
                while (actualUnused.hasNext()) {
                    long id = actualUnused.next();
                    assertThat(IdValidator.isReservedId(id)).isFalse();
                }
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void shouldDeleteIdsViaMarker(boolean deleteAndFree) throws IOException {
        // given
        var config = Config.defaults();
        int idsPerPage = 128;
        var expectedUsed = new BitSet();
        try (var xdIdGenerator =
                new InMemoryXdIdGenerator(instantiateActualIdGenerator(config, idsPerPage), idsPerPage, 50, 0)) {
            long[] allocations = new long[100];
            for (int i = 0; i < allocations.length; i++) {
                int numberOfIds = random.nextInt(1, idsPerPage);
                long id = xdIdGenerator
                        .nextConsecutiveIdRange(numberOfIds, FLAG_FAVOR_SAME_PAGE, NULL_CONTEXT)
                        .id();
                for (int ii = 0; ii < numberOfIds; ii++) {
                    expectedUsed.set((int) (id + ii));
                }
                allocations[i] = IdUtils.combinedIdAndNumberOfIds(id, numberOfIds, true);
            }

            // when
            try (var marker = xdIdGenerator.transactionalMarker(NULL_CONTEXT)) {
                for (long allocationToDelete : random.selection(allocations, 1, allocations.length / 2, false)) {
                    long id = idFromCombinedId(allocationToDelete);
                    int numberOfIds = numberOfIdsFromCombinedId(allocationToDelete);
                    if (deleteAndFree) {
                        marker.markDeletedAndFree(id, numberOfIds);
                    } else {
                        marker.markDeleted(id, numberOfIds);
                    }
                    for (int i = 0; i < numberOfIds; i++) {
                        expectedUsed.clear((int) (id + i));
                    }
                }
            }
        }

        // then
        try (var actualIdGenerator = instantiateActualIdGenerator(config, idsPerPage)) {
            var actualUsed = usedAsBitSet(actualIdGenerator);
            assertThat(actualUsed).isEqualTo(expectedUsed);
        }
    }

    @Test
    void shouldNotAffectHighIdOrLeftOversIfNoAllocation() throws Exception {
        // given
        var config = Config.defaults();
        int idsPerPage = 128;
        long[] ids = new long[5];
        try (var xdIdGenerator =
                new InMemoryXdIdGenerator(instantiateActualIdGenerator(config, idsPerPage), idsPerPage, 50, 0)) {
            for (int i = 0; i < ids.length; i++) {
                ids[i] = xdIdGenerator.nextId(NULL_CONTEXT);
            }
            try (var marker = xdIdGenerator.transactionalMarker(NULL_CONTEXT)) {
                for (long id : ids) {
                    marker.markUsed(id);
                }
            }

            try (var t2 = new OtherThreadExecutor("T2")) {
                t2.execute(() -> {
                    try (var marker = xdIdGenerator.transactionalMarker(NULL_CONTEXT)) {
                        marker.markDeleted(ids[0]);
                    }
                    return null;
                });
            }
        }

        try (var actualIdGenerator = instantiateActualIdGenerator(config, idsPerPage)) {
            assertThat(actualIdGenerator.getHighId())
                    .isEqualTo(LongStream.of(ids).max().getAsLong() + 1);
            try (var notUsedIds = actualIdGenerator.notUsedIdsIterator()) {
                assertThat(notUsedIds.hasNext()).isTrue();
                assertThat(notUsedIds.next()).isEqualTo(ids[0]);
                assertThat(notUsedIds.hasNext()).isFalse();
            }
        }
    }

    private BitSet usedAsBitSet(IdGenerator idGenerator) throws IOException {
        var unused = new BitSet();
        try (var actualUnused = idGenerator.notUsedIdsIterator()) {
            while (actualUnused.hasNext()) {
                long id = actualUnused.next();
                unused.set((int) id);
            }
        }
        return toUsed(unused, idGenerator.getHighId());
    }

    private BitSet toUsed(BitSet unused, long highId) {
        var used = new BitSet();
        used.set(0, (int) highId);

        int index = -1;
        do {
            index = unused.nextSetBit(index + 1);
            if (index != -1) {
                used.clear(index);
            }
        } while (index != -1);
        return used;
    }

    private IndexedIdGenerator instantiateActualIdGenerator(Config config, int idsPerPage) throws IOException {
        var idGenerator = new IndexedIdGenerator(
                pageCache,
                directory.getFileSystem(),
                new StoreFile(directory.file("id-file")),
                ignore(),
                BlockStoreIdType.XD_RELATIONSHIP,
                false,
                () -> 0L,
                Long.MAX_VALUE,
                false,
                config,
                "db",
                NULL_CONTEXT_FACTORY,
                NO_MONITOR,
                Sets.immutable.empty(),
                slotDistribution(
                        idsPerPage,
                        lowWasteGranularIdSlotSizes(
                                config.get(dynamic_relationships_record_max_units), SLOT_SIZE_GROWTH_FACTOR)),
                PageCacheTracer.NULL,
                true,
                true);
        idGenerator.start(FreeIds.NO_FREE_IDS, NULL_CONTEXT);
        return idGenerator;
    }

    private BitSet buildExpectedDeletedIds(
            MutableLongList[] expectedDeletedIds, long[] highAllocatedId, int idsPerPage) {
        long highestPage = figureOutHighestPage(highAllocatedId, idsPerPage);
        var ids = new BitSet();
        for (var part : expectedDeletedIds) {
            for (int i = 0; i < part.size(); i++) {
                long combinedId = part.get(i);
                long id = idFromCombinedId(combinedId);
                if (i < part.size() - 1 || page(id, idsPerPage) < highestPage) {
                    int numIds = numberOfIdsFromCombinedId(combinedId);
                    for (int j = 0; j < numIds; j++) {
                        ids.set((int) (id + j));
                    }
                }
            }
        }
        return ids;
    }

    private long figureOutHighestPage(long[] highAllocatedIds, int idsPerPage) {
        return Arrays.stream(highAllocatedIds)
                .map(id -> page(id, idsPerPage))
                .max()
                .getAsLong();
    }

    private static long page(long id, int idsPerPage) {
        return id / idsPerPage;
    }
}
