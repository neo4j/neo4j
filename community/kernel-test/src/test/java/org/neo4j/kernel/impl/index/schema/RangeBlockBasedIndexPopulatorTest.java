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
package org.neo4j.kernel.impl.index.schema;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assumptions.assumeThat;
import static org.neo4j.io.pagecache.context.CursorContext.NULL_CONTEXT;
import static org.neo4j.kernel.impl.api.index.PhaseTracker.nullInstance;
import static org.neo4j.kernel.impl.index.schema.BlockBasedIndexPopulator.NO_MONITOR;
import static org.neo4j.memory.EmptyMemoryTracker.INSTANCE;
import static org.neo4j.test.Race.throwing;
import static org.neo4j.values.storable.Values.longValue;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Random;
import java.util.concurrent.atomic.AtomicLong;
import org.eclipse.collections.api.factory.Sets;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.neo4j.configuration.Config;
import org.neo4j.configuration.GraphDatabaseInternalSettings;
import org.neo4j.index.internal.gbptree.Seeker;
import org.neo4j.internal.schema.IndexDescriptor;
import org.neo4j.internal.schema.IndexPrototype;
import org.neo4j.internal.schema.IndexType;
import org.neo4j.internal.schema.SchemaDescriptors;
import org.neo4j.io.memory.ByteBufferFactory;
import org.neo4j.kernel.api.exceptions.index.IndexEntryConflictException;
import org.neo4j.kernel.api.index.IndexEntryConflictHandler;
import org.neo4j.kernel.api.index.IndexPopulator;
import org.neo4j.kernel.api.index.IndexSample;
import org.neo4j.kernel.api.schema.SchemaTestUtil;
import org.neo4j.logging.NullLogProvider;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.storageengine.api.EagerValueIndexEntryUpdate;
import org.neo4j.storageengine.api.IndexEntryUpdate;
import org.neo4j.storageengine.api.ValueIndexEntryUpdate;
import org.neo4j.test.Race;
import org.neo4j.test.RandomSupport;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.RandomSupportExtension;
import org.neo4j.values.ElementIdMapper;
import org.neo4j.values.storable.LongValue;

@RandomSupportExtension
class RangeBlockBasedIndexPopulatorTest extends GenericBlockBasedIndexPopulatorTest<RangeKey> {

    @Inject
    private RandomSupport random;

    @Override
    IndexType indexType() {
        return IndexType.RANGE;
    }

    @Override
    BlockBasedIndexPopulator<RangeKey> instantiatePopulator(
            BlockBasedIndexPopulator.Monitor monitor,
            ByteBufferFactory bufferFactory,
            MemoryTracker memoryTracker,
            IndexPopulator.Configuration configuration)
            throws IOException {
        return instantiatePopulator(
                INDEX_DESCRIPTOR,
                monitor,
                bufferFactory,
                memoryTracker,
                configuration,
                Config.defaults(GraphDatabaseInternalSettings.index_populator_merge_factor, 2));
    }

    private BlockBasedIndexPopulator<RangeKey> instantiatePopulator(
            IndexDescriptor descriptor,
            BlockBasedIndexPopulator.Monitor monitor,
            ByteBufferFactory bufferFactory,
            MemoryTracker memoryTracker,
            IndexPopulator.Configuration configuration,
            Config config)
            throws IOException {
        RangeLayout layout = layout();
        RangeBlockBasedIndexPopulator populator = new RangeBlockBasedIndexPopulator(
                databaseIndexContext,
                indexFiles,
                layout,
                descriptor,
                false,
                bufferFactory,
                config,
                memoryTracker,
                TOKEN_NAME_LOOKUP,
                ElementIdMapper.PLACEHOLDER,
                monitor,
                Sets.immutable.empty(),
                NullLogProvider.getInstance(),
                configuration);
        populator.create();
        return populator;
    }

    @Override
    RangeLayout layout() {
        return new RangeLayout(1);
    }

    @ParameterizedTest
    @CsvSource({
        "1,false,true,1",
        "2,false,true,1",
        "4,false,true,1",
        "1,false,true,4",
        "2,false,true,7",
        "4,false,true,16",
        "1,true,true,1",
        "2,true,true,1",
        "4,true,true,4",
        "1,false,false,4",
        "4,true,false,4"
    })
    void shouldLetMultipleThreadsAddData(
            int threadSharingFactor, boolean legacyPartMerge, boolean sortedLoad, int sortedLoadRanges)
            throws IOException, IndexEntryConflictException {
        AtomicLong entriesMerged = new AtomicLong();
        var monitor = new BlockBasedIndexPopulator.Monitor.Adapter() {
            @Override
            public void entriesMerged(int entries) {
                entriesMerged.addAndGet(entries);
            }
        };
        Config config = Config.newBuilder()
                .set(GraphDatabaseInternalSettings.index_populator_merge_factor, 2)
                .set(GraphDatabaseInternalSettings.index_populator_legacy_part_merge, legacyPartMerge)
                .set(GraphDatabaseInternalSettings.index_populator_sorted_load, sortedLoad)
                .set(GraphDatabaseInternalSettings.index_populator_sorted_load_ranges, sortedLoadRanges)
                .set(GraphDatabaseInternalSettings.index_populator_sorted_load_min_range_size, 1L)
                .build();
        BlockBasedIndexPopulator<RangeKey> populator = instantiatePopulator(
                INDEX_DESCRIPTOR,
                monitor,
                SchemaTestUtil.defaultHeapBufferFactory(),
                INSTANCE,
                new IndexPopulator.Configuration(threadSharingFactor),
                config);
        try {
            // given
            int numThreads = 8;
            int numEntriesPerThread = 1_000;
            Race race = new Race();
            race.addContestants(
                    numThreads,
                    contestantId -> throwing(() -> {
                        Random localRandom = localRandom(contestantId);
                        List<EagerValueIndexEntryUpdate> batch = new ArrayList<>();
                        long dataId = contestantId;
                        for (int i = 0; i < numEntriesPerThread; i++, dataId += numThreads) {
                            batch.add(EagerValueIndexEntryUpdate.add(dataId, INDEX_DESCRIPTOR, longValue(dataId)));
                            if (localRandom.nextInt(20) == 0) {
                                populator.add(batch, NULL_CONTEXT);
                                batch = new ArrayList<>();
                            }
                        }
                        if (!batch.isEmpty()) {
                            populator.add(batch, NULL_CONTEXT);
                        }
                    }));
            race.goUnchecked();

            // when
            populator.scanCompleted(nullInstance, populationWorkScheduler, NULL_CONTEXT);

            // then
            RangeKey from = layout().newKey();
            RangeKey to = layout().newKey();
            layout().initializeAsLowest(from);
            layout().initializeAsHighest(to);
            try (Seeker<RangeKey, NullValue> seek = populator.tree.seek(from, to, NULL_CONTEXT)) {
                long max = numThreads * numEntriesPerThread;
                //                assertThat(entriesMerged.longValue()).isEqualTo(max);
                for (long nextExpected = 0; nextExpected < max; nextExpected++) {
                    assertThat(seek.next()).isEqualTo(true);
                    RangeKey key = seek.key();
                    assertThat(key.getEntityId()).isEqualTo(nextExpected);
                    assertThat(key.asValues()[0]).isEqualTo(longValue(nextExpected));
                }
                assertThat(seek.next()).isEqualTo(false);
            }
        } finally {
            populator.close(true, NULL_CONTEXT);
        }
    }

    @ParameterizedTest
    @CsvSource({
        "false,2,2000",
        "false,7,20000",
        "false,16,20000",
        "false,16,40",
        "true,2,2000",
        "true,7,20000",
        "true,16,20000",
        "true,16,40"
    })
    void shouldBuildTheSameIndexInKeyRangesAsInOne(boolean unique, int ranges, int entities) throws Exception {
        assumeThat(Runtime.getRuntime().availableProcessors())
                .as("CPU core count can influence the number of how many ranges are built")
                .isGreaterThan(1);

        IndexDescriptor descriptor = unique
                ? IndexPrototype.uniqueForSchema(SchemaDescriptors.forLabel(1, 1))
                        .withIndexType(IndexType.RANGE)
                        .withName("unique")
                        .materialise(1)
                : INDEX_DESCRIPTOR;
        List<IndexEntryUpdate> updates = new ArrayList<>();
        for (long entity = 0; entity < entities; entity++) {
            // a third of the entities on one value and the rest on few enough values to have many duplicates
            long value = random.nextInt(3) == 0 ? 0 : random.nextInt(1, Math.max(2, entities / 4));
            updates.add(EagerValueIndexEntryUpdate.add(entity, descriptor, longValue(value)));
        }
        Collections.shuffle(updates);

        PopulationResult inOne = populate(descriptor, updates, 1);
        PopulationResult inRanges = populate(descriptor, updates, ranges);

        List<String> expected = updates.stream()
                .map(update -> (ValueIndexEntryUpdate) update)
                .sorted(Comparator.comparingLong(
                                (ValueIndexEntryUpdate update) -> ((LongValue) update.values()[0]).longValue())
                        .thenComparingLong(ValueIndexEntryUpdate::getEntityId))
                .map(update -> update.getEntityId() + "=" + update.values()[0])
                .toList();
        if (!unique) {
            assertThat(inOne.entries).isEqualTo(expected);
            // Every entry counted, which is what the index header records for a key constraint check: the ranges
            // each write their own part of the tree and have to add to the one count.
            assertThat(inRanges.counted).isEqualTo(entities);
        }
        // A unique one deletes each duplicate it finds, and has to delete the same ones whichever way it was built.
        assertThat(inRanges.entries).isEqualTo(inOne.entries);
        assertThat(inRanges.conflicts).isEqualTo(inOne.conflicts);
        assertThat(inRanges.counted).isEqualTo(inOne.counted);
        if (unique) {
            assertThat(inRanges.conflicts)
                    .hasSize(entities
                            - (int) expected.stream()
                                    .map(entry -> entry.substring(entry.indexOf('=')))
                                    .distinct()
                                    .count());
        } else {
            assertThat(inRanges.sample).isEqualTo(inOne.sample);
        }
    }

    private PopulationResult populate(IndexDescriptor descriptor, List<IndexEntryUpdate> updates, int ranges)
            throws Exception {
        List<String> conflicts = new ArrayList<>();
        IndexEntryConflictHandler deleting = (first, other, values) -> {
            conflicts.add("%d,%d=%s".formatted(first, other, values[0]));
            return IndexEntryConflictHandler.IndexEntryConflictAction.DELETE;
        };
        var populator = instantiatePopulator(
                descriptor,
                NO_MONITOR,
                ByteBufferFactory.heapBufferFactory(SUFFICIENTLY_LARGE_BUFFER_SIZE),
                INSTANCE,
                IndexPopulator.DEFAULT_CONFIGURATION,
                Config.newBuilder()
                        .set(GraphDatabaseInternalSettings.index_populator_merge_factor, 2)
                        .set(GraphDatabaseInternalSettings.index_populator_sorted_load, true)
                        .set(GraphDatabaseInternalSettings.index_populator_sorted_load_ranges, ranges)
                        .set(GraphDatabaseInternalSettings.index_populator_sorted_load_min_range_size, 1L)
                        .build());
        try {
            int threads = 4;
            int chunkSize = updates.size() / threads;
            Race race = new Race();
            race.addContestants(
                    threads,
                    thread -> throwing(() -> {
                        Random localRandom = localRandom(thread);
                        int startOffset = chunkSize * thread;
                        List<IndexEntryUpdate> slice = updates.subList(startOffset, startOffset + chunkSize);
                        for (int from = 0; from < slice.size(); ) {
                            int to = Math.min(slice.size(), from + localRandom.nextInt(1, 200));
                            populator.add(slice.subList(from, to), NULL_CONTEXT);
                            from = to;
                        }
                    }));
            race.goUnchecked();

            populator.scanCompleted(nullInstance, populationWorkScheduler, deleting, NULL_CONTEXT);

            List<String> entries = new ArrayList<>();
            RangeKey from = layout().newKey();
            RangeKey to = layout().newKey();
            layout().initializeAsLowest(from);
            layout().initializeAsHighest(to);
            try (Seeker<RangeKey, NullValue> seek = populator.tree.seek(from, to, NULL_CONTEXT)) {
                while (seek.next()) {
                    entries.add(seek.key().getEntityId() + "=" + seek.key().asValues()[0]);
                }
            }
            return new PopulationResult(
                    entries,
                    conflicts,
                    descriptor.isUnique() ? null : populator.sample(NULL_CONTEXT),
                    populator.numberOfEntries.sum());
        } finally {
            populator.close(true, NULL_CONTEXT);
        }
    }

    private Random localRandom(int id) {
        return new Random(random.seed() + id);
    }

    private record PopulationResult(List<String> entries, List<String> conflicts, IndexSample sample, long counted) {}
}
