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
package org.neo4j.internal.blockformat.importer;

import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.neo4j.internal.batchimport.cache.NumberArrayFactories.OFF_HEAP;
import static org.neo4j.internal.blockformat.RelationshipId.MAX_LOCAL_ID;
import static org.neo4j.internal.blockformat.importer.NodeRelationshipData.NUM_REL_ID_SLOTS;
import static org.neo4j.internal.blockformat.importer.NodeRelationshipData.longArraySupplier;
import static org.neo4j.io.pagecache.PageCache.PAGE_SIZE;
import static org.neo4j.io.pagecache.context.CursorContext.NULL_CONTEXT;
import static org.neo4j.test.Race.throwing;

import java.io.IOException;
import java.nio.file.OpenOption;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.eclipse.collections.api.factory.Lists;
import org.eclipse.collections.api.factory.primitive.IntIntMaps;
import org.eclipse.collections.api.factory.primitive.LongObjectMaps;
import org.eclipse.collections.api.factory.primitive.LongSets;
import org.eclipse.collections.api.map.primitive.IntIntMap;
import org.eclipse.collections.api.map.primitive.MutableIntIntMap;
import org.eclipse.collections.api.map.primitive.MutableLongObjectMap;
import org.eclipse.collections.api.set.ImmutableSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.neo4j.batchimport.api.input.ResumableStateData;
import org.neo4j.batchimport.api.input.ResumableStateData.ResumableStateDataBuilder;
import org.neo4j.internal.blockformat.RelationshipId;
import org.neo4j.internal.blockformat.RelationshipId.LocalScheme;
import org.neo4j.internal.blockformat.importer.NodeIdRange.Range;
import org.neo4j.internal.blockformat.importer.RelationshipIdAllocation.IdAllocator;
import org.neo4j.internal.id.IdSequence;
import org.neo4j.io.IOUtils;
import org.neo4j.io.async.AsyncBlockAccessor;
import org.neo4j.io.pagecache.DelegatingPageCache;
import org.neo4j.io.pagecache.DelegatingPagedFile;
import org.neo4j.io.pagecache.IOController;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.io.pagecache.PagedFile;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.io.pagecache.impl.muninn.EvictionBouncer;
import org.neo4j.io.pagecache.impl.muninn.MuninnPageCache;
import org.neo4j.io.pagecache.impl.muninn.StoreFile;
import org.neo4j.io.pagecache.impl.muninn.VersionStorage;
import org.neo4j.io.pagecache.segment.FileSegmentTracker;
import org.neo4j.io.pagecache.tracing.FileFlushEvent;
import org.neo4j.memory.EmptyMemoryTracker;
import org.neo4j.test.Race;
import org.neo4j.test.RandomSupport;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.RandomSupportExtension;
import org.neo4j.test.extension.testdirectory.TestDirectoryExtension;
import org.neo4j.test.scheduler.ThreadPoolJobScheduler;
import org.neo4j.test.utils.TestDirectory;
import org.neo4j.util.concurrent.Futures;

@TestDirectoryExtension
@RandomSupportExtension
class RelationshipIdAllocationTest {

    private static final long HIGH_NODE_ID = 100L;
    // with the NUM_REL_ID_SLOTS being used to determine slots (via modulo) going higher than this makes the tracking
    // very difficult as different types collapse to the same slot
    private static final int HIGH_REL_ID = NUM_REL_ID_SLOTS;

    @Inject
    private TestDirectory directory;

    @Inject
    private RandomSupport random;

    private PageCache pageCache;
    private ThreadPoolJobScheduler jobScheduler;
    private ImportFilesDataManager filesDataManager;

    @BeforeEach
    void startPageCache() {
        jobScheduler = new ThreadPoolJobScheduler();
        pageCache = new MuninnPageCache(directory.getFileSystem(), jobScheduler, MuninnPageCache.forPages(10_000));
        filesDataManager = ImportFilesDataManager.create(directory.getFileSystem(), directory.homePath());
    }

    @AfterEach
    void closePageCache() throws IOException {
        IOUtils.closeAll(pageCache, jobScheduler);
    }

    @Test
    void doNotAllowMoreAllocatorsToBeCreatedThanRanges() throws IOException {
        var nodeIdRange = NodeIdRange.fromNumRanges(HIGH_NODE_ID, 2);
        try (var idAllocators = new RelationshipIdAllocation(
                directory.getFileSystem(),
                pageCache,
                PAGE_SIZE,
                directory.homePath(),
                nodeIdRange.numRanges(),
                nodeIdRange,
                OFF_HEAP,
                new MappedIds(),
                EmptyMemoryTracker.INSTANCE,
                CursorContext.NULL_CONTEXT)) {
            for (int i = 0; i < nodeIdRange.numRanges(); i++) {
                idAllocators.createAllocator(nodeIdRange.range(i), CursorContext.NULL_CONTEXT);
            }

            assertThatThrownBy(() -> idAllocators.createAllocator(nodeIdRange.range(0), CursorContext.NULL_CONTEXT))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("No free NodeRelationshipData");
        }
    }

    @ParameterizedTest
    @MethodSource
    void onlyHandleRangeForCorrectNodeIdRange(Range badRange) throws IOException {
        var nodeIdRange = NodeIdRange.fromNumRanges(HIGH_NODE_ID, 2);
        try (var idAllocators = new RelationshipIdAllocation(
                directory.getFileSystem(),
                pageCache,
                PAGE_SIZE,
                directory.homePath(),
                nodeIdRange.numRanges(),
                nodeIdRange,
                OFF_HEAP,
                new MappedIds(),
                EmptyMemoryTracker.INSTANCE,
                CursorContext.NULL_CONTEXT)) {

            assertThatThrownBy(() -> idAllocators.createAllocator(badRange, NULL_CONTEXT))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContainingAll(
                            "Range provided",
                            badRange.toString(),
                            "is not valid as it does not align with this allocators NodeIdRange",
                            nodeIdRange.toString());
        }
    }

    @Test
    void shouldWriteAndRead() throws IOException {
        var nodeIdRange = NodeIdRange.fromNumRanges(HIGH_NODE_ID, 2);

        var mappedIdAllocator = new MappedIds();
        RelationshipIdTracking trackedRelationships;
        try (var idAllocators = new RelationshipIdAllocation(
                directory.getFileSystem(),
                pageCache,
                PAGE_SIZE,
                directory.homePath(),
                nodeIdRange.numRanges(),
                nodeIdRange,
                OFF_HEAP,
                mappedIdAllocator,
                EmptyMemoryTracker.INSTANCE,
                CursorContext.NULL_CONTEXT)) {
            var range = nodeIdRange.range(0);
            try (var allocator = idAllocators.createAllocator(range, NULL_CONTEXT)) {
                trackedRelationships = testWriteAndRead(range, allocator);
            }
        }

        assertTrackedRelationshipIds(nodeIdRange, mappedIdAllocator, trackedRelationships);
    }

    @Test
    void shouldWriteAcrossMultipleSlots() throws IOException {
        long startNodeId = 42L;
        int highRelId = 666;
        long endNodeId = 69L;
        var nodeIdRange = NodeIdRange.fromNumRanges(HIGH_NODE_ID, 2);

        long totalMappedRelationshipIds = 0L;
        var mappedIdAllocator = new MappedIds();
        try (var idAllocators = new RelationshipIdAllocation(
                directory.getFileSystem(),
                pageCache,
                PAGE_SIZE,
                directory.homePath(),
                nodeIdRange.numRanges(),
                nodeIdRange,
                OFF_HEAP,
                mappedIdAllocator,
                EmptyMemoryTracker.INSTANCE,
                CursorContext.NULL_CONTEXT)) {
            var range = nodeIdRange.range(0);
            try (var allocator = idAllocators.createAllocator(range, NULL_CONTEXT)) {
                var maxLocalIds = new int[NodeRelationshipData.NUM_REL_ID_SLOTS];
                var localIdCounts = new int[NodeRelationshipData.NUM_REL_ID_SLOTS];
                var relationshipIds = LongSets.mutable.empty();
                for (int i = 0; i < highRelId; i++) {
                    var slotId = i % maxLocalIds.length;
                    localIdCounts[slotId]++;

                    long id = allocator.nextId(startNodeId, i, endNodeId);
                    relationshipIds.add(id);
                    assertThat(RelationshipId.isMapped(id)).isFalse();
                    var scheme = LocalScheme.decode(id);
                    assertThat(scheme).isNotNull();
                    maxLocalIds[slotId] = Math.max(scheme.localId(id), maxLocalIds[slotId]);
                }

                assertThat(relationshipIds.toArray()).hasSize(highRelId);
                // the +1 is because highId+1 = num IDs
                assertThat(IntStream.of(maxLocalIds)
                                .map(maxLocalId -> maxLocalId + 1)
                                .sum())
                        .isEqualTo(highRelId);
                assertThat(IntStream.of(localIdCounts).sum()).isEqualTo(highRelId);
            }
        }

        assertThat(mappedIdAllocator.idSequence.get()).isEqualTo(totalMappedRelationshipIds);
    }

    @Test
    void shouldAllocateBothSidesBeforeUsingMappedIds() throws IOException {
        long startNodeId = 42L;
        int type = 3;
        long endNodeId = 69L;

        var nodeIdRange = NodeIdRange.fromNumRanges(HIGH_NODE_ID, 1);
        var mappedIdAllocator = new MappedIds();
        try (var idAllocators = new RelationshipIdAllocation(
                directory.getFileSystem(),
                pageCache,
                PAGE_SIZE,
                directory.homePath(),
                nodeIdRange.numRanges(),
                nodeIdRange,
                OFF_HEAP,
                mappedIdAllocator,
                EmptyMemoryTracker.INSTANCE,
                CursorContext.NULL_CONTEXT)) {
            try (var allocator = idAllocators.createAllocator(nodeIdRange.range(0), NULL_CONTEXT)) {
                for (int i = 0; i < MAX_LOCAL_ID; i++) {
                    long relationshipId = allocator.nextId(startNodeId, type, endNodeId);
                    assertThat(RelationshipId.isMapped(relationshipId)).isFalse();
                    assertThat(LocalScheme.decode(relationshipId).isOutgoing())
                            .as("should NOT have exhausted all the outgoing IDs: " + i)
                            .isTrue();
                }

                for (int i = 0; i < MAX_LOCAL_ID; i++) {
                    long relationshipId = allocator.nextId(startNodeId, type, endNodeId);
                    assertThat(RelationshipId.isMapped(relationshipId)).isFalse();
                    assertThat(LocalScheme.decode(relationshipId).isOutgoing())
                            .as("should have exhausted all the outgoing IDs and flipped to incoming IDs")
                            .isFalse();
                }

                long currentMaxMappedId = mappedIdAllocator.idSequence.get();
                long localRelationshipId = allocator.nextId(startNodeId, type, endNodeId);
                assertThat(RelationshipId.isMapped(localRelationshipId))
                        .as("should have exhausted all the outgoing AND incoming IDs")
                        .isTrue();
                assertThat(mappedIdAllocator.idSequence.get())
                        .as("should have allocated a mapped ID")
                        .isEqualTo(currentMaxMappedId + 1);
            }
        }
    }

    @Test
    void shouldWriteToPageBackedFile() throws IOException {
        int workers = 2;
        var nodeIdRange = NodeIdRange.fromNumRanges(HIGH_NODE_ID, workers * 2);
        var mappedIdAllocator = new MappedIds();
        try (var idAllocators = new RelationshipIdAllocation(
                directory.getFileSystem(),
                pageCache,
                PAGE_SIZE,
                directory.homePath(),
                2,
                nodeIdRange,
                OFF_HEAP,
                mappedIdAllocator,
                EmptyMemoryTracker.INSTANCE,
                CursorContext.NULL_CONTEXT)) {
            var range = nodeIdRange.range(0);
            try (var allocator = idAllocators.createAllocator(range, NULL_CONTEXT)) {
                long startNodeId = range.fromInclusive() + 3;
                int type = 3;
                long endNodeId = nodeIdRange.range(workers).fromInclusive() + 3;

                for (int i = 0; i < MAX_LOCAL_ID; i++) {
                    long relationshipId = allocator.nextId(startNodeId, type, endNodeId);
                    assertThat(RelationshipId.isMapped(relationshipId)).isFalse();
                    assertThat(LocalScheme.decode(relationshipId).isOutgoing())
                            .as("should NOT have exhausted all the outgoing IDs: " + i)
                            .isTrue();
                }

                for (int i = 0; i < MAX_LOCAL_ID; i++) {
                    long relationshipId = allocator.nextId(startNodeId, type, endNodeId);
                    assertThat(RelationshipId.isMapped(relationshipId)).isFalse();
                    assertThat(LocalScheme.decode(relationshipId).isOutgoing())
                            .as("should have exhausted all the outgoing IDs and flipped to incoming IDs")
                            .isFalse();
                }

                long currentMaxMappedId = mappedIdAllocator.idSequence.get();
                long localRelationshipId = allocator.nextId(startNodeId, type, endNodeId);
                assertThat(RelationshipId.isMapped(localRelationshipId))
                        .as("should have exhausted all the outgoing AND incoming IDs")
                        .isTrue();
                assertThat(mappedIdAllocator.idSequence.get())
                        .as("should have allocated a mapped ID")
                        .isEqualTo(currentMaxMappedId + 1);
            }
        }
    }

    @Test
    void shouldWriteAndReadMultiThreaded() throws IOException {
        long highNodeId = 5000L;
        var nodeIdRange = NodeIdRange.fromNumRanges(highNodeId, 5);

        var mappedIdAllocator = new MappedIds();
        var trackedRelationships = new CopyOnWriteArrayList<RelationshipIdTracking>();
        try (var idAllocators = new RelationshipIdAllocation(
                directory.getFileSystem(),
                pageCache,
                PAGE_SIZE,
                directory.homePath(),
                nodeIdRange.numRanges(),
                nodeIdRange,
                OFF_HEAP,
                mappedIdAllocator,
                EmptyMemoryTracker.INSTANCE,
                CursorContext.NULL_CONTEXT)) {
            var race = new Race();
            race.addContestants(
                    nodeIdRange.numRanges(),
                    rangeIx -> throwing(() -> {
                        var range = nodeIdRange.range(rangeIx);
                        try (var allocator = idAllocators.createAllocator(range, NULL_CONTEXT)) {
                            trackedRelationships.add(testWriteAndRead(range, allocator));
                        }
                    }));
            race.goUnchecked();
        }

        assertTrackedRelationshipIds(
                nodeIdRange, mappedIdAllocator, RelationshipIdTracking.merge(trackedRelationships));
    }

    @Test
    void shouldWriteAndReadAcrossRangesAndMultiThreaded() throws Exception {
        long highNodeId = 1000L;
        var nodeIdRange = NodeIdRange.fromNumRanges(highNodeId, 5);
        int workerCount = nodeIdRange.numRanges() - 2;

        var mappedIdAllocator = new MappedIds();

        var tasks = Lists.mutable.<Future<RelationshipIdTracking>>empty();
        try (var idAllocators = new RelationshipIdAllocation(
                directory.getFileSystem(),
                pageCache,
                PAGE_SIZE,
                directory.homePath(),
                workerCount,
                nodeIdRange,
                OFF_HEAP,
                mappedIdAllocator,
                EmptyMemoryTracker.INSTANCE,
                CursorContext.NULL_CONTEXT)) {
            try (var pool = Executors.newFixedThreadPool(workerCount)) {
                for (int rangeIx = 0; rangeIx < nodeIdRange.numRanges(); rangeIx++) {
                    var range = nodeIdRange.range(rangeIx);
                    tasks.add(pool.submit(() -> {
                        try (var allocator = idAllocators.createAllocator(range, NULL_CONTEXT)) {
                            // here we want the target ID to be outside the current range, i.e. if required to
                            // allocate from the target ID due to source's slots being exhausted, then it would go to
                            // either another active allocator or the page-backed one
                            return testWriteAndRead(
                                    range.fromInclusive(),
                                    range.toExclusive(),
                                    range.fromInclusive(),
                                    highNodeId,
                                    MAX_LOCAL_ID * NUM_REL_ID_SLOTS,
                                    allocator);
                        }
                    }));
                }
            }
        }

        assertTrackedRelationshipIds(
                nodeIdRange, mappedIdAllocator, RelationshipIdTracking.merge(Futures.getAllResults(tasks)));
    }

    @Test
    void resumeFromCheckpointContinuesLocalIdCountersAcrossARestart() throws IOException {
        var nodeIdRange = NodeIdRange.fromNumRanges(HIGH_NODE_ID, 2);
        int type = 3;
        int numInitialRels = 10;

        ResumableStateData checkpointData;
        try (var idAllocation = newIdAllocation(nodeIdRange, new MappedIds())) {
            try (var allocator = idAllocation.createAllocator(nodeIdRange.range(0), NULL_CONTEXT)) {
                for (int i = 0; i < numInitialRels; i++) {
                    allocator.nextId(42, type, 43);
                }
            }
            var builder = new ResumableStateDataBuilder();
            idAllocation.checkpoint(builder);
            checkpointData = builder.build();
        }

        // a resume is a new process on the files the previous attempt left behind
        pageCache.close();
        pageCache = new MuninnPageCache(directory.getFileSystem(), jobScheduler, MuninnPageCache.forPages(10_000));

        try (var idAllocation = newIdAllocation(nodeIdRange, new MappedIds())) {
            idAllocation.resumeFromCheckpoint(checkpointData);
            try (var allocator = idAllocation.createAllocator(nodeIdRange.range(0), NULL_CONTEXT)) {
                long relationshipId = allocator.nextId(42, type, 43);
                assertThat(RelationshipId.isMapped(relationshipId)).isFalse();
                assertThat(LocalScheme.decode(relationshipId).localId(relationshipId))
                        .as("the local id counter continues where the checkpointed attempt left it")
                        .isEqualTo(numInitialRels);
            }
        }
    }

    @Test
    void resumeFromCheckpointContinuesIntoMappedIds() throws IOException {
        var nodeIdRange = NodeIdRange.singleRange(HIGH_NODE_ID);
        int type = 3;

        var mappedIds = new MappedIds();
        ResumableStateData checkpointData;
        try (var idAllocation = newIdAllocation(nodeIdRange, mappedIds)) {
            try (var allocator = idAllocation.createAllocator(nodeIdRange.range(0), NULL_CONTEXT)) {
                for (int i = 0; i < 2 * MAX_LOCAL_ID; i++) {
                    assertThat(RelationshipId.isMapped(allocator.nextId(42, type, 43)))
                            .isFalse();
                }
                assertThat(RelationshipId.isMapped(allocator.nextId(42, type, 43)))
                        .as("both local id buckets exhausted, the next id is mapped")
                        .isTrue();
            }
            var builder = new ResumableStateDataBuilder();
            idAllocation.checkpoint(builder);
            checkpointData = builder.build();
        }

        // the mapped-id high-water mark is checkpointed elsewhere; simulate that by seeding the new
        // attempt's MappedIds with the value the previous one reached
        var resumedMappedIds = new MappedIds(mappedIds.idSequence.get());
        try (var idAllocation = newIdAllocation(nodeIdRange, resumedMappedIds)) {
            idAllocation.resumeFromCheckpoint(checkpointData);
            try (var allocator = idAllocation.createAllocator(nodeIdRange.range(0), NULL_CONTEXT)) {
                long relationshipId = allocator.nextId(42, type, 43);
                assertThat(RelationshipId.isMapped(relationshipId))
                        .as("local id counters continued from the checkpoint stay exhausted")
                        .isTrue();
                assertThat(relationshipId).isEqualTo(mappedIds.idSequence.get());
            }
        }
    }

    @Test
    void resumeFromCheckpointRestoresTheSnapshotRecordedInTheCheckpointData() throws IOException {
        var nodeIdRange = NodeIdRange.fromNumRanges(HIGH_NODE_ID, 2);
        int type = 3;
        int numInitialRels = 5;
        int numSecondRels = 10;

        ResumableStateData firstCheckpoint;
        ResumableStateData secondCheckpoint;
        try (var idAllocation = newIdAllocation(nodeIdRange, new MappedIds())) {
            try (var allocator = idAllocation.createAllocator(nodeIdRange.range(0), NULL_CONTEXT)) {
                for (int i = 0; i < numInitialRels; i++) {
                    allocator.nextId(42, type, 43);
                }
            }
            var builder = new ResumableStateDataBuilder();
            idAllocation.checkpoint(builder);
            firstCheckpoint = builder.build();

            try (var allocator = idAllocation.createAllocator(nodeIdRange.range(0), NULL_CONTEXT)) {
                for (int i = 0; i < numSecondRels; i++) {
                    allocator.nextId(42, type, 43);
                }
            }
            builder = new ResumableStateDataBuilder();
            idAllocation.checkpoint(builder);
            secondCheckpoint = builder.build();
        }
        assertThat(firstCheckpoint.relationshipIdCountersSnapshot()).isEqualTo((byte) 1);
        assertThat(secondCheckpoint.relationshipIdCountersSnapshot()).isEqualTo((byte) 2);

        // Testing the case where the attempt crashed after snapshotting the second checkpoint, but before its
        // checkpoint data was persisted. So the resume happens from the first checkpoint.
        try (var idAllocation = newIdAllocation(nodeIdRange, new MappedIds())) {
            idAllocation.resumeFromCheckpoint(firstCheckpoint);
            try (var allocator = idAllocation.createAllocator(nodeIdRange.range(0), NULL_CONTEXT)) {
                long relationshipId = allocator.nextId(42, type, 43);
                assertThat(LocalScheme.decode(relationshipId).localId(relationshipId))
                        .as("the counters are at the first checkpoint's state, not the second's")
                        .isEqualTo(numInitialRels);
            }
        }

        // the second checkpoint's snapshot is intact as well
        try (var idAllocation = newIdAllocation(nodeIdRange, new MappedIds())) {
            idAllocation.resumeFromCheckpoint(secondCheckpoint);
            try (var allocator = idAllocation.createAllocator(nodeIdRange.range(0), NULL_CONTEXT)) {
                long relationshipId = allocator.nextId(42, type, 43);
                assertThat(LocalScheme.decode(relationshipId).localId(relationshipId))
                        .isEqualTo(numInitialRels + numSecondRels);
            }
        }
    }

    @Test
    void resumeFromCheckpointIsRepeatable() throws IOException {
        var nodeIdRange = NodeIdRange.fromNumRanges(HIGH_NODE_ID, 2);
        int type = 3;
        int numInitialRels = 5;

        ResumableStateData checkpointData;
        try (var idAllocation = newIdAllocation(nodeIdRange, new MappedIds())) {
            try (var allocator = idAllocation.createAllocator(nodeIdRange.range(0), NULL_CONTEXT)) {
                for (int i = 0; i < numInitialRels; i++) {
                    allocator.nextId(42, type, 43);
                }
            }
            var builder = new ResumableStateDataBuilder();
            idAllocation.checkpoint(builder);
            checkpointData = builder.build();
        }

        // a resumed attempt that advances the counters and dies without checkpointing
        try (var idAllocation = newIdAllocation(nodeIdRange, new MappedIds())) {
            idAllocation.resumeFromCheckpoint(checkpointData);
            try (var allocator = idAllocation.createAllocator(nodeIdRange.range(0), NULL_CONTEXT)) {
                for (int i = 0; i < 3; i++) {
                    allocator.nextId(42, type, 43);
                }
            }
        }

        // a second resume from the same checkpoint must see the same state as the first
        try (var idAllocation = newIdAllocation(nodeIdRange, new MappedIds())) {
            idAllocation.resumeFromCheckpoint(checkpointData);
            try (var allocator = idAllocation.createAllocator(nodeIdRange.range(0), NULL_CONTEXT)) {
                long relationshipId = allocator.nextId(42, type, 43);
                assertThat(LocalScheme.decode(relationshipId).localId(relationshipId))
                        .isEqualTo(numInitialRels);
            }
        }
    }

    @Test
    void resumeFromStartResetsLocalIdCounters() throws IOException {
        var nodeIdRange = NodeIdRange.fromNumRanges(HIGH_NODE_ID, 2);
        int type = 3;

        try (var idAllocation = newIdAllocation(nodeIdRange, new MappedIds())) {
            try (var allocator = idAllocation.createAllocator(nodeIdRange.range(0), NULL_CONTEXT)) {
                for (int i = 0; i < 10; i++) {
                    allocator.nextId(42, type, 43);
                }
            }
            // the attempt dies without a checkpoint
        }

        try (var idAllocation = newIdAllocation(nodeIdRange, new MappedIds())) {
            idAllocation.resumeFromStart();
            try (var allocator = idAllocation.createAllocator(nodeIdRange.range(0), NULL_CONTEXT)) {
                for (int i = 0; i < 10; i++) {
                    long relationshipId = allocator.nextId(42, type, 43);
                    assertThat(RelationshipId.isMapped(relationshipId)).isFalse();
                    assertThat(LocalScheme.decode(relationshipId).localId(relationshipId))
                            .as("the local id counter restarted from scratch")
                            .isEqualTo(i);
                }
            }
        }
    }

    @Test
    void resumeFromStartDeletesCountersAndSnapshots() throws IOException {
        var nodeIdRange = NodeIdRange.fromNumRanges(HIGH_NODE_ID, 2);

        try (var idAllocation = newIdAllocation(nodeIdRange, new MappedIds())) {
            try (var allocator = idAllocation.createAllocator(nodeIdRange.range(0), NULL_CONTEXT)) {
                allocator.nextId(42, 3, 43);
            }
            idAllocation.checkpoint(new ResumableStateDataBuilder());
        }

        try (var idAllocation = newIdAllocation(nodeIdRange, new MappedIds())) {
            idAllocation.resumeFromStart();

            assertThat(directory.homePath().resolve(NodeRelationshipData.LOCAL_IDS_PATH))
                    .doesNotExist();
            assertThat(directory.homePath().resolve(NodeRelationshipData.LOCAL_IDS_PATH + ".checkpoint.1"))
                    .doesNotExist();

            try (var allocator = idAllocation.createAllocator(nodeIdRange.range(0), NULL_CONTEXT)) {
                long relationshipId = allocator.nextId(42, 3, 43);
                assertThat(LocalScheme.decode(relationshipId).localId(relationshipId))
                        .isZero();
            }
        }
    }

    @Test
    void resumeFromStartWorksWhenThereIsNothingToDiscard() throws IOException {
        var nodeIdRange = NodeIdRange.fromNumRanges(HIGH_NODE_ID, 2);
        try (var idAllocation = newIdAllocation(nodeIdRange, new MappedIds())) {
            idAllocation.resumeFromStart();
            try (var allocator = idAllocation.createAllocator(nodeIdRange.range(0), NULL_CONTEXT)) {
                long relationshipId = allocator.nextId(42, 3, 43);
                assertThat(RelationshipId.isMapped(relationshipId)).isFalse();
                assertThat(LocalScheme.decode(relationshipId).localId(relationshipId))
                        .isZero();
            }
        }
    }

    @Test
    void resumeFromCheckpointRejectsAnUnknownSnapshotSlot() throws IOException {
        var nodeIdRange = NodeIdRange.fromNumRanges(HIGH_NODE_ID, 2);
        var checkpointData = new ResumableStateDataBuilder()
                .setRelationshipIdCountersSnapshot((byte) 3)
                .build();
        try (var idAllocation = newIdAllocation(nodeIdRange, new MappedIds())) {
            assertThatThrownBy(() -> idAllocation.resumeFromCheckpoint(checkpointData))
                    .isInstanceOf(IOException.class)
                    .hasMessageContaining("unknown relationship id counters snapshot");
        }
    }

    @Test
    void checkpointFlushesAndForcesTheCountersFile() throws IOException {
        var nodeIdRange = NodeIdRange.fromNumRanges(HIGH_NODE_ID, 2);
        var flushAndForceCount = new AtomicInteger();
        var countingPageCache = new DelegatingPageCache(pageCache) {
            @Override
            public PagedFile map(
                    StoreFile storeFile,
                    int pageSize,
                    String databaseName,
                    ImmutableSet<OpenOption> openOptions,
                    IOController ioController,
                    EvictionBouncer evictionBouncer,
                    VersionStorage versionStorage,
                    FileSegmentTracker segmentTracker)
                    throws IOException {
                return new DelegatingPagedFile(super.map(
                        storeFile,
                        pageSize,
                        databaseName,
                        openOptions,
                        ioController,
                        evictionBouncer,
                        versionStorage,
                        segmentTracker)) {
                    @Override
                    public void flushAndForce(FileFlushEvent flushEvent, AsyncBlockAccessor asyncBlockAccessor)
                            throws IOException {
                        flushAndForceCount.incrementAndGet();
                        super.flushAndForce(flushEvent, asyncBlockAccessor);
                    }
                };
            }
        };

        try (var idAllocation = newIdAllocation(countingPageCache, nodeIdRange, new MappedIds())) {
            try (var allocator = idAllocation.createAllocator(nodeIdRange.range(0), NULL_CONTEXT)) {
                allocator.nextId(42, 3, 43);
            }
            int countBeforeCheckpoint = flushAndForceCount.get();
            idAllocation.checkpoint(new ResumableStateDataBuilder());
            assertThat(flushAndForceCount.get()).isGreaterThan(countBeforeCheckpoint);
        }
    }

    private RelationshipIdAllocation newIdAllocation(NodeIdRange nodeIdRange, IdSequence mappedIdAllocator) {
        return newIdAllocation(pageCache, nodeIdRange, mappedIdAllocator);
    }

    private RelationshipIdAllocation newIdAllocation(
            PageCache pageCache, NodeIdRange nodeIdRange, IdSequence mappedIdAllocator) {
        return new RelationshipIdAllocation(
                directory.getFileSystem(),
                pageCache,
                PAGE_SIZE,
                directory.homePath(),
                nodeIdRange.numRanges(),
                nodeIdRange,
                OFF_HEAP,
                mappedIdAllocator,
                EmptyMemoryTracker.INSTANCE,
                CursorContext.NULL_CONTEXT);
    }

    private RelationshipIdTracking testWriteAndRead(Range range, IdAllocator idAllocator) throws IOException {
        return testWriteAndRead(
                range.fromInclusive(),
                range.toExclusive(),
                range.fromInclusive(),
                range.toExclusive(),
                10,
                idAllocator);
    }

    private RelationshipIdTracking testWriteAndRead(
            long lowSourceNodeId,
            long highSourceNodeId,
            long lowTargetNodeId,
            long highTargetNodeId,
            int relScaleFactor,
            IdAllocator idAllocator)
            throws IOException {
        long range = highSourceNodeId - lowSourceNodeId;
        long relCount = range * relScaleFactor;
        var tracker = new RelationshipIdTracking();
        for (int i = 0; i < relCount; i++) {
            long sourceId = random.nextLong(lowSourceNodeId, highSourceNodeId);
            long targetId = random.nextLong(lowTargetNodeId, highTargetNodeId);
            int type = random.nextInt(HIGH_REL_ID);
            tracker.track(idAllocator.nextId(sourceId, type, targetId));
        }

        return tracker;
    }

    private void assertTrackedRelationshipIds(
            NodeIdRange nodeIdRange, MappedIds mappedIdAllocator, RelationshipIdTracking tracker) throws IOException {
        assertThat(mappedIdAllocator.idSequence.get()).isEqualTo(tracker.totalMappedRelationships);

        try (var data = new NodeRelationshipData(
                pageCache,
                filesDataManager.baseDirectory(),
                PAGE_SIZE,
                longArraySupplier(OFF_HEAP, nodeIdRange, EmptyMemoryTracker.INSTANCE),
                true)) {
            for (int rangeIx = 0; rangeIx < nodeIdRange.numRanges(); rangeIx++) {
                var range = nodeIdRange.range(rangeIx);
                data.cacheRange(range);

                try (var client = data.newClient(NULL_CONTEXT)) {
                    for (long node = range.fromInclusive(); node < range.toExclusive(); node++) {
                        var maxLocalIds = tracker.maxLocalIds(node);
                        for (int type = 0; type < HIGH_REL_ID; type++) {
                            int maxLocalId = requireNonNull(LocalScheme.get(node, type, true))
                                    .maxLocalId();
                            int highLocalId = client.getLocalRelationshipIdWithCursor(
                                    node, type, maxLocalId, NodeApplyLocking.EMPTY);

                            if (highLocalId == 0) {
                                assertThat(maxLocalIds.getIfAbsent(type, 0))
                                        .as(
                                                "Invalid high IDs: node=%d, type=%d - should not have been tracked",
                                                node, type)
                                        .isZero();
                            } else if (highLocalId == -1) {
                                assertThat(maxLocalIds.get(type))
                                        .as("Invalid high IDs: node=%d, type=%d", node, type)
                                        .isEqualTo(maxLocalId);
                            } else {
                                assertThat(maxLocalIds.containsKey(type))
                                        .as("Relationship should have been tracked")
                                        .isTrue();
                                assertThat(maxLocalIds.get(type))
                                        .as("Invalid high IDs: node=%d, type=%d", node, type)
                                        .isEqualTo(highLocalId);
                            }
                        }
                    }
                }
            }
        }
    }

    private static Stream<Range> onlyHandleRangeForCorrectNodeIdRange() {
        return Stream.of(
                // invalid end for range 0-100
                new Range(0, 13),
                // invalid start for range 0-100
                new Range(13, HIGH_NODE_ID),
                // invalid start and end for range 0-100
                new Range(13, 666),
                // invalid start and end for range 0-100
                new Range(1, HIGH_NODE_ID + 1),
                // invalid end for range 0-100
                new Range(0, HIGH_NODE_ID * 2));
    }

    private static class RelationshipIdTracking {

        private final MutableLongObjectMap<MutableIntIntMap> nodeToMaxLocalIds = LongObjectMaps.mutable.empty();

        private long totalMappedRelationships;

        void track(long relationshipId) {
            if (RelationshipId.isMapped(relationshipId)) {
                totalMappedRelationships++;
            } else {
                var scheme = LocalScheme.decode(relationshipId);
                long nodeId = scheme.nodeId(relationshipId);
                int type = scheme.type(relationshipId);
                int localId = scheme.localId(relationshipId);
                nodeToMaxLocalIds
                        .getIfAbsentPut(nodeId, IntIntMaps.mutable::empty)
                        // +1 as the next value is stored in the cache/backing file rather than the one returned
                        .updateValue(type, 0, previous -> Math.max(previous, localId + 1));
            }
        }

        IntIntMap maxLocalIds(long node) {
            return nodeToMaxLocalIds.getIfAbsent(node, IntIntMaps.mutable::empty);
        }

        static RelationshipIdTracking merge(List<RelationshipIdTracking> trackers) {
            var result = new RelationshipIdTracking();
            for (var tracker : trackers) {
                result.totalMappedRelationships += tracker.totalMappedRelationships;
                tracker.nodeToMaxLocalIds.forEachKeyValue((node, maxLocals) -> {
                    var mergedMaxLocals = result.nodeToMaxLocalIds.getIfAbsentPut(node, IntIntMaps.mutable::empty);
                    maxLocals.forEachKeyValue((type, maxLocal) ->
                            mergedMaxLocals.updateValue(type, 0, previous -> Math.max(previous, maxLocal)));
                });
            }
            return result;
        }
    }

    private static class MappedIds implements IdSequence {

        private final AtomicLong idSequence;

        MappedIds() {
            this(0);
        }

        MappedIds(long initialValue) {
            this.idSequence = new AtomicLong(initialValue);
        }

        @Override
        public long nextId(CursorContext cursorContext) {
            return idSequence.getAndIncrement();
        }
    }
}
