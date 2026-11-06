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

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.neo4j.internal.batchimport.cache.NumberArrayFactories.OFF_HEAP;
import static org.neo4j.internal.blockformat.RelationshipId.MAX_LOCAL_ID;
import static org.neo4j.internal.blockformat.importer.NodeRelationshipData.NUM_REL_ID_SLOTS;
import static org.neo4j.io.pagecache.PageCache.PAGE_SIZE;
import static org.neo4j.io.pagecache.context.CursorContext.NULL_CONTEXT;
import static org.neo4j.test.Race.throwing;

import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.IntStream;
import org.eclipse.collections.api.factory.primitive.IntIntMaps;
import org.eclipse.collections.api.factory.primitive.IntLists;
import org.eclipse.collections.api.factory.primitive.IntObjectMaps;
import org.eclipse.collections.api.list.primitive.MutableIntList;
import org.eclipse.collections.api.map.primitive.MutableIntIntMap;
import org.eclipse.collections.api.map.primitive.MutableIntObjectMap;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.neo4j.internal.blockformat.importer.NodeApplyLocking.NodeApplyLocker;
import org.neo4j.io.IOUtils;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.io.pagecache.impl.muninn.MuninnPageCache;
import org.neo4j.memory.EmptyMemoryTracker;
import org.neo4j.test.Race;
import org.neo4j.test.RandomSupport;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.RandomSupportExtension;
import org.neo4j.test.extension.testdirectory.TestDirectoryExtension;
import org.neo4j.test.scheduler.ThreadPoolJobScheduler;
import org.neo4j.test.utils.TestDirectory;

@TestDirectoryExtension
@RandomSupportExtension
class NodeRelationshipDataTest {
    @Inject
    private TestDirectory directory;

    @Inject
    private RandomSupport random;

    private PageCache pageCache;
    private ThreadPoolJobScheduler jobScheduler;

    @BeforeEach
    void startPageCache() {
        jobScheduler = new ThreadPoolJobScheduler();
        pageCache = new MuninnPageCache(directory.getFileSystem(), jobScheduler, MuninnPageCache.forPages(10_000));
    }

    @AfterEach
    void closePageCache() throws IOException {
        IOUtils.closeAll(pageCache, jobScheduler);
    }

    @Test
    void shouldWriteAndReadSingleThreaded() throws IOException {
        // given
        int highNodeId = 100;
        int highRelationshipTypeId = 4;
        var nodeIdRange = NodeIdRange.fromNumRanges(highNodeId, 2);
        try (var data = new NodeRelationshipData(
                pageCache,
                directory.homePath(),
                PAGE_SIZE,
                NodeRelationshipData.longArraySupplier(OFF_HEAP, nodeIdRange, EmptyMemoryTracker.INSTANCE),
                true)) {
            // when
            var range = nodeIdRange.range(0);
            data.cacheRange(range);
            var expectedData = testWriteAndRead(
                    0, highNodeId, highRelationshipTypeId, data, new NodeApplyLocker(highNodeId, 10), true);

            // then
            data.closeCache();
            for (var nodeData : expectedData.values()) {
                nodeData.seenLocalRelationshipIds.forEachKeyValue((type, localIds) -> {
                    assertThat(localIds.distinct().size()).isEqualTo(localIds.size());
                    assertThat(localIds.primitiveStream().max().getAsInt() + 1)
                            .isEqualTo(nodeData.highLocalRelationshipId.get(type));
                });
            }
        }
    }

    @Test
    void shouldWriteAndReadMultiThreaded() throws IOException {
        // given
        int highNodeId = 100;
        int highRelationshipTypeId = 4;
        var nodeIdRange = NodeIdRange.fromNumRanges(highNodeId, 2);
        try (var data = new NodeRelationshipData(
                pageCache,
                directory.homePath(),
                PAGE_SIZE,
                NodeRelationshipData.longArraySupplier(OFF_HEAP, nodeIdRange, EmptyMemoryTracker.INSTANCE),
                true)) {
            // when
            var range = nodeIdRange.range(0);
            data.cacheRange(range);
            var race = new Race();
            var nodeLocks = new NodeApplyLocker(highNodeId, 10);
            List<Map<Long, NodeData>> expectedDatas = new CopyOnWriteArrayList<>();
            race.addContestants(
                    4,
                    c -> throwing(() -> expectedDatas.add(
                            testWriteAndRead(0, highNodeId, highRelationshipTypeId, data, nodeLocks, false))));
            race.goUnchecked();

            // then
            data.closeCache();
            Map<Long, NodeData> expectedData = merge(expectedDatas);
            try (var client = data.newClient(NULL_CONTEXT)) {
                for (var node : expectedData.entrySet()) {
                    for (int type = 0; type < highRelationshipTypeId; type++) {
                        int highLocalRelId = client.getAndIncrementNextLocalRelationshipId(
                                node.getKey(), type, MAX_LOCAL_ID, nodeLocks);
                        if (highLocalRelId == -1) {
                            highLocalRelId = MAX_LOCAL_ID;
                        }
                        assertThat(node.getValue()
                                        .seenLocalRelationshipIds
                                        .getIfAbsent(type, IntLists.mutable::empty)
                                        .toSortedArray())
                                .isEqualTo(IntStream.range(0, highLocalRelId).toArray());
                        assertThat(node.getValue().highLocalRelationshipId.getIfAbsent(type, 0))
                                .isEqualTo(highLocalRelId);
                    }
                }
            }
        }
    }

    @Test
    void shouldAvoidNodeLockIfLocalIdsExhausted() throws IOException {
        // given
        int highNodeId = 100;
        var nodeIdRange = NodeIdRange.fromNumRanges(highNodeId, 2);
        try (var data = new NodeRelationshipData(
                pageCache,
                directory.homePath(),
                PAGE_SIZE,
                NodeRelationshipData.longArraySupplier(OFF_HEAP, nodeIdRange, EmptyMemoryTracker.INSTANCE),
                true)) {
            // when
            var range = nodeIdRange.range(0);
            long nodeOutsideRange = range.toExclusive();
            data.cacheRange(range);
            var nodeLocks = mock(NodeApplyLocking.class);
            try (var client = data.newClient(NULL_CONTEXT)) {
                for (int i = 0; i < MAX_LOCAL_ID; i++) {
                    int localId =
                            client.getAndIncrementNextLocalRelationshipId(nodeOutsideRange, 0, MAX_LOCAL_ID, nodeLocks);
                    assertThat(localId).isEqualTo(i);
                }
                verify(nodeLocks, times(MAX_LOCAL_ID)).lockNode(nodeOutsideRange);
                verify(nodeLocks, times(MAX_LOCAL_ID)).unlockNode(nodeOutsideRange);
                reset(nodeLocks);

                int localId =
                        client.getAndIncrementNextLocalRelationshipId(nodeOutsideRange, 0, MAX_LOCAL_ID, nodeLocks);
                assertThat(localId).isEqualTo(-1);
                verifyNoInteractions(nodeLocks);
            }
        }
    }

    @Test
    void shouldMergeNextLocalIdsWithExistingState() throws IOException {
        // given
        var nodeIdRange = NodeIdRange.fromNumRanges(100, 2);
        try (var data = new NodeRelationshipData(
                        pageCache,
                        directory.homePath(),
                        PAGE_SIZE,
                        NodeRelationshipData.longArraySupplier(OFF_HEAP, nodeIdRange, EmptyMemoryTracker.INSTANCE),
                        true);
                var client = data.newClient(NULL_CONTEXT)) {
            var nodeLocks = new NodeApplyLocker(10, 10);
            long nodeId = 5;
            var initialState = IntIntMaps.mutable.of(1, 5, 3, 7);
            client.mergeLocalRelationshipIds(nodeId, initialState);

            // when
            var additionalState = IntIntMaps.mutable.of(1, 4, 2, 23, 3, 9);
            client.mergeLocalRelationshipIds(nodeId, additionalState);

            // then
            assertThat(client.getAndIncrementNextLocalRelationshipId(nodeId, 1, MAX_LOCAL_ID, nodeLocks))
                    .isEqualTo(6);
            assertThat(client.getAndIncrementNextLocalRelationshipId(nodeId, 2, MAX_LOCAL_ID, nodeLocks))
                    .isEqualTo(24);
            assertThat(client.getAndIncrementNextLocalRelationshipId(nodeId, 3, MAX_LOCAL_ID, nodeLocks))
                    .isEqualTo(10);
        }
    }

    @Test
    void shouldWrapAroundRelTypeForNextLocalIds() throws IOException {
        // given
        var nodeIdRange = NodeIdRange.fromNumRanges(100, 2);
        try (var data = new NodeRelationshipData(
                        pageCache,
                        directory.homePath(),
                        PAGE_SIZE,
                        NodeRelationshipData.longArraySupplier(OFF_HEAP, nodeIdRange, EmptyMemoryTracker.INSTANCE),
                        true);
                var client = data.newClient(NULL_CONTEXT)) {
            var nodeLocks = new NodeApplyLocker(10, 10);
            long nodeId = 5;
            var initialState = IntIntMaps.mutable.of(1, 5, 3, 7);
            client.mergeLocalRelationshipIds(nodeId, initialState);

            // when
            var additionalState = IntIntMaps.mutable.of(1 + NUM_REL_ID_SLOTS, 4, 3 + (NUM_REL_ID_SLOTS * 2), 9);
            client.mergeLocalRelationshipIds(nodeId, additionalState);

            // then
            assertThat(client.getAndIncrementNextLocalRelationshipId(nodeId, 1, MAX_LOCAL_ID, nodeLocks))
                    .isEqualTo(6);
            assertThat(client.getAndIncrementNextLocalRelationshipId(
                            nodeId, 1 + NUM_REL_ID_SLOTS, MAX_LOCAL_ID, nodeLocks))
                    .isEqualTo(7); // it's the same slot as type=1, but the previous call actually incremented it
            assertThat(client.getAndIncrementNextLocalRelationshipId(nodeId, 3, MAX_LOCAL_ID, nodeLocks))
                    .isEqualTo(10);
            assertThat(client.getAndIncrementNextLocalRelationshipId(
                            nodeId, 3 + (NUM_REL_ID_SLOTS * 2), MAX_LOCAL_ID, nodeLocks))
                    .isEqualTo(11); // it's the same slot as type=3, but the previous call actually incremented it
        }
    }

    private Map<Long, NodeData> merge(List<Map<Long, NodeData>> expectedDatas) {
        Map<Long, NodeData> result = new HashMap<>();
        for (var part : expectedDatas) {
            part.forEach((nodeId, nodeData) -> {
                var existingData = result.get(nodeId);
                if (existingData == null) {
                    result.put(nodeId, nodeData);
                } else {
                    existingData.merge(nodeData);
                }
            });
        }
        return result;
    }

    private Map<Long, NodeData> testWriteAndRead(
            long lowNodeId,
            long highNodeId,
            int highRelationshipTypeId,
            NodeRelationshipData data,
            NodeApplyLocker nodeLocks,
            boolean assertLocalIdOrder)
            throws IOException {
        Map<Long, NodeData> expectedData = new HashMap<>();
        try (var client = data.newClient(NULL_CONTEXT)) {
            for (int i = 0; i < 500; i++) {
                long nodeId = random.nextLong(lowNodeId, highNodeId);
                var expected = expectedData.computeIfAbsent(nodeId, NodeData::new);
                int type = random.nextInt(highRelationshipTypeId);
                int localRelationshipId =
                        client.getAndIncrementNextLocalRelationshipId(nodeId, type, MAX_LOCAL_ID, nodeLocks);
                expected.trackLocalRelationshipId(type, localRelationshipId, assertLocalIdOrder);
            }
        }

        // then
        return expectedData;
    }

    private static class NodeData {
        private final MutableIntIntMap highLocalRelationshipId = IntIntMaps.mutable.empty();
        private final MutableIntObjectMap<MutableIntList> seenLocalRelationshipIds = IntObjectMaps.mutable.empty();
        private final long nodeId;

        NodeData(long nodeId) {
            this.nodeId = nodeId;
        }

        void trackLocalRelationshipId(int type, int localRelationshipId, boolean assertLocalIdOrder) {
            if (assertLocalIdOrder) {
                assertNextLocalRelationshipId(type, localRelationshipId);
            } else {
                int prevHigh = highLocalRelationshipId.get(type);
                if (localRelationshipId + 1 > prevHigh) {
                    highLocalRelationshipId.put(type, localRelationshipId + 1);
                }
            }
            seenLocalRelationshipIds
                    .getIfAbsentPut(type, IntLists.mutable::empty)
                    .add(localRelationshipId);
        }

        void assertNextLocalRelationshipId(int type, int localRelationshipId) {
            int expectedLocalRelationshipId = highLocalRelationshipId.getIfAbsentPut(type, () -> 0);
            assertThat(localRelationshipId).isEqualTo(expectedLocalRelationshipId);
            highLocalRelationshipId.put(type, localRelationshipId + 1);
        }

        void merge(NodeData from) {
            assert nodeId == from.nodeId;
            from.highLocalRelationshipId.forEachKeyValue((type, highLocal) -> {
                int existingHighLocal = highLocalRelationshipId.getIfAbsent(type, 0);
                highLocalRelationshipId.put(type, Math.max(existingHighLocal, highLocal));
            });
            from.seenLocalRelationshipIds.forEachKeyValue((type, localIds) -> {
                var existingLocalIds = seenLocalRelationshipIds.get(type);
                if (existingLocalIds == null) {
                    seenLocalRelationshipIds.put(type, localIds);
                } else {
                    existingLocalIds.addAll(localIds);
                }
            });
        }

        @Override
        public String toString() {
            return "NodeData{" + "highLocalRelationshipId="
                    + highLocalRelationshipId + ", seenLocalRelationshipIds="
                    + seenLocalRelationshipIds + ", outgoingTypes="
                    + nodeId + '}';
        }
    }
}
