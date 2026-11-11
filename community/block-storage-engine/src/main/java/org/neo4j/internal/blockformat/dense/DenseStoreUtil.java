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
package org.neo4j.internal.blockformat.dense;

import static org.neo4j.internal.blockformat.BlockConstants.NULL;
import static org.neo4j.internal.blockformat.BlockLimitations.MAX_COLOCATED_RELATIONSHIP_PROPERTIES_DATA_BYTE_SIZE;
import static org.neo4j.storageengine.api.RelationshipDirection.LOOP;
import static org.neo4j.token.api.TokenConstants.ANY_RELATIONSHIP_TYPE;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedList;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.neo4j.graphdb.Direction;
import org.neo4j.internal.blockformat.BlockByteBuffer;
import org.neo4j.internal.blockformat.BlockFormatVersion;
import org.neo4j.internal.blockformat.BlockLayoutVersion;
import org.neo4j.internal.blockformat.counts.BlockDegreeUpdater;
import org.neo4j.internal.helpers.NamedThreadFactory;
import org.neo4j.internal.helpers.progress.ProgressListener;
import org.neo4j.internal.helpers.progress.ProgressMonitorFactory;
import org.neo4j.io.pagecache.PageCursor;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.io.pagecache.context.CursorContextFactory;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.storageengine.api.RelationshipDirection;

class DenseStoreUtil {

    static final int PROPERTIES_OFFLOADED_MASK = 0x80;

    // directionBits order OUTGOING (01), LOOP (11), INCOMING (10). see {@link #compareDirectionBits}
    static final int DIRECTION_BIT_OUTGOING = 0b01;
    static final int DIRECTION_BIT_INCOMING = 0b10;
    static final int DIRECTION_BITS_LOOP = DIRECTION_BIT_OUTGOING | DIRECTION_BIT_INCOMING;
    public static final int DENSE_NODE_BATCH_SIZE = 10;

    private DenseStoreUtil() {}

    static int valueSize(DenseValue value) {
        int limit = value.data != null ? value.data.limit() : 0;
        return limit > 0 || value.propertiesOffloaded ? limit + BlockFormatVersion.SIZE : 0;
    }

    static void writeValue(PageCursor cursor, DenseValue value) {
        int limit = value.data != null ? value.data.limit() : 0;
        if (limit > 0 || value.propertiesOffloaded) {
            // Be cheeky and put the propertiesOffloaded bit in the versionByte since only 5 bits of it is used
            byte versionByte = value.version.versionByte;
            if (value.propertiesOffloaded) {
                assert (versionByte & PROPERTIES_OFFLOADED_MASK) == 0;
                versionByte |= PROPERTIES_OFFLOADED_MASK;
            }
            cursor.putByte(versionByte);
            if (value.data != null) {
                cursor.putBytes(value.data.array(), value.data.arrayOffset(), limit);
            }
        }
    }

    static void readValue(PageCursor cursor, DenseValue into, int valueSize, BlockLayoutVersion blockLayoutVersion) {
        int dataSize = valueSize > 0 ? valueSize - BlockFormatVersion.SIZE : 0;
        if (dataSize > MAX_COLOCATED_RELATIONSHIP_PROPERTIES_DATA_BYTE_SIZE) {
            cursor.setCursorException("Value unreasonably large");
            return;
        }
        into.ensureCapacity(dataSize);
        into.data.clear();
        into.version = BlockFormatVersion.UNKNOWN;
        if (valueSize > 0) {
            byte versionByte = cursor.getByte();
            into.version = blockLayoutVersion.versionOrUnknown(versionByte);
            if (!blockLayoutVersion.validVersion(into.version)) {
                cursor.setCursorException(into.version + " is not a valid version.");
                return;
            }
            into.propertiesOffloaded = (versionByte & PROPERTIES_OFFLOADED_MASK) != 0;
            cursor.getBytes(into.data.array(), 0, dataSize);
            into.data.position(dataSize);
        } else {
            into.propertiesOffloaded = false;
        }
        into.data.flip();
    }

    static int compareDirectionBits(int first, int other) {
        // If OUTGOING bit differs, the one w/  the bit is to the left
        // If INCOMING bit differs, the one w/o the bit is to the left
        boolean firstHasOutgoing = (first & DIRECTION_BIT_OUTGOING) != 0;
        boolean otherHasOutgoing = (other & DIRECTION_BIT_OUTGOING) != 0;
        int outComparison = Boolean.compare(otherHasOutgoing, firstHasOutgoing);
        if (outComparison != 0) {
            return outComparison;
        }
        boolean firstHasIncoming = (first & DIRECTION_BIT_INCOMING) != 0;
        boolean otherHasIncoming = (other & DIRECTION_BIT_INCOMING) != 0;
        return Boolean.compare(firstHasIncoming, otherHasIncoming);
    }

    static void performUpdates(
            DenseRelationshipStore store,
            CursorContext cursorContext,
            CursorContextFactory contextFactory,
            BlockDegreeUpdater updater) {
        int numThreads = Runtime.getRuntime().availableProcessors();
        try (ExecutorService executor = Executors.newFixedThreadPool(numThreads)) {
            List<Future<List<DegreeUpdate>>> futures = new LinkedList<>();
            store.visitAllDenseNodesBatched(cursorContext, DENSE_NODE_BATCH_SIZE, nodeIds -> {
                futures.add(executor.submit(() -> {
                    var tracker = new DegreeTracker();
                    try (var batchContext = contextFactory.create("visit relationships")) {
                        for (long node : nodeIds) {
                            store.visitAllRelationships(
                                    node,
                                    batchContext,
                                    (relationshipId,
                                            nodeId,
                                            type,
                                            neighbourId,
                                            direction,
                                            properties,
                                            propertiesOffloaded,
                                            keySize,
                                            effectiveValueSize) -> {
                                        tracker.checkAndUpdate(nodeId, type, direction);
                                        return false;
                                    });
                        }
                    }
                    return tracker.getUpdates();
                }));

                Iterator<Future<List<DegreeUpdate>>> candidates = futures.iterator();
                while (candidates.hasNext()) {
                    Future<List<DegreeUpdate>> candidate = candidates.next();
                    if (!candidate.isDone()) {
                        break;
                    }
                    applyUpdates(updater, candidate);
                    candidates.remove();
                }
                return DENSE_NODE_BATCH_SIZE;
            });
            futures.forEach(future -> applyUpdates(updater, future));
        }
    }

    static void performUpdates(
            DenseRelationshipStore store,
            long nodeId,
            int type,
            RelationshipDirection relationshipDirection,
            CursorContext cursorContext,
            BlockDegreeUpdater updater,
            MemoryTracker memoryTracker)
            throws IOException {
        var tracker = new DegreeTracker();
        try (var cursor = store.allocateCursor(cursorContext, memoryTracker)) {
            switch (relationshipDirection) {
                case OUTGOING -> store.getRelationships(cursor, nodeId, type, Direction.OUTGOING, NULL, true, false);
                case INCOMING -> store.getRelationships(cursor, nodeId, type, Direction.INCOMING, NULL, true, false);
                case LOOP -> store.getRelationships(cursor, nodeId, type, Direction.OUTGOING, nodeId, false, false);
            }
            while (cursor.next()) {
                tracker.checkAndUpdate(cursor.originNodeId(), cursor.type(), cursor.direction());
            }
        }
        applyUpdates(updater, tracker.getUpdates());
    }

    private static void applyUpdates(BlockDegreeUpdater updater, Future<List<DegreeUpdate>> candidate) {
        try {
            applyUpdates(updater, candidate.get());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException(e);
        } catch (ExecutionException e) {
            throw new RuntimeException(e.getCause());
        }
    }

    private static void applyUpdates(BlockDegreeUpdater updater, List<DegreeUpdate> updates) {
        for (DegreeUpdate update : updates) {
            updater.increment(update.nodeId, update.typeId, update.direction, update.delta);
        }
    }

    static DenseStoreStats gatherStatsForBatch(
            DenseRelationshipStore store, long[] nodeIds, ProgressListener progress) {
        var batchStats = new DenseStoreStats(0);
        try (var batchProgress = progress.threadLocalReporter()) {
            for (long nodeId : nodeIds) {
                store.visitAllRelationships(
                        nodeId, CursorContext.NULL_CONTEXT, new DenseRelationshipStore.DenseRelationshipVisitor() {
                            private int prevType = -1;
                            private int numRelationshipsOfThisType;
                            private int numTypes;
                            private int numRelationships;

                            @Override
                            public boolean visit(
                                    long relationshipId,
                                    long nodeId,
                                    int type,
                                    long neighbourId,
                                    RelationshipDirection direction,
                                    BlockByteBuffer properties,
                                    boolean propertiesOffloaded,
                                    int effectiveKeySize,
                                    int effectiveValueSize) {
                                if (type != prevType) {
                                    numTypes++;
                                    if (numRelationshipsOfThisType > 0) {
                                        batchStats.relationshipsPerNodeAndType.register(numRelationshipsOfThisType);
                                        numRelationshipsOfThisType = 0;
                                    }
                                    prevType = type;
                                }
                                numRelationshipsOfThisType++;
                                numRelationships++;
                                batchStats.effectiveValueByteSize += effectiveValueSize;
                                batchStats.effectiveKeyByteSize += effectiveKeySize;
                                batchStats.numberOfRelationships++;
                                return false;
                            }

                            @Override
                            public boolean visitNodeAfter(long nodeId) {
                                batchStats.numberOfNodes++;
                                if (numRelationshipsOfThisType > 0) {
                                    batchStats.relationshipsPerNodeAndType.register(numRelationshipsOfThisType);
                                    numRelationshipsOfThisType = 0;
                                }
                                batchStats.relationshipTypesPerNode.register(numTypes);
                                batchStats.relationshipsPerNode.register(numRelationships);
                                batchProgress.add(1);
                                return false;
                            }
                        });
            }
        }
        return batchStats;
    }

    static DenseStoreStats gatherStats(
            DenseRelationshipStore store,
            ProgressMonitorFactory progressMonitor,
            int numberOfThreads,
            long numDenseNodes,
            long sizeInBytes,
            String storeSimpleName) {
        var batchSize = 100;
        var totalStats = new DenseStoreStats(sizeInBytes);
        var count = new AtomicLong();
        try (var progress = progressMonitor.singlePart("Collecting dense relationship store stats", numDenseNodes);
                var executor = new ThreadPoolExecutor(
                        numberOfThreads,
                        numberOfThreads,
                        10,
                        TimeUnit.MINUTES,
                        new ArrayBlockingQueue<>(numberOfThreads * 2),
                        new NamedThreadFactory(storeSimpleName + "-gatherStats"),
                        new ThreadPoolExecutor.CallerRunsPolicy())) {
            List<Future<DenseStoreStats>> futures = new ArrayList<>();
            store.visitAllDenseNodesBatched(CursorContext.NULL_CONTEXT, batchSize, nodeIds -> {
                futures.add(executor.submit(() -> gatherStatsForBatch(store, nodeIds, progress)));
                count.addAndGet(nodeIds.length);
                return batchSize;
            });
            for (Future<DenseStoreStats> future : futures) {
                totalStats.addFrom(future.get());
            }
        } catch (ExecutionException e) {
            throw new RuntimeException(e.getCause());
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
        return totalStats;
    }

    private static final class DegreeTracker {
        private final List<DegreeUpdate> updates = new ArrayList<>();

        private long nodeId = NULL;
        private int typeId = ANY_RELATIONSHIP_TYPE;
        private RelationshipDirection direction = LOOP;
        private long delta;

        void checkAndUpdate(long nodeId, int typeId, RelationshipDirection direction) {
            if (this.nodeId != nodeId || this.typeId != typeId || this.direction != direction) {
                queueUpdate();

                // (re)set the values
                this.nodeId = nodeId;
                this.typeId = typeId;
                this.direction = direction;
            }

            delta++;
        }

        private void queueUpdate() {
            if (delta > 0) {
                updates.add(new DegreeUpdate(nodeId, typeId, direction, delta));
                delta = 0L;
            }
        }

        List<DegreeUpdate> getUpdates() {
            queueUpdate();
            return updates;
        }
    }

    record DegreeUpdate(long nodeId, int typeId, RelationshipDirection direction, long delta) {}
}
