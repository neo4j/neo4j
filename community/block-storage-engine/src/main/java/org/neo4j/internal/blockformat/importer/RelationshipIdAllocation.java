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

import static org.neo4j.internal.blockformat.BlockConstants.NULL;
import static org.neo4j.internal.blockformat.importer.NodeRelationshipData.longArraySupplier;
import static org.neo4j.io.async.AsyncBlockAccessor.EMPTY_ASYNC_BLOCK_ACCESSOR;

import java.io.Closeable;
import java.io.IOException;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Arrays;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import org.eclipse.collections.api.factory.Lists;
import org.eclipse.collections.api.factory.Sets;
import org.neo4j.batchimport.api.input.ResumableState;
import org.neo4j.batchimport.api.input.ResumableStateData;
import org.neo4j.batchimport.api.input.ResumableStateData.ResumableStateDataBuilder;
import org.neo4j.collection.trackable.HeapTrackingArrayDeque;
import org.neo4j.collection.trackable.HeapTrackingCollections;
import org.neo4j.collection.trackable.HeapTrackingIntObjectHashMap;
import org.neo4j.internal.batchimport.cache.NumberArrayFactory;
import org.neo4j.internal.blockformat.RelationshipId;
import org.neo4j.internal.blockformat.RelationshipId.LocalScheme;
import org.neo4j.internal.blockformat.importer.NodeIdRange.Range;
import org.neo4j.internal.blockformat.importer.NodeRelationshipData.Client;
import org.neo4j.internal.id.IdSequence;
import org.neo4j.io.IOUtils;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.fs.StoreChannel;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.io.pagecache.PagedFile;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.io.pagecache.impl.muninn.StoreFile;
import org.neo4j.io.pagecache.tracing.FileFlushEvent;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.util.Preconditions;

/**
 * An ID generator for relationships that allows them to be allocated when processing blocks of nodes in parallel. A
 * number of blocks of {@link NodeRelationshipData} are allocated upfront and then used for each block of nodes
 * controlled by the {@link NodeIdRange}
 * <p>
 * For a resumed import, {@link #resumeFromCheckpoint(ResumableStateData)} or {@link #resumeFromStart()} must be
 * called before the first {@link #createAllocator(Range, CursorContext)}.
 * <p>
 * Resumable import keep 2 snapshot files of {@link NodeRelationshipData#LOCAL_IDS_PATH}. On
 * {@link #checkpoint(ResumableStateDataBuilder)}, the file is copied to one of the two snapshot files,
 * alternating. Checkpointing the {@link #mappedIdAllocator} is not the responsibility of this class, but it relies
 * on that state being checkpointed consistently with what is checkpointed here. All other state is in-memory
 * and can be re-derived from the snapshot file on {@link #resumeFromCheckpoint(ResumableStateData)}.
 */
class RelationshipIdAllocation implements Closeable, ResumableState {

    private static final String SNAPSHOT_FILE_SUFFIX = ".checkpoint.";
    private static final int NUM_SNAPSHOT_SLOTS = 2;

    private final NodeIdRange nodeIdRange;
    private final IdSequence mappedIdAllocator;
    private final FileSystemAbstraction fileSystem;
    private final PageCache pageCache;
    private final int pagePayloadSize;
    private final Path directory;
    private final int numberOfWorkers;
    private final NumberArrayFactory numberArrayFactory;
    private final MemoryTracker memoryTracker;
    private final CursorContext cursorContext;

    private final ReadWriteLock rwLock = new ReentrantReadWriteLock();
    // the next 3 fields should only ever be accessed under a lock
    private final HeapTrackingIntObjectHashMap<IdAllocatorImpl> indexedAllocators;
    private final HeapTrackingArrayDeque<NodeRelationshipData> freeNodeData;
    // the interactions with this client must ONLY be through getAndIncrementPageBackedLocalRelationshipId
    // see below in ensureMapped for reasoning on that
    private Client pageBackedAllocatorClient;

    // null until the first allocation; the resume methods operate on the counters file before it is mapped
    private PagedFile pageBackedAllocations;
    private NodeRelationshipData[] allRelationshipData;

    private int nextSnapshotSlot = 1;

    RelationshipIdAllocation(
            FileSystemAbstraction fileSystem,
            PageCache pageCache,
            int pagePayloadSize,
            Path directory,
            int numberOfWorkers,
            NodeIdRange nodeIdRange,
            NumberArrayFactory numberArrayFactory,
            IdSequence mappedIdAllocator,
            MemoryTracker memoryTracker,
            CursorContext cursorContext) {
        this.nodeIdRange = nodeIdRange;
        this.mappedIdAllocator = mappedIdAllocator;
        this.fileSystem = fileSystem;
        this.pageCache = pageCache;
        this.pagePayloadSize = pagePayloadSize;
        this.directory = directory;
        this.numberOfWorkers = numberOfWorkers;
        this.numberArrayFactory = numberArrayFactory;
        this.memoryTracker = memoryTracker;
        this.cursorContext = cursorContext;
        this.indexedAllocators = HeapTrackingCollections.newIntObjectHashMap(memoryTracker);
        this.freeNodeData = HeapTrackingCollections.newArrayDeque(memoryTracker);
    }

    private void ensureMapped() throws IOException {
        if (pageBackedAllocations == null) {
            pageBackedAllocations = pageCache.map(
                    new StoreFile(localIdsPath()),
                    NodeRelationshipData.class.getSimpleName(),
                    Sets.immutable.of(StandardOpenOption.CREATE, StandardOpenOption.READ, StandardOpenOption.WRITE));

            allRelationshipData = new NodeRelationshipData[numberOfWorkers + 1];
            // never want to cache the values for this one - always go to page backed
            allRelationshipData[0] = new NodeRelationshipData(pageBackedAllocations, pagePayloadSize, null);
            // this is for when an ID needs to be allocated for a node in a particular range and that range is
            // currently not one of the 'active' allocators, i.e. it is not in the indexedAllocators map
            pageBackedAllocatorClient = allRelationshipData[0].newClient(cursorContext);

            // fill the ranges that will do the work
            var longArraySupplier = longArraySupplier(numberArrayFactory, nodeIdRange, memoryTracker);
            for (int i = 1; i < allRelationshipData.length; i++) {
                var relationshipData =
                        new NodeRelationshipData(pageBackedAllocations, pagePayloadSize, longArraySupplier);
                allRelationshipData[i] = relationshipData;
                freeNodeData.add(relationshipData);
            }
        }
    }

    /**
     * Create an allocator for a specific range of nodes
     * @param range the possible range of nodes to allocate
     * @param cursorContext the cursor context
     * @return the allocator that will return the next available relationship ID. This will be either a mapped ID or
     * one encoded via a {@link LocalScheme}. Note that the ID returned must be used for both sides of the relationship,
     * <code>ID = (source)-[type]->(target)</code> and <code>ID = (target)<-[type]-(source)</code>
     * @throws IOException if unable to create the allocator
     */
    IdAllocator createAllocator(Range range, CursorContext cursorContext) throws IOException {
        Preconditions.checkState(
                Objects.equals(range, nodeIdRange.range(rangeIx(range.fromInclusive()))),
                "Range provided (%s) is not valid as it does not align with this allocators NodeIdRange: %s",
                range,
                nodeIdRange);

        var lock = rwLock.writeLock();
        try {
            lock.lock();
            ensureMapped();

            if (freeNodeData.isEmpty()) {
                throw new IllegalStateException(
                        "No free NodeRelationshipData - too many active workers are in progress: " + range);
            }

            var relationshipData = freeNodeData.pop();
            var idAllocator = new IdAllocatorImpl(range, mappedIdAllocator, relationshipData, cursorContext);
            indexedAllocators.put(idAllocator.index(), idAllocator);
            return idAllocator;
        } finally {
            lock.unlock();
        }
    }

    @Override
    public void close() throws IOException {
        var lock = rwLock.writeLock();
        try {
            lock.lock();
            var toClose = Lists.mutable.<AutoCloseable>empty();
            toClose.add(pageBackedAllocatorClient);
            toClose.addAll(indexedAllocators.values());
            if (pageBackedAllocations != null) {
                toClose.addAll(Arrays.asList(allRelationshipData));
            }
            toClose.add(freeNodeData);
            toClose.add(indexedAllocators);
            toClose.add(pageBackedAllocations);

            freeNodeData.clear();
            indexedAllocators.clear();

            IOUtils.closeAll(toClose);
        } finally {
            lock.unlock();
        }
    }

    @Override
    public void checkpoint(ResumableStateDataBuilder resumableStateDataBuilder) throws IOException {
        if (pageBackedAllocations == null) {
            // nothing was ever allocated
            return;
        }
        // Called with no ranges in flight, so all handed-out IdAllocators have been closed.
        // A range's cache is written back to the file when its allocator is closed.
        pageBackedAllocations.flushAndForce(FileFlushEvent.NULL, EMPTY_ASYNC_BLOCK_ACCESSOR);

        int slot = nextSnapshotSlot;
        Path snapshot = snapshotPath(slot);
        fileSystem.copyFile(localIdsPath(), snapshot);
        try (StoreChannel channel = fileSystem.open(snapshot, Set.of(StandardOpenOption.WRITE))) {
            channel.force(false);
        }
        fileSystem.tryForceDirectory(directory);

        resumableStateDataBuilder.setRelationshipIdCountersSnapshot((byte) slot);
        nextSnapshotSlot = (slot % NUM_SNAPSHOT_SLOTS) + 1;
    }

    @Override
    public void resumeFromCheckpoint(ResumableStateData resumableStateData) throws IOException {
        checkNotMappedYet();
        int slot = resumableStateData.relationshipIdCountersSnapshot();
        if (slot < 0 || slot > NUM_SNAPSHOT_SLOTS) {
            throw new IOException("Checkpoint refers to unknown relationship id counters snapshot " + slot);
        }
        if (slot == 0) {
            // the checkpointed attempt never allocated a relationship id
            fileSystem.deleteFile(localIdsPath());
        } else {
            // copy, not move: the snapshot must survive this resume attempt for a potential subsequent resume
            fileSystem.copyFile(snapshotPath(slot), localIdsPath());
            nextSnapshotSlot = (slot % NUM_SNAPSHOT_SLOTS) + 1;
        }
    }

    @Override
    public void resumeFromStart() throws IOException {
        checkNotMappedYet();
        fileSystem.deleteFile(localIdsPath());
        for (int slot = 1; slot <= NUM_SNAPSHOT_SLOTS; slot++) {
            fileSystem.deleteFile(snapshotPath(slot));
        }
        nextSnapshotSlot = 1;
    }

    private void checkNotMappedYet() {
        Preconditions.checkState(
                pageBackedAllocations == null, "resume must happen before any relationship id was allocated");
    }

    private Path localIdsPath() {
        return directory.resolve(NodeRelationshipData.LOCAL_IDS_PATH);
    }

    private Path snapshotPath(int slot) {
        return directory.resolve(NodeRelationshipData.LOCAL_IDS_PATH + SNAPSHOT_FILE_SUFFIX + slot);
    }

    private int rangeIx(long nodeId) {
        return Math.toIntExact(nodeId / nodeIdRange.numNodesPerRange());
    }

    private long nextIdFromOtherAllocators(long nodeId, int type, boolean outgoing) throws IOException {
        var scheme = RelationshipId.LocalScheme.get(nodeId, type, outgoing);
        if (scheme != null) {
            int rangeIx = rangeIx(nodeId);
            var lock = rwLock.readLock();
            try {
                lock.lock();

                var idAllocator = indexedAllocators.get(rangeIx);
                if (idAllocator == null) {
                    // fallback and use the backing page as we have no allocators at the moment for this ID
                    // still done under rwLock as we don't want this range being picked up by another allocator
                    synchronized (pageBackedAllocatorClient) {
                        // also synchronized as we don't want parallel allocators changing each others positions
                        int nextId = pageBackedAllocatorClient.getAndIncrementPageBackedLocalRelationshipId(
                                NodeApplyLocking.EMPTY, nodeId, type, scheme.maxLocalId());
                        // if we can't find an ID from this allocator, then it will be mapped by the original one
                        return nextId == NULL ? NULL : scheme.encode(nodeId, type, nextId);
                    }
                }

                // if we can't find an ID from this allocator, then it will be mapped by the original one
                return idAllocator.nextLocalIdForSchema(nodeId, type, scheme);
            } finally {
                lock.unlock();
            }
        }
        return NULL;
    }

    private void release(IdAllocatorImpl allocator) throws IOException {
        int rangeIx = allocator.index();
        var relationshipData = allocator.relationshipData;
        var lock = rwLock.writeLock();
        try {
            lock.lock();
            // cache needs to be cleared under lock to prevent the pageBackedAllocatorClient updating the backing
            // file at the same time and corrupting the allocations
            relationshipData.closeCache();
            indexedAllocators.remove(rangeIx);
            freeNodeData.add(relationshipData);
        } finally {
            lock.unlock();
        }
    }

    /**
     * Allocates the next ID for a given relationship.
     */
    interface IdAllocator extends AutoCloseable {
        /**
         * Allocates the next relationship ID. The preference for how this is generated is:
         * <ul>
         *     <li>the next local ID for the start node - scheme encoded</li>
         *     <li>the next local ID for the end node - scheme encoded</li>
         *     <li>the next mapped ID</li>
         * </ul>
         * start node
         * @param startNodeId the start node of the relationship
         * @param type the type of the relationship
         * @param endNodeId the end node of the relationship
         * @return the new relationship ID
         * @throws IOException if unable to generate the ID
         */
        long nextId(long startNodeId, int type, long endNodeId) throws IOException;

        @Override
        void close() throws IOException;
    }

    class IdAllocatorImpl implements IdAllocator {

        private final Range nodeRange;
        private final IdSequence mappedIdAllocator;
        private final NodeRelationshipData relationshipData;
        private final CursorContext cursorContext;
        private final Client idClient;

        private IdAllocatorImpl(
                Range nodeRange,
                IdSequence mappedIdAllocator,
                NodeRelationshipData relationshipData,
                CursorContext cursorContext)
                throws IOException {
            this.nodeRange = nodeRange;
            this.mappedIdAllocator = mappedIdAllocator;
            this.relationshipData = relationshipData;
            this.cursorContext = cursorContext;
            this.idClient = relationshipData.cacheRange(nodeRange).newClient(cursorContext);
        }

        @Override
        public long nextId(long startNodeId, int type, long endNodeId) throws IOException {
            // Try to encode the ID against the lower ("owner") node ID.
            long ownerNodeId = Math.min(startNodeId, endNodeId);
            long otherNodeId = Math.max(startNodeId, endNodeId);
            boolean ownerOutgoing = ownerNodeId == startNodeId;

            var ownerNodeInRange = nodeRange.covers(ownerNodeId);
            if (ownerNodeInRange) {
                // will always go to the client's cache
                long nextId = nextLocalId(ownerNodeId, type, ownerOutgoing);
                if (nextId != NULL) {
                    return nextId;
                }
            }

            var otherNodeInRange = nodeRange.covers(otherNodeId);
            if (otherNodeInRange) {
                // will always go to the client's cache
                long nextId = nextLocalId(otherNodeId, type, !ownerOutgoing);
                if (nextId != NULL) {
                    return nextId;
                }
            }

            if (ownerNodeInRange || otherNodeInRange) {
                if (ownerNodeInRange && otherNodeInRange) {
                    // already checked the cache for both sides so have to map at this point
                    return mappedIdAllocator.nextId(cursorContext);
                }

                // not found anything in this client's cache so will have to try some other allocators
                long missingNodeId = !ownerNodeInRange ? ownerNodeId : otherNodeId;
                long nextId = nextIdFromOtherAllocators(missingNodeId, type, missingNodeId == startNodeId);
                return nextId == NULL ? mappedIdAllocator.nextId(cursorContext) : nextId;
            }

            throw new IllegalArgumentException("At least one of the nodes must be within the current range " + nodeRange
                    + ", startNodeId:" + startNodeId + ", endNodeId:" + endNodeId);
        }

        @Override
        public void close() throws IOException {
            IOUtils.closeAll(idClient, () -> release(this));
        }

        private int index() {
            return rangeIx(nodeRange.fromInclusive());
        }

        private long nextLocalId(long nodeId, int type, boolean outgoing) {
            var scheme = RelationshipId.LocalScheme.get(nodeId, type, outgoing);
            return scheme == null ? NULL : nextLocalIdForSchema(nodeId, type, scheme);
        }

        private long nextLocalIdForSchema(long nodeId, int type, LocalScheme scheme) {
            int nextId = idClient.getAndIncrementNextLocalRelationshipId(nodeId, type, scheme.maxLocalId());
            return nextId == NULL ? NULL : scheme.encode(nodeId, type, nextId);
        }
    }
}
