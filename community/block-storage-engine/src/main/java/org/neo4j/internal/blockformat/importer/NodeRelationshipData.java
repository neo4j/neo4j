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
import static org.neo4j.internal.blockformat.importer.BatchCollector.checkCursor;

import java.io.Closeable;
import java.io.IOException;
import java.nio.file.OpenOption;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.function.Supplier;
import org.apache.commons.lang3.mutable.MutableLong;
import org.eclipse.collections.api.factory.Sets;
import org.eclipse.collections.api.map.primitive.IntIntMap;
import org.eclipse.collections.api.set.ImmutableSet;
import org.neo4j.internal.batchimport.cache.LongArray;
import org.neo4j.internal.batchimport.cache.NumberArrayFactory;
import org.neo4j.io.IOUtils;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.io.pagecache.PageCursor;
import org.neo4j.io.pagecache.PagedFile;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.io.pagecache.impl.muninn.StoreFile;
import org.neo4j.memory.MemoryTracker;

/**
 * A temporary place to keep data per node, related to import of relationships.
 * The data is backed by a temporary page cache file, but the "current" range of an import is cached
 * into e.g. {@link org.neo4j.internal.batchimport.cache.NumberArray} for faster and more concurrent access.
 */
class NodeRelationshipData implements Closeable {

    static final String LOCAL_IDS_PATH = "nodeLocalRelationshipIds";

    static final int CACHE_SIZE_PER_NODE = Long.BYTES;
    private static final int NODE_CROSS_GEN_DATA_SIZE = Long.BYTES;
    private final int nodeCrossGenDataRecordsPerPage;
    static final int NUM_REL_ID_SLOTS = 7;
    private static final int REL_ID_SLOT_BITS = 9;
    private static final long REL_ID_SLOT_MASK = (1 << REL_ID_SLOT_BITS) - 1;

    private final PagedFile nodeLocalRelationshipIdsFile;
    private final boolean pagedFileManagedByNodeData;
    private final LongArray localRelIdsArray;
    private Cache cache;

    private NodeRelationshipData(
            PagedFile nodeLocalRelationshipIdsFile,
            int payloadSize,
            Supplier<LongArray> longArraySupplier,
            boolean pagedFileManagedByNodeData) {
        this.nodeLocalRelationshipIdsFile = nodeLocalRelationshipIdsFile;
        this.nodeCrossGenDataRecordsPerPage = nodeCrossGenDataRecordsPerPage(payloadSize);
        this.localRelIdsArray = longArraySupplier == null ? null : longArraySupplier.get();
        this.pagedFileManagedByNodeData = pagedFileManagedByNodeData;
    }

    NodeRelationshipData(
            PageCache pageCache,
            Path directory,
            int payloadSize,
            Supplier<LongArray> longArraySupplier,
            boolean deleteOnClose)
            throws IOException {
        this(
                pageCache.map(
                        new StoreFile(directory.resolve(LOCAL_IDS_PATH)),
                        NodeRelationshipData.class.getSimpleName(),
                        openOptions(deleteOnClose)),
                payloadSize,
                longArraySupplier,
                true);
    }

    NodeRelationshipData(
            PagedFile nodeLocalRelationshipIdsFile, int payloadSize, Supplier<LongArray> longArraySupplier) {
        this(nodeLocalRelationshipIdsFile, payloadSize, longArraySupplier, false);
    }

    static int nodeCrossGenDataRecordsPerPage(int payloadSize) {
        return ((payloadSize - NODE_CROSS_GEN_DATA_SIZE) / NODE_CROSS_GEN_DATA_SIZE) + 1;
    }

    static Supplier<LongArray> longArraySupplier(
            NumberArrayFactory numberArrayFactory, NodeIdRange nodeIdRange, MemoryTracker memoryTracker) {
        return () -> numberArrayFactory.newLongArray(nodeIdRange.numNodesPerRange(), 0, memoryTracker);
    }

    Client newClient(CursorContext cursorContext) throws IOException {
        return new Client(nodeLocalRelationshipIdsFile, cache, nodeCrossGenDataRecordsPerPage, cursorContext);
    }

    /**
     * Prepares this data structure for import of relationships for nodes in the given {@code range}.
     * The data for the nodes in this range will be cached for faster access, and then written back to
     * the paged file in {@link #closeCache()}, or when caching the next range.
     * @param range the {@link NodeIdRange.Range} to cache.
     * @throws IOException on I/O error reading from backing paged file.
     */
    NodeRelationshipData cacheRange(NodeIdRange.Range range) throws IOException {
        if (localRelIdsArray == null) {
            throw new IllegalStateException("No caching has been provided");
        }

        closeCache();
        localRelIdsArray.clear();
        this.cache = new Cache(
                nodeLocalRelationshipIdsFile,
                range,
                localRelIdsArray,
                nodeCrossGenDataRecordsPerPage,
                pagedFileManagedByNodeData ? PagedFile.PF_SHARED_READ_LOCK : PagedFile.PF_SHARED_WRITE_LOCK);
        return this;
    }

    /**
     * Closes the previously cached range (from call to {@link #cacheRange(NodeIdRange.Range)}, and writes
     * back the cached data to the backing paged file.
     * @throws IOException on I/O error writing to the backing paged file.
     */
    void closeCache() throws IOException {
        if (this.cache != null) {
            this.cache.close();
            this.cache = null;
        }
    }

    @Override
    public void close() throws IOException {
        if (pagedFileManagedByNodeData) {
            IOUtils.closeAll(this::closeCache, nodeLocalRelationshipIdsFile, localRelIdsArray);
        } else {
            IOUtils.closeAll(this::closeCache, localRelIdsArray);
        }
    }

    private static ImmutableSet<OpenOption> openOptions(boolean deleteOnClose) {
        var openOptions = Sets.mutable.<OpenOption>of(
                StandardOpenOption.CREATE, StandardOpenOption.READ, StandardOpenOption.WRITE);
        if (deleteOnClose) {
            openOptions.add(StandardOpenOption.DELETE_ON_CLOSE);
        }
        return openOptions.toImmutable();
    }

    private static int getAndIncrementNextLocalRelationshipIdFromCache(Cache cache, long nodeId, int type, int maxId) {
        long nextLocalRelationshipIdSlots;
        long update;
        int nextLocalRelationshipId;
        int shift = localRelationshipIdSlotsShift(type);
        do {
            nextLocalRelationshipIdSlots = cache.nextLocalRelationshipIdSlots(nodeId);
            nextLocalRelationshipId = getLocalRelationshipId(nextLocalRelationshipIdSlots, shift);
            // This comparison is strictly less-than so that we don't need one more bit just to indicate that
            // the local ID range is exhausted. I.e. consider maxId == 0b1_1111_1111 then we'd need 10 bits,
            // i.e. one more than that of the maxId to indicate exhausted. Saving this one bit enables one
            // more slot for local ID per type. This is dependent on that maxId is a bit pattern of all-1's,
            // but there's no reasonable scenario where it shouldn't be.
            if (nextLocalRelationshipId >= maxId) {
                nextLocalRelationshipId = (int) NULL;
                break;
            }
            update = putLocalRelationshipId(nextLocalRelationshipIdSlots, shift, nextLocalRelationshipId + 1);
        } while (!cache.casNextLocalRelationshipIdSlots(nodeId, nextLocalRelationshipIdSlots, update));
        return nextLocalRelationshipId;
    }

    static class Client implements Closeable {
        private final PageCursor cursor;
        private final Cache cache;
        private final int nodeCrossGenDataRecordsPerPage;

        Client(PagedFile file, Cache cache, int nodeCrossGenDataRecordsPerPage, CursorContext cursorContext)
                throws IOException {
            this.cache = cache;
            this.nodeCrossGenDataRecordsPerPage = nodeCrossGenDataRecordsPerPage;
            this.cursor = file.io(0, PagedFile.PF_SHARED_WRITE_LOCK, cursorContext);
        }

        /**
         * Allocates a free node-local relationship ID (the {@link org.neo4j.internal.blockformat.RelationshipId.LocalScheme#localId(long)}
         * part of a relationship ID, or returns {@code -1} if there were no available local relationship IDs
         * left for the given {@code nodeId}. The cache will always be consulted, i.e. this call will not check the
         * backing page file for another range.
         *
         * @param nodeId the node to try and allocate a local relationship ID at.
         * @param type the relationship type token ID.
         * @param maxId the maximum local relationship ID allowed to be allocated for this node.
         * @return the allocated local relationship ID for this node, or {@code -1} if no local relationship ID
         * was available for this node.
         */
        int getAndIncrementNextLocalRelationshipId(long nodeId, int type, int maxId) {
            assert cache != null && cache.covers(nodeId) : "The node must exist within this client's range: " + nodeId;
            return getAndIncrementNextLocalRelationshipIdFromCache(cache, nodeId, type, maxId);
        }

        /**
         * Allocates a free node-local relationship ID (the {@link org.neo4j.internal.blockformat.RelationshipId.LocalScheme#localId(long)}
         * by consulting the backing paged file. The {@code nodeLocks} will be used to manage concurrent modifications
         * of that node.
         *
         * @param nodeLocking used for concurrency control
         * @param nodeId the node to try and allocate a local relationship ID at.
         * @param type the relationship type token ID.
         * @param maxId the maximum local relationship ID allowed to be allocated for this node.
         * @return the allocated local relationship ID for this node, or {@code -1} if no local relationship ID
         * was available for in the backing paged file.
         * @throws IOException on I/O error accessing the backing paged file.
         */
        int getAndIncrementPageBackedLocalRelationshipId(NodeApplyLocking nodeLocking, long nodeId, int type, int maxId)
                throws IOException {
            assert cache == null || !cache.covers(nodeId)
                    : "The node must NOT exist within this client's range: " + nodeId;
            return getAndIncrementNextLocalRelationshipIdWithCursor(nodeId, type, maxId, nodeLocking);
        }

        /**
         * Allocates a free node-local relationship ID (the {@link org.neo4j.internal.blockformat.RelationshipId.LocalScheme#localId(long)}
         * part of a relationship ID, or returns {@code -1} if there were no available local relationship IDs
         * left for the given {@code nodeId}. If the given {@code nodeId} is currently cached (i.e. within the current range)
         * then the cache will be consulted, otherwise the backing paged file will be consulted, at which point
         * the {@code nodeLocks} will be used to manage concurrent modifications of that node.
         *
         * @param nodeId the node to try and allocate a local relationship ID at.
         * @param type the relationship type token ID.
         * @param maxId the maximum local relationship ID allowed to be allocated for this node.
         * @param nodeLocking used for concurrency control when state that is outside the current range
         * needs to be manipulated. State within the range is cached and can be CAS:ed instead.
         * @return the allocated local relationship ID for this node, or {@code -1} if no local relationship ID
         * was available for this node.
         * @throws IOException on I/O error accessing the backing paged file.
         */
        int getAndIncrementNextLocalRelationshipId(long nodeId, int type, int maxId, NodeApplyLocking nodeLocking)
                throws IOException {
            if (cache != null && cache.covers(nodeId)) {
                return getAndIncrementNextLocalRelationshipIdFromCache(cache, nodeId, type, maxId);
            } else {
                // This is for the case where one node is inside the range and the other one not,
                // and the node inside the range has no local rel IDs to hand out, so the other node
                // (which is outside the range) need to be consulted.
                return getAndIncrementNextLocalRelationshipIdWithCursor(nodeId, type, maxId, nodeLocking);
            }
        }

        int getLocalRelationshipIdWithCursor(long nodeId, int type, int maxId, NodeApplyLocking nodeLocks)
                throws IOException {
            positionCursor(cursor, nodeId, nodeCrossGenDataRecordsPerPage);
            int shift = localRelationshipIdSlotsShift(type);

            // First check optimistically that if there are no available local IDs then we don't need to lock and try
            long nextLocalRelationshipIdSlots = cursor.getLong(cursor.getOffset());
            if (getLocalRelationshipId(nextLocalRelationshipIdSlots, shift) >= maxId) {
                return (int) NULL;
            }

            try {
                nodeLocks.lockNode(nodeId);
                nextLocalRelationshipIdSlots = cursor.getLong(cursor.getOffset());
                int nextLocalRelationshipId = getLocalRelationshipId(nextLocalRelationshipIdSlots, shift);
                if (nextLocalRelationshipId >= maxId) {
                    return (int) NULL;
                }
                return nextLocalRelationshipId;
            } finally {
                nodeLocks.unlockNode(nodeId);
            }
        }

        private int getAndIncrementNextLocalRelationshipIdWithCursor(
                long nodeId, int type, int maxId, NodeApplyLocking nodeLocks) throws IOException {
            positionCursor(cursor, nodeId, nodeCrossGenDataRecordsPerPage);

            // First check optimistically that if there are no available local IDs then we don't need to lock and try
            long nextLocalRelationshipIdSlots = cursor.getLong(cursor.getOffset());
            int shift = localRelationshipIdSlotsShift(type);
            if (getLocalRelationshipId(nextLocalRelationshipIdSlots, shift) >= maxId) {
                return (int) NULL;
            }

            long update;
            int nextLocalRelationshipId;
            nodeLocks.lockNode(nodeId);
            try {
                nextLocalRelationshipIdSlots = cursor.getLong(cursor.getOffset());
                nextLocalRelationshipId = getLocalRelationshipId(nextLocalRelationshipIdSlots, shift);
                if (nextLocalRelationshipId >= maxId) {
                    return (int) NULL;
                }
                update = putLocalRelationshipId(nextLocalRelationshipIdSlots, shift, nextLocalRelationshipId + 1);
                cursor.putLong(cursor.getOffset(), update);
                return nextLocalRelationshipId;
            } finally {
                nodeLocks.unlockNode(nodeId);
            }
        }

        @Override
        public void close() throws IOException {
            cursor.close();
        }

        /**
         * Add local relationship ID state for the given node to this data structure
         * (merged with any existing data for this node).
         *
         * @param nodeId node owning the local relationship IDs.
         * @param data map of relationship type token ID -> highest local relationship ID for that type.
         * @throws IOException on I/O error accessing the backing paged file.
         */
        void mergeLocalRelationshipIds(long nodeId, IntIntMap data) throws IOException {
            positionCursor(cursor, nodeId, nodeCrossGenDataRecordsPerPage);
            var nextLocalRelationshipIdSlots = cursor.getLong(cursor.getOffset());
            nextLocalRelationshipIdSlots = initializeLocalRelationshipIds(data, nextLocalRelationshipIdSlots);
            cursor.putLong(nextLocalRelationshipIdSlots);
            checkCursor(cursor);
        }

        private long initializeLocalRelationshipIds(IntIntMap data, long nextLocalRelationshipIdSlots) {
            var slots = new MutableLong(nextLocalRelationshipIdSlots);
            data.forEachKeyValue((type, highestLocalId) -> {
                int highLocalId = highestLocalId + 1;
                int shift = localRelationshipIdSlotsShift(type);
                int prev = getLocalRelationshipId(slots.longValue(), shift);
                int toWrite = (int) Math.min(Math.max(prev, highLocalId), REL_ID_SLOT_MASK);
                slots.setValue(putLocalRelationshipId(slots.longValue(), shift, toWrite));
            });
            return slots.longValue();
        }
    }

    private static int localRelationshipIdSlotsShift(int type) {
        return (type % NUM_REL_ID_SLOTS) * REL_ID_SLOT_BITS;
    }

    private static int getLocalRelationshipId(long slots, int shift) {
        return Math.toIntExact((slots >>> shift) & REL_ID_SLOT_MASK);
    }

    private static long putLocalRelationshipId(long slots, int shift, int value) {
        var mask = REL_ID_SLOT_MASK << shift;
        return (slots & ~mask) | (((long) value) << shift);
    }

    // In-memory cache for the NodeRelationshipData within the current range
    private static class Cache implements Closeable {
        private final PagedFile backingFile;
        private final NodeIdRange.Range range;
        private final LongArray localRelIdArray;
        private final int nodeCrossGenDataRecordsPerPage;

        Cache(
                PagedFile backingFile,
                NodeIdRange.Range range,
                LongArray localRelIdArray,
                int nodeCrossGenDataRecordsPerPage,
                int pfFlags)
                throws IOException {
            this.backingFile = backingFile;
            this.range = range;
            this.localRelIdArray = localRelIdArray;
            this.nodeCrossGenDataRecordsPerPage = nodeCrossGenDataRecordsPerPage;
            try (var cursor = backingFile.io(0, pfFlags, CursorContext.NULL_CONTEXT)) {
                long id = range.fromInclusive();
                long toExclusive = range.toExclusive();
                while (id < toExclusive) {
                    id = loadFromPage(cursor, id, toExclusive);
                }
            }
        }

        boolean covers(long nodeId) {
            return range.covers(nodeId);
        }

        long nextLocalRelationshipIdSlots(long nodeId) {
            return localRelIdArray.get(range.toRelative(nodeId));
        }

        boolean casNextLocalRelationshipIdSlots(long nodeId, long expect, long update) {
            return localRelIdArray.compareAndSet(range.toRelative(nodeId), expect, update);
        }

        @Override
        public void close() throws IOException {
            try (var cursor = backingFile.io(0, PagedFile.PF_SHARED_WRITE_LOCK, CursorContext.NULL_CONTEXT)) {
                long toExclusive = range.toExclusive();
                for (long nodeId = range.fromInclusive(); nodeId < toExclusive; ) {
                    nodeId = writePage(cursor, nodeId, toExclusive);
                }
            }
        }

        private long limitToPage(long id, long toExclusive) {
            long pageId = id / nodeCrossGenDataRecordsPerPage;
            return Math.min(toExclusive, (pageId + 1) * nodeCrossGenDataRecordsPerPage);
        }

        private long loadFromPage(PageCursor cursor, long id, long toExclusive) throws IOException {
            long toId = limitToPage(id, toExclusive);
            if (!positionCursor(cursor, id, nodeCrossGenDataRecordsPerPage)) {
                return toId;
            }

            cursor.mark();
            do {
                cursor.setOffsetToMark();
                for (long nodeId = id; nodeId < toId; nodeId++) {
                    localRelIdArray.set(range.toRelative(nodeId), cursor.getLong());
                }
            } while (cursor.shouldRetry());
            checkCursor(cursor);
            return toId;
        }

        private long writePage(PageCursor cursor, long id, long toExclusive) throws IOException {
            positionCursor(cursor, id, nodeCrossGenDataRecordsPerPage);
            long toId = limitToPage(id, toExclusive);
            for (long nodeId = id; nodeId < toId; nodeId++) {
                long relativeIndex = range.toRelative(nodeId);
                long nextLocalRelationshipIdSlots = localRelIdArray.get(relativeIndex);
                cursor.putLong(nextLocalRelationshipIdSlots);
            }
            return toId;
        }
    }

    private static boolean positionCursor(PageCursor cursor, long nodeId, int nodeCrossGenDataRecordsPerPage)
            throws IOException {
        long pageId = nodeId / nodeCrossGenDataRecordsPerPage;
        int pageOffset = (int) ((nodeId % nodeCrossGenDataRecordsPerPage) * NODE_CROSS_GEN_DATA_SIZE);
        if (!cursor.next(pageId)) {
            return false;
        }
        cursor.setOffset(pageOffset);
        return true;
    }
}
