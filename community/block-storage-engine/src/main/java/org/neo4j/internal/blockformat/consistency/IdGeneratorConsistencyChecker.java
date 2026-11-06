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

import static org.neo4j.internal.helpers.collection.LongRange.range;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import org.neo4j.collection.PrimitiveLongResourceIterator;
import org.neo4j.common.EntityType;
import org.neo4j.consistency.checking.ConsistencyCheckIncompleteException;
import org.neo4j.internal.blockformat.BlockFormatVersion;
import org.neo4j.internal.blockformat.Stores;
import org.neo4j.internal.blockformat.VectorStore;
import org.neo4j.internal.blockformat.VectorStoreIdType;
import org.neo4j.internal.blockformat.consistency.BlockConsistencyChecker.ContextTag;
import org.neo4j.internal.id.IdGenerator;
import org.neo4j.io.IOUtils;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.storageengine.api.cursor.StoreCursors;

class IdGeneratorConsistencyChecker implements StoreReader.Visitor {
    private static final ContextTag TAG = ContextTag.ID_CHECKER;
    private final BlockConsistencyChecker.Context context;
    private final IdHashes x1Hashes;
    private final PartitionedHashes<IdHashes> xDNodeHashes;
    private final PartitionedHashes<IdHashes> xDRelsHashes;
    private final IdHashes mappedRelsHashes;
    private final Map<VectorStoreIdType, IdHashes> vectorHashes = new ConcurrentHashMap<>();
    private final Stores stores;
    private final int ranges;

    IdGeneratorConsistencyChecker(BlockConsistencyChecker.Context context, long maxMemoryPerChecker) {
        this.context = context;
        this.stores = context.stores;
        this.ranges = Hashes.numRanges(
                IdHashes.MAX_NBR_RANGES, IdHashes.NUM_TYPES, context.numberOfThreads, maxMemoryPerChecker / 4);
        // X1 read in StoreReader is sequential access, thus no need for Partitions
        this.x1Hashes = new IdHashes(stores.x1Store.idGenerator(), false, ranges);
        // But XD read is random, so lets partition it!
        this.xDNodeHashes = new PartitionedHashes<>(
                () -> new IdHashes(stores.dynamicNodeStore.idGenerator(), true, ranges), context.numberOfThreads);
        this.xDRelsHashes = new PartitionedHashes<>(
                () -> new IdHashes(stores.dynamicRelationshipStore.idGenerator(), true, ranges),
                context.numberOfThreads);

        // Mapped read in StoreReader is sequential access, thus no need for Partitions
        this.mappedRelsHashes = new IdHashes(stores.relationshipIdMapStore.idGenerator(), false, ranges);
    }

    @Override
    public HashClients instantiateThreadLocalResource(
            CursorContext cursorContext, StoreCursors storeCursors, Stage stage, long fromNodeId, long toNodeId) {
        return switch (stage) {
            case SPARSE ->
                new HashClients(
                        x1Hashes.newClient(),
                        xDNodeHashes.nextPartition().newClient(),
                        xDRelsHashes.nextPartition().newClient(),
                        null);
            case DENSE -> null;
            case MAPPED -> new HashClients(null, null, null, mappedRelsHashes.newClient());
        };
    }

    void check() throws ConsistencyCheckIncompleteException {
        try (var outerExecutor = context.parallelExecution.executor(TAG)) {
            outerExecutor.submit(() -> checkGeneratorVsStore(stores.x1Store.idGenerator(), x1Hashes));
            outerExecutor.submit(
                    () -> checkGeneratorVsStore(stores.dynamicNodeStore.idGenerator(), xDNodeHashes.merged()));
            outerExecutor.submit(
                    () -> checkGeneratorVsStore(stores.dynamicRelationshipStore.idGenerator(), xDRelsHashes.merged()));
            outerExecutor.submit(
                    () -> checkGeneratorVsStore(stores.relationshipIdMapStore.idGenerator(), mappedRelsHashes));
            for (Map.Entry<VectorStoreIdType, IdHashes> entry : vectorHashes.entrySet()) {
                outerExecutor.submit(() -> checkGeneratorVsStore(
                        stores.vectorStores
                                .get(entry.getKey().coordinate(), entry.getKey().dimensions())
                                .idGenerator(),
                        entry.getValue()));
            }
        }
    }

    private void checkGeneratorVsStore(IdGenerator idGenerator, IdHashes hashes)
            throws ConsistencyCheckIncompleteException {
        var partitions = context.parallelExecution.partition(range(0, hashes.highId), (from, to, last) -> () -> {
            try (var inconsistencies = new BlockConsistencyChecker.SimpleStatistics.Map(context.summary)) {
                try (PrimitiveLongResourceIterator unusedIterator = idGenerator.notUsedIdsIterator(from, to);
                        IdHashes.IdClient client = hashes.newClient()) {
                    if (hashes.hashingUsedIds) {
                        hashUsedIds(from, to, unusedIterator, client);
                    } else {
                        hashUnusedIds(unusedIterator, client);
                    }
                } catch (IOException e) {
                    context.logError(
                            inconsistencies.get(BlockConsistencyChecker.InconsistencyType.ID_GENERATOR),
                            "Unable to read free IDs of type " + idGenerator.idType(),
                            e);
                }
            }
        });
        context.parallelExecution.run(TAG, partitions);
        if (context.cancelled()) {
            return;
        }
        try (var inconsistencies = new BlockConsistencyChecker.SimpleStatistics.Map(context.summary)) {
            for (int i = 0; i < hashes.numRanges; i++) {
                if (!hashes.hashesMatch(IdHashes.STORE, IdHashes.ID_GENERATOR, i)) {
                    context.logError(
                            inconsistencies.get(BlockConsistencyChecker.InconsistencyType.ID_GENERATOR),
                            "IDs for %s in range [%s,%s) have mismatching state between store and id generator.",
                            idGenerator.idType(),
                            hashes.entitiesPerRange * i,
                            hashes.entitiesPerRange * (i + 1));
                }
            }
        }
    }

    private void hashUsedIds(
            long rangeStart, long rangeHighId, PrimitiveLongResourceIterator unusedIterator, IdHashes.IdClient client) {
        long prevUnused = rangeStart - 1;
        while (prevUnused < rangeHighId && !context.cancelled()) {
            long nextUnused = unusedIterator.hasNext() ? unusedIterator.next() : rangeHighId;
            for (long usedId = prevUnused + 1; usedId < nextUnused; usedId++) {
                client.update(usedId, IdHashes.ID_GENERATOR);
            }
            prevUnused = nextUnused;
        }
    }

    private void hashUnusedIds(PrimitiveLongResourceIterator unusedIterator, IdHashes.IdClient client) {
        while (unusedIterator.hasNext() && !context.cancelled()) {
            client.update(unusedIterator.next(), IdHashes.ID_GENERATOR);
        }
    }

    @Override
    public void visitUnusedX1(long id, StoreReader.VisitorContext visitorContext) {
        HashClients hashClient = visitorContext.threadLocalResource(this);
        hashClient.x1().update(id, IdHashes.STORE);
    }

    @Override
    public void visitInUseNodeXD(long id, int numIds, StoreReader.VisitorContext visitorContext) {
        HashClients hashClient = visitorContext.threadLocalResource(this);
        updateDynamicStore(id, numIds, hashClient.xDNode());
    }

    @Override
    public void visitInUseRelationshipsXD(long id, int numIds, StoreReader.VisitorContext visitorContext) {
        HashClients hashClient = visitorContext.threadLocalResource(this);
        updateDynamicStore(id, numIds, hashClient.xDRels());
    }

    @Override
    public void visitUnusedMappedRelationship(long id, StoreReader.VisitorContext visitorContext) {
        HashClients hashClient = visitorContext.threadLocalResource(this);
        hashClient.mappedRels().update(id, IdHashes.STORE);
    }

    VectorStore.VectorStoreHeaderVisitor newVisitor() {
        return new VectorStore.VectorStoreHeaderVisitor() {
            private final Map<VectorStoreIdType, IdHashes.IdClient> clients = new HashMap<>();

            @Override
            public void visit(
                    VectorStoreIdType idType,
                    long id,
                    long ownerId,
                    BlockFormatVersion version,
                    EntityType ownerType,
                    boolean inUse) {
                if (inUse) {
                    IdHashes.IdClient client = clients.computeIfAbsent(
                            idType,
                            t -> vectorHashes
                                    .computeIfAbsent(
                                            idType,
                                            ignored -> new IdHashes(
                                                    stores.vectorStores
                                                            .get(idType.coordinate(), idType.dimensions())
                                                            .idGenerator(),
                                                    true,
                                                    ranges))
                                    .newClient());
                    client.update(id, IdHashes.STORE);
                }
            }

            @Override
            public void close() {
                IOUtils.closeAllSilently(clients.values());
            }
        };
    }

    private static void updateDynamicStore(long id, int numIds, IdHashes.IdClient hashClient) {
        for (int i = 0; i < numIds; i++) {
            hashClient.update(id + i, IdHashes.STORE);
        }
    }

    private record HashClients(
            IdHashes.IdClient x1, IdHashes.IdClient xDNode, IdHashes.IdClient xDRels, IdHashes.IdClient mappedRels)
            implements AutoCloseable {
        @Override
        public void close() {
            try (x1;
                    xDNode;
                    xDRels;
                    mappedRels) {}
        }
    }

    private static class IdHashes extends Hashes {
        private static final int MAX_NBR_RANGES = 10000;
        private static final int STORE = 0;
        private static final int ID_GENERATOR = 1;
        private static final int NUM_TYPES = 2;
        private final boolean hashingUsedIds;

        IdHashes(IdGenerator idGenerator, boolean hashingUsedIds, int maxNumberOfRanges) {
            super(NUM_TYPES, idGenerator.getHighestWritten() + 1L, maxNumberOfRanges);
            this.hashingUsedIds = hashingUsedIds;
        }

        @Override
        IdClient newClient() {
            return new IdClient();
        }

        class IdClient extends Client {
            void update(long id, int type) {
                int range = rangeIndex(id);
                long msb = hashMSBDependentData(id);
                long lsb = hashLSBDependentData(id, msb);
                super.update(type, range, msb, lsb);
            }
        }
    }
}
