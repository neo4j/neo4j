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

import static java.lang.Math.toIntExact;
import static org.neo4j.internal.blockformat.BlockStoreIdType.LABEL_TOKEN;
import static org.neo4j.internal.blockformat.BlockStoreIdType.PROPERTY_KEY_TOKEN;
import static org.neo4j.internal.blockformat.BlockStoreIdType.RELATIONSHIP_TYPE_TOKEN;
import static org.neo4j.internal.blockformat.metadata.TokenNamePartitioner.numberOfPartitions;

import java.util.function.LongSupplier;
import java.util.function.Supplier;
import org.neo4j.internal.blockformat.id.BlockBatchedTransactionIdSequenceProvider;
import org.neo4j.internal.blockformat.id.BlockTransactionIdSequenceProvider;
import org.neo4j.internal.id.IdGeneratorFactory;
import org.neo4j.internal.id.IdSequenceProvider;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.kernel.KernelVersion;
import org.neo4j.kernel.KernelVersionProvider;
import org.neo4j.lock.LockTracer;
import org.neo4j.lock.ResourceLocker;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.storageengine.api.CommandCreationContext;
import org.neo4j.storageengine.api.cursor.StoreCursors;

class BlockCommandCreationContext implements CommandCreationContext {
    private final IdSequenceProvider<BlockStoreIdType> idSequenceProvider;
    private final RelationshipIdGenerator relationshipIdGenerator;
    private final Tombstones tombstones;
    final CommitSerializationBuffers commitSerializationBuffers;
    final InternalErrorTracer internalErrorObserver;
    private KernelVersionProvider kernelVersionProvider;
    private CursorContext cursorContext;
    private ResourceLocker locks;
    private final RelationshipIdCache relationshipIdCache;
    private Supplier<LockTracer> lockTracer;
    private final boolean multiVersioned;
    long totalNodesDelta;
    long totalRelationshipsDelta;

    BlockCommandCreationContext(
            Stores stores,
            IdGeneratorFactory idGeneratorFactory,
            Tombstones tombstones,
            InternalErrorTracer errorTracer,
            MemoryTracker memoryTracker,
            CursorAccessPatternTracer accessPatternTracer,
            boolean multiVersioned) {
        this.tombstones = tombstones;
        this.multiVersioned = multiVersioned;
        this.internalErrorObserver = errorTracer;
        this.relationshipIdGenerator = stores.relationshipIdGenerator();
        this.commitSerializationBuffers = new CommitSerializationBuffers(stores);
        this.relationshipIdCache = new RelationshipIdCache(stores, accessPatternTracer, tombstones, memoryTracker);
        this.idSequenceProvider = multiVersioned
                ? new BlockBatchedTransactionIdSequenceProvider(idGeneratorFactory, stores)
                : new BlockTransactionIdSequenceProvider(idGeneratorFactory);
    }

    @Override
    public void initialize(
            KernelVersionProvider kernelVersionProvider,
            CursorContext cursorContext,
            StoreCursors storeCursors,
            long transactionSequenceNumber,
            LongSupplier startTimeOfOldestExecutingTransaction,
            ResourceLocker locks,
            Supplier<LockTracer> lockTracer) {
        this.kernelVersionProvider = kernelVersionProvider;
        this.cursorContext = cursorContext;
        this.lockTracer = lockTracer;
        this.locks = locks;
        this.totalNodesDelta = 0;
        this.totalRelationshipsDelta = 0;
        this.tombstones.beginTransaction(transactionSequenceNumber, startTimeOfOldestExecutingTransaction);
        this.relationshipIdCache.initialize(cursorContext, storeCursors);
    }

    @Override
    public boolean resetIds() {
        return idSequenceProvider.reset();
    }

    @Override
    public void resetCaches() {
        relationshipIdCache.reset();
    }

    Tombstones tombstonesToWrite(boolean finalChunk) {
        if (multiVersioned && finalChunk) {
            // write tombstones only for non-final chunk
            return Tombstones.NONE;
        }
        return tombstones;
    }

    ResourceLocker getLocks() {
        return locks;
    }

    @Override
    public long reserveNode() {
        return idSequenceProvider.getIdSequence(BlockStoreIdType.X1).nextId(cursorContext);
    }

    @Override
    public long reserveRelationship(
            long sourceNode,
            long targetNode,
            int relationshipType,
            boolean sourceNodeAddedInTx,
            boolean targetNodeAddedInTx) {
        try {
            return relationshipIdGenerator.reserveId(
                    sourceNode,
                    targetNode,
                    relationshipType,
                    locks,
                    lockTracer.get(),
                    relationshipIdCache,
                    sourceNodeAddedInTx,
                    targetNodeAddedInTx,
                    cursorContext,
                    idSequenceProvider.getIdSequence(BlockStoreIdType.MAPPED_RELATIONSHIP));
        } catch (Throwable throwable) {
            internalErrorObserver.traceWriteError(throwable);
            throw throwable;
        }
    }

    @Override
    public long reserveSchema() {
        return idSequenceProvider.getIdSequence(BlockStoreIdType.SCHEMA).nextId(cursorContext);
    }

    @Override
    public int reserveLabelTokenId(String tokenName) {
        return allocateTokenId(tokenName, LABEL_TOKEN);
    }

    @Override
    public int reservePropertyKeyTokenId(String tokenName) {
        return allocateTokenId(tokenName, PROPERTY_KEY_TOKEN);
    }

    @Override
    public int reserveRelationshipTypeTokenId(String tokenName) {
        return allocateTokenId(tokenName, RELATIONSHIP_TYPE_TOKEN);
    }

    private int allocateTokenId(String tokenName, BlockStoreIdType propertyKeyToken) {
        return toIntExact(idSequenceProvider
                .getIdSequence(propertyKeyToken)
                .nextConsecutiveIdRange(numberOfPartitions(tokenName), 0, cursorContext)
                .id());
    }

    @Override
    public KernelVersion kernelVersion() {
        return kernelVersionProvider.kernelVersion();
    }

    @Override
    public void close() {
        relationshipIdCache.close();
        idSequenceProvider.release(cursorContext);
    }

    IdSequenceProvider<BlockStoreIdType> idSequenceProvider() {
        return idSequenceProvider;
    }
}
