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
package org.neo4j.kernel.impl.transaction;

import static org.neo4j.io.fs.ReadableChannel.BASE_TERM;
import static org.neo4j.wal.EmptyLogTailMetadata.EMPTY_APPEND_BATCH_INFO;

import java.io.IOException;
import java.util.Optional;
import java.util.UUID;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.io.pagecache.context.TransactionIdSnapshot;
import org.neo4j.kernel.KernelVersion;
import org.neo4j.storageengine.api.ClosedBatchMetadata;
import org.neo4j.storageengine.api.ClosedTransactionMetadata;
import org.neo4j.storageengine.api.ExternalStoreId;
import org.neo4j.storageengine.api.LogMetadataProvider;
import org.neo4j.storageengine.api.MetadataProvider;
import org.neo4j.storageengine.api.OpenTransactionMetadata;
import org.neo4j.storageengine.api.StoreId;
import org.neo4j.storageengine.api.TransactionId;
import org.neo4j.storageengine.api.TransactionIdStore;
import org.neo4j.storageengine.util.HighestAppendBatch;
import org.neo4j.test.LatestVersions;
import org.neo4j.util.concurrent.OutOfOrderSequence;
import org.neo4j.wal.AppendBatchInfo;
import org.neo4j.wal.LogPosition;
import org.neo4j.wal.entry.LogFormat;

public class SimpleMetaDataProvider implements MetadataProvider, LogMetadataProvider {
    private final SimpleTransactionIdStore transactionIdStore;
    private final SimpleLogVersionRepository logVersionRepository;
    private final ExternalStoreId externalStoreId = new ExternalStoreId(UUID.randomUUID());
    private final HighestAppendBatch appendBatchInfo = new HighestAppendBatch(EMPTY_APPEND_BATCH_INFO);
    private final SimpleAppendIndexProvider appendIndexProvider;
    private volatile long lowestAvailableCommittedTransactionId = TransactionIdStore.UNKNOWN_TX_ID;
    private volatile KernelVersion kernelVersion = LatestVersions.LATEST_KERNEL_VERSION;
    private volatile LogFormat logFormat = LatestVersions.LATEST_LOG_FORMAT;

    public SimpleMetaDataProvider() {
        transactionIdStore = new SimpleTransactionIdStore();
        logVersionRepository = new SimpleLogVersionRepository();
        appendIndexProvider = new SimpleAppendIndexProvider();
    }

    @Override
    public void close() throws IOException {}

    @Override
    public long getCurrentLogVersion() {
        return logVersionRepository.getCurrentLogVersion();
    }

    @Override
    public void setCurrentLogVersion(long version) {
        logVersionRepository.setCurrentLogVersion(version);
    }

    @Override
    public long incrementAndGetVersion() {
        return logVersionRepository.incrementAndGetVersion();
    }

    @Override
    public long getCheckpointLogVersion() {
        return logVersionRepository.getCheckpointLogVersion();
    }

    @Override
    public void setCheckpointLogVersion(long version) {
        logVersionRepository.setCheckpointLogVersion(version);
    }

    @Override
    public long incrementAndGetCheckpointLogVersion() {
        return logVersionRepository.incrementAndGetCheckpointLogVersion();
    }

    @Override
    public StoreId getStoreId() {
        return new StoreId(1, 1, "engine-1", "format-1", 1, 1);
    }

    @Override
    public ExternalStoreId getExternalStoreId() {
        return externalStoreId;
    }

    @Override
    public long nextCommittingTransactionId() {
        return transactionIdStore.nextCommittingTransactionId();
    }

    @Override
    public void transactionCommitted(long transactionId, long appendIndex, long commitTimestamp) {
        transactionIdStore.transactionCommitted(transactionId, appendIndex, commitTimestamp);
    }

    @Override
    public long getLastCommittedTransactionId() {
        return transactionIdStore.getLastCommittedTransactionId();
    }

    @Override
    public TransactionId getLastCommittedTransaction() {
        return transactionIdStore.getLastCommittedTransaction();
    }

    @Override
    public long getHighestGapFreeClosedTransactionId() {
        return transactionIdStore.getHighestGapFreeClosedTransactionId();
    }

    @Override
    public TransactionIdSnapshot getClosedTransactionSnapshot() {
        return transactionIdStore.getClosedTransactionSnapshot();
    }

    @Override
    public ClosedTransactionMetadata getHighestGapFreeClosedTransaction() {
        return transactionIdStore.getHighestGapFreeClosedTransaction();
    }

    @Override
    public ClosedBatchMetadata getLastClosedBatch() {
        return transactionIdStore.getLastClosedBatch();
    }

    @Override
    public void setLastCommittedAndClosedTransactionId(
            long transactionId,
            long lastClosedTxId,
            long[] notClosedTransactions,
            long transactionAppendIndex,
            KernelVersion kernelVersion,
            long commitTimestamp,
            long byteOffset,
            long logVersion,
            long appendIndex,
            long lastClosedBatchConsensusIndex,
            int lastClosedBatchChecksum,
            OpenTransactionMetadata earliestOpenTransactionMetadata,
            OutOfOrderSequence.NumberWithMeta lastClosedTxIdInfo) {
        transactionIdStore.setLastCommittedAndClosedTransactionId(
                transactionId,
                lastClosedTxId,
                notClosedTransactions,
                transactionAppendIndex,
                kernelVersion,
                commitTimestamp,
                byteOffset,
                logVersion,
                appendIndex,
                lastClosedBatchConsensusIndex,
                lastClosedBatchChecksum,
                earliestOpenTransactionMetadata,
                lastClosedTxIdInfo);
        appendIndexProvider.setAppendIndex(appendIndex);
        this.appendBatchInfo.set(
                appendIndex,
                LogPosition.UNSPECIFIED,
                lastClosedBatchConsensusIndex,
                lastClosedBatchChecksum,
                kernelVersion);
    }

    @Override
    public void setLastCommittedAndClosedTransactionId(
            long transactionId,
            long transactionAppendIndex,
            KernelVersion kernelVersion,
            long commitTimestamp,
            long byteOffset,
            long logVersion,
            long appendIndex,
            long lastClosedBatchConsensusIndex,
            int lastClosedBatchChecksum) {
        transactionIdStore.setLastCommittedAndClosedTransactionId(
                transactionId,
                transactionAppendIndex,
                kernelVersion,
                commitTimestamp,
                byteOffset,
                logVersion,
                appendIndex,
                lastClosedBatchConsensusIndex,
                lastClosedBatchChecksum);
        appendIndexProvider.setAppendIndex(appendIndex);
        this.appendBatchInfo.set(
                appendIndex,
                LogPosition.UNSPECIFIED,
                lastClosedBatchConsensusIndex,
                lastClosedBatchChecksum,
                kernelVersion);
    }

    @Override
    public void transactionClosed(
            long transactionId,
            long appendIndex,
            KernelVersion kernelVersion,
            long logVersion,
            long byteOffset,
            long commitTimestamp) {
        transactionIdStore.transactionClosed(
                transactionId, appendIndex, kernelVersion, logVersion, byteOffset, commitTimestamp);
    }

    @Override
    public void batchClosed(
            long transactionId,
            long appendIndex,
            boolean firstBatch,
            boolean lastBatch,
            KernelVersion kernelVersion,
            LogPosition logPositionAfter,
            long consensusIndex,
            int checksum) {
        transactionIdStore.batchClosed(
                transactionId,
                appendIndex,
                firstBatch,
                lastBatch,
                kernelVersion,
                logPositionAfter,
                consensusIndex,
                checksum);
    }

    @Override
    public void resetLastClosedTransaction(
            long transactionId,
            long appendIndex,
            KernelVersion kernelVersion,
            long logVersion,
            long byteOffset,
            int checksum,
            long commitTimestamp,
            long consensusIndex) {
        transactionIdStore.resetLastClosedTransaction(
                transactionId,
                appendIndex,
                kernelVersion,
                byteOffset,
                logVersion,
                checksum,
                commitTimestamp,
                consensusIndex);
    }

    @Override
    public void appendBatch(
            long transactionId,
            long appendIndex,
            boolean firstBatch,
            boolean lastBatch,
            LogPosition logPositionBefore,
            LogPosition logPositionAfter,
            long consensusIndex,
            int checksum,
            KernelVersion kernelVersion) {
        appendBatchInfo.offer(appendIndex, logPositionAfter, consensusIndex, checksum, kernelVersion);
    }

    @Override
    public AppendBatchInfo getLastCommittedBatch() {
        return appendBatchInfo.get();
    }

    @Override
    public OpenTransactionMetadata getOldestOpenTransaction() {
        return transactionIdStore.getOldestOpenTransaction();
    }

    @Override
    public TransactionId getHighestEverClosedTransaction() {
        return transactionIdStore.getHighestEverClosedTransaction();
    }

    @Override
    public Optional<UUID> getDatabaseIdUuid(CursorContext cursorContext) {
        throw new IllegalStateException("Not supported");
    }

    @Override
    public void setDatabaseIdUuid(UUID uuid, CursorContext cursorContext) {
        throw new IllegalStateException("Not supported");
    }

    @Override
    public void regenerateMetadata(StoreId storeId, UUID externalStoreUUID, CursorContext cursorContext) {
        throw new UnsupportedOperationException("RegenerateMetadata is not supported.");
    }

    @Override
    public long nextAppendIndex() {
        return appendIndexProvider.nextAppendIndex();
    }

    @Override
    public long getLastAppendIndex() {
        return appendIndexProvider.getLastAppendIndex();
    }

    @Override
    public void setLowestAvailableCommittedTransactionId(long transactionId) {
        this.lowestAvailableCommittedTransactionId = transactionId;
    }

    @Override
    public long getLowestAvailableCommittedTransactionId() {
        return lowestAvailableCommittedTransactionId;
    }

    @Override
    public void setKernelVersion(KernelVersion kernelVersion) {
        this.kernelVersion = kernelVersion;
    }

    @Override
    public KernelVersion kernelVersion() {
        return kernelVersion;
    }

    @Override
    public void setCurrentLogFormat(LogFormat logFormat) {
        this.logFormat = logFormat;
    }

    @Override
    public LogFormat getCurrentLogFormat() {
        return logFormat;
    }

    @Override
    public long getCurrentTerm() {
        return BASE_TERM;
    }

    @Override
    public void setCurrentTerm(long term) {
        throw new IllegalStateException("Not supported");
    }
}
