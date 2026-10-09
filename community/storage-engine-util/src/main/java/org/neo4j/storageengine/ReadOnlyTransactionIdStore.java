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
package org.neo4j.storageengine;

import org.neo4j.io.pagecache.context.TransactionIdSnapshot;
import org.neo4j.kernel.KernelVersion;
import org.neo4j.storageengine.api.ClosedBatchMetadata;
import org.neo4j.storageengine.api.ClosedTransactionMetadata;
import org.neo4j.storageengine.api.OpenTransactionMetadata;
import org.neo4j.storageengine.api.TransactionId;
import org.neo4j.storageengine.api.TransactionIdStore;
import org.neo4j.util.concurrent.OutOfOrderSequence;
import org.neo4j.wal.AppendBatchInfo;
import org.neo4j.wal.LogPosition;
import org.neo4j.wal.LogTailLogVersionsMetadata;

public class ReadOnlyTransactionIdStore implements TransactionIdStore {
    private final LogPosition logPosition;
    private final TransactionId lastCommittedTransaction;
    private final AppendBatchInfo lastBatch;

    public ReadOnlyTransactionIdStore(LogTailLogVersionsMetadata logTailMetadata) {
        this.lastCommittedTransaction = logTailMetadata.getLastCommittedTransaction();
        this.logPosition = logTailMetadata.getLastTransactionLogPosition();
        this.lastBatch = logTailMetadata.lastBatch();
    }

    @Override
    public long nextCommittingTransactionId() {
        throw new UnsupportedOperationException("Read-only transaction ID store");
    }

    @Override
    public void transactionCommitted(long transactionId, long appendIndex, long commitTimestamp) {
        throw new UnsupportedOperationException("Read-only transaction ID store");
    }

    @Override
    public long getLastCommittedTransactionId() {
        return lastCommittedTransaction.id();
    }

    @Override
    public TransactionId getLastCommittedTransaction() {
        return lastCommittedTransaction;
    }

    @Override
    public long getHighestGapFreeClosedTransactionId() {
        return lastCommittedTransaction.id();
    }

    @Override
    public TransactionIdSnapshot getClosedTransactionSnapshot() {
        return new TransactionIdSnapshot(getHighestGapFreeClosedTransactionId());
    }

    @Override
    public ClosedTransactionMetadata getHighestGapFreeClosedTransaction() {
        return new ClosedTransactionMetadata(lastCommittedTransaction, logPosition);
    }

    @Override
    public ClosedBatchMetadata getLastClosedBatch() {
        return new ClosedBatchMetadata(
                lastBatch.appendIndex(),
                lastBatch.kernelVersion(),
                logPosition,
                lastBatch.consensusIndex(),
                lastBatch.checksum());
    }

    @Override
    public void setLastCommittedAndClosedTransactionId(
            long lastCommitedTxId,
            long lastClosedTxId,
            long[] notClosedTransactions,
            long transactionAppendIndex,
            KernelVersion kernelVersion,
            long commitTimestamp,
            long logByteOffset,
            long logVersion,
            long appendIndex,
            long lastClosedBatchConsensusIndex,
            int lastClosedBatchChecksum,
            OpenTransactionMetadata earliestOpenTransactionMetadata,
            OutOfOrderSequence.NumberWithMeta lastClosedTxIdInfo) {
        throw new UnsupportedOperationException("Read-only transaction ID store");
    }

    @Override
    public void transactionClosed(
            long transactionId,
            long appendIndex,
            KernelVersion kernelVersion,
            long logVersion,
            long logByteOffset,
            long commitTimestamp) {
        throw new UnsupportedOperationException("Read-only transaction ID store");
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
        throw new UnsupportedOperationException("Read-only transaction ID store");
    }

    @Override
    public void setLastCommittedAndClosedTransactionId(
            long transactionId,
            long transactionAppendIndex,
            KernelVersion kernelVersion,
            long commitTimestamp,
            long byteOffset,
            long logVersion,
            long logsAppendIndex,
            long lastClosedBatchConsensusIndex,
            int lastClosedBatchChecksum) {
        throw new UnsupportedOperationException("Read-only transaction ID store");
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
        throw new UnsupportedOperationException("Read-only transaction ID store");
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
            KernelVersion kernelVersion) {}

    @Override
    public AppendBatchInfo getLastCommittedBatch() {
        return lastBatch;
    }

    @Override
    public OpenTransactionMetadata getOldestOpenTransaction() {
        return null;
    }

    @Override
    public TransactionId getHighestEverClosedTransaction() {
        return lastCommittedTransaction;
    }

    @Override
    public long getLowestAvailableCommittedTransactionId() {
        throw new UnsupportedOperationException("Read-only transaction ID store");
    }

    @Override
    public void setLowestAvailableCommittedTransactionId(long transactionId) {
        throw new UnsupportedOperationException("Read-only transaction ID store");
    }
}
