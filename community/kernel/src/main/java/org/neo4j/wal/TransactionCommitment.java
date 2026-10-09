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
package org.neo4j.wal;

import static org.neo4j.storageengine.AppendIndexProvider.UNKNOWN_APPEND_INDEX;

import org.neo4j.kernel.KernelVersion;
import org.neo4j.storageengine.api.Commitment;
import org.neo4j.storageengine.api.TransactionIdStore;

public class TransactionCommitment implements Commitment {

    private final TransactionIdStore transactionIdStore;
    private boolean committed;
    private boolean firstBatch;
    private boolean lastBatch;
    private long transactionId;
    private int checksum;
    private long consensusIndex;
    private KernelVersion kernelVersion;
    private LogPosition logPositionBeforeCommit;
    private LogPosition logPositionAfterCommit;
    private long transactionCommitTimestamp;

    private long firstAppendIndex;
    private long currentBatchAppendIndex = UNKNOWN_APPEND_INDEX;
    private long lastClosedAppendIndex = UNKNOWN_APPEND_INDEX;

    TransactionCommitment(TransactionIdStore transactionIdStore) {
        this.transactionIdStore = transactionIdStore;
    }

    @Override
    public void commit(
            long transactionId,
            long appendIndex,
            boolean firstBatch,
            boolean lastBatch,
            KernelVersion kernelVersion,
            LogPosition logPositionBeforeCommit,
            LogPosition logPositionAfterCommit,
            int checksum,
            long consensusIndex) {
        this.transactionId = transactionId;
        this.kernelVersion = kernelVersion;
        this.logPositionBeforeCommit = logPositionBeforeCommit;
        this.logPositionAfterCommit = logPositionAfterCommit;
        this.checksum = checksum;
        this.consensusIndex = consensusIndex;
        this.firstBatch = firstBatch;
        this.lastBatch = lastBatch;
        this.currentBatchAppendIndex = appendIndex;
    }

    @Override
    public void publishEmptyAsCommitted(long transactionCommitTimestamp) {
        this.transactionCommitTimestamp = transactionCommitTimestamp;
        transactionIdStore.transactionCommitted(
                currentBatchAppendIndex, // the missing txids will == the append index of these chunks, so this is valid
                currentBatchAppendIndex,
                transactionCommitTimestamp);
    }

    @Override
    public void publishAsCommitted(long transactionCommitTimestamp, long firstAppendIndex) {
        this.committed = true;
        this.firstAppendIndex = firstAppendIndex;
        this.transactionCommitTimestamp = transactionCommitTimestamp;
        transactionIdStore.transactionCommitted(transactionId, firstAppendIndex, transactionCommitTimestamp);
    }

    @Override
    public void publishAsCommitedLastBatch() {
        transactionIdStore.appendBatch(
                transactionId,
                currentBatchAppendIndex,
                firstBatch,
                lastBatch,
                logPositionBeforeCommit,
                logPositionAfterCommit,
                consensusIndex,
                checksum,
                kernelVersion);
    }

    @Override
    public void publishEmptyAsClosed() {
        transactionIdStore.transactionClosed(
                currentBatchAppendIndex, // the missing txids will == the append index of these chunks, so this is valid
                currentBatchAppendIndex,
                kernelVersion,
                logPositionAfterCommit.getLogVersion(),
                logPositionAfterCommit.getByteOffset(),
                transactionCommitTimestamp);
    }

    @Override
    public void publishAsClosed() {
        if (lastClosedAppendIndex != currentBatchAppendIndex) {
            transactionIdStore.batchClosed(
                    transactionId,
                    currentBatchAppendIndex,
                    firstBatch,
                    lastBatch,
                    kernelVersion,
                    logPositionAfterCommit,
                    consensusIndex,
                    checksum);
            lastClosedAppendIndex = currentBatchAppendIndex;
        }
        if (committed) {
            transactionIdStore.transactionClosed(
                    transactionId,
                    firstAppendIndex,
                    kernelVersion,
                    logPositionAfterCommit.getLogVersion(),
                    logPositionAfterCommit.getByteOffset(),
                    transactionCommitTimestamp);
        }
    }
}
