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
package org.neo4j.wal.entry.v202611;

import java.util.Objects;
import org.neo4j.kernel.KernelVersion;
import org.neo4j.storageengine.api.StoreId;
import org.neo4j.storageengine.api.TransactionId;
import org.neo4j.string.Mask;
import org.neo4j.wal.AppendBatchInfo;
import org.neo4j.wal.LogPosition;
import org.neo4j.wal.entry.AbstractDetachedCheckpointLogEntry;
import org.neo4j.wal.entry.LogFormat;

public class LogEntryDetachedCheckpointV2026_11 extends AbstractDetachedCheckpointLogEntry {
    private final TransactionId transactionId;
    private final AppendBatchInfo lastBatch;
    private final LogPosition oldestNotCompletedPosition;
    private final int descriptionLength;

    /**
     * @param lastBatch the last closed batch at the time of the checkpoint, which may be a rollback or a
     * not-yet-committed chunk of a bigger transaction rather than the one that committed {@code transactionId}.
     * The position after the batch is what is checkpointed.
     * @param descriptionLength bytes reserved on disk for the reason, see
     * {@link DetachedCheckpointLogEntrySerializerV2026_11#descriptionLength(LogFormat)}.
     */
    public LogEntryDetachedCheckpointV2026_11(
            KernelVersion kernelVersion,
            TransactionId transactionId,
            AppendBatchInfo lastBatch,
            LogPosition oldestNotCompletedPosition,
            long checkpointMillis,
            StoreId storeId,
            String reason,
            int descriptionLength) {
        super(kernelVersion, lastBatch.logPositionAfter(), checkpointMillis, storeId, reason);
        this.transactionId = transactionId;
        this.lastBatch = lastBatch;
        this.oldestNotCompletedPosition = oldestNotCompletedPosition;
        this.descriptionLength = descriptionLength;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        LogEntryDetachedCheckpointV2026_11 that = (LogEntryDetachedCheckpointV2026_11) o;
        return checkpointTime == that.checkpointTime
                && descriptionLength == that.descriptionLength
                && Objects.equals(transactionId, that.transactionId)
                && Objects.equals(lastBatch, that.lastBatch)
                && Objects.equals(oldestNotCompletedPosition, that.oldestNotCompletedPosition)
                && Objects.equals(storeId, that.storeId)
                && Objects.equals(reason, that.reason);
    }

    @Override
    public int hashCode() {
        return Objects.hash(
                transactionId,
                lastBatch,
                oldestNotCompletedPosition,
                checkpointTime,
                storeId,
                reason,
                descriptionLength);
    }

    public LogPosition getOldestNotCompletedPosition() {
        return oldestNotCompletedPosition;
    }

    public TransactionId getTransactionId() {
        return transactionId;
    }

    public AppendBatchInfo getLastBatch() {
        return lastBatch;
    }

    public int getDescriptionLength() {
        return descriptionLength;
    }

    @Override
    public String toString(Mask mask) {
        return "LogEntryDetachedCheckpointV2026_11{" + "transactionId=" + transactionId + ", lastBatch=" + lastBatch
                + ", oldestNotCompletedPosition=" + oldestNotCompletedPosition
                + ", checkpointedLogPosition=" + checkpointedLogPosition
                + ", checkpointTime=" + checkpointTime
                + ", storeId=" + storeId + ", reason='" + reason + '}';
    }
}
