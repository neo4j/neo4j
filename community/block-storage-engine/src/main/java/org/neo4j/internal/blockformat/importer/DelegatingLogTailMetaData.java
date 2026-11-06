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

import java.util.Optional;
import org.neo4j.kernel.KernelVersion;
import org.neo4j.storageengine.api.StoreIdentifier;
import org.neo4j.storageengine.api.TransactionId;
import org.neo4j.wal.AppendBatchInfo;
import org.neo4j.wal.CheckpointInfo;
import org.neo4j.wal.LogPosition;
import org.neo4j.wal.LogTailMetadata;
import org.neo4j.wal.entry.LogFormat;

class DelegatingLogTailMetaData implements LogTailMetadata {
    private final LogTailMetadata actual;

    DelegatingLogTailMetaData(LogTailMetadata actual) {
        this.actual = actual;
    }

    @Override
    public KernelVersion kernelVersion() {
        return actual.kernelVersion();
    }

    @Override
    public boolean isRecoveryRequired() {
        return actual.isRecoveryRequired();
    }

    @Override
    public long getCheckpointLogVersion() {
        return actual.getCheckpointLogVersion();
    }

    @Override
    public long getLogVersion() {
        return actual.getLogVersion();
    }

    @Override
    public TransactionId getLastCommittedTransaction() {
        return actual.getLastCommittedTransaction();
    }

    @Override
    public LogPosition getLastTransactionLogPosition() {
        return actual.getLastTransactionLogPosition();
    }

    @Override
    public long getLastCheckpointedAppendIndex() {
        return actual.getLastCheckpointedAppendIndex();
    }

    @Override
    public AppendBatchInfo lastBatch() {
        return actual.lastBatch();
    }

    @Override
    public Optional<StoreIdentifier> getStoreIdentifier() {
        return actual.getStoreIdentifier();
    }

    @Override
    public boolean logsMissing() {
        return actual.logsMissing();
    }

    @Override
    public boolean hasUnreadableBytesInCheckpointLogs() {
        return actual.hasUnreadableBytesInCheckpointLogs();
    }

    @Override
    public Optional<CheckpointInfo> getLastCheckPoint() {
        return actual.getLastCheckPoint();
    }

    @Override
    public LogFormat getCurrentLogFormat() {
        return actual.getCurrentLogFormat();
    }

    @Override
    public long getCurrentTerm() {
        return actual.getCurrentTerm();
    }
}
