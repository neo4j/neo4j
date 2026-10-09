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

import static org.neo4j.io.fs.ReadableChannel.BASE_TERM;
import static org.neo4j.storageengine.AppendIndexProvider.BASE_APPEND_INDEX;
import static org.neo4j.storageengine.api.LogVersionRepository.BASE_TX_LOG_BYTE_OFFSET;
import static org.neo4j.storageengine.api.LogVersionRepository.INITIAL_LOG_VERSION;
import static org.neo4j.storageengine.api.TransactionIdStore.BASE_CHECKSUM;
import static org.neo4j.storageengine.api.TransactionIdStore.BASE_TRANSACTION_ID;
import static org.neo4j.storageengine.api.TransactionIdStore.UNKNOWN_CONSENSUS_INDEX;

import java.util.Optional;
import org.neo4j.configuration.Config;
import org.neo4j.kernel.KernelVersion;
import org.neo4j.storageengine.api.StoreIdentifier;
import org.neo4j.storageengine.api.TransactionId;
import org.neo4j.wal.entry.LogFormat;

public class EmptyLogTailMetadata implements LogTailMetadata {
    static final LogPosition START_POSITION = new LogPosition(INITIAL_LOG_VERSION, BASE_TX_LOG_BYTE_OFFSET);
    public static final AppendBatchInfo EMPTY_APPEND_BATCH_INFO = new AppendBatchInfo(
            BASE_APPEND_INDEX, START_POSITION, UNKNOWN_CONSENSUS_INDEX, BASE_CHECKSUM, KernelVersion.EARLIEST);
    private final KernelVersion kernelVersion;
    private final Config config;

    public EmptyLogTailMetadata(Config config) {
        this.kernelVersion = KernelVersion.getLatestVersion(config);
        this.config = config;
    }

    @Override
    public boolean isRecoveryRequired() {
        return false;
    }

    @Override
    public long getCheckpointLogVersion() {
        return INITIAL_LOG_VERSION;
    }

    @Override
    public KernelVersion kernelVersion() {
        return kernelVersion;
    }

    @Override
    public long getLogVersion() {
        return INITIAL_LOG_VERSION;
    }

    @Override
    public Optional<StoreIdentifier> getStoreIdentifier() {
        return Optional.empty();
    }

    @Override
    public boolean logsMissing() {
        return true;
    }

    @Override
    public TransactionId getLastCommittedTransaction() {
        return BASE_TRANSACTION_ID;
    }

    @Override
    public LogPosition getLastTransactionLogPosition() {
        return START_POSITION;
    }

    @Override
    public boolean hasUnreadableBytesInCheckpointLogs() {
        return false;
    }

    @Override
    public Optional<CheckpointInfo> getLastCheckPoint() {
        return Optional.empty();
    }

    @Override
    public LogFormat getCurrentLogFormat() {
        return LogFormat.fromConfigAndKernelVersion(config, kernelVersion);
    }

    @Override
    public long getCurrentTerm() {
        return BASE_TERM;
    }

    @Override
    public long getLastCheckpointedAppendIndex() {
        return BASE_APPEND_INDEX;
    }

    @Override
    public AppendBatchInfo lastBatch() {
        return new AppendBatchInfo(
                BASE_APPEND_INDEX, START_POSITION, UNKNOWN_CONSENSUS_INDEX, BASE_CHECKSUM, kernelVersion);
    }
}
