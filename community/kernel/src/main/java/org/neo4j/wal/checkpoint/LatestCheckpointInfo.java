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
package org.neo4j.wal.checkpoint;

import static org.neo4j.storageengine.AppendIndexProvider.UNKNOWN_APPEND_INDEX;
import static org.neo4j.storageengine.api.TransactionIdStore.UNKNOWN_CHECKSUM;
import static org.neo4j.storageengine.api.TransactionIdStore.UNKNOWN_CONSENSUS_INDEX;
import static org.neo4j.storageengine.api.TransactionIdStore.UNKNOWN_TRANSACTION_ID;

import org.neo4j.kernel.KernelVersion;
import org.neo4j.storageengine.api.TransactionId;
import org.neo4j.wal.LogPosition;

public record LatestCheckpointInfo(
        KernelVersion kernelVersion,
        TransactionId highestObservedClosedTransactionId,
        long appendIndex,
        LogPosition checkpointedLogPosition,
        // consensus index and checksum of the last closed batch at the time of the checkpoint
        long consensusIndex,
        int checksum) {
    public static final LatestCheckpointInfo UNKNOWN_CHECKPOINT_INFO = new LatestCheckpointInfo(
            KernelVersion.EARLIEST,
            UNKNOWN_TRANSACTION_ID,
            UNKNOWN_APPEND_INDEX,
            LogPosition.UNSPECIFIED,
            UNKNOWN_CONSENSUS_INDEX,
            UNKNOWN_CHECKSUM);
}
