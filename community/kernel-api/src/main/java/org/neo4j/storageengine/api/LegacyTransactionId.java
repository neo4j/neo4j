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
package org.neo4j.storageengine.api;

import org.neo4j.kernel.KernelVersion;
import org.neo4j.wal.AppendBatchInfo;

/**
 * A Legacy representation of {@link TransactionId} with a checksum and consensus index {@link KernelVersion#VERSION_CHECKPOINT_BATCH_CHECKSUM_INTRODUCED}.
 */
public record LegacyTransactionId(
        long id,
        long appendIndex,
        KernelVersion kernelVersion,
        int checksum,
        long commitTimestamp,
        long consensusIndex) {
    public LegacyTransactionId(TransactionId transactionId, AppendBatchInfo batch) {
        this(
                transactionId.id(),
                transactionId.appendIndex(),
                batch.kernelVersion(),
                batch.checksum(),
                transactionId.commitTimestamp(),
                batch.consensusIndex());
    }

    public TransactionId toTransactionId() {
        return new TransactionId(id, appendIndex, commitTimestamp);
    }
}
