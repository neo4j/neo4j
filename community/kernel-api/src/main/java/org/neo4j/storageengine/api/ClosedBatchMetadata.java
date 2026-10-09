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
import org.neo4j.util.concurrent.OutOfOrderSequence;
import org.neo4j.wal.LogPosition;

public record ClosedBatchMetadata(
        long appendIndex, KernelVersion kernelVersion, LogPosition logPosition, long consensusIndex, int checksum) {
    public ClosedBatchMetadata(OutOfOrderSequence.NumberWithMeta metadata) {
        this(
                metadata.number(),
                KernelVersion.getForVersion(metadata.meta().kernelVersion()),
                new LogPosition(metadata.meta().logVersion(), metadata.meta().byteOffset()),
                metadata.meta().consensusIndex(),
                metadata.meta().checksum());
    }
}
