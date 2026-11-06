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

import java.io.IOException;
import org.neo4j.internal.blockformat.BlockCommand.BlockCommandType;
import org.neo4j.io.fs.ReadableChannel;
import org.neo4j.io.fs.WritableChannel;
import org.neo4j.kernel.KernelVersion;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.wal.entry.LogFormat;

public class BlockCommandSerializationV2025_05 extends BlockCommandSerializationV5_14 {
    public static final BlockCommandSerializationV2025_05 INSTANCE =
            new BlockCommandSerializationV2025_05(KernelVersion.V2025_05);

    BlockCommandSerializationV2025_05(KernelVersion kernelVersion) {
        super(kernelVersion);
    }

    @Override
    protected BlockCommand.UpgradeCommand readUpgradeCommand(ReadableChannel channel, MemoryTracker memoryTracker)
            throws IOException {
        final var from = KernelVersion.getForVersion(channel.get());
        final var to = KernelVersion.getForVersion(channel.get());
        if (from != kernelVersion()) {
            throw new IllegalStateException("%s version, %s, does not match version upgrading from, %s."
                    .formatted(BlockCommand.UpgradeCommand.class.getSimpleName(), kernelVersion(), from));
        }
        final var logFormatTo = LogFormat.fromByteVersion(channel.get());
        return BlockCommand.UpgradeCommand.create(this, from, to, logFormatTo, memoryTracker);
    }

    @Override
    protected void writeUpgradeCommand(WritableChannel channel, BlockCommand.UpgradeCommand command)
            throws IOException {
        channel.put(BlockCommandType.UPGRADE_COMMAND.type);
        channel.put(command.from.version());
        channel.put(command.to.version());
        channel.put(command.logFormatTo.getVersionByte());
    }
}
