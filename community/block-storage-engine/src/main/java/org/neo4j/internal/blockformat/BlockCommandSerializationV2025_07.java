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
import org.neo4j.internal.blockformat.indexcommand.IndexCommandSerializationImpl;
import org.neo4j.internal.blockformat.indexcommand.IndexUpdateCommand;
import org.neo4j.io.fs.ReadableChannel;
import org.neo4j.io.fs.WritableChannel;
import org.neo4j.kernel.KernelVersion;

public class BlockCommandSerializationV2025_07 extends BlockCommandSerializationV2025_05 {
    public static final BlockCommandSerializationV2025_07 INSTANCE =
            new BlockCommandSerializationV2025_07(KernelVersion.V2025_07);
    public static final BlockCommandSerializationV2025_07 V2025_08_INSTANCE =
            new BlockCommandSerializationV2025_07(KernelVersion.V2025_08);
    public static final BlockCommandSerializationV2025_07 V2025_09_INSTANCE =
            new BlockCommandSerializationV2025_07(KernelVersion.V2025_09);

    BlockCommandSerializationV2025_07(KernelVersion kernelVersion) {
        super(kernelVersion);
    }

    @Override
    public IndexUpdateCommand<?> readIndexUpdateCommand(ReadableChannel channel) throws IOException {
        return IndexCommandSerializationImpl.V1.readCommand(this, channel);
    }

    @Override
    public void writeIndexUpdateCommand(WritableChannel channel, IndexUpdateCommand<?> command) throws IOException {
        channel.put(BlockCommandType.BLOCK_INDEX_UPDATE_COMMAND_TYPE.type);
        IndexCommandSerializationImpl.V1.writeCommand(channel, command);
    }
}
