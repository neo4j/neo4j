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

public class BlockCommandSerializationV2026_11 extends BlockCommandSerializationV2026_08 {
    static final BlockCommandSerializationV2026_11 V2026_11_INSTANCE =
            new BlockCommandSerializationV2026_11(KernelVersion.V2026_11);

    protected BlockCommandSerializationV2026_11(KernelVersion kernelVersion) {
        super(kernelVersion);
    }

    @Override
    protected BlockCommand.GhostWrite readGhostWrite(ReadableChannel channel, MemoryTracker memoryTracker)
            throws IOException {
        //    [----,--PP]
        //    P: size code of the x1 page id
        var header = channel.get();
        var pageId = getCompactLong(channel, header & 0b11);
        return BlockCommand.GhostWrite.create(this, pageId, memoryTracker);
    }

    @Override
    protected void writeGhostWrite(WritableChannel channel, BlockCommand.GhostWrite command) throws IOException {
        channel.put(BlockCommandType.GHOST_WRITE.type());
        channel.put((byte) longSizeCode(command.pageId));
        putCompactLong(channel, command.pageId);
    }
}
