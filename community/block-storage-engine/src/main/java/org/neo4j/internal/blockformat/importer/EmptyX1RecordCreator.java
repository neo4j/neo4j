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

import java.io.IOException;
import java.io.UncheckedIOException;
import org.neo4j.internal.blockformat.BlockCachedStoreCursors;
import org.neo4j.internal.blockformat.BlockCommand;
import org.neo4j.internal.blockformat.BlockCommandSerialization;
import org.neo4j.internal.blockformat.BlockFormatVersion;
import org.neo4j.internal.blockformat.CommitSerializationBuffers;
import org.neo4j.internal.blockformat.GraphUpdates;
import org.neo4j.internal.blockformat.MutableNode;
import org.neo4j.internal.blockformat.MutableRelationships;
import org.neo4j.internal.blockformat.NodeCommand;
import org.neo4j.internal.blockformat.RelationshipsCommand;
import org.neo4j.internal.blockformat.Stores;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.memory.MemoryTracker;

/**
 * Utility for creating empty X1 relationships records.
 */
class EmptyX1RecordCreator {
    private final BlockCommandSerialization serialization;
    private final MemoryTracker memoryTracker;
    private final byte[] emptyRels;
    private final byte[] emptyNode;

    EmptyX1RecordCreator(
            BlockCommandSerialization serialization,
            BlockFormatVersion version,
            Stores stores,
            CommitSerializationBuffers commitSerializationBuffers,
            MemoryTracker memoryTracker,
            CursorContext cursorContext) {
        this.serialization = serialization;
        this.memoryTracker = memoryTracker;
        try (var storeCursors = new BlockCachedStoreCursors(stores, cursorContext);
                var ctx = GraphUpdates.serializationContext(
                        serialization,
                        version,
                        stores,
                        null,
                        commitSerializationBuffers,
                        storeCursors,
                        cursorContext,
                        memoryTracker,
                        null,
                        false)) {
            this.emptyRels = MutableRelationships.create().create(0, ctx).x1();
            this.emptyNode = MutableNode.create().serialize(0, ctx).x1();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    RelationshipsCommand createEmptyRelationships(long nodeId) {
        var command = new RelationshipsCommand(serialization, nodeId, BlockCommand.Mode.CREATE, memoryTracker);
        command.setX1(null, emptyRels);
        return command;
    }

    NodeCommand createEmptyNode(long nodeId) {
        var command = new NodeCommand(serialization, nodeId, BlockCommand.Mode.CREATE, memoryTracker);
        command.setX1(null, emptyNode);
        return command;
    }
}
