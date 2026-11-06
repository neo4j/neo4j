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

import static org.neo4j.internal.blockformat.CommitSerializationBuffers.xdNodeBufferSize;

import java.io.IOException;
import java.util.List;
import org.neo4j.common.EntityType;
import org.neo4j.internal.blockformat.BlockByteBuffer;
import org.neo4j.internal.blockformat.GraphUpdates.SerializationContext;
import org.neo4j.internal.blockformat.MutableProperties;
import org.neo4j.internal.blockformat.TrackedReusableBlockByteBuffer;
import org.neo4j.internal.blockformat.importer.PropertiesEncoder.EncodedProperties;
import org.neo4j.io.IOUtils;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.storageengine.api.StorageProperty;

class ToEncodedProperties implements AutoCloseable {

    private final SerializationContext serializationContext;
    private final IdUpdates idUpdates;
    private final BlockByteBuffer encodingBuffer;
    private final TrackedReusableBlockByteBuffer reusedBuffer;
    private final MemoryTracker memoryTracker;

    ToEncodedProperties(SerializationContext serializationContext, IdUpdates idUpdates, MemoryTracker memoryTracker) {
        this.serializationContext = serializationContext;
        this.idUpdates = idUpdates;
        this.encodingBuffer = BlockByteBuffer.allocate(xdNodeBufferSize(serializationContext.stores()), memoryTracker);
        this.reusedBuffer = new TrackedReusableBlockByteBuffer(memoryTracker);
        this.memoryTracker = memoryTracker;
    }

    ToEncodedProperties(RangeImportContext importContext) {
        this(
                importContext.serializationContext(),
                importContext.idUpdates(),
                importContext.serializationContext().memoryTracker());
    }

    EncodedProperties convert(long relationshipId, List<StorageProperty> properties) throws IOException {
        var mutableProperties = MutableProperties.empty(relationshipId, EntityType.RELATIONSHIP);
        for (var property : properties) {
            mutableProperties.process(property);
        }

        return BlockImportLogicHelpers.encodeProperties(
                serializationContext.stores(),
                serializationContext.version(),
                serializationContext.serialization().versionCustomizations(),
                idUpdates,
                serializationContext.idSequenceProvider(),
                encodingBuffer,
                relationshipId,
                mutableProperties,
                serializationContext.memoryTracker(),
                serializationContext.cursorContext(),
                serializationContext.storeCursors(),
                reusedBuffer);
    }

    @Override
    public void close() throws IOException {
        IOUtils.closeAll(reusedBuffer, () -> BlockByteBuffer.releaseBuffer(encodingBuffer, memoryTracker));
    }
}
