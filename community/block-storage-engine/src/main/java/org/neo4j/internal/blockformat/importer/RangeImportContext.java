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
import org.neo4j.internal.blockformat.BlockCachedStoreCursors;
import org.neo4j.internal.blockformat.BlockCommandSerialization;
import org.neo4j.internal.blockformat.BlockFormatVersion;
import org.neo4j.internal.blockformat.BlockTransactionApplier;
import org.neo4j.internal.blockformat.CommitSerializationBuffers;
import org.neo4j.internal.blockformat.GraphUpdates;
import org.neo4j.internal.blockformat.GraphUpdates.SerializationContext;
import org.neo4j.internal.blockformat.Stores;
import org.neo4j.internal.blockformat.Tombstones;
import org.neo4j.internal.blockformat.id.BlockTransactionIdSequenceProvider;
import org.neo4j.internal.id.IdSequenceProvider;
import org.neo4j.io.IOUtils;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.storageengine.api.IndexUpdatesListener;
import org.neo4j.storageengine.util.IdGeneratorUpdatesWorkSync;

/**
 * Per-range write plumbing shared by the node and relationship passes: the cursors, serialization context, id updates
 * and command applier are opened once and reused across both passes so the relationship pass keeps writing through the
 * same cursors the node pass used. Sharing the cursors does not by itself pin the pages the node pass touched — nothing
 * currently prevents eviction between the two passes (see the TODO in StoreWritingStep#importOneRange).
 */
interface RangeImportContext extends AutoCloseable {

    BlockCachedStoreCursors storeCursors();

    SerializationContext serializationContext();

    IdUpdates idUpdates();

    @Override
    void close() throws IOException;

    record InitialPassContext(
            BlockCachedStoreCursors storeCursors, SerializationContext serializationContext, IdUpdates idUpdates)
            implements RangeImportContext {
        @Override
        public void close() throws IOException {
            IOUtils.closeAll(idUpdates, serializationContext, storeCursors);
        }
    }

    static InitialPassContext initialPassContext(
            Stores stores,
            boolean multiversion,
            BlockCommandSerialization serialization,
            BlockFormatVersion version,
            IdGeneratorUpdatesWorkSync idUpdatesWorkSync,
            MemoryTracker memoryTracker,
            CursorContext cursorContext) {
        IdSequenceProvider<?> idSequenceProvider = new BlockTransactionIdSequenceProvider(stores.idGeneratorSupplier);
        CommitSerializationBuffers commitSerializationBuffers = new CommitSerializationBuffers(stores);
        BlockCachedStoreCursors storeCursors = null;
        SerializationContext serializationContext = null;
        IdUpdates idUpdates = null;
        try {
            storeCursors = new BlockCachedStoreCursors(stores, cursorContext, !multiversion);
            serializationContext = GraphUpdates.serializationContext(
                    serialization,
                    version,
                    stores,
                    Tombstones.NONE,
                    commitSerializationBuffers,
                    storeCursors,
                    cursorContext,
                    memoryTracker,
                    idSequenceProvider,
                    multiversion);
            idUpdates = new IdUpdates(idUpdatesWorkSync);
            return new InitialPassContext(storeCursors, serializationContext, idUpdates);
        } catch (Throwable t) {
            IOUtils.closeAllUnchecked(idUpdates, serializationContext, storeCursors);
            throw t;
        }
    }

    record ApplyingPassContext(
            BlockCachedStoreCursors storeCursors,
            SerializationContext serializationContext,
            IdUpdates idUpdates,
            BlockTransactionApplier applier)
            implements RangeImportContext {
        @Override
        public void close() throws IOException {
            IOUtils.closeAll(applier, idUpdates, serializationContext, storeCursors);
        }
    }

    static ApplyingPassContext applyingPassContext(
            Stores stores,
            BlockCommandSerialization serialization,
            BlockFormatVersion version,
            CommandApplierFactory commandApplierFactory,
            IdGeneratorUpdatesWorkSync idUpdatesWorkSync,
            IndexUpdatesListener indexUpdateListener,
            CursorContext cursorContext,
            MemoryTracker memoryTracker,
            boolean multiversion) {
        IdSequenceProvider<?> idSequenceProvider = new BlockTransactionIdSequenceProvider(stores.idGeneratorSupplier);
        CommitSerializationBuffers commitSerializationBuffers = new CommitSerializationBuffers(stores);
        BlockCachedStoreCursors storeCursors = null;
        SerializationContext serializationContext = null;
        IdUpdates idUpdates = null;
        try {
            storeCursors = new BlockCachedStoreCursors(stores, cursorContext, !multiversion);
            serializationContext = GraphUpdates.serializationContext(
                    serialization,
                    version,
                    stores,
                    Tombstones.NONE,
                    commitSerializationBuffers,
                    storeCursors,
                    cursorContext,
                    memoryTracker,
                    idSequenceProvider,
                    multiversion);
            idUpdates = new IdUpdates(idUpdatesWorkSync);
            IdUpdates idUpdatesForApplier = idUpdates;
            BlockTransactionApplier applier = commandApplierFactory.newApplier(
                    ctx -> idUpdatesForApplier, ctx -> indexUpdateListener, cursorContext, storeCursors, memoryTracker);
            return new ApplyingPassContext(storeCursors, serializationContext, idUpdates, applier);
        } catch (Throwable t) {
            IOUtils.closeAllUnchecked(idUpdates, serializationContext, storeCursors);
            throw t;
        }
    }
}
