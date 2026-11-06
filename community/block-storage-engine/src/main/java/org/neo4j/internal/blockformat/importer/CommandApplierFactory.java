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

import java.util.function.Function;
import org.neo4j.common.Subject;
import org.neo4j.internal.blockformat.BlockApplier;
import org.neo4j.internal.blockformat.BlockTransactionApplier;
import org.neo4j.internal.blockformat.Stores;
import org.neo4j.internal.blockformat.ZeroRelationshipDegreesLatches;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.kernel.KernelVersion;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.storageengine.api.IndexUpdatesListener;
import org.neo4j.storageengine.api.TransactionApplicationMode;
import org.neo4j.storageengine.api.cursor.StoreCursors;
import org.neo4j.storageengine.util.IdUpdateListener;

/**
 * Convenience instantiation of {@link BlockTransactionApplier} for import for applying basic graph data
 * to the store, i.e. nodes and relationships. Counts data won't be handled, since that's managed more efficiently
 * outside. Each thread should get its own {@link #newApplier(Function, Function, CursorContext, StoreCursors, MemoryTracker)}
 * where it can pass in how it will handle ID updates and index updates (because for import that can be applied/batched
 * more efficiently outside).
 */
public class CommandApplierFactory {
    private final Stores stores;
    private final KernelVersion kernelVersion;
    private final ZeroRelationshipDegreesLatches zeroRelationshipDegreesLatches = new ZeroRelationshipDegreesLatches();

    public CommandApplierFactory(Stores stores, KernelVersion kernelVersion) {
        this.stores = stores;
        this.kernelVersion = kernelVersion;
    }

    /**
     * Creates an applier for applying graph data directly to the stores. The counts and degrees updaters are not
     * opened yet; the caller must call {@link BlockApplier#forDirectApplication(boolean, boolean)}.
     */
    public BlockTransactionApplier newApplier(
            Function<CursorContext, IdUpdateListener> idUpdateListener,
            Function<CursorContext, IndexUpdatesListener> indexUpdateListener,
            CursorContext cursorContext,
            StoreCursors storeCursors,
            MemoryTracker memoryTracker) {
        // The index updates "work sync" is side-stepped when parallel=true, so it's fine w/ one per thread
        return new BlockTransactionApplier(
                stores,
                kernelVersion,
                null,
                null,
                null,
                TransactionApplicationMode.EXTERNAL,
                idUpdateListener,
                indexUpdateListener,
                cursorContext,
                storeCursors,
                memoryTracker,
                zeroRelationshipDegreesLatches,
                null,
                Subject.AUTH_DISABLED,
                false);
    }
}
