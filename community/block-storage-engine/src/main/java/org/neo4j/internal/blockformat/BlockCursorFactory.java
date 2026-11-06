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

import static org.neo4j.internal.blockformat.BlockNodeCursor.BlockCursorType.CURSOR_FACTORY;

import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.storageengine.api.cursor.StoreCursors;

public class BlockCursorFactory // almost implements CursorFactory
 {
    private final Stores stores;
    private final InternalErrorTracer errorTracer;
    private final CursorAccessPatternTracer cursorAccessPatternTracer;
    private final LayoutBasedCursorSelector cursorSelector;

    public BlockCursorFactory(
            Stores stores, InternalErrorTracer errorTracer, CursorAccessPatternTracer cursorAccessPatternTracer) {
        this.stores = stores;
        this.errorTracer = createDuplicateHandlingTracer(errorTracer);
        this.cursorAccessPatternTracer = cursorAccessPatternTracer;
        this.cursorSelector = stores.cursorSelector();
    }

    public BlockNodeCursor allocateNodeCursor(
            CursorContext cursorContext, StoreCursors storeCursors, MemoryTracker memoryTracker) {
        return cursorSelector.nodeCursor(
                errorTracer,
                stores,
                cursorAccessPatternTracer,
                cursorContext,
                storeCursors,
                memoryTracker,
                CURSOR_FACTORY);
    }

    public BlockPropertyCursor allocatePropertyCursor(
            CursorContext cursorContext, StoreCursors storeCursors, MemoryTracker memoryTracker) {
        return cursorSelector.propertyCursor(
                errorTracer, stores, cursorAccessPatternTracer, cursorContext, storeCursors, memoryTracker);
    }

    public BlockRelationshipTraversalCursor allocateRelationshipTraversalCursor(
            CursorContext cursorContext, StoreCursors storeCursors, MemoryTracker memoryTracker) {
        return cursorSelector.relationshipTraversalCursor(
                errorTracer, stores, cursorAccessPatternTracer, cursorContext, storeCursors, memoryTracker);
    }

    public BlockRelationshipScanCursor allocateRelationshipScanCursor(
            CursorContext cursorContext, StoreCursors storeCursors, MemoryTracker memoryTracker) {
        return cursorSelector.relationshipScanCursor(
                errorTracer, stores, cursorAccessPatternTracer, cursorContext, storeCursors, memoryTracker);
    }

    private InternalErrorTracer createDuplicateHandlingTracer(InternalErrorTracer errorTracer) {
        // When cursors are nested, we might sometimes observe the same exception by multiple cursors.
        // Let's report only one, by ref checking the exceptions.
        // This is safe, as each factory should only be used by one thread at a time.
        return errorTracer == InternalErrorTracer.NO_TRACER
                ? errorTracer
                : new InternalErrorTracer() {
                    private Throwable lastObserved;

                    @Override
                    public void traceReadError(Throwable throwable) {
                        if (lastObserved != throwable) {
                            lastObserved = throwable;
                            errorTracer.traceReadError(throwable);
                        }
                    }

                    @Override
                    public void traceWriteError(Throwable throwable) {
                        if (lastObserved != throwable) {
                            lastObserved = throwable;
                            errorTracer.traceWriteError(throwable);
                        }
                    }
                };
    }
}
