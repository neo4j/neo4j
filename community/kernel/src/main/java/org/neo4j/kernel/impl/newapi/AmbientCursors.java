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
package org.neo4j.kernel.impl.newapi;

import org.neo4j.internal.kernel.api.NodeCursor;
import org.neo4j.internal.kernel.api.PropertyCursor;
import org.neo4j.internal.kernel.api.RelationshipScanCursor;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.storageengine.api.StorageReader;
import org.neo4j.storageengine.api.cursor.StoreCursors;

/**
 * Cursors whose lifetime is exactly the transaction, used directly by {@link Operations}. Allocated lazily
 * per transaction and deliberately neither pooled nor tracked.
 */
final class AmbientCursors {
    private final StorageReader storageReader;
    private final StoreCursors storeCursors;
    private final DefaultCursorFactory cursorFactory;
    private final MemoryTracker memoryTracker;
    private final boolean applyAccessModeToTxState;

    private CursorContext cursorContext;
    private DefaultNodeCursor localNodeCursor;
    private PropertyCursor localPropertyCursor;
    private RelationshipScanCursor localRelationshipCursor;
    private NodeCursor restrictedNodeCursor;
    private PropertyCursor restrictedPropertyCursor;
    private RelationshipScanCursor restrictedRelationshipCursor;

    AmbientCursors(
            StorageReader storageReader,
            StoreCursors storeCursors,
            DefaultCursorFactory cursorFactory,
            MemoryTracker memoryTracker,
            boolean applyAccessModeToTxState) {
        this.storageReader = storageReader;
        this.storeCursors = storeCursors;
        this.cursorFactory = cursorFactory;
        this.memoryTracker = memoryTracker;
        this.applyAccessModeToTxState = applyAccessModeToTxState;
    }

    void initialize(CursorContext cursorContext) {
        this.cursorContext = cursorContext;
    }

    DefaultNodeCursor localNodeCursor() {
        if (localNodeCursor == null) {
            localNodeCursor = cursorFactory.fullAccessNodeCursor(
                    DefaultNodeCursor::release,
                    storageReader.allocateNodeCursor(cursorContext, storeCursors, memoryTracker));
        }
        return localNodeCursor;
    }

    PropertyCursor localPropertyCursor() {
        if (localPropertyCursor == null) {
            localPropertyCursor = cursorFactory.fullAccessPropertyCursor(
                    TraceableCursor::release,
                    storageReader.allocatePropertyCursor(cursorContext, storeCursors, memoryTracker));
        }
        return localPropertyCursor;
    }

    RelationshipScanCursor localRelationshipCursor() {
        if (localRelationshipCursor == null) {
            localRelationshipCursor = cursorFactory.fullAccessRelationshipScanCursor(
                    DefaultRelationshipCursor::release,
                    storageReader.allocateRelationshipScanCursor(cursorContext, storeCursors, memoryTracker));
        }
        return localRelationshipCursor;
    }

    NodeCursor restrictedNodeCursor() {
        if (restrictedNodeCursor == null) {
            restrictedNodeCursor = cursorFactory.nodeCursor(
                    DefaultNodeCursor::release,
                    storageReader.allocateNodeCursor(cursorContext, storeCursors, memoryTracker),
                    internalCursors(),
                    applyAccessModeToTxState);
        }
        return restrictedNodeCursor;
    }

    PropertyCursor restrictedPropertyCursor() {
        if (restrictedPropertyCursor == null) {
            restrictedPropertyCursor = cursorFactory.propertyCursor(
                    TraceableCursor::release,
                    storageReader.allocatePropertyCursor(cursorContext, storeCursors, memoryTracker),
                    internalCursors(),
                    applyAccessModeToTxState);
        }
        return restrictedPropertyCursor;
    }

    RelationshipScanCursor restrictedRelationshipCursor() {
        if (restrictedRelationshipCursor == null) {
            restrictedRelationshipCursor = cursorFactory.relationshipScanCursor(
                    DefaultRelationshipCursor::release,
                    storageReader.allocateRelationshipScanCursor(cursorContext, storeCursors, memoryTracker),
                    internalCursors(),
                    applyAccessModeToTxState);
        }
        return restrictedRelationshipCursor;
    }

    void close() {
        try (DefaultNodeCursor localNode = localNodeCursor;
                NodeCursor restrictedNode = restrictedNodeCursor;
                PropertyCursor localProperty = localPropertyCursor;
                PropertyCursor restrictedProperty = restrictedPropertyCursor;
                RelationshipScanCursor localRelationship = localRelationshipCursor;
                RelationshipScanCursor restrictedRelationship = restrictedRelationshipCursor) {
            // The try-with-resources statement closes the cursors. A failure in one close does not skip the others.
        } finally {
            localNodeCursor = null;
            restrictedNodeCursor = null;
            localPropertyCursor = null;
            restrictedPropertyCursor = null;
            localRelationshipCursor = null;
            restrictedRelationshipCursor = null;
        }
    }

    private InternalCursorFactory internalCursors() {
        return cursorFactory.internalCursors(
                storageReader, storeCursors, cursorContext, memoryTracker, applyAccessModeToTxState);
    }
}
