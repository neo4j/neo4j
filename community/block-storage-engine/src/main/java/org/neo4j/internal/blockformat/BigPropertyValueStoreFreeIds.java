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

import static org.neo4j.internal.blockformat.CursorAccessPatternTracer.NO_TRACING;
import static org.neo4j.internal.id.IdUtils.combinedIdAndNumberOfIds;
import static org.neo4j.internal.id.IdUtils.idFromCombinedId;
import static org.neo4j.internal.id.IdUtils.numberOfIdsFromCombinedId;

import java.io.IOException;
import org.apache.commons.lang3.mutable.MutableLong;
import org.eclipse.collections.api.factory.primitive.LongLists;
import org.eclipse.collections.api.list.primitive.MutableLongList;
import org.neo4j.graphdb.Direction;
import org.neo4j.internal.blockformat.PropertyValueFormat.BigPropertyReadPointerValue;
import org.neo4j.internal.id.FreeIds;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.memory.EmptyMemoryTracker;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.storageengine.api.PropertySelection;
import org.neo4j.storageengine.api.RelationshipSelection;
import org.neo4j.storageengine.api.StorageEntityCursor;

public class BigPropertyValueStoreFreeIds implements FreeIds {
    private final Stores stores;
    private final CursorContext ctx;
    private final int batchSize;
    private final MemoryTracker memoryTracker;

    BigPropertyValueStoreFreeIds(Stores stores, CursorContext ctx, int batchSize, MemoryTracker memoryTracker) {
        this.stores = stores;
        this.ctx = ctx;
        this.batchSize = batchSize;
        this.memoryTracker = memoryTracker;
    }

    @Override
    public boolean visitsDeletedIds() {
        return false;
    }

    @Override
    public long accept(IdVisitor visitor) throws IOException {
        var highestIdFound = new MutableLong(-1);
        var cursorFactory = new BlockCursorFactory(stores, InternalErrorTracer.NO_TRACER, NO_TRACING);
        try (var cursors = new BlockCachedStoreCursors(stores, ctx);
                var nodeCursor = cursorFactory.allocateNodeCursor(ctx, cursors, memoryTracker);
                var relationshipCursor =
                        cursorFactory.allocateRelationshipTraversalCursor(ctx, cursors, memoryTracker);
                var propertyCursor = cursorFactory.allocatePropertyCursor(ctx, cursors, memoryTracker);
                var bigValueRecordVisitor =
                        new BigPropertyValueRecordChainVisitor(visitor, highestIdFound, batchSize)) {
            var pendingBigValueStartRecordIds = LongLists.mutable.empty();
            nodeCursor.scan();
            while (nodeCursor.next()) {
                visitBigPropertyValues(
                        cursors, nodeCursor, propertyCursor, bigValueRecordVisitor, pendingBigValueStartRecordIds);
                nodeCursor.relationships(relationshipCursor, RelationshipSelection.selection(Direction.OUTGOING));
                while (relationshipCursor.next()) {
                    visitBigPropertyValues(
                            cursors,
                            relationshipCursor,
                            propertyCursor,
                            bigValueRecordVisitor,
                            pendingBigValueStartRecordIds);
                }
            }
            if (!pendingBigValueStartRecordIds.isEmpty()) {
                flushPendingPointers(cursors, bigValueRecordVisitor, pendingBigValueStartRecordIds);
            }
        }
        return highestIdFound.longValue();
    }

    private void visitBigPropertyValues(
            BlockCachedStoreCursors cursors,
            StorageEntityCursor entityCursor,
            BlockPropertyCursor propertyCursor,
            BigPropertyValueStore.RecordChainVisitor bigValueRecordVisitor,
            MutableLongList pendingBigValueStartRecordIds) {
        entityCursor.properties(propertyCursor, PropertySelection.ALL_PROPERTIES);
        boolean hadAnyBigValues = false;
        while (propertyCursor.next()) {
            var value = propertyCursor.rawPropertyValue();
            if (value instanceof final BigPropertyReadPointerValue pointerValue) {
                pendingBigValueStartRecordIds.add(pointerValue.pointer());
                hadAnyBigValues = true;
            }
        }
        if (hadAnyBigValues && pendingBigValueStartRecordIds.size() >= batchSize) {
            flushPendingPointers(cursors, bigValueRecordVisitor, pendingBigValueStartRecordIds);
        }
    }

    private void flushPendingPointers(
            BlockCachedStoreCursors cursors,
            BigPropertyValueStore.RecordChainVisitor bigValueRecordVisitor,
            MutableLongList pendingBigValueStartRecordIds) {
        pendingBigValueStartRecordIds.sortThis();
        var pointerIterator = pendingBigValueStartRecordIds.longIterator();
        while (pointerIterator.hasNext()) {
            stores.bigPropertyValueStore.visitRecordChain(
                    cursors, pointerIterator.next(), false, bigValueRecordVisitor, EmptyMemoryTracker.INSTANCE);
        }
        pendingBigValueStartRecordIds.clear();
    }

    private static class BigPropertyValueRecordChainVisitor
            implements BigPropertyValueStore.RecordChainVisitor, AutoCloseable {
        private final IdVisitor idVisitor;
        private final MutableLong highestIdFound;
        private final int batchSize;
        private final MutableLongList pendingIds = LongLists.mutable.empty();

        BigPropertyValueRecordChainVisitor(IdVisitor idVisitor, MutableLong highestIdFound, int batchSize) {
            this.idVisitor = idVisitor;
            this.highestIdFound = highestIdFound;
            this.batchSize = batchSize;
        }

        @Override
        public void accept(BigPropertyValueRecord record, long nextId) {
            pendingIds.add(combinedIdAndNumberOfIds(record.id(), record.idSize(), true));
            highestIdFound.setValue(Long.max(highestIdFound.longValue(), record.id() + record.idSize() - 1));
            if (pendingIds.size() >= batchSize) {
                flushPendingIds();
            }
        }

        @Override
        public void close() {
            if (!pendingIds.isEmpty()) {
                flushPendingIds();
            }
        }

        private void flushPendingIds() {
            pendingIds.sortThis();
            pendingIds.forEach(l -> idVisitor.accept(idFromCombinedId(l), numberOfIdsFromCombinedId(l)));
            pendingIds.clear();
        }
    }
}
