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

import static org.neo4j.internal.blockformat.BlockCursorTypes.BIG_PROPERTY_CURSOR;
import static org.neo4j.internal.blockformat.BlockCursorTypes.RELATIONSHIP_ID_CURSOR;
import static org.neo4j.internal.blockformat.BlockCursorTypes.X1_CURSOR;
import static org.neo4j.internal.blockformat.BlockCursorTypes.XD_NODE_CURSOR;
import static org.neo4j.internal.blockformat.BlockCursorTypes.XD_RELATIONSHIPS_CURSOR;

import org.eclipse.collections.api.map.primitive.MutableIntObjectMap;
import org.eclipse.collections.impl.factory.primitive.IntObjectMaps;
import org.neo4j.io.pagecache.PageCursor;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.kernel.impl.store.cursor.AbstractCachedStoreCursors;
import org.neo4j.storageengine.api.cursor.CursorType;

public class BlockCachedStoreCursors extends AbstractCachedStoreCursors {
    private static final int NUM_TYPES = BlockCursorTypes.count();
    private static final String VECTOR_CURSOR_PREFIX = "Vector ";
    private final StorePageCursorSupplier[] suppliers = new StorePageCursorSupplier[NUM_TYPES];
    private final SupplierForCursorType supplierForCursorType;
    private final boolean useWriteCursors;
    private final int extraPfFlags;

    private final MutableIntObjectMap<PageCursor> vectorPageCursors = IntObjectMaps.mutable.empty();
    private final MutableIntObjectMap<PageCursor> noCurrentTransactionVectorPageCursors = IntObjectMaps.mutable.empty();

    public BlockCachedStoreCursors(SupplierForCursorType supplierForCursorType, CursorContext cursorContext) {
        this(supplierForCursorType, cursorContext, false);
    }

    public BlockCachedStoreCursors(
            SupplierForCursorType supplierForCursorType, CursorContext cursorContext, int extraPfFlags) {
        this(supplierForCursorType, cursorContext, false, extraPfFlags);
    }

    public BlockCachedStoreCursors(
            SupplierForCursorType supplierForCursorType, CursorContext cursorContext, boolean useWriteCursors) {
        this(supplierForCursorType, cursorContext, useWriteCursors, 0);
    }

    private BlockCachedStoreCursors(
            SupplierForCursorType supplierForCursorType,
            CursorContext cursorContext,
            boolean useWriteCursors,
            int extraPfFlags) {
        super(cursorContext, NUM_TYPES);
        this.supplierForCursorType = supplierForCursorType;
        this.useWriteCursors = useWriteCursors;
        this.extraPfFlags = extraPfFlags;
        this.suppliers[X1_CURSOR.value()] = supplierForCursorType.storePageCursorSupplier(X1_CURSOR);
        this.suppliers[XD_NODE_CURSOR.value()] = supplierForCursorType.storePageCursorSupplier(XD_NODE_CURSOR);
        this.suppliers[XD_RELATIONSHIPS_CURSOR.value()] =
                supplierForCursorType.storePageCursorSupplier(XD_RELATIONSHIPS_CURSOR);
        this.suppliers[BIG_PROPERTY_CURSOR.value()] =
                supplierForCursorType.storePageCursorSupplier(BIG_PROPERTY_CURSOR);
        this.suppliers[RELATIONSHIP_ID_CURSOR.value()] =
                supplierForCursorType.storePageCursorSupplier(RELATIONSHIP_ID_CURSOR);
    }

    @Override
    protected PageCursor createReadCursor(CursorType type, CursorContext cursorContext) {
        assert type instanceof BlockCursorTypes;
        final StorePageCursorSupplier supplier = suppliers[type.value()];
        return useWriteCursors
                ? supplier.openWriteCursor(cursorContext)
                : supplier.openReadCursor(cursorContext, extraPfFlags);
    }

    private PageCursor createVectorReadCursor(VectorCursorType type, CursorContext cursorContext) {
        // We call into the SupplierForCursorType lazily, unlike we do for BlockCursorTypes.
        // This ensures we don't try to access a vector store until it actually exists.
        final StorePageCursorSupplier supplier = supplierForCursorType.storePageCursorSupplier(type);
        if (supplier == null) {
            // See comment in `Stores`. In recovery, vector stores may not exist.
            return null;
        }
        return useWriteCursors
                ? supplier.openWriteCursor(cursorContext)
                : supplier.openReadCursor(cursorContext, extraPfFlags);
    }

    @Override
    public PageCursor readCursor(CursorType type, boolean includeChangesFromThisTransaction) {
        if (type.value() < NUM_TYPES) {
            return super.readCursor(type, includeChangesFromThisTransaction);
        }

        if (includeChangesFromThisTransaction) {
            return vectorReadCursorFrom(type, vectorPageCursors, cursorContext);
        }
        return vectorReadCursorFrom(
                type, noCurrentTransactionVectorPageCursors, cursorContext.noCurrentTransactionContext());
    }

    private PageCursor vectorReadCursorFrom(
            CursorType type, MutableIntObjectMap<PageCursor> pageCursors, CursorContext cursorContext) {
        // Else we know it's a VectorCursorType
        assert type instanceof VectorCursorType;
        VectorCursorType vectorCursor = (VectorCursorType) type;

        // Not using getIfAbsentPut because `null` should not be inserted.
        var cursor = pageCursors.get(vectorCursor.value());
        if (cursor != null) {
            return cursor;
        }
        var newCursor = createVectorReadCursor(vectorCursor, cursorContext);
        if (newCursor != null) {
            pageCursors.put(vectorCursor.value(), newCursor);
        }
        return newCursor;
    }

    @Override
    public PageCursor writeCursor(CursorType type) {
        throw new UnsupportedOperationException("Use specific writeCursor(BareBoneSingleFileStore) instead");
    }

    @Override
    protected void resetCursors() {
        super.resetCursors();
        reset(vectorPageCursors);
        reset(noCurrentTransactionVectorPageCursors);
    }

    private void reset(MutableIntObjectMap<PageCursor> cursors) {
        if (cursors.isEmpty()) {
            return;
        }
        for (var keyValue : cursors.keyValuesView()) {
            var pageCursor = keyValue.getTwo();
            if (CHECK_READ_CURSORS) {
                checkReadCursor(pageCursor, keyValue.getOne(), VECTOR_CURSOR_PREFIX);
            }
            pageCursor.close();
        }
        cursors.clear();
    }

    CursorContext context() {
        return cursorContext;
    }

    public interface StorePageCursorSupplier {
        default PageCursor openReadCursor(CursorContext cursorContext) {
            return openReadCursor(cursorContext, 0);
        }

        PageCursor openReadCursor(CursorContext cursorContext, int extraPfFlags);

        PageCursor openWriteCursor(CursorContext cursorContext);
    }

    @FunctionalInterface
    public interface SupplierForCursorType {
        StorePageCursorSupplier storePageCursorSupplier(BlockAndVectorCursorType type);
    }
}
