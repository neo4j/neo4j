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

import static org.neo4j.io.pagecache.context.CursorContext.NULL_CONTEXT;
import static org.neo4j.util.Preconditions.checkArgument;

import org.neo4j.io.pagecache.PageCursor;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.storageengine.api.cursor.CursorType;
import org.neo4j.storageengine.api.cursor.StoreCursors;

/**
 * Test-convenience {@link StoreCursors} implementation for a specific store, if you're in a situation (test) where you don't have the full store.
 */
class SpecificStoreCursors implements StoreCursors {
    private final BareBoneSingleFileStore store;
    private CursorContext cursorContext = NULL_CONTEXT;
    private PageCursor readCursor;
    private PageCursor writeCursor;

    SpecificStoreCursors(BareBoneSingleFileStore store) {
        this.store = store;
    }

    @Override
    public void reset(CursorContext cursorContext) {
        closeCursors();
        this.cursorContext = cursorContext;
    }

    private void closeCursors() {
        if (readCursor != null) {
            readCursor.close();
            readCursor = null;
        }
        if (writeCursor != null) {
            writeCursor.close();
            writeCursor = null;
        }
    }

    @Override
    public PageCursor readCursor(CursorType type, boolean includeChangesFromThisTransaction) {
        checkArgument(type == store.cursorType(), "Unexpected store " + type);
        return readCursor != null ? readCursor : (readCursor = store.openReadCursor(cursorContext));
    }

    @Override
    public PageCursor writeCursor(CursorType type) {
        checkArgument(type == store.cursorType(), "Unexpected store " + type);
        return writeCursor != null ? writeCursor : (writeCursor = store.openWriteCursor(cursorContext));
    }

    @Override
    public void close() {
        closeCursors();
    }
}
