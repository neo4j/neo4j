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
import org.neo4j.graphdb.Vector;
import org.neo4j.io.pagecache.PageCursor;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.storageengine.util.IdUpdateListener;

public interface VectorValueWriters {
    VectorValueWriter writerFor(Vector.CoordinateType coordinateType, int dimensions);

    default VectorValueWriter writerFor(VectorStoreIdType idType) {
        return writerFor(idType.coordinate(), idType.dimensions());
    }

    interface VectorValueWriter {
        void write(
                PageCursor cursor,
                VectorPropertyValueRecord record,
                BlockLayoutVersion layoutVersion,
                BlockFormatVersion versionIfNotSpecified,
                IdUpdateListener idUpdateListener,
                CursorContext cursorContext,
                MemoryTracker memoryTracker)
                throws IOException;

        void delete(long id, IdUpdateListener idUpdateListener, CursorContext cursorContext, PageCursor cursor)
                throws IOException;

        void undelete(long id, IdUpdateListener idUpdateListener, CursorContext cursorContext, PageCursor cursor)
                throws IOException;

        PageCursor openWriteCursor(CursorContext cursorContext);

        VectorValueWriter EMPTY = new VectorValueWriter() {
            @Override
            public void write(
                    PageCursor cursor,
                    VectorPropertyValueRecord record,
                    BlockLayoutVersion layoutVersion,
                    BlockFormatVersion versionIfNotSpecified,
                    IdUpdateListener idUpdateListener,
                    CursorContext cursorContext,
                    MemoryTracker memoryTracker) {}

            @Override
            public void delete(
                    long id, IdUpdateListener idUpdateListener, CursorContext cursorContext, PageCursor cursor) {}

            @Override
            public void undelete(
                    long id, IdUpdateListener idUpdateListener, CursorContext cursorContext, PageCursor cursor) {}

            @Override
            public PageCursor openWriteCursor(CursorContext cursorContext) {
                throw new IllegalStateException("Cannot open a write cursor in an empty VectorValueWriter");
            }
        };
    }
}
