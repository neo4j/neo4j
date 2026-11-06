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

import static org.neo4j.internal.blockformat.PageCursorUtil.checkPageCursorAfterInteraction;
import static org.neo4j.internal.id.IdSlotDistribution.SINGLE_IDS;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.OpenOption;
import org.eclipse.collections.api.set.ImmutableSet;
import org.neo4j.configuration.Config;
import org.neo4j.exceptions.UnderlyingStorageException;
import org.neo4j.internal.id.IdGeneratorFactory;
import org.neo4j.internal.id.IdSequence;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.io.pagecache.PageCursor;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.io.pagecache.context.CursorContextFactory;
import org.neo4j.io.pagecache.impl.muninn.StoreFile;
import org.neo4j.storageengine.api.cursor.StoreCursors;
import org.neo4j.storageengine.util.IdUpdateListener;

/**
 * Maps dynamically allocated relationship ids to the nodes it points to and the type of relationship.
 */
public class RelationshipIdMapStore extends BareBoneSingleFileStore {
    RelationshipIdMapStore(
            String databaseName,
            StoreFile storeFile,
            PageCache pageCache,
            IdGeneratorFactory idGeneratorFactory,
            BlockStoreIdType idType,
            boolean readOnly,
            CursorContextFactory contextFactory,
            Config config,
            Monitor monitor,
            ImmutableSet<OpenOption> openOptions)
            throws IOException {
        super(
                databaseName,
                storeFile,
                pageCache,
                idGeneratorFactory,
                idType,
                BlockLimitations.MAX_MAPPED_RELATIONSHIP_ID,
                SINGLE_IDS,
                readOnly,
                RelationshipIdMapRecord.SIZE,
                RelationshipIdMapRecord.SIZE,
                BlockCursorTypes.RELATIONSHIP_ID_CURSOR,
                contextFactory,
                config,
                monitor,
                openOptions);
    }

    long allocate(CursorContext cursorContext) {
        return allocate(cursorContext, idGenerator());
    }

    long allocate(CursorContext cursorContext, IdSequence idSequence) {
        return idSequence.nextId(cursorContext);
    }

    @Override
    int freeIdsInPage(PageCursor cursor, long baseId, long[] foundIds) {
        int foundIdIndex = 0;
        for (int i = 0; i < recordUnitsPerPage; i++) {
            long high = cursor.getLong();
            // Skip low
            cursor.getLong();
            if (!RelationshipIdMapRecord.inUse(high)) {
                foundIds[foundIdIndex++] = baseId + i;
            }
        }
        return foundIdIndex;
    }

    public boolean read(StoreCursors storeCursors, RelationshipIdMapRecord record, long id) {
        PageCursor cursor = readCursor(storeCursors);
        if (!positionCursor(cursor, idPage(id), idOffset(id))) {
            return false;
        }

        try {
            record.read(cursor, id);
            checkPageCursorAfterInteraction(cursor, id);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return true;
    }

    public void write(
            PageCursor cursor,
            RelationshipIdMapRecord record,
            IdUpdateListener idUpdateListener,
            CursorContext cursorContext)
            throws IOException {
        var id = record.id();
        if (!positionCursor(cursor, idPage(id), idOffset(id))) {
            throw new UnderlyingStorageException("Unable to grow file for id: " + id);
        }
        record.write(cursor);
        checkPageCursorAfterInteraction(cursor, id);
        idUpdateListener.markId(idGenerator(), id, 1, record.inUse(), cursorContext);
    }

    public void delete(PageCursor cursor, long id, IdUpdateListener idUpdateListener, CursorContext cursorContext)
            throws IOException {
        if (!positionCursor(cursor, idPage(id), idOffset(id))) {
            throw new UnderlyingStorageException("Mapped relationship " + id + " does not exist");
        }
        RelationshipIdMapRecord.delete(cursor);
        checkPageCursorAfterInteraction(cursor, id);
        idUpdateListener.markId(idGenerator(), id, 1, false, cursorContext);
    }
}
