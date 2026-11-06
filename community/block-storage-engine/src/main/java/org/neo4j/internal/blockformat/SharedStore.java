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

import static java.lang.String.format;
import static org.neo4j.internal.blockformat.PageCursorUtil.checkPageCursorAfterInteraction;
import static org.neo4j.internal.id.IdSlotDistribution.SINGLE_IDS;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.OpenOption;
import org.eclipse.collections.api.set.ImmutableSet;
import org.neo4j.configuration.Config;
import org.neo4j.exceptions.UnderlyingStorageException;
import org.neo4j.internal.id.IdGeneratorFactory;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.io.pagecache.PageCursor;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.io.pagecache.context.CursorContextFactory;
import org.neo4j.io.pagecache.impl.muninn.StoreFile;
import org.neo4j.storageengine.api.cursor.StoreCursors;
import org.neo4j.storageengine.util.IdUpdateListener;

public class SharedStore extends BareBoneSingleFileStore {
    public final Accessor node;
    public final Accessor relationships;

    private SharedStore(
            String databaseName,
            StoreFile storeFile,
            PageCache pageCache,
            IdGeneratorFactory idGeneratorFactory,
            boolean readOnly,
            int nodeRecordUnitSize,
            int relationshipsRecordUnitSize,
            CursorContextFactory contextFactory,
            Config config,
            Monitor monitor,
            ImmutableSet<OpenOption> openOptions,
            BlockLayoutVersion blockLayoutVersion)
            throws IOException {
        super(
                databaseName,
                storeFile,
                pageCache,
                idGeneratorFactory,
                BlockStoreIdType.X1,
                BlockLimitations.MAX_NODE_ID,
                SINGLE_IDS,
                readOnly,
                nodeRecordUnitSize + relationshipsRecordUnitSize,
                nodeRecordUnitSize + relationshipsRecordUnitSize,
                BlockCursorTypes.X1_CURSOR,
                contextFactory,
                config,
                monitor,
                openOptions);
        this.node = new Accessor(nodeRecordUnitSize, 0, blockLayoutVersion);
        this.relationships = new Accessor(relationshipsRecordUnitSize, nodeRecordUnitSize, blockLayoutVersion);
    }

    static SharedStore create(
            String databaseName,
            StoreFile storeFile,
            PageCache pageCache,
            IdGeneratorFactory idGeneratorFactory,
            boolean readOnly,
            int nodeRecordUnitSize,
            int relationshipsRecordUnitSize,
            CursorContextFactory contextFactory,
            Config config,
            Monitor monitor,
            ImmutableSet<OpenOption> openOptions,
            BlockLayoutVersion blockLayoutVersion)
            throws IOException {
        return new SharedStore(
                databaseName,
                storeFile,
                pageCache,
                idGeneratorFactory,
                readOnly,
                nodeRecordUnitSize,
                relationshipsRecordUnitSize,
                contextFactory,
                config,
                monitor,
                openOptions,
                blockLayoutVersion);
    }

    public boolean exists(StoreCursors storeCursors, long id) {
        // In X1 Node and relationship part is always both in-use synced, so we can just check Node side
        var cursor = readCursor(storeCursors);
        if (!node.positionCursor(cursor, id)) {
            return false;
        }
        try {
            return X1Record.inUse(cursor);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    int freeIdsInPage(PageCursor cursor, long baseId, long[] foundIds) throws IOException {
        int foundIdsCursor = 0;
        // In X1 Node and relationship part is always both in-use synced, so no need to read both
        for (int i = 0, offset = 0; i < recordUnitsPerPage; i++, offset += recordAlignment) {
            cursor.setOffset(offset);
            if (!X1Record.inUse(cursor)) {
                long id = baseId + i;
                foundIds[foundIdsCursor++] = id;
            }
        }
        return foundIdsCursor;
    }

    @Override
    public String toString() {
        return format("SharedStore[highId:%d,%s]", getHighId(), storeFile);
    }

    public final class Accessor {
        private final int size;
        private final int offset;
        private final BlockLayoutVersion blockLayoutVersion;

        private Accessor(int size, int offset, BlockLayoutVersion blockLayoutVersion) {
            this.size = size;
            this.offset = offset;
            this.blockLayoutVersion = blockLayoutVersion;
        }

        public boolean read(StoreCursors storeCursors, X1Record record, long id) {
            PageCursor cursor = readCursor(storeCursors);
            record.reset(id);
            if (!positionCursor(cursor, id)) {
                return false;
            }
            try {
                record.read(id, cursor, cursor.getOffset(), size, blockLayoutVersion);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            return true;
        }

        public void write(
                long id,
                BlockFormatVersion version,
                long xdId,
                byte[] data,
                PageCursor cursor,
                IdUpdateListener idUpdateListener,
                CursorContext cursorContext)
                throws IOException {
            write(id, version, xdId, data, data.length, cursor, idUpdateListener, cursorContext);
        }

        public void write(
                long id,
                BlockFormatVersion version,
                long xdId,
                byte[] data,
                int dataLength,
                PageCursor cursor,
                IdUpdateListener idUpdateListener,
                CursorContext cursorContext)
                throws IOException {
            assert dataLength <= size - X1Record.HEADER_SIZE;
            if (!positionCursor(cursor, id)) {
                throw new UnderlyingStorageException("X1 ID " + id + " does not exist");
            }
            X1Record.write(version, xdId, data, dataLength, cursor);
            checkPageCursorAfterInteraction(cursor, id);
            idUpdateListener.markIdAsUsed(idGenerator(), id, 1, cursorContext);
        }

        public void delete(
                long id,
                BlockFormatVersion version,
                PageCursor cursor,
                IdUpdateListener idUpdateListener,
                CursorContext cursorContext)
                throws IOException {
            if (!positionCursor(cursor, id)) {
                throw new UnderlyingStorageException("X1 ID " + id + " does not exist");
            }
            X1Record.delete(version, cursor);
            checkPageCursorAfterInteraction(cursor, id);
            idUpdateListener.markIdAsUnused(idGenerator(), id, 1, cursorContext);
        }

        int idOffset(long id) {
            return SharedStore.this.idOffset(id) + offset;
        }

        /** Where this half starts inside a record slot. */
        public int offsetInRecord() {
            return offset;
        }

        /** How many bytes this half occupies, its header included. */
        public int recordUnitSize() {
            return size;
        }

        public boolean positionCursor(PageCursor cursor, long id) {
            return SharedStore.this.positionCursor(cursor, idPage(id), idOffset(id));
        }

        public X1Record newRecord() {
            return X1Record.create(size);
        }
    }
}
