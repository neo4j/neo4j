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

import static org.neo4j.io.pagecache.context.CursorContext.NULL_CONTEXT;

import java.io.IOException;
import java.util.LinkedList;
import java.util.concurrent.ExecutionException;
import org.neo4j.internal.helpers.Exceptions;
import org.neo4j.internal.id.IdGenerator;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.storageengine.util.IdGeneratorUpdatesWorkSync;
import org.neo4j.storageengine.util.IdUpdateListener;
import org.neo4j.util.concurrent.AsyncApply;

/**
 * Batches ID updates and work-syncs the batches with other threads to reduce contention.
 */
public class IdUpdates implements AutoCloseable, IdUpdateListener {
    private final IdGeneratorUpdatesWorkSync idUpdatesWorkSync;
    private final int batchSize;
    private final LinkedList<AsyncApply> batches = new LinkedList<>();
    private IdGeneratorUpdatesWorkSync.Batch idUpdatesBatch;
    private int size;

    public IdUpdates(IdGeneratorUpdatesWorkSync idUpdatesWorkSync) {
        this(idUpdatesWorkSync, 10_000);
    }

    IdUpdates(IdGeneratorUpdatesWorkSync idUpdatesWorkSync, int batchSize) {
        this.idUpdatesWorkSync = idUpdatesWorkSync;
        this.batchSize = batchSize;
        startBatch();
    }

    private void startBatch() {
        idUpdatesBatch = idUpdatesWorkSync.newBatch(NULL_CONTEXT, false);
        size = 0;
    }

    private static void handleAsyncApplyException(ExecutionException e) throws IOException {
        var cause = e.getCause();
        Exceptions.throwIfInstanceOf(cause, IOException.class);
        throw new RuntimeException(cause);
    }

    public void maybeFlush() throws IOException {
        if (size >= batchSize) {
            flush(false);
        }
    }

    void flush(boolean blocking) throws IOException {
        AsyncApply batch;
        while ((batch = batches.peekFirst()) != null) {
            try {
                if (batch.tryComplete()) {
                    batches.removeFirst();
                } else {
                    break;
                }
            } catch (ExecutionException e) {
                handleAsyncApplyException(e);
            }
        }
        if (size > 0) {
            batches.add(idUpdatesBatch.applyAsync());
            startBatch();
        }

        if (blocking) {
            for (var b : batches) {
                try {
                    b.await();
                } catch (ExecutionException e) {
                    handleAsyncApplyException(e);
                }
            }
        }
    }

    @Override
    public void markIdAsUsed(IdGenerator idGenerator, long id, int size, CursorContext cursorContext) {
        idUpdatesBatch.markIdAsUsed(idGenerator, id, size, cursorContext);
        this.size++;
    }

    @Override
    public void markIdAsUnused(IdGenerator idGenerator, long id, int size, CursorContext cursorContext) {
        idUpdatesBatch.markIdAsUnused(idGenerator, id, size, cursorContext);
        this.size++;
    }

    @Override
    public void close() throws IOException {
        flush(true);
    }

    /**
     * @return this {@link IdUpdates} instances which merely potentially flushes in its {@link #close()}.
     */
    IdUpdateListener asApplierIdUpdateListener(boolean blockingClose) {
        if (blockingClose) {
            return this;
        }

        return new IdUpdateListener() {
            @Override
            public void markIdAsUsed(IdGenerator idGenerator, long id, int idSize, CursorContext cursorContext) {
                IdUpdates.this.markIdAsUsed(idGenerator, id, idSize, cursorContext);
            }

            @Override
            public void markIdAsUnused(IdGenerator idGenerator, long id, int idSize, CursorContext cursorContext) {
                IdUpdates.this.markIdAsUnused(idGenerator, id, idSize, cursorContext);
            }

            @Override
            public void close() throws Exception {
                maybeFlush();
            }
        };
    }
}
