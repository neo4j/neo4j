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

import java.io.Closeable;
import java.io.IOException;
import org.neo4j.counts.CountsUpdater;
import org.neo4j.internal.blockformat.Stores;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.storageengine.api.CountsDelta;

/**
 * Serializes access to underlying non-thread safe updater.
 */
public class BatchingCounts implements Closeable {
    private static final int NUM_COLLECTED_COUNTS = 10_000;

    private final CountsUpdater updater;

    public BatchingCounts(Stores stores, CursorContext cursorContext) throws IOException {
        this.updater = stores.countsStore.directUpdater(cursorContext);
    }

    public void maybeFlush(CountsDelta counts) {
        if (counts.size() >= NUM_COLLECTED_COUNTS) {
            internalFlush(counts);
        }
    }

    public void flush(CountsDelta counts) {
        if (counts.hasChanges()) {
            internalFlush(counts);
        }
    }

    private synchronized void internalFlush(CountsDelta counts) {
        counts.accept(new CountsDelta.Visitor() {
            @Override
            public void visitNodeCount(int labelId, long count) {
                updater.incrementNodeCount(labelId, count);
            }

            @Override
            public void visitRelationshipCount(int startLabelId, int typeId, int endLabelId, long count) {
                updater.incrementRelationshipCount(startLabelId, typeId, endLabelId, count);
            }
        });
        counts.clear();
    }

    @Override
    public synchronized void close() throws IOException {
        this.updater.close();
    }
}
