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
package org.neo4j.internal.blockformat.indexcommand;

import java.io.Closeable;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import org.neo4j.exceptions.KernelException;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.storageengine.api.IndexEntryUpdate;
import org.neo4j.storageengine.api.IndexUpdateListener;
import org.neo4j.storageengine.api.TokenIndexEntryUpdate;

/**
 * Simple direct index updater for use with {@link BlockIndexUpdateCommandApplier}.
 * Applies updates in parallel and does not expect them to be lazy.
 */
public class DirectIndexUpdatesListener implements Closeable {

    private final IndexUpdateListener listener;

    private final List<IndexEntryUpdate> tokenIndexUpdates = new ArrayList<>();
    private final List<IndexEntryUpdate> valueIndexUpdates = new ArrayList<>();
    private final CursorContext cursorContext;

    public DirectIndexUpdatesListener(IndexUpdateListener listener, CursorContext cursorContext) {
        this.listener = listener;
        this.cursorContext = cursorContext;
    }

    public void indexUpdate(IndexEntryUpdate indexUpdate) {
        if (indexUpdate instanceof TokenIndexEntryUpdate) {
            tokenIndexUpdates.add(indexUpdate);
        } else {
            valueIndexUpdates.add(indexUpdate);
        }
    }

    @Override
    public void close() throws IOException {
        try {
            sortAndApply(tokenIndexUpdates);
            sortAndApply(valueIndexUpdates);
        } catch (KernelException e) {
            throw new IOException(e);
        }
    }

    private void sortAndApply(List<IndexEntryUpdate> updates) throws IOException, KernelException {
        if (updates.isEmpty()) {
            return;
        }
        sortUpdatesByIndex(updates);
        listener.applyUpdates(updates.iterator(), cursorContext, true);
    }

    private void sortUpdatesByIndex(List<IndexEntryUpdate> updates) {
        updates.sort(Comparator.comparingLong(o -> o.indexKey().getId()));
    }
}
