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
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import org.neo4j.internal.blockformat.Stores;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.io.pagecache.context.CursorContextFactory;
import org.neo4j.scheduler.Group;
import org.neo4j.scheduler.JobScheduler;

class X1Warmer implements Function<NodeIdRange.Range, Closeable> {
    static final Function<NodeIdRange.Range, Closeable> EMPTY = range -> () -> {};

    private final Stores stores;
    private final PageCache pageCache;
    private final CursorContextFactory contextFactory;
    private final JobScheduler scheduler;

    X1Warmer(Stores stores, PageCache pageCache, CursorContextFactory contextFactory, JobScheduler scheduler) {
        this.stores = stores;
        this.pageCache = pageCache;
        this.contextFactory = contextFactory;
        this.scheduler = scheduler;
    }

    @Override
    public Closeable apply(NodeIdRange.Range range) {
        var end = new AtomicBoolean(false);
        var runnable = new Runnable() {
            @Override
            public void run() {
                warmupX1(range, end);
            }
        };

        var jobHandle = scheduler.schedule(Group.STORAGE_MAINTENANCE, runnable);
        return () -> {
            try {
                end.set(true);
                jobHandle.get();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } catch (ExecutionException | CancellationException e) {
                // It's OK
            }
        };
    }

    private void warmupX1(NodeIdRange.Range range, AtomicBoolean end) {
        int x1TotalRecordSize =
                stores.recordSizes.x1NodeRecordUnitSize + stores.recordSizes.x1RelationshipsRecordUnitSize;
        try (var context = contextFactory.create("Warm X1 range")) {
            int pageSize = pageCache.pageSize();
            long startPageId = (range.fromInclusive() * (x1TotalRecordSize)) / pageSize;
            long endPageId = ((range.toExclusive() * (x1TotalRecordSize)) / pageSize) + 1;
            int totalNumPages = (int) Math.min(Integer.MAX_VALUE, endPageId - startPageId);
            int maxPagesPerCall = 1024 * 10; // 80MiB
            for (int numPagesTouched = 0; numPagesTouched < totalNumPages && !end.get(); ) {
                int count = Math.min(totalNumPages - numPagesTouched, maxPagesPerCall);
                stores.x1Store.touch(startPageId + numPagesTouched, count, context);
                numPagesTouched += count;
            }
        } catch (IOException e) {
            // It's OK
        }
    }
}
