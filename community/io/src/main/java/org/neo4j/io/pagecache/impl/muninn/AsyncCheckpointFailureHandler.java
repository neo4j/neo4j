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
package org.neo4j.io.pagecache.impl.muninn;

import static org.neo4j.io.pagecache.impl.muninn.PageMetadata.unlockFlush;

import org.neo4j.io.async.AsyncFailureHandler;
import org.neo4j.io.async.AsyncVectorIOData;
import org.neo4j.io.pagecache.tracing.DatabaseFlushEvent;

public class AsyncCheckpointFailureHandler implements AsyncFailureHandler {
    private final DatabaseFlushEvent flushEvent;

    public AsyncCheckpointFailureHandler(DatabaseFlushEvent flushEvent) {
        this.flushEvent = flushEvent;
    }

    @Override
    public void handleFailure(long data, int result, String failureMessage, AsyncVectorIOData asyncVectorIO) {
        try (var asyncEvictionFailure = flushEvent.asyncFlushFailure()) {
            long[] pages = asyncVectorIO.pages();
            long[] flushStamps = asyncVectorIO.flushStamps();
            for (int i = 0; i < pages.length; i++) {
                unlockFlush(pages[i], flushStamps[i], false);
            }
            asyncEvictionFailure.addPagesFailed(pages.length);
            asyncEvictionFailure.reportIO(asyncVectorIO.numberOfBuffers());
        }
    }
}
