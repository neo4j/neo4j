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

import static org.assertj.core.api.Assertions.assertThat;
import static org.neo4j.index.internal.gbptree.RecoveryCleanupWorkCollector.immediate;
import static org.neo4j.internal.id.FreeIds.NO_FREE_IDS;
import static org.neo4j.internal.id.IdSlotDistribution.SINGLE_IDS;
import static org.neo4j.io.pagecache.context.CursorContext.NULL_CONTEXT;
import static org.neo4j.io.pagecache.context.CursorContextFactory.NULL_CONTEXT_FACTORY;
import static org.neo4j.io.pagecache.tracing.PageCacheTracer.NULL;

import java.io.IOException;
import org.eclipse.collections.api.factory.Sets;
import org.eclipse.collections.api.factory.primitive.LongLists;
import org.eclipse.collections.api.list.primitive.MutableLongList;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.neo4j.configuration.Config;
import org.neo4j.internal.blockformat.BlockStoreIdType;
import org.neo4j.internal.id.IdGenerator;
import org.neo4j.internal.id.indexed.IndexedIdGenerator;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.io.pagecache.impl.muninn.StoreFile;
import org.neo4j.storageengine.util.IdGeneratorUpdatesWorkSync;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.pagecache.PageCacheExtension;
import org.neo4j.test.utils.TestDirectory;

@PageCacheExtension
class IdUpdatesTest {
    @Inject
    private PageCache pageCache;

    @Inject
    private FileSystemAbstraction fs;

    @Inject
    private TestDirectory directory;

    private final IdGeneratorUpdatesWorkSync workSync = new IdGeneratorUpdatesWorkSync();
    private final RecordingMonitor monitor = new RecordingMonitor();
    private IdGenerator idGenerator;

    @BeforeEach
    void start() throws IOException {
        idGenerator = new IndexedIdGenerator(
                pageCache,
                fs,
                new StoreFile(directory.file("ids")),
                immediate(),
                BlockStoreIdType.X1,
                false,
                () -> 0L,
                Long.MAX_VALUE,
                false,
                Config.defaults(),
                "db",
                NULL_CONTEXT_FACTORY,
                monitor,
                Sets.immutable.empty(),
                SINGLE_IDS,
                NULL,
                true,
                true);
        idGenerator.start(NO_FREE_IDS, NULL_CONTEXT);
        workSync.add(idGenerator);
    }

    @AfterEach
    void stop() {
        idGenerator.close();
    }

    @Test
    void shouldBatchAndEventuallyFlushChanges() throws IOException {
        // given
        int count = 10;
        try (var idUpdates = new IdUpdates(workSync, count)) {
            idUpdates.markIdAsUsed(idGenerator, 0, 1, NULL_CONTEXT);
            idUpdates.maybeFlush();
            assertThat(monitor.used.isEmpty()).isTrue();

            // when
            for (long id = 1; id < count; id++) {
                idUpdates.markIdAsUsed(idGenerator, id, 1, NULL_CONTEXT);
            }
        }
        // then
        assertThat(monitor.used.size()).isEqualTo(count);
    }

    @Test
    void shouldFlushFullBatches() throws IOException {
        // given
        int count = 10;
        try (var idUpdates = new IdUpdates(workSync, count)) {
            // when
            for (long id = 0; id < count + 1; id++) {
                idUpdates.markIdAsUsed(idGenerator, id, 1, NULL_CONTEXT);
                idUpdates.maybeFlush();
            }

            // then
            assertThat(monitor.used.size()).isEqualTo(count);
        }
        // and then finally
        assertThat(monitor.used.size()).isEqualTo(count + 1);
    }

    @Test
    void shouldNotForceFlushOrWaitWhenUsingNonBlockingApplierListener() throws Exception {
        // given
        int count = 10;
        try (var idUpdates = new IdUpdates(workSync, count)) {
            // when
            try (var applierUpdates = idUpdates.asApplierIdUpdateListener(false)) {
                for (long id = 0; id < count + 1; id++) {
                    applierUpdates.markIdAsUsed(idGenerator, id, 1, NULL_CONTEXT);
                    idUpdates.maybeFlush();
                }
            }

            // then
            assertThat(monitor.used.size()).isEqualTo(count);
        }
        // and then finally
        assertThat(monitor.used.size()).isEqualTo(count + 1);
    }

    private static class RecordingMonitor implements IndexedIdGenerator.Monitor {
        private final MutableLongList used = LongLists.mutable.empty();

        @Override
        public void markedAsUsed(long markedId, int numberOfIds) {
            for (int i = 0; i < numberOfIds; i++) {
                used.add(markedId + i);
            }
        }
    }
}
