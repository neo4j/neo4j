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

import static org.assertj.core.api.Assertions.assertThat;
import static org.neo4j.index.internal.gbptree.RecoveryCleanupWorkCollector.immediate;
import static org.neo4j.internal.blockformat.BlockConstants.NULL;
import static org.neo4j.internal.blockformat.RebuildMonitor.bitsInCommon;
import static org.neo4j.io.async.AsyncBlockAccessor.EMPTY_ASYNC_BLOCK_ACCESSOR;
import static org.neo4j.io.layout.DatabaseFile.ID_FILE_SUFFIX;
import static org.neo4j.io.pagecache.context.CursorContext.NULL_CONTEXT;
import static org.neo4j.io.pagecache.context.CursorContextFactory.NULL_CONTEXT_FACTORY;
import static org.neo4j.storageengine.util.IdUpdateListener.DIRECT;

import java.io.IOException;
import java.nio.file.OpenOption;
import java.util.BitSet;
import org.apache.commons.lang3.mutable.MutableInt;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.neo4j.internal.helpers.progress.ProgressMonitorFactory;
import org.neo4j.internal.id.DefaultIdGeneratorFactory;
import org.neo4j.internal.id.FreeIds;
import org.neo4j.io.pagecache.PageCacheOpenOptions;
import org.neo4j.io.pagecache.PageCursor;
import org.neo4j.io.pagecache.impl.muninn.StoreFile;
import org.neo4j.io.pagecache.tracing.DatabaseFlushEvent;
import org.neo4j.io.pagecache.tracing.PageCacheTracer;

class SharedStoreTest {
    private static final int NODE_RECORD_SIZE = Stores.DEFAULT_RECORD_SIZES.nodeRecordUnitSize();
    private static final int RELS_RECORD_SIZE = Stores.DEFAULT_RECORD_SIZES.relationshipsRecordUnitSize();

    abstract static class SharedStoreTestBase extends BareBoneSingleFileStoreTestBase {
        private SharedStore x1Store;
        private RebuildMonitor rebuildMonitor;

        SharedStoreTestBase(OpenOption... openOptions) {
            super(openOptions);
        }

        @BeforeEach
        void startStore() throws IOException {
            rebuildMonitor = new RebuildMonitor();
            DefaultIdGeneratorFactory idGeneratorFactory =
                    new DefaultIdGeneratorFactory(fileSystem, immediate(), PageCacheTracer.NULL, "my db");

            x1Store = life.add(SharedStore.create(
                    "my db",
                    new StoreFile(directory.file(STORE_FILE_NAME)),
                    pageCache,
                    idGeneratorFactory,
                    false,
                    NODE_RECORD_SIZE,
                    RELS_RECORD_SIZE,
                    NULL_CONTEXT_FACTORY,
                    config,
                    rebuildMonitor,
                    openOptions,
                    StoreTestUtilities.LATEST_LAYOUT_VERSION));
        }

        @Test
        void shouldCalculateSharedRecordsPerPage() {
            assertThat(x1Store.recordUnitsPerPage).isEqualTo(recordsPerPage());
        }

        @Test
        void shouldLocateTheOffsetForSharedRecords() {
            int recordsPerPage = recordsPerPage();
            int slotSize = NODE_RECORD_SIZE + RELS_RECORD_SIZE;

            int nodeOffset = 0;
            assertThat(x1Store.node.idOffset(0)).isEqualTo(nodeOffset);
            assertThat(x1Store.node.idOffset(1)).isEqualTo(nodeOffset + slotSize);
            assertThat(x1Store.node.idOffset(2)).isEqualTo(nodeOffset + 2 * slotSize);
            assertThat(x1Store.node.idOffset(recordsPerPage)).isEqualTo(nodeOffset);
            assertThat(x1Store.node.idOffset(recordsPerPage + 1)).isEqualTo(nodeOffset + slotSize);

            int relationshipOffset = NODE_RECORD_SIZE;
            assertThat(x1Store.relationships.idOffset(0)).isEqualTo(relationshipOffset);
            assertThat(x1Store.relationships.idOffset(1)).isEqualTo(relationshipOffset + slotSize);
            assertThat(x1Store.relationships.idOffset(2)).isEqualTo(relationshipOffset + 2 * slotSize);
            assertThat(x1Store.relationships.idOffset(recordsPerPage)).isEqualTo(relationshipOffset);
            assertThat(x1Store.relationships.idOffset(recordsPerPage + 1)).isEqualTo(relationshipOffset + slotSize);
        }

        @Test
        void shouldRebuildIdGenerator() throws IOException {
            // given
            BitSet expectedUsed = new BitSet();
            BitSet expectedUnused = new BitSet();
            int numIds = 1_000;
            try (PageCursor cursor = x1Store.openWriteCursor(NULL_CONTEXT)) {
                for (int i = 0; i < numIds; i++) {
                    long id = x1Store.idGenerator().nextId(NULL_CONTEXT);
                    var data = x1Store.node.newRecord().data().array();
                    random.nextBytes(data);
                    if (random.nextBoolean()) {
                        x1Store.node.write(id, version, NULL, data, cursor, DIRECT, NULL_CONTEXT);
                        expectedUsed.set((int) id);
                    } else {
                        expectedUnused.set((int) id);
                    }
                }
            }

            // Clear trailing unused from expected
            int id = numIds - 1;
            while (!expectedUsed.get(id)) {
                expectedUnused.clear(id);
                id--;
            }

            // when
            x1Store.checkpoint(DatabaseFlushEvent.NULL, EMPTY_ASYNC_BLOCK_ACCESSOR, NULL_CONTEXT);
            life.remove(x1Store);
            fileSystem.deleteFile(directory.file(STORE_FILE_NAME + ID_FILE_SUFFIX));
            startStore();

            // then
            assertThat(rebuildMonitor.rebuildRequired).isTrue();
            // at least the skipped ones should be on the freelist
            assertThat(bitsInCommon(rebuildMonitor.foundFreeIds, expectedUnused))
                    .isGreaterThanOrEqualTo(expectedUnused.cardinality());
            // none of the used should be on the freelist
            assertThat(bitsInCommon(rebuildMonitor.foundFreeIds, expectedUsed)).isEqualTo(0);
        }

        @Test
        void shouldFindCorrectHighIdWhenLastFewRecordOnPageIsInUse() throws IOException {
            // given
            long lastRecordOnPage;
            int numFreeRecords = x1Store.recordUnitsPerPage - 3;
            try (PageCursor cursor = x1Store.openWriteCursor(NULL_CONTEXT)) {
                // A bunch of unused records
                for (int i = 0; i < numFreeRecords; i++) {
                    x1Store.idGenerator().nextId(NULL_CONTEXT);
                }

                // And some used
                var data = x1Store.node.newRecord().data().array();
                random.nextBytes(data);
                x1Store.node.write(
                        x1Store.idGenerator().nextId(NULL_CONTEXT), version, NULL, data, cursor, DIRECT, NULL_CONTEXT);
                x1Store.node.write(
                        x1Store.idGenerator().nextId(NULL_CONTEXT), version, NULL, data, cursor, DIRECT, NULL_CONTEXT);
                lastRecordOnPage = x1Store.idGenerator().nextId(NULL_CONTEXT);
                x1Store.node.write(lastRecordOnPage, version, NULL, data, cursor, DIRECT, NULL_CONTEXT);
            }

            assertThat(lastRecordOnPage).isEqualTo(x1Store.recordUnitsPerPage - 1);
            MutableInt foundFreeIds = new MutableInt();
            FreeIds freeIds = x1Store.freeIdsForRebuild(NULL_CONTEXT, ProgressMonitorFactory.NONE);
            long claimedHighestUsedId = freeIds.accept((id, numberOfIds) -> foundFreeIds.increment());
            assertThat(foundFreeIds.intValue()).isEqualTo(numFreeRecords);
            assertThat(claimedHighestUsedId).isEqualTo(lastRecordOnPage);
        }

        @Test
        void shouldNotReportTrailingUnusedRecordsOnLastPageAsUnused() throws IOException {
            // given
            long lastUsedRecord;
            int numFreeRecords = 6;
            try (PageCursor cursor = x1Store.openWriteCursor(NULL_CONTEXT)) {
                // A bunch of unused records
                for (int i = 0; i < numFreeRecords / 2; i++) {
                    x1Store.idGenerator().nextId(NULL_CONTEXT);
                }

                var data = x1Store.node.newRecord().data().array();
                random.nextBytes(data);
                // A used one
                x1Store.node.write(
                        x1Store.idGenerator().nextId(NULL_CONTEXT), version, NULL, data, cursor, DIRECT, NULL_CONTEXT);
                // And some more unused records
                for (int i = 0; i < numFreeRecords / 2; i++) {
                    x1Store.idGenerator().nextId(NULL_CONTEXT);
                }

                lastUsedRecord = x1Store.idGenerator().nextId(NULL_CONTEXT);
                x1Store.node.write(lastUsedRecord, version, NULL, data, cursor, DIRECT, NULL_CONTEXT);
            }

            MutableInt foundFreeIds = new MutableInt();
            FreeIds freeIds = x1Store.freeIdsForRebuild(NULL_CONTEXT, ProgressMonitorFactory.NONE);
            long claimedHighestUsedId = freeIds.accept((id, numberOfIds) -> foundFreeIds.increment());
            assertThat(foundFreeIds.intValue()).isEqualTo(numFreeRecords);
            assertThat(claimedHighestUsedId).isEqualTo(lastUsedRecord);
        }

        private int recordsPerPage() {
            return BareBoneSingleFileStore.recordsPerPageFrom(
                    pageCache.pagePayloadSize(openOptions), NODE_RECORD_SIZE + RELS_RECORD_SIZE);
        }
    }

    @Nested
    class Default extends SharedStoreTestBase {}

    @Nested
    class DefaultMultiVersioned extends SharedStoreTestBase {
        DefaultMultiVersioned() {
            super(PageCacheOpenOptions.MULTI_VERSIONED);
        }
    }
}
