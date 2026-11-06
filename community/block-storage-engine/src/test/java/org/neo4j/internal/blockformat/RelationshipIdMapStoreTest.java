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

import java.io.IOException;
import java.nio.file.OpenOption;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.neo4j.internal.id.DefaultIdGeneratorFactory;
import org.neo4j.io.pagecache.PageCacheOpenOptions;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.io.pagecache.context.CursorContextFactory;
import org.neo4j.io.pagecache.impl.muninn.StoreFile;
import org.neo4j.io.pagecache.tracing.PageCacheTracer;
import org.neo4j.storageengine.util.IdUpdateListener;
import org.neo4j.test.Race;

class RelationshipIdMapStoreTest {
    abstract static class RelationshipIdMapStoreTestBase extends BareBoneSingleFileStoreTestBase {
        private RelationshipIdMapStore store;
        private BlockCachedStoreCursors storeCursors;
        private RelationshipIdMapRecord recordWritten = new RelationshipIdMapRecord();
        private RelationshipIdMapRecord recordRead = new RelationshipIdMapRecord();

        RelationshipIdMapStoreTestBase(OpenOption... openOptions) {
            super(openOptions);
        }

        @BeforeEach
        void beforeEach() throws IOException {
            var idGeneratorFactory = new DefaultIdGeneratorFactory(
                    fileSystem, immediate(), false, PageCacheTracer.NULL, "my db", true, true, null);
            store = new RelationshipIdMapStore(
                    "relidstore",
                    new StoreFile(directory.file("relidstore")),
                    pageCache,
                    idGeneratorFactory,
                    BlockStoreIdType.MAPPED_RELATIONSHIP,
                    false,
                    CursorContextFactory.NULL_CONTEXT_FACTORY,
                    config,
                    BareBoneSingleFileStore.NO_MONITOR,
                    Stores.openOptions(config, pageCache));
            life.add(store);
            storeCursors = new BlockCachedStoreCursors(t -> store, CursorContext.NULL_CONTEXT);
            recordWritten = new RelationshipIdMapRecord();
            recordRead = new RelationshipIdMapRecord();
        }

        @Test
        void shouldWriteAndReadSingleRecord() throws IOException {
            // Write it
            var id = allocate();
            recordWritten.init(id, true, 1, 2, 3);
            write(recordWritten);
            // Read it into a fresh record
            store.read(storeCursors, recordRead, id);
            assertThat(recordWritten).isEqualTo(recordRead);
        }

        @Test
        void shouldWriteAndReadRandomRecords() throws IOException {
            final int N = random.nextInt(1_000);
            final Map<Long, RelationshipIdMapRecord> recordMap = HashMap.newHashMap(N);
            for (int i = 0; i < N; i++) {
                // It is ok if id happens to occure more than once.
                // Note that this bypasses id allocation so we need to use ignore here
                // Reason for bypassing here is to write more randomly accross the id space
                var id = random.nextLong(100_000);
                var record = new RelationshipIdMapRecord();
                randomizeRecord(id, record);
                write(record);
                recordMap.put(id, record);
            }
            // Verify that all written can be read
            for (var id : recordMap.keySet()) {
                var record = recordMap.get(id);
                store.read(storeCursors, recordRead, id);
                assertThat(record).isEqualTo(recordRead);
            }
        }

        @Test
        void shouldDeleteSingleRecord() throws IOException {
            // Write a record
            var id = allocate();
            randomizeRecord(id, recordWritten);
            write(recordWritten);
            // Delete it
            try (var cursor = store.openWriteCursor(CursorContext.NULL_CONTEXT)) {
                // Need to ignore id update here otherwise the tree gets sad
                store.delete(cursor, id, IdUpdateListener.IGNORE, CursorContext.NULL_CONTEXT);
            }
            // Reading using normal read should have inUse set to false, init to inUse = true
            recordRead.init(id, true, 1, 2, 3);
            store.read(storeCursors, recordRead, id);
            assertThat(recordRead.inUse()).isFalse();
        }

        @Test
        void shouldFindFreeIdsInPage() throws IOException {
            // There should be this number of records on one page
            final int N = 100;
            final Map<Long, RelationshipIdMapRecord> recordMap = new HashMap<>();
            for (var i = 0; i < N; i++) {
                // Make even ones free and odd ones used
                if ((i % 2) == 0) {
                    // This indicates unused
                    recordMap.put(allocate(), null);
                } else {
                    var record = new RelationshipIdMapRecord();
                    var id = allocate();
                    record.init(id, true, i, i, i);
                    write(record);
                    recordMap.put(id, record);
                }
            }
            var cursor = storeCursors.readCursor(BlockCursorTypes.RELATIONSHIP_ID_CURSOR);
            // Assumes ids are allocated from first page
            cursor.next(0);
            // Retrieve free ids from this page
            var freeIds = new long[store.recordUnitsPerPage];
            var numFound = store.freeIdsInPage(cursor, 0L, freeIds);
            // There might be more free than what we allocated, that is expected.
            assertThat(numFound).isGreaterThanOrEqualTo(N / 2);
            // But make sure that none of the ids we know we used are reported as free
            for (long id : freeIds) {
                assertThat(recordMap.get(id)).isNull();
            }
        }

        @Test
        void shouldWriteConcurrently() {
            // One hash map per racing thread
            final List<Map<Long, RelationshipIdMapRecord>> recordMaps =
                    List.of(new HashMap<>(), new HashMap<>(), new HashMap<>(), new HashMap<>());
            var race = new Race();
            race.addContestants(
                    recordMaps.size(),
                    i -> Race.throwing(() -> {
                        var record = new RelationshipIdMapRecord();
                        var id = allocate();
                        randomizeRecord(id, record);
                        recordMaps.get(i).put(id, record);
                    }));
            // Verify that each thread has intact records
            for (var m : recordMaps) {
                for (var id : m.keySet()) {
                    store.read(storeCursors, recordRead, id);
                    assertThat(m).containsEntry(id, recordRead);
                }
            }
        }

        private long allocate() {
            return store.allocate(CursorContext.NULL_CONTEXT);
        }

        private void write(RelationshipIdMapRecord r) throws IOException {
            try (var cursor = store.openWriteCursor(CursorContext.NULL_CONTEXT)) {
                store.write(cursor, r, IdUpdateListener.DIRECT, CursorContext.NULL_CONTEXT);
            }
        }

        private void randomizeRecord(long id, RelationshipIdMapRecord record) {
            // Always in use
            record.init(id, true, random.nextLong(1L << 48), random.nextLong(1L << 48), random.nextInt(1 << 30));
        }
    }

    @Nested
    class Default extends RelationshipIdMapStoreTestBase {}

    @Nested
    class DefaultMultiVersioned extends RelationshipIdMapStoreTestBase {
        DefaultMultiVersioned() {
            super(PageCacheOpenOptions.MULTI_VERSIONED);
        }
    }
}
