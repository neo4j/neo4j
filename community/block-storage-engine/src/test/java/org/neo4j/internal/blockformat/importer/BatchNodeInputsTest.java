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
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.util.concurrent.atomic.AtomicInteger;
import org.eclipse.collections.api.factory.Sets;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.neo4j.batchimport.api.PropertyValueLookup;
import org.neo4j.internal.batchimport.input.InputException;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.memory.EmptyMemoryTracker;
import org.neo4j.test.Race;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.pagecache.PageCacheExtension;
import org.neo4j.test.utils.TestDirectory;

@PageCacheExtension
class BatchNodeInputsTest {
    @Inject
    PageCache pc;

    @Inject
    TestDirectory dir;

    private BatchNodeInputs batchNodeInputs;

    @BeforeEach
    void setUp() throws IOException {
        batchNodeInputs = new BatchNodeInputs(pc, dir.homePath(), Sets.immutable.empty());
    }

    @AfterEach
    void tearDown() throws IOException {
        batchNodeInputs.close();
    }

    @Test
    void shouldReadAndWriteStringsUpToAPage() throws IOException {
        String longString1 = "a".repeat(PageCache.PAGE_SIZE - 3);
        String longString2 = "b".repeat(PageCache.PAGE_SIZE - 3);
        try (BatchNodeInputs.Writer writer = batchNodeInputs.newWriter()) {
            writer.write(longString1, 1);
            writer.write(longString2, 2);
        }
        try (PropertyValueLookup.Lookup lookup = batchNodeInputs.newLookup(true)) {
            assertThat(lookup.lookupProperty(1, EmptyMemoryTracker.INSTANCE)).isEqualTo(longString1);
            assertThat(lookup.lookupProperty(2, EmptyMemoryTracker.INSTANCE)).isEqualTo(longString2);
        }
    }

    @Test
    void shouldThrowWhenWritingStringsOverAPage() throws IOException {
        String longString = "a".repeat(PageCache.PAGE_SIZE + 2);
        try (BatchNodeInputs.Writer writer = batchNodeInputs.newWriter()) {
            assertThatThrownBy(() -> writer.write(longString, 1))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("too long");
        }
    }

    @Test
    void shouldReadAndWriteStringsUpToAPageInParallel() throws Throwable {
        AtomicInteger idGenerator = new AtomicInteger();
        Race race = new Race().withEndCondition(() -> idGenerator.get() > 1000);
        race.addContestants(10, Race.throwing(() -> {
            try (BatchNodeInputs.Writer writer = batchNodeInputs.newWriter()) {
                for (int i = 0; i < 10; i++) {
                    int id = idGenerator.getAndIncrement();
                    writer.write(longIdString(id), id);
                }
            }
        }));

        race.go();

        try (PropertyValueLookup.Lookup lookup = batchNodeInputs.newLookup(true)) {
            for (int id = 0; id < idGenerator.get(); id++) {
                assertThat(lookup.lookupProperty(id, EmptyMemoryTracker.INSTANCE))
                        .isEqualTo(longIdString(id));
            }
        }
    }

    @Test
    void shouldWriteLargeString() throws IOException {
        // given
        var smallInputId = "smallish value";
        var largeInputId = "x".repeat(PageCache.PAGE_SIZE / 2);
        long smallNodeId = 122;
        long largeNodeId = 123;

        // when
        try (var writer = batchNodeInputs.newWriter()) {
            writer.write(smallInputId, smallNodeId);
            writer.write(largeInputId, largeNodeId);
        }

        // then
        try (var lookup = batchNodeInputs.newLookup(true)) {
            assertThat(lookup.lookupProperty(smallNodeId, EmptyMemoryTracker.INSTANCE))
                    .isEqualTo(smallInputId);
            assertThat(lookup.lookupProperty(largeNodeId, EmptyMemoryTracker.INSTANCE))
                    .isEqualTo(largeInputId);
        }
    }

    @Test
    void shouldThrowClearExceptionWhenWritingNegativeInputId() throws IOException {
        try (var writer = batchNodeInputs.newWriter()) {
            assertThatThrownBy(() -> writer.write(-1014, 1))
                    .isInstanceOf(InputException.class)
                    .hasMessage("Invalid input id: -1014. Input ids must be 0 <= id <= 9223372036854775807");
        }
    }

    @Test
    void shouldReadAndWriteLongInputIdBoundaries() throws IOException {
        try (var writer = batchNodeInputs.newWriter()) {
            writer.write(0, 0);
            writer.write(Long.MAX_VALUE, 1);
        }

        try (var lookup = batchNodeInputs.newLookup(true)) {
            assertThat(lookup.lookupProperty(0, EmptyMemoryTracker.INSTANCE)).isEqualTo(0L);
            assertThat(lookup.lookupProperty(1, EmptyMemoryTracker.INSTANCE)).isEqualTo(Long.MAX_VALUE);
        }
    }

    private static String longIdString(int id) {
        return Integer.toString(id).repeat(PageCache.PAGE_SIZE - 3).substring(0, PageCache.PAGE_SIZE - 3);
    }
}
