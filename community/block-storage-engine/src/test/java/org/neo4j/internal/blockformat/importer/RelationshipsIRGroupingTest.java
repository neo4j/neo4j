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
import static org.assertj.core.api.Assertions.fail;
import static org.neo4j.internal.blockformat.importer.RelationshipsIRGrouping.adaptiveGrouping;
import static org.neo4j.internal.blockformat.importer.RelationshipsIRGrouping.arrayBackedGrouping;
import static org.neo4j.internal.blockformat.importer.RelationshipsIRGrouping.pageCacheBackedGrouping;
import static org.neo4j.memory.EmptyMemoryTracker.INSTANCE;

import java.io.IOException;
import java.nio.file.StandardOpenOption;
import java.util.Set;
import org.apache.commons.lang3.mutable.MutableBoolean;
import org.eclipse.collections.api.factory.Sets;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.neo4j.internal.blockformat.importer.RelationshipsIRGrouping.AdaptiveLifecycle;
import org.neo4j.io.fs.StoreChannel;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.io.pagecache.PageCacheOpenOptions;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.io.pagecache.impl.muninn.StoreFile;
import org.neo4j.test.RandomSupport;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.pagecache.PageCacheExtension;
import org.neo4j.test.utils.TestDirectory;

@PageCacheExtension
class RelationshipsIRGroupingTest {

    private static final int MAX_RECORDS = 4096;

    @Inject
    private TestDirectory directory;

    @Inject
    private PageCache pageCache;

    @Inject
    private RandomSupport random;

    @Test
    void arrayBacked() throws IOException {
        try (var irGrouping = arrayBackedGrouping(MAX_RECORDS, INSTANCE)) {
            setAndGetRecords(irGrouping);
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 8, 64, 512, 1024, 1024 * 1024, 1024 * 1024 * 4})
    void adaptive(int relationshipsPerRange) throws IOException {
        int memoryRequirementsPerRange =
                (int) RelationshipsIRGroupedByNode.relationshipMemoryRequirementsPerRange(relationshipsPerRange);

        var writingComplete = new MutableBoolean();
        var readingComplete = new MutableBoolean();
        try (var irGrouping = adaptiveGrouping(
                new AdaptiveLifecycle() {
                    @Override
                    public StoreChannel createChannel() throws IOException {
                        return directory
                                .getFileSystem()
                                .open(
                                        directory.file("dense"),
                                        Set.of(
                                                StandardOpenOption.CREATE,
                                                StandardOpenOption.READ,
                                                StandardOpenOption.WRITE));
                    }

                    @Override
                    public void onWritingComplete() {
                        writingComplete.setTrue();
                        assertThat(readingComplete.booleanValue()).isFalse();
                    }

                    @Override
                    public void onReadingComplete() {
                        readingComplete.setTrue();
                        assertThat(writingComplete.booleanValue()).isTrue();
                    }
                },
                memoryRequirementsPerRange,
                INSTANCE)) {
            setAndGetRecords(irGrouping);

            assertThat(writingComplete.booleanValue()).isTrue();
            assertThat(readingComplete.booleanValue()).isTrue();
        }
    }

    @Test
    void adaptive() throws IOException {
        try (var irGrouping = adaptiveGrouping(
                new AdaptiveLifecycle() {
                    @Override
                    public StoreChannel createChannel() {
                        fail("Should not call: createChannel");
                        return null;
                    }

                    @Override
                    public void onWritingComplete() {
                        fail("Should not call: onWritingComplete");
                    }

                    @Override
                    public void onReadingComplete() {
                        fail("Should not call: onReadingComplete");
                    }
                },
                0,
                INSTANCE)) {
            assertThatThrownBy(() -> irGrouping.reader().get(0)).isInstanceOf(IllegalStateException.class);
        }
    }

    @Test
    void pageCacheBacked() throws IOException {
        try (var irGrouping = pageCacheBackedGrouping(
                () -> pageCache.map(new StoreFile(directory.createFile("dense")), "DenseIR"),
                CursorContext.NULL_CONTEXT)) {
            setAndGetRecords(irGrouping);
        }
    }

    @Test
    void pageCacheBackedWithNonDefaultFilePageSize() throws IOException {
        int filePageSize = 4096;
        try (var irGrouping = pageCacheBackedGrouping(
                () -> pageCache.map(new StoreFile(directory.createFile("dense-4k")), filePageSize, "DenseIR"),
                CursorContext.NULL_CONTEXT)) {
            setAndGetRecords(irGrouping);
        }
    }

    @Test
    void pageCacheBackedWithReservedPageBytes() throws IOException {
        try (var irGrouping = pageCacheBackedGrouping(
                () -> pageCache.map(
                        new StoreFile(directory.createFile("dense-reserved")),
                        "DenseIR",
                        Sets.immutable.of(PageCacheOpenOptions.MULTI_VERSIONED)),
                CursorContext.NULL_CONTEXT)) {
            setAndGetRecords(irGrouping);
        }
    }

    private void setAndGetRecords(RelationshipsIRGrouping irGrouping) throws IOException {
        int recordCount = random.nextInt(512, MAX_RECORDS * 2);
        var records = new IrRecord[recordCount];
        for (int i = 0; i < recordCount; i++) {
            records[i] = new IrRecord(
                    random.nextBoolean() ? -1 : random.nextLong(recordCount),
                    i,
                    random.nextLong(recordCount),
                    random.nextLong(recordCount),
                    random.nextLong(),
                    random.nextLong());
        }

        try (var writer = irGrouping.writer()) {
            long expectedPosition = 0;
            for (int i = 0; i < recordCount; i++) {
                var irRecord = records[i];
                long pos = writer.set(
                        irRecord.previousIrPosition,
                        irRecord.idInIr,
                        irRecord.startNodeId,
                        irRecord.endNodeId,
                        irRecord.typeAndPropertiesSize,
                        irRecord.propertiesPtr);
                assertThat(pos)
                        .as("Should have added the record %d at %d for ", i, expectedPosition)
                        .isEqualTo(expectedPosition++);
            }
        }

        try (var reader = irGrouping.reader()) {
            for (int i = 0; i < recordCount; i++) {
                var values = reader.get(i);
                var actualRecord = new IrRecord(values[0], values[1], values[2], values[3], values[4], values[5]);
                assertThat(actualRecord)
                        .as("should have the correct record at slot %d", i)
                        .isEqualTo(records[i]);
            }
        }
    }

    private record IrRecord(
            long previousIrPosition,
            long idInIr,
            long startNodeId,
            long endNodeId,
            long typeAndPropertiesSize,
            long propertiesPtr) {}
}
