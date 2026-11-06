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

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.AssertionsForInterfaceTypes.assertThat;
import static org.neo4j.internal.blockformat.importer.CsvPropertyColumnReaderTest.Base.EXTRACTORS;
import static org.neo4j.internal.blockformat.importer.CsvPropertyColumnReaderTest.Base.stringPropertyEntry;

import java.io.IOException;
import java.nio.charset.Charset;
import java.nio.file.Path;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.neo4j.batchimport.api.input.FileGroup;
import org.neo4j.batchimport.api.input.Group;
import org.neo4j.batchimport.api.input.IdType;
import org.neo4j.common.EntityType;
import org.neo4j.csv.reader.Configuration;
import org.neo4j.internal.batchimport.input.csv.Header;
import org.neo4j.internal.batchimport.input.csv.Header.Entry;
import org.neo4j.internal.batchimport.input.csv.Type;
import org.neo4j.io.fs.FileSystemAbstraction;

public class CsvRelationshipIntegerIdColumnReaderTest extends CsvRelationshipColumnReaderTest {

    @Override
    protected CsvRelationshipPropertyColumnReader getColumnReader(
            FileSystemAbstraction fs,
            Charset encoding,
            Map<Path, Header> headersByPath,
            Configuration csvConfig,
            CollectingBadCollector collector,
            FileGroup fileGroup) {
        return CsvRelationshipPropertyColumnReader.create(
                fs,
                false,
                encoding,
                headersByPath,
                csvConfig,
                IdType.INTEGER,
                collector,
                fileGroupsByDefaultType(null, fileGroup));
    }

    @Override
    protected Header.Entry[] getRelationshipHeaderEntries() {
        return new Header.Entry[] {
            longStartIdEntry(), typeEntry(),
            longEndIdEntry(), stringPropertyEntry("since")
        };
    }

    @Override
    protected IdColType getIdColType() {
        return new IntegerIdColType();
    }

    protected Header.Entry longStartIdEntry() {
        return new Header.Entry(null, Type.START_ID, new Group(0, null), EXTRACTORS.long_());
    }

    protected Header.Entry longEndIdEntry() {
        return new Header.Entry(null, Type.END_ID, new Group(0, null), EXTRACTORS.long_());
    }

    @Test
    void shouldRejectCompositeIntegerStartId() throws IOException {
        Entry[] entries = {longStartIdEntry(), longStartIdEntry(), typeEntry(), longEndIdEntry()};
        Path csv = writeCsv(entries, """
                1,2,vibes_with,3
                """);

        assertThatThrownBy(() -> runReader(csv, entries, new CollectingBadCollector()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Composite integer ids are not supported");
    }

    @Test
    void shouldRejectNonNumericStartId() throws IOException {
        Entry[] entries = getRelationshipHeaderEntries();
        var collector = new CollectingBadCollector();
        Path csv = writeCsv(entries, """
                1,vibes_with,2,yesterday
                notALong,vibes_with,3,today
                3,vibes_with,4,tomorrow
                """);

        var visitor = runReader(csv, entries, collector);

        assertThat(visitor.startIds).containsExactly(1L, 3L);
        assertThat(visitor.endIds).containsExactly(2L, 4L);
        assertThat(collector.invalidIds)
                .containsExactly(new CollectingBadCollector.InvalidId(3, "notALong", EntityType.RELATIONSHIP));
        assertThat(visitor.abortedRowCount).isEqualTo(1);
        assertThat(visitor.rowProps)
                .satisfiesExactly(
                        row -> assertRowHasKeyValues(row, prop("since", "yesterday")),
                        row -> assertRowHasKeyValues(row, prop("since", "tomorrow")));
    }

    @Test
    void shouldRejectNonNumericEndId() throws IOException {
        Entry[] entries = getRelationshipHeaderEntries();
        var collector = new CollectingBadCollector();
        Path csv = writeCsv(entries, """
                1,vibes_with,2,yesterday
                3,vibes_with,notALong,today
                5,vibes_with,6,tomorrow
                """);

        var visitor = runReader(csv, entries, collector);

        assertThat(collector.invalidIds)
                .containsExactly(new CollectingBadCollector.InvalidId(3, "notALong", EntityType.RELATIONSHIP));
        assertThat(visitor.abortedRowCount).isEqualTo(1);
        // The valid start id of the aborted row was offered before the end id failed to parse.
        assertThat(visitor.startIds).containsExactly(1L, 5L);
        assertThat(visitor.endIds).containsExactly(2L, 6L);
        assertThat(visitor.rowProps)
                .satisfiesExactly(
                        row -> assertRowHasKeyValues(row, prop("since", "yesterday")),
                        row -> assertRowHasKeyValues(row, prop("since", "tomorrow")));
    }

    @Test
    void shouldRejectOverflowingId() throws IOException {
        Entry[] entries = getRelationshipHeaderEntries();
        var collector = new CollectingBadCollector();
        Path csv = writeCsv(entries, """
                1,vibes_with,2,yesterday
                9223372036854775808,vibes_with,3,today
                5,vibes_with,6,tomorrow
                """);

        var visitor = runReader(csv, entries, collector);

        assertThat(collector.invalidIds)
                .containsExactly(
                        new CollectingBadCollector.InvalidId(3, "9223372036854775808", EntityType.RELATIONSHIP));
        assertThat(visitor.abortedRowCount).isEqualTo(1);
        assertThat(visitor.startIds).containsExactly(1L, 5L);
        assertThat(visitor.endIds).containsExactly(2L, 6L);
        assertThat(visitor.rowProps)
                .satisfiesExactly(
                        row -> assertRowHasKeyValues(row, prop("since", "yesterday")),
                        row -> assertRowHasKeyValues(row, prop("since", "tomorrow")));
    }

    @Test
    void shouldHandleLongBoundaries() throws IOException {
        Entry[] entries = getRelationshipHeaderEntries();
        var collector = new CollectingBadCollector();
        Path csv = writeCsv(entries, """
                %d,vibes_with,%d,yesterday
                -1,vibes_with,0,today
                %d,vibes_with,%d,tomorrow
                """.formatted(Long.MIN_VALUE, Long.MAX_VALUE, Long.MAX_VALUE, Long.MIN_VALUE));

        var visitor = runReader(csv, entries, collector);

        assertThat(visitor.startIds).containsExactly(Long.MIN_VALUE, -1L, Long.MAX_VALUE);
        assertThat(visitor.endIds).containsExactly(Long.MAX_VALUE, 0L, Long.MIN_VALUE);
        assertThat(collector.invalidIds).isEmpty();
        assertThat(visitor.abortedRowCount).isEqualTo(0);
        assertThat(visitor.rowProps).hasSize(3);
    }
}
