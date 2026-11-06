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
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.neo4j.batchimport.api.input.FileGroup;
import org.neo4j.batchimport.api.input.Group;
import org.neo4j.batchimport.api.input.IdType;
import org.neo4j.common.EntityType;
import org.neo4j.csv.reader.Configuration;
import org.neo4j.csv.reader.Extractor;
import org.neo4j.internal.batchimport.input.csv.Header;
import org.neo4j.internal.batchimport.input.csv.Header.Entry;
import org.neo4j.internal.batchimport.input.csv.Type;
import org.neo4j.io.fs.FileSystemAbstraction;

public abstract class CsvRelationshipColumnReaderTest extends AbstractCsvReaderTestBase {

    @Test
    void shouldIncludeAllColumnsInRowMap() throws IOException {
        Object[] expectedIds = getIdColType().ids().limit(2).toArray();

        Header.Entry[] relationshipHeaderEntries = getRelationshipHeaderEntries();

        Path csvRels = writeCsv(relationshipHeaderEntries, """
                %s,vibes_with,%s,yesterday
                """.formatted(expectedIds[0], expectedIds[1]));

        var visitor = runReader(csvRels, relationshipHeaderEntries, new CollectingBadCollector());

        assertThat(visitor.startIds).containsExactly(expectedIds[0]);
        assertThat(visitor.endIds).containsExactly(expectedIds[1]);
        assertThat(visitor.rowProps).satisfiesExactly(row -> assertRowHasKeyValues(row, prop("since", "yesterday")));
    }

    @Test
    void shouldVisitGroupsDeclaredInHeaderEntries() throws IOException {
        Object[] ids = getIdColType().ids().limit(2).toArray();
        Group startGroup = groupFromNumber(1);
        Group endGroup = groupFromNumber(2);
        Entry[] entries = {
            new Entry(null, Type.START_ID, startGroup, idEntryExtractor()),
            typeEntry(),
            new Entry(null, Type.END_ID, endGroup, idEntryExtractor()),
            stringPropertyEntry("since")
        };
        Path csv = writeCsv(entries, """
                %s,vibes_with,%s,yesterday
                """.formatted(ids[0], ids[1]));

        var visitor = runReader(csv, entries, new CollectingBadCollector());

        assertThat(visitor.startIdGroups).containsExactly(startGroup);
        assertThat(visitor.endIdGroups).containsExactly(endGroup);
    }

    @Test
    void shouldNotVisitEmptyPropertyColumn() throws IOException {
        Object[] ids = getIdColType().ids().limit(2).toArray();
        Entry[] entries = getRelationshipHeaderEntries();
        Path csv = writeCsv(entries, """
                %s,vibes_with,%s,
                """.formatted(ids[0], ids[1]));

        var visitor = runReader(csv, entries, new CollectingBadCollector());

        assertThat(visitor.rowProps).satisfiesExactly(row -> assertThat(row).isEmpty());
    }

    @Test
    void shouldRejectRowWithEmptyStartId() throws IOException {
        Object[] ids = getIdColType().ids().limit(1).toArray();
        Entry[] entries = getRelationshipHeaderEntries();
        var collector = new CollectingBadCollector();
        Path csv = writeCsv(entries, """
                ,vibes_with,%s,yesterday
                """.formatted(ids[0]));

        var visitor = runReader(csv, entries, collector);

        assertThat(collector.invalidIds)
                .containsExactly(new CollectingBadCollector.InvalidId(2, "", EntityType.RELATIONSHIP));
        assertThat(visitor.abortedRowCount).isEqualTo(1);
        assertThat(visitor.startIds).isEmpty();
        assertThat(visitor.endIds).isEmpty();
        assertThat(visitor.rowProps).isEmpty();
    }

    @Test
    void shouldRejectRowWithEmptyEndId() throws IOException {
        Object[] ids = getIdColType().ids().limit(1).toArray();
        Entry[] entries = getRelationshipHeaderEntries();
        var collector = new CollectingBadCollector();
        Path csv = writeCsv(entries, """
                %s,vibes_with,,yesterday
                """.formatted(ids[0]));

        var visitor = runReader(csv, entries, collector);

        assertThat(collector.invalidIds)
                .containsExactly(new CollectingBadCollector.InvalidId(2, "", EntityType.RELATIONSHIP));
        assertThat(visitor.abortedRowCount).isEqualTo(1);
        // The valid start id was visited before the empty end id aborted the row; abortRow discards the partial row.
        assertThat(visitor.startIds).isEmpty();
        assertThat(visitor.endIds).isEmpty();
        assertThat(visitor.rowProps).isEmpty();
    }

    @Test
    void shouldVisitTypeForEachRow() throws IOException {
        Object[] ids = getIdColType().ids().limit(6).toArray();
        Entry[] entries = getRelationshipHeaderEntries();
        Path csv = writeCsv(entries, """
                        %s,vibes_with,%s,yesterday
                        %s,spots,%s,today
                        %s,fights,%s,now
                        """.formatted(ids[0], ids[1], ids[2], ids[3], ids[4], ids[5]));

        var visitor = runReader(csv, entries, new CollectingBadCollector());

        assertThat(visitor.types).containsExactly("vibes_with", "spots", "fights");
        assertThat(visitor.rowProps).hasSize(3);
        assertThat(visitor.rowProps)
                .satisfiesExactly(
                        row -> assertRowHasKeyValues(row, prop("since", "yesterday")),
                        row -> assertRowHasKeyValues(row, prop("since", "today")),
                        row -> assertRowHasKeyValues(row, prop("since", "now")));
    }

    @Test
    void shouldProcessRowMissingTrailingNonIdColumns() throws IOException {
        Object[] ids = getIdColType().ids().limit(2).toArray();
        Entry[] entries = getRelationshipHeaderEntries();
        Path csv = writeCsv(entries, """
                %s,vibes_with,%s
                """.formatted(ids[0], ids[1]));

        var visitor = runReader(csv, entries, new CollectingBadCollector());

        assertThat(visitor.startIds).containsExactly(ids[0]);
        assertThat(visitor.endIds).containsExactly(ids[1]);
        assertThat(visitor.types).containsExactly("vibes_with");
        assertThat(visitor.rowProps).satisfiesExactly(row -> assertThat(row).isEmpty());
        assertThat(visitor.abortedRowCount).isZero();
    }

    @Test
    void shouldAbortAndCollectRowWithMissingEndId() throws IOException {
        Object[] ids = getIdColType().ids().limit(4).toArray();
        Entry[] entries = getRelationshipHeaderEntries();
        var collector = new CollectingBadCollector();
        Path csv = writeCsv(entries, """
                %s,vibes_with
                %s,vibes_with,%s,yesterday
                """.formatted(ids[0], ids[1], ids[2]));

        var visitor = runReader(csv, entries, collector);

        // The row ends before its END_ID, so the relationship has no end id. The legacy parser reports the row as a
        // bad relationship rather than skipping it, so the reader rejects it and collects the missing id.
        assertThat(collector.invalidIds)
                .containsExactly(new CollectingBadCollector.InvalidId(2, "", EntityType.RELATIONSHIP));
        assertThat(visitor.abortedRowCount).isEqualTo(1);
        assertThat(visitor.startIds).containsExactly(ids[1]);
        assertThat(visitor.endIds).containsExactly(ids[2]);
        assertThat(visitor.rowProps).satisfiesExactly(row -> assertRowHasKeyValues(row, prop("since", "yesterday")));
    }

    @Test
    void shouldAbortAndCollectRowWithMissingStartId() throws IOException {
        Object[] ids = getIdColType().ids().limit(2).toArray();
        Entry[] entries = {stringPropertyEntry("since"), startIdEntry(), endIdEntry(), typeEntry()};
        var collector = new CollectingBadCollector();
        Path csv = writeCsv(entries, """
                p1
                p2,%s,%s,vibes_with
                """.formatted(ids[0], ids[1]));

        var visitor = runReader(csv, entries, collector);

        // The row ends before every id column, so the relationship has no start id. The legacy parser reports the
        // row as a bad relationship rather than skipping it, so the reader rejects it and collects the missing id.
        assertThat(collector.invalidIds)
                .containsExactly(new CollectingBadCollector.InvalidId(2, "", EntityType.RELATIONSHIP));
        assertThat(visitor.abortedRowCount).isEqualTo(1);
        assertThat(visitor.startIds).containsExactly(ids[0]);
        assertThat(visitor.endIds).containsExactly(ids[1]);
        assertThat(visitor.types).containsExactly("vibes_with");
        assertThat(visitor.rowProps).satisfiesExactly(row -> assertRowHasKeyValues(row, prop("since", "p2")));
    }

    @Test
    void shouldCollectExtraColumnsAndProcessRow() throws IOException {
        Object[] ids = getIdColType().ids().limit(2).toArray();
        Entry[] entries = getRelationshipHeaderEntries();
        var collector = new CollectingBadCollector();
        Path csv = writeCsv(entries, """
                %s,vibes_with,%s,yesterday,surprise,bonus
                """.formatted(ids[0], ids[1]));

        var visitor = runReader(csv, entries, collector);

        assertThat(collector.extraColumns)
                .containsExactly(
                        new CollectingBadCollector.ExtraColumn(2, "surprise"),
                        new CollectingBadCollector.ExtraColumn(2, "bonus"));
        assertThat(visitor.startIds).containsExactly(ids[0]);
        assertThat(visitor.endIds).containsExactly(ids[1]);
        assertThat(visitor.rowProps).satisfiesExactly(row -> assertRowHasKeyValues(row, prop("since", "yesterday")));
    }

    @Test
    void shouldSkipBlankLinesAndKeepLineNumbers() throws IOException {
        Object[] ids = getIdColType().ids().limit(1).toArray();
        Entry[] entries = getRelationshipHeaderEntries();
        var collector = new CollectingBadCollector();
        Path csv = writeCsv(entries, """
                %s,vibes_with,%s,yesterday

                ,vibes_with,%s,yesterday
                """.formatted(ids[0], ids[0], ids[0]));

        var visitor = runReader(csv, entries, collector);

        assertThat(collector.invalidIds)
                .containsExactly(new CollectingBadCollector.InvalidId(4, "", EntityType.RELATIONSHIP));
        assertThat(visitor.abortedRowCount).isEqualTo(1);
        assertThat(visitor.rowProps).satisfiesExactly(row -> assertRowHasKeyValues(row, prop("since", "yesterday")));
    }

    @Test
    void shouldAbortRowOnBadPropertyValueAfterVisitingIds() throws IOException {
        Object[] ids = getIdColType().ids().limit(2).toArray();
        Entry[] entries = {
            startIdEntry(),
            typeEntry(),
            endIdEntry(),
            stringPropertyEntry("since"),
            new Entry("num", Type.PROPERTY, new Group(0, null), EXTRACTORS.long_())
        };
        var collector = new CollectingBadCollector();
        Path csv = writeCsv(entries, """
                %s,vibes_with,%s,yesterday,abc
                """.formatted(ids[0], ids[1]));

        var visitor = runReader(csv, entries, collector);

        assertThat(collector.badProperties)
                .containsExactly(new CollectingBadCollector.BadProperty(2, "num", "abc", "Not an integer: \"abc\""));
        assertThat(visitor.abortedRowCount).isEqualTo(1);
    }

    @Test
    void shouldIsolateBadRowBetweenGoodRows() throws IOException {
        Object[] ids = getIdColType().ids().limit(4).toArray();
        Entry[] entries = getRelationshipHeaderEntries();
        var collector = new CollectingBadCollector();
        Path csv = writeCsv(entries, """
                %s,vibes_with,%s,yesterday
                ,vibes_with,%s,earlier
                %s,fights,%s,now
                """.formatted(ids[0], ids[1], ids[2], ids[0], ids[3]));

        var visitor = runReader(csv, entries, collector);

        assertThat(visitor.startIds).containsExactly(ids[0], ids[0]);
        assertThat(visitor.endIds).containsExactly(ids[1], ids[3]);
        assertThat(collector.invalidIds)
                .containsExactly(new CollectingBadCollector.InvalidId(3, "", EntityType.RELATIONSHIP));
        assertThat(visitor.abortedRowCount).isEqualTo(1);
        assertThat(visitor.rowProps).hasSize(2);
        assertThat(visitor.rowProps)
                .satisfiesExactly(
                        row -> assertRowHasKeyValues(row, prop("since", "yesterday")),
                        row -> assertRowHasKeyValues(row, prop("since", "now")));
    }

    @Test
    void shouldProcessAllFilesOfFileGroup() throws IOException {
        Object[] ids = getIdColType().ids().limit(3).toArray();
        Entry[] entries = getRelationshipHeaderEntries();
        var collector = new CollectingBadCollector();
        Path csv1 = writeCsv(entries, """
                %s,vibes_with,%s,yesterday
                """.formatted(ids[0], ids[1]));
        Path csv2 = writeCsvWithoutHeader("""
                %s,vibes_with,%s,today

                %s,vibes_with,,now
                """.formatted(ids[0], ids[1], ids[0]));

        var visitor = runReader(entries, collector, csv1, csv2);

        // The aborted row's start id is visited before its empty end id aborts the row.
        assertThat(visitor.startIds).containsExactly(ids[0], ids[0]);
        assertThat(visitor.endIds).containsExactly(ids[1], ids[1]);
        assertThat(visitor.rowProps)
                .satisfiesExactly(
                        row -> assertRowHasKeyValues(row, prop("since", "yesterday")),
                        row -> assertRowHasKeyValues(row, prop("since", "today")));
        assertThat(collector.invalidIds)
                .containsExactly(new CollectingBadCollector.InvalidId(3, "", EntityType.RELATIONSHIP));
        assertThat(visitor.abortedRowCount).isEqualTo(1);
    }

    @Test
    void shouldReportInvalidIdWithRelationshipEntityType() throws IOException {
        Object[] ids = getIdColType().ids().limit(1).toArray();
        Entry[] entries = getRelationshipHeaderEntries();
        var collector = new CollectingBadCollector();
        Path csv = writeCsv(entries, """
                ,vibes_with,%s,yesterday
                """.formatted(ids[0]));

        runReader(csv, entries, collector);

        assertThat(collector.invalidIds)
                .containsExactly(new CollectingBadCollector.InvalidId(2, "", EntityType.RELATIONSHIP));
    }

    @Test
    void shouldThrowOnConflictingDefaultTypesForSameFile() throws IOException {
        Entry[] entries = getRelationshipHeaderEntries();
        Path csv = writeCsv(entries, "");
        FileGroup.NumberedFile file = new FileGroup.NumberedFile(0, csv);
        Map<String, List<FileGroup>> byDefaultType = new HashMap<>();
        byDefaultType.put("TYPE_A", List.of(new FileGroup(file)));
        byDefaultType.put("TYPE_B", List.of(new FileGroup(file)));

        assertThatThrownBy(() -> newReader(entries, csv, byDefaultType))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Conflicting default relationship types for file " + csv);
    }

    @Test
    void shouldThrowOnConflictingDefaultTypeAndNoDefaultForSameFile() throws IOException {
        Entry[] entries = getRelationshipHeaderEntries();
        Path csv = writeCsv(entries, "");
        FileGroup.NumberedFile file = new FileGroup.NumberedFile(0, csv);
        Map<String, List<FileGroup>> byDefaultType = new HashMap<>();
        byDefaultType.put(null, List.of(new FileGroup(file)));
        byDefaultType.put("TYPE_A", List.of(new FileGroup(file)));

        assertThatThrownBy(() -> newReader(entries, csv, byDefaultType))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Conflicting default relationship types for file " + csv);
    }

    @Test
    void shouldNotThrowWhenSameDefaultTypeRegisteredTwiceForSameFile() throws IOException {
        Object[] ids = getIdColType().ids().limit(2).toArray();
        Entry[] entries = {startIdEntry(), endIdEntry(), stringPropertyEntry("since")};
        Path csv = writeCsv(entries, """
                %s,%s,yesterday
                """.formatted(ids[0], ids[1]));
        FileGroup.NumberedFile file = new FileGroup.NumberedFile(0, csv);
        Map<String, List<FileGroup>> byDefaultType = new HashMap<>();
        byDefaultType.put("TYPE_A", List.of(new FileGroup(file), new FileGroup(file)));

        RelationshipRowCollectingVisitor visitor = new RelationshipRowCollectingVisitor();
        newReader(entries, csv, byDefaultType).processFileGroup(new FileGroup(file), visitor);

        assertThat(visitor.types).containsExactly("TYPE_A");
        assertThat(visitor.startIds).containsExactly(ids[0]);
        assertThat(visitor.endIds).containsExactly(ids[1]);
    }

    @Test
    void shouldNotLeakTypeFromAbortedRowIntoDefaultTypeDecision() throws IOException {
        Object[] ids = getIdColType().ids().limit(2).toArray();
        Entry[] entries = {
            startIdEntry(),
            typeEntry(),
            endIdEntry(),
            new Entry("age", Type.PROPERTY, new Group(0, null), EXTRACTORS.int_())
        };
        Path csv = writeCsv(entries, """
                %s,LOVES,%s,notAnInt
                %s,,%s,30
                """.formatted(ids[0], ids[1], ids[0], ids[1]));
        FileGroup fileGroup = new FileGroup(new FileGroup.NumberedFile(0, csv));
        Map<String, List<FileGroup>> byDefaultType = fileGroupsByDefaultType("DEFAULT", fileGroup);

        RelationshipRowCollectingVisitor visitor = new RelationshipRowCollectingVisitor();
        newReader(entries, csv, byDefaultType).processFileGroup(fileGroup, visitor);

        assertThat(visitor.types).containsExactly("DEFAULT");
        assertThat(visitor.startIds).containsExactly(ids[0]);
        assertThat(visitor.endIds).containsExactly(ids[1]);
        assertThat(visitor.abortedRowCount).isEqualTo(1);
    }

    private CsvRelationshipPropertyColumnReader newReader(
            Entry[] entries, Path csv, Map<String, List<FileGroup>> relationshipFileGroupsByDefaultType) {
        Map<Path, Header> headersByPath = new HashMap<>();
        headersByPath.put(csv, new Header(entries));
        return CsvRelationshipPropertyColumnReader.create(
                directory.getFileSystem(),
                getIdColType().idType() == IdType.STRING,
                Charset.defaultCharset(),
                headersByPath,
                Configuration.COMMAS,
                getIdColType().idType(),
                new CollectingBadCollector(),
                relationshipFileGroupsByDefaultType);
    }

    protected abstract Entry[] getRelationshipHeaderEntries();

    protected Entry typeEntry() {
        return new Entry(null, Type.TYPE, new Group(0, null), EXTRACTORS.string());
    }

    protected Entry startIdEntry() {
        return new Entry(null, Type.START_ID, new Group(0, null), idEntryExtractor());
    }

    protected Entry endIdEntry() {
        return new Entry(null, Type.END_ID, new Group(0, null), idEntryExtractor());
    }

    private Extractor<?> idEntryExtractor() {
        return switch (getIdColType().idType()) {
            case STRING -> EXTRACTORS.string();
            case INTEGER -> EXTRACTORS.long_();
            case ACTUAL -> throw new IllegalArgumentException("Not supported");
        };
    }

    protected RelationshipRowCollectingVisitor runReader(Path csv, Entry[] entries, CollectingBadCollector collector)
            throws IOException {
        return runReader(entries, collector, Configuration.COMMAS, csv);
    }

    protected RelationshipRowCollectingVisitor runReader(
            Path csv, Entry[] entries, CollectingBadCollector collector, Configuration baseCsvConfig)
            throws IOException {
        return runReader(entries, collector, baseCsvConfig, csv);
    }

    protected RelationshipRowCollectingVisitor runReader(
            Entry[] entries, CollectingBadCollector collector, Path... csvs) throws IOException {
        return runReader(entries, collector, Configuration.COMMAS, csvs);
    }

    private RelationshipRowCollectingVisitor runReader(
            Entry[] entries, CollectingBadCollector collector, Configuration baseCsvConfig, Path... csvs)
            throws IOException {
        Map<Path, Header> headersByPath = new HashMap<>();
        FileGroup.NumberedFile[] numberedFiles = new FileGroup.NumberedFile[csvs.length];
        for (int i = 0; i < csvs.length; i++) {
            Path csv = csvs[i];
            headersByPath.put(csv, new Header(entries));
            numberedFiles[i] = new FileGroup.NumberedFile(i, csv);
        }
        Configuration csvConfig = baseCsvConfig.toBuilder().build();

        FileSystemAbstraction fileSystem = directory.getFileSystem();
        Charset encoding = Charset.defaultCharset();
        FileGroup fileGroup = new FileGroup(numberedFiles);
        CsvRelationshipPropertyColumnReader reader =
                getColumnReader(fileSystem, encoding, headersByPath, csvConfig, collector, fileGroup);
        RelationshipRowCollectingVisitor visitor = new RelationshipRowCollectingVisitor();

        reader.processFileGroup(fileGroup, visitor);

        return visitor;
    }

    protected abstract CsvRelationshipPropertyColumnReader getColumnReader(
            FileSystemAbstraction fs,
            Charset encoding,
            Map<Path, Header> headersByPath,
            Configuration csvConfig,
            CollectingBadCollector collector,
            FileGroup fileGroup);

    protected abstract IdColType getIdColType();
}
