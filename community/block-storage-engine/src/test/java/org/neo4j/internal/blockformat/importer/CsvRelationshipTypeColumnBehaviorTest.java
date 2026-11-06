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
import static org.neo4j.internal.blockformat.importer.CsvPropertyColumnReaderTest.Base.EXTRACTORS;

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
import org.neo4j.csv.reader.Configuration;
import org.neo4j.internal.batchimport.input.csv.Header;
import org.neo4j.internal.batchimport.input.csv.IdValueBuilder;
import org.neo4j.internal.batchimport.input.csv.Type;

/**
 * Pins the intended behavior of the relationship reader around TYPE columns: headers without a TYPE column, empty
 * TYPE values, and how they interact with the reader's default relationship type.
 */
public class CsvRelationshipTypeColumnBehaviorTest extends AbstractCsvReaderTestBase {

    private static final String DEFAULT_TYPE = "DEFAULT_TYPE";

    private RelationshipRowCollectingVisitor runReader(
            Path csv, Header.Entry[] entries, CollectingBadCollector collector, String defaultRelationshipType)
            throws IOException {
        FileGroup fileGroup = new FileGroup(new FileGroup.NumberedFile(0, csv));
        Map<Path, Header> headersByPath = new HashMap<>();
        headersByPath.put(csv, new Header(entries));

        CsvRelationshipPropertyColumnReader reader = CsvRelationshipPropertyColumnReader.create(
                directory.getFileSystem(),
                true,
                Charset.defaultCharset(),
                headersByPath,
                Configuration.COMMAS,
                IdType.STRING,
                collector,
                fileGroupsByDefaultType(defaultRelationshipType, fileGroup));
        var visitor = new RelationshipRowCollectingVisitor();
        reader.processFileGroup(fileGroup, visitor);
        return visitor;
    }

    private Header.Entry stringStartIdEntry() {
        return new Header.Entry(null, Type.START_ID, new Group(0, null), EXTRACTORS.string());
    }

    private Header.Entry stringEndIdEntry() {
        return new Header.Entry(null, Type.END_ID, new Group(0, null), EXTRACTORS.string());
    }

    private Header.Entry typeEntry() {
        return new Header.Entry(null, Type.TYPE, new Group(0, null), EXTRACTORS.string());
    }

    private Header.Entry stringPropertyEntry(String name) {
        return new Header.Entry(name, Type.PROPERTY, new Group(0, null), EXTRACTORS.string());
    }

    @Test
    void shouldVisitDefaultTypeWhenHeaderHasNoTypeColumn() throws IOException {
        Header.Entry[] entries = {stringStartIdEntry(), stringEndIdEntry(), stringPropertyEntry("since")};
        Path csv = writeCsv(entries, """
                x1,y1,yesterday1
                x2,y2,yesterday2
                """);

        var visitor = runReader(csv, entries, new CollectingBadCollector(), DEFAULT_TYPE);

        assertThat(visitor.types).containsExactly(DEFAULT_TYPE, DEFAULT_TYPE);
        assertThat(visitor.startIds).containsExactly("x1", "x2");
        assertThat(visitor.endIds).containsExactly("y1", "y2");
        assertThat(visitor.rowProps)
                .satisfiesExactly(
                        row -> assertRowHasKeyValues(row, prop("since", "yesterday1")),
                        row -> assertRowHasKeyValues(row, prop("since", "yesterday2")));
    }

    @Test
    void shouldVisitDefaultTypeForCompositeIdsWhenHeaderHasNoTypeColumn() throws IOException {
        Header.Entry[] entries = {
            new Header.Entry("a", Type.START_ID, new Group(0, null), EXTRACTORS.string()),
            new Header.Entry("b", Type.START_ID, new Group(0, null), EXTRACTORS.string()),
            new Header.Entry("e1", Type.END_ID, new Group(0, null), EXTRACTORS.string()),
            new Header.Entry("e2", Type.END_ID, new Group(0, null), EXTRACTORS.string())
        };
        var collector = new CollectingBadCollector();
        Path csv = writeCsv(entries, """
                a,b,c,d
                """);

        var visitor = runReader(csv, entries, collector, DEFAULT_TYPE);

        assertThat(visitor.startIds).containsExactly("a" + IdValueBuilder.DELIMITER + "b");
        assertThat(visitor.endIds).containsExactly("c" + IdValueBuilder.DELIMITER + "d");
        assertThat(visitor.types).containsExactly(DEFAULT_TYPE);
        assertThat(visitor.abortedRowCount).isEqualTo(0);
        assertThat(collector.missingRelationshipTypes).isEmpty();
        assertThat(collector.invalidIds).isEmpty();
    }

    @Test
    void shouldApplyDefaultTypePerFileGroup() throws IOException {
        String typeA = "TYPE_A";
        String typeB = "TYPE_B";
        Header.Entry[] entries = {stringStartIdEntry(), stringEndIdEntry(), stringPropertyEntry("since")};
        Path csv1 = writeCsv(entries, "x1,y1,yesterday1\n");
        Path csv2 = writeCsv(entries, "x2,y2,yesterday2\n");

        FileGroup groupA = new FileGroup(new FileGroup.NumberedFile(0, csv1));
        FileGroup groupB = new FileGroup(new FileGroup.NumberedFile(0, csv2));

        Map<String, List<FileGroup>> relationshipFileGroupsByDefaultType = new HashMap<>();
        relationshipFileGroupsByDefaultType.put(typeA, List.of(groupA));
        relationshipFileGroupsByDefaultType.put(typeB, List.of(groupB));

        Map<Path, Header> headersByPath = new HashMap<>();
        headersByPath.put(csv1, new Header(entries));
        headersByPath.put(csv2, new Header(entries));

        var reader = CsvRelationshipPropertyColumnReader.create(
                directory.getFileSystem(),
                true,
                Charset.defaultCharset(),
                headersByPath,
                Configuration.COMMAS,
                IdType.STRING,
                new CollectingBadCollector(),
                relationshipFileGroupsByDefaultType);

        var visitorA = new RelationshipRowCollectingVisitor();
        reader.processFileGroup(groupA, visitorA);
        var visitorB = new RelationshipRowCollectingVisitor();
        reader.processFileGroup(groupB, visitorB);

        assertThat(visitorA.types).containsExactly(typeA);
        assertThat(visitorA.startIds).containsExactly("x1");
        assertThat(visitorA.endIds).containsExactly("y1");
        assertThat(visitorB.types).containsExactly(typeB);
        assertThat(visitorB.startIds).containsExactly("x2");
        assertThat(visitorB.endIds).containsExactly("y2");
    }

    @Test
    void shouldFallBackToDefaultTypeWhenTypeValueEmpty() throws IOException {
        Header.Entry[] entries = {stringStartIdEntry(), typeEntry(), stringEndIdEntry(), stringPropertyEntry("since")};
        Path csv = writeCsv(entries, """
                x,,y,yesterday
                x2,t2,y2,today
                """);

        var visitor = runReader(csv, entries, new CollectingBadCollector(), DEFAULT_TYPE);

        assertThat(visitor.types).containsExactly(DEFAULT_TYPE, "t2");
        assertThat(visitor.startIds).containsExactly("x", "x2");
        assertThat(visitor.endIds).containsExactly("y", "y2");
        assertThat(visitor.rowProps)
                .satisfiesExactly(
                        row -> assertRowHasKeyValues(row, prop("since", "yesterday")),
                        row -> assertRowHasKeyValues(row, prop("since", "today")));
    }

    @Test
    void shouldAbortRowWhenTypeValueEmptyAndNoDefault() throws IOException {
        Header.Entry[] entries = {stringStartIdEntry(), typeEntry(), stringEndIdEntry(), stringPropertyEntry("since")};
        Path csv = writeCsv(entries, """
                x1,t1,y1,p1
                x2,,y2,p2
                x3,t3,y3,p3
                """);
        var collector = new CollectingBadCollector();

        var visitor = runReader(csv, entries, collector, null);

        assertThat(collector.missingRelationshipTypes).hasSize(1);
        assertThat(collector.missingRelationshipTypes.get(0).row()).isEqualTo(3);
        assertThat(visitor.abortedRowCount).isEqualTo(1);
        assertThat(visitor.startIds).containsExactly("x1", "x3");
        assertThat(visitor.endIds).containsExactly("y1", "y3");
        assertThat(visitor.types).containsExactly("t1", "t3");
        assertThat(visitor.rowProps)
                .satisfiesExactly(
                        row -> assertRowHasKeyValues(row, prop("since", "p1")),
                        row -> assertRowHasKeyValues(row, prop("since", "p3")));
    }

    @Test
    void shouldHandleWhitespaceOnlyTypeValue() throws IOException {
        Header.Entry[] entries = {stringStartIdEntry(), typeEntry(), stringEndIdEntry(), stringPropertyEntry("since")};
        Path csv = writeCsv(entries, "x2, ,y2,p2\n");
        var collector = new CollectingBadCollector();

        var visitor = runReader(csv, entries, collector, null);

        // Classic importer parity: the scalar StringExtractor never trims, so " " is a legal type name.
        assertThat(visitor.types).containsExactly(" ");
        assertThat(visitor.abortedRowCount).isEqualTo(0);
        assertThat(collector.missingRelationshipTypes).isEmpty();
        assertThat(collector.invalidIds).isEmpty();
        assertThat(visitor.startIds).containsExactly("x2");
        assertThat(visitor.endIds).containsExactly("y2");
        assertThat(visitor.rowProps).satisfiesExactly(row -> assertRowHasKeyValues(row, prop("since", "p2")));
    }

    @Test
    void shouldSkipIgnoreColumns() throws IOException {
        Header.Entry[] entries = {
            stringStartIdEntry(),
            new Header.Entry("ignored", Type.IGNORE, new Group(0, null), null),
            stringEndIdEntry(),
            typeEntry()
        };
        Path csv = writeCsv(entries, "x,junk,y,t\n");
        var collector = new CollectingBadCollector();

        var visitor = runReader(csv, entries, collector, null);

        assertThat(visitor.startIds).containsExactly("x");
        assertThat(visitor.endIds).containsExactly("y");
        assertThat(visitor.types).containsExactly("t");
        assertThat(collector.missingRelationshipTypes).isEmpty();
        assertThat(collector.invalidIds).isEmpty();
    }

    @Test
    void shouldThrowOnConflictingDefaultTypesForSameFile() throws IOException {
        Header.Entry[] entries = {stringStartIdEntry(), stringEndIdEntry(), stringPropertyEntry("since")};
        Path csv = writeCsv(entries, "x1,y1,yesterday1\n");

        FileGroup.NumberedFile numberedFile = new FileGroup.NumberedFile(0, csv);
        FileGroup groupA = new FileGroup(numberedFile);
        FileGroup groupB = new FileGroup(numberedFile);

        Map<String, List<FileGroup>> relationshipFileGroupsByDefaultType = new HashMap<>();
        relationshipFileGroupsByDefaultType.put("TYPE_A", List.of(groupA));
        relationshipFileGroupsByDefaultType.put("TYPE_B", List.of(groupB));

        Map<Path, Header> headersByPath = new HashMap<>();
        headersByPath.put(csv, new Header(entries));

        assertThatThrownBy(() -> CsvRelationshipPropertyColumnReader.create(
                        directory.getFileSystem(),
                        true,
                        Charset.defaultCharset(),
                        headersByPath,
                        Configuration.COMMAS,
                        IdType.STRING,
                        new CollectingBadCollector(),
                        relationshipFileGroupsByDefaultType))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Conflicting default relationship types");
    }

    @Test
    void shouldThrowOnUnsupportedColumnType() throws IOException {
        Header.Entry[] entries = {
            stringStartIdEntry(),
            typeEntry(),
            stringEndIdEntry(),
            new Header.Entry("label", Type.LABEL, new Group(0, null), EXTRACTORS.string())
        };
        Path csv = writeCsv(entries, "x,t,y,Superhero\n");

        assertThatThrownBy(() -> runReader(csv, entries, new CollectingBadCollector(), null))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("LABEL");
    }
}
