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
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.neo4j.batchimport.api.input.FileGroup;
import org.neo4j.batchimport.api.input.Group;
import org.neo4j.batchimport.api.input.IdType;
import org.neo4j.common.EntityType;
import org.neo4j.csv.reader.BufferOverflowException;
import org.neo4j.csv.reader.Configuration;
import org.neo4j.internal.batchimport.input.csv.Header;
import org.neo4j.internal.batchimport.input.csv.IdValueBuilder;
import org.neo4j.internal.batchimport.input.csv.Type;
import org.neo4j.io.fs.FileSystemAbstraction;

public class CsvRelationshipStringIdColumnReaderTest extends CsvRelationshipColumnReaderTest {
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
                true,
                encoding,
                headersByPath,
                csvConfig,
                IdType.STRING,
                collector,
                fileGroupsByDefaultType(null, fileGroup));
    }

    @Test
    void shouldAssembleCompositeStartIdWithSeparateEndpointGroups() throws IOException {
        Group startGroup = new Group(1, "g1");
        Group endGroup = new Group(2, "g2");
        Header.Entry[] entries = {
            new Header.Entry("a", Type.START_ID, startGroup, EXTRACTORS.string()),
            new Header.Entry("b", Type.START_ID, startGroup, EXTRACTORS.string()),
            typeEntry(),
            new Header.Entry(null, Type.END_ID, endGroup, EXTRACTORS.string()),
            stringPropertyEntry("since")
        };
        Path csv = writeCsv(entries, """
                x1,x2,vibes_with,y,yesterday
                """);

        var visitor = runReader(csv, entries, new CollectingBadCollector());

        assertThat(visitor.startIds).containsExactly("x1" + IdValueBuilder.DELIMITER + "x2");
        assertThat(visitor.endIds).containsExactly("y");
        assertThat(visitor.startIdGroups).containsExactly(startGroup);
        assertThat(visitor.endIdGroups).containsExactly(endGroup);
    }

    @Test
    void shouldDiscardPartialCompositeStartIdOnRowAbort() throws IOException {
        Header.Entry[] entries = {
            new Header.Entry("a", Type.START_ID, new Group(0, null), EXTRACTORS.string()),
            new Header.Entry("b", Type.START_ID, new Group(0, null), EXTRACTORS.string()),
            typeEntry(),
            new Header.Entry(null, Type.END_ID, new Group(0, null), EXTRACTORS.string()),
            stringPropertyEntry("since")
        };
        // The first row's second start-id part has data after its closing quote, aborting the row after the first
        // part was already offered; the second row must assemble its id from its own parts only.
        Path csv = writeCsv(entries, """
                x1,"bad"q,vibes_with,y1,p1
                x2,x3,vibes_with,y2,p2
                """);

        var visitor = runReader(csv, entries, new CollectingBadCollector());

        assertThat(visitor.startIds).containsExactly("x2" + IdValueBuilder.DELIMITER + "x3");
        assertThat(visitor.endIds).containsExactly("y2");
        assertThat(visitor.abortedRowCount).isEqualTo(1);
    }

    @Test
    void shouldAssembleCompositeEndId() throws IOException {
        Header.Entry[] entries = {
            new Header.Entry("a", Type.START_ID, new Group(0, null), EXTRACTORS.string()),
            typeEntry(),
            new Header.Entry("e1", Type.END_ID, new Group(1, "g1"), EXTRACTORS.string()),
            new Header.Entry("e2", Type.END_ID, new Group(1, "g1"), EXTRACTORS.string())
        };
        Path csv = writeCsv(entries, """
                x,t,y1,y2
                """);

        var visitor = runReader(csv, entries, new CollectingBadCollector());

        assertThat(visitor.startIds).containsExactly("x");
        assertThat(visitor.endIds).containsExactly("y1" + IdValueBuilder.DELIMITER + "y2");
    }

    @Test
    void shouldAssembleCompositeStartAndEndInDifferentGroups() throws IOException {
        Group startGroup = new Group(1, "g1");
        Group endGroup = new Group(2, "g2");
        Header.Entry[] entries = {
            new Header.Entry("s1", Type.START_ID, startGroup, EXTRACTORS.string()),
            new Header.Entry("s2", Type.START_ID, startGroup, EXTRACTORS.string()),
            typeEntry(),
            new Header.Entry("e1", Type.END_ID, endGroup, EXTRACTORS.string()),
            new Header.Entry("e2", Type.END_ID, endGroup, EXTRACTORS.string())
        };
        Path csv = writeCsv(entries, """
                x1,x2,t,y1,y2
                """);

        var visitor = runReader(csv, entries, new CollectingBadCollector());

        assertThat(visitor.startIds).containsExactly("x1" + IdValueBuilder.DELIMITER + "x2");
        assertThat(visitor.endIds).containsExactly("y1" + IdValueBuilder.DELIMITER + "y2");
        assertThat(visitor.startIdGroups).containsExactly(startGroup);
        assertThat(visitor.endIdGroups).containsExactly(endGroup);
    }

    @Test
    void shouldAssembleInterleavedCompositeIds() throws IOException {
        // The single end-id column sits between the two start-id columns, so the end id completes before the start
        // id; both must still assemble from their own parts only.
        Header.Entry[] entries = {
            new Header.Entry("s1", Type.START_ID, new Group(0, null), EXTRACTORS.string()),
            new Header.Entry(null, Type.END_ID, new Group(0, null), EXTRACTORS.string()),
            new Header.Entry("s2", Type.START_ID, new Group(0, null), EXTRACTORS.string()),
            typeEntry(),
            stringPropertyEntry("since")
        };
        Path csv = writeCsv(entries, """
                x1,y,x2,t,p
                """);

        var visitor = runReader(csv, entries, new CollectingBadCollector());

        assertThat(visitor.startIds).containsExactly("x1" + IdValueBuilder.DELIMITER + "x2");
        assertThat(visitor.endIds).containsExactly("y");
    }

    @Test
    void shouldKeepDelimiterPositionForEmptyCompositePart() throws IOException {
        Header.Entry[] entries = {
            new Header.Entry("a", Type.START_ID, new Group(0, null), EXTRACTORS.string()),
            new Header.Entry("b", Type.START_ID, new Group(0, null), EXTRACTORS.string()),
            typeEntry(),
            new Header.Entry(null, Type.END_ID, new Group(0, null), EXTRACTORS.string()),
            stringPropertyEntry("since")
        };
        Path csv = writeCsv(entries, """
                x1,,t,y
                """);

        var visitor = runReader(csv, entries, new CollectingBadCollector());

        // The empty second part contributes nothing but its delimiter position, so the delimiter is kept.
        assertThat(visitor.startIds).containsExactly("x1" + IdValueBuilder.DELIMITER);
        assertThat(visitor.endIds).containsExactly("y");
    }

    @Test
    void shouldRejectCompositeStartIdWithAllPartsEmpty() throws IOException {
        Header.Entry[] entries = {
            new Header.Entry("a", Type.START_ID, new Group(0, null), EXTRACTORS.string()),
            new Header.Entry("b", Type.START_ID, new Group(0, null), EXTRACTORS.string()),
            typeEntry(),
            new Header.Entry(null, Type.END_ID, new Group(0, null), EXTRACTORS.string()),
            stringPropertyEntry("since")
        };
        var collector = new CollectingBadCollector();
        Path csv = writeCsv(entries, """
                ,,t,y
                """);

        var visitor = runReader(csv, entries, collector);

        assertThat(collector.invalidIds)
                .containsExactly(new CollectingBadCollector.InvalidId(2, "", EntityType.RELATIONSHIP));
        assertThat(visitor.abortedRowCount).isEqualTo(1);
        assertThat(visitor.startIds).isEmpty();
        assertThat(visitor.endIds).isEmpty();
        assertThat(visitor.rowProps).isEmpty();
    }

    @Test
    void shouldRejectCompositeEndIdWithAllPartsEmpty() throws IOException {
        Header.Entry[] entries = {
            new Header.Entry(null, Type.START_ID, new Group(0, null), EXTRACTORS.string()),
            typeEntry(),
            new Header.Entry("e1", Type.END_ID, new Group(0, null), EXTRACTORS.string()),
            new Header.Entry("e2", Type.END_ID, new Group(0, null), EXTRACTORS.string()),
            stringPropertyEntry("since")
        };
        var collector = new CollectingBadCollector();
        Path csv = writeCsv(entries, """
                x,t,,
                """);

        var visitor = runReader(csv, entries, collector);

        assertThat(collector.invalidIds)
                .containsExactly(new CollectingBadCollector.InvalidId(2, "", EntityType.RELATIONSHIP));
        assertThat(visitor.abortedRowCount).isEqualTo(1);
        assertThat(visitor.startIds).isEmpty();
        assertThat(visitor.endIds).isEmpty();
        assertThat(visitor.rowProps).isEmpty();
    }

    @Test
    void shouldConcatenateCompositeIdWithoutDelimiterWhenDelimitIdsFalse() throws IOException {
        Header.Entry[] entries = {
            new Header.Entry("a", Type.START_ID, new Group(0, null), EXTRACTORS.string()),
            new Header.Entry("b", Type.START_ID, new Group(0, null), EXTRACTORS.string()),
            typeEntry(),
            new Header.Entry(null, Type.END_ID, new Group(0, null), EXTRACTORS.string())
        };
        Path csv = writeCsv(entries, """
                x1,x2,t,y
                """);

        var visitor = runReaderWithDelimitIds(csv, entries, false);

        assertThat(visitor.startIds).containsExactly("x1x2");
        assertThat(visitor.endIds).containsExactly("y");
    }

    @Test
    void shouldStripQuotesAndUnescapeInIds() throws IOException {
        Header.Entry[] entries = getRelationshipHeaderEntries();
        Path csv = writeCsv(entries, """
                "a,b",t,"c""d",p
                """);

        var visitor = runReader(csv, entries, new CollectingBadCollector());

        assertThat(visitor.startIds).containsExactly("a,b");
        assertThat(visitor.endIds).containsExactly("c\"d");
    }

    @Test
    void shouldReportDataAfterQuoteInEndIdColumn() throws IOException {
        Header.Entry[] entries = getRelationshipHeaderEntries();
        var collector = new CollectingBadCollector();
        Path csv = writeCsv(entries, """
                x,t,"bad"q,p
                """);

        var visitor = runReader(csv, entries, collector);

        assertThat(collector.dataAfterQuotes).containsExactly(new CollectingBadCollector.DataAfterQuote(2, "\"bad\"q"));
        assertThat(visitor.abortedRowCount).isEqualTo(1);
    }

    @Test
    void shouldVisitTypedLongStartIdAsString() throws IOException {
        Header.Entry[] entries = {
            new Header.Entry("a", Type.START_ID, new Group(0, null), EXTRACTORS.long_()),
            typeEntry(),
            stringEndIdEntry(),
            stringPropertyEntry("since")
        };
        Path csv = writeCsv(entries, """
                42,t,y,p
                """);

        var visitor = runReader(csv, entries, new CollectingBadCollector());

        assertThat(visitor.startIds).containsExactly("42");
        assertThat(visitor.endIds).containsExactly("y");
    }

    @Test
    void shouldAssembleIdsAcrossChunkBoundaries() throws IOException {
        Header.Entry[] entries = {
            new Header.Entry("a", Type.START_ID, new Group(0, null), EXTRACTORS.string()),
            new Header.Entry("b", Type.START_ID, new Group(0, null), EXTRACTORS.string()),
            typeEntry(),
            stringEndIdEntry(),
            stringPropertyEntry("since")
        };
        Path csv = writeCsv(entries, """
                x1,b2,t,y1,p1
                x2,b2,t,y2,p2
                x3,b3,t,y3,p3
                x4,b4,t,y4,p4
                x5,b5,t,y5,p5
                x6,b6,t,y6,p6
                x7,b7,t,y7,p7
                x8,b8,t,y8,p8
                """);

        var visitor = runReader(
                csv,
                entries,
                new CollectingBadCollector(),
                Configuration.COMMAS.toBuilder().withBufferSize(100).build());

        assertThat(visitor.startIds)
                .containsExactly(
                        "x1" + IdValueBuilder.DELIMITER + "b2",
                        "x2" + IdValueBuilder.DELIMITER + "b2",
                        "x3" + IdValueBuilder.DELIMITER + "b3",
                        "x4" + IdValueBuilder.DELIMITER + "b4",
                        "x5" + IdValueBuilder.DELIMITER + "b5",
                        "x6" + IdValueBuilder.DELIMITER + "b6",
                        "x7" + IdValueBuilder.DELIMITER + "b7",
                        "x8" + IdValueBuilder.DELIMITER + "b8");
        assertThat(visitor.endIds).containsExactly("y1", "y2", "y3", "y4", "y5", "y6", "y7", "y8");
        assertThat(visitor.types).containsExactly("t", "t", "t", "t", "t", "t", "t", "t");
        assertThat(visitor.rowProps)
                .satisfiesExactly(
                        row -> assertRowHasKeyValues(row, prop("since", "p1")),
                        row -> assertRowHasKeyValues(row, prop("since", "p2")),
                        row -> assertRowHasKeyValues(row, prop("since", "p3")),
                        row -> assertRowHasKeyValues(row, prop("since", "p4")),
                        row -> assertRowHasKeyValues(row, prop("since", "p5")),
                        row -> assertRowHasKeyValues(row, prop("since", "p6")),
                        row -> assertRowHasKeyValues(row, prop("since", "p7")),
                        row -> assertRowHasKeyValues(row, prop("since", "p8")));
    }

    @Test
    void shouldThrowBufferOverflowForIdLargerThanBuffer() throws IOException {
        Header.Entry[] entries = {
            new Header.Entry("a", Type.START_ID, new Group(0, null), EXTRACTORS.string()),
            new Header.Entry("b", Type.START_ID, new Group(0, null), EXTRACTORS.string()),
            typeEntry(),
            stringEndIdEntry(),
            stringPropertyEntry("since")
        };
        String bigId = "A".repeat(200);
        Path csv = writeCsv(entries, """
                %s,b,t,y,p
                """.formatted(bigId));

        assertThatThrownBy(() -> runReader(
                        csv,
                        entries,
                        new CollectingBadCollector(),
                        Configuration.COMMAS.toBuilder().withBufferSize(40).build()))
                .isInstanceOf(BufferOverflowException.class);
    }

    @Test
    void shouldReadIso88591File() throws IOException {
        Header.Entry[] entries = {
            new Header.Entry(null, Type.START_ID, new Group(0, null), EXTRACTORS.string()),
            typeEntry(),
            stringEndIdEntry(),
            stringPropertyEntry("since")
        };
        Path csv = writeCsv(entries, """
                Pörker,t,Pörker,yesterday
                """, StandardCharsets.ISO_8859_1);

        Map<Path, Header> headersByPath = new HashMap<>();
        headersByPath.put(csv, new Header(entries));
        var fileGroup = new FileGroup(new FileGroup.NumberedFile(0, csv));
        var reader = CsvRelationshipPropertyColumnReader.create(
                directory.getFileSystem(),
                true,
                StandardCharsets.ISO_8859_1,
                headersByPath,
                Configuration.COMMAS,
                IdType.STRING,
                new CollectingBadCollector(),
                fileGroupsByDefaultType(null, fileGroup));
        var visitor = new RelationshipRowCollectingVisitor();
        reader.processFileGroup(fileGroup, visitor);

        assertThat(visitor.startIds).containsExactly("Pörker");
        assertThat(visitor.endIds).containsExactly("Pörker");
    }

    @Test
    void shouldStripCarriageReturnOnCrlfFiles() throws IOException {
        Header.Entry[] entries = {
            new Header.Entry(null, Type.START_ID, new Group(0, null), EXTRACTORS.string()),
            typeEntry(),
            stringEndIdEntry(),
            stringPropertyEntry("since")
        };
        Path csv = writeCsv(entries, "x,t,y,yesterday\r\nx2,t2,y2,old\r\n");

        var visitor = runReader(csv, entries, new CollectingBadCollector());

        assertThat(visitor.startIds).containsExactly("x", "x2");
        assertThat(visitor.endIds).containsExactly("y", "y2");
        assertThat(visitor.types).containsExactly("t", "t2");
        assertThat(visitor.rowProps)
                .satisfiesExactly(
                        row -> assertRowHasKeyValues(row, prop("since", "yesterday")),
                        row -> assertRowHasKeyValues(row, prop("since", "old")));
        assertThat(visitor.startIds)
                .allSatisfy(id -> assertThat(String.valueOf(id)).doesNotContain("\r"));
    }

    @Override
    protected Header.Entry[] getRelationshipHeaderEntries() {
        return new Header.Entry[] {
            stringStartIdEntry(), typeEntry(),
            stringEndIdEntry(), stringPropertyEntry("since")
        };
    }

    private Header.Entry stringStartIdEntry() {
        return new Header.Entry(null, Type.START_ID, new Group(0, null), EXTRACTORS.string());
    }

    private Header.Entry stringEndIdEntry() {
        return new Header.Entry(null, Type.END_ID, new Group(0, null), EXTRACTORS.string());
    }

    private RelationshipRowCollectingVisitor runReaderWithDelimitIds(
            Path csv, Header.Entry[] entries, boolean delimitIds) throws IOException {
        Map<Path, Header> headersByPath = new HashMap<>();
        headersByPath.put(csv, new Header(entries));
        var fileGroup = new FileGroup(new FileGroup.NumberedFile(0, csv));
        var reader = CsvRelationshipPropertyColumnReader.create(
                directory.getFileSystem(),
                delimitIds,
                Charset.defaultCharset(),
                headersByPath,
                Configuration.COMMAS,
                IdType.STRING,
                new CollectingBadCollector(),
                fileGroupsByDefaultType(null, fileGroup));
        var visitor = new RelationshipRowCollectingVisitor();
        reader.processFileGroup(fileGroup, visitor);
        return visitor;
    }

    @Override
    protected IdColType getIdColType() {
        return new StringIdColType();
    }
}
