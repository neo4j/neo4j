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
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.neo4j.csv.reader.Configuration.COMMAS;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Map;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.assertj.core.api.AbstractThrowableAssert;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.neo4j.batchimport.api.input.Collector;
import org.neo4j.batchimport.api.input.IdType;
import org.neo4j.common.EntityType;
import org.neo4j.csv.reader.BufferOverflowException;
import org.neo4j.csv.reader.Configuration;
import org.neo4j.csv.reader.Magic;
import org.neo4j.csv.reader.Readables;
import org.neo4j.internal.batchimport.input.csv.Header;
import org.neo4j.internal.batchimport.input.csv.Header.Entry;
import org.neo4j.internal.blockformat.importer.CsvIdColumnReaderTestBase.IdCollectingVisitor.NodeRange;

public class CsvIdColumnReaderTest {

    /**
     * Re-creates the consumer side of the visitNodeRange contract: opens file, seeks to
     * {@code marker.byteOffsetOfFileChunk()}, decodes with {@code encoding}, skips the recorded separator
     * count, and returns the value of column {@code idColumnIndex} on that row. Tests only use input
     * without quoted fields so a plain comma/newline scan is sufficient.
     */
    static String parseIdAtNodeRange(
            RelationshipsToImportLater.NodeMarker marker, int idColumnIndex, Charset encoding, Path... allFiles)
            throws IOException {
        byte[] all = Files.readAllBytes(allFiles[marker.fileId()]);
        // Markers are offsets into the logical content, which a compressed file only reveals when inflated
        Magic magic = Magic.of(all);
        if (magic == Magic.GZIP || magic == Magic.ZIP) {
            try (InputStream in = Readables.decompressingStream(
                    new ByteArrayInputStream(all), magic, allFiles[marker.fileId()].toString())) {
                all = in.readAllBytes();
            }
        }
        byte[] tail = Arrays.copyOfRange(all, (int) marker.byteOffsetOfFileChunk(), all.length);
        String s = new String(tail, encoding);

        int pos = 0;
        int skipped = 0;
        while (skipped < marker.separatorsToSkip()) {
            char c = s.charAt(pos++);
            if (c == ',' || c == '\n') {
                skipped++;
            }
        }
        int colsToSkip = idColumnIndex;
        while (colsToSkip > 0) {
            if (s.charAt(pos++) == ',') {
                colsToSkip--;
            }
        }
        int idStart = pos;
        while (pos < s.length() && s.charAt(pos) != ',' && s.charAt(pos) != '\n') {
            pos++;
        }
        return s.substring(idStart, pos);
    }

    abstract static class Base extends CsvIdColumnReaderTestBase {

        @Override
        protected CsvIdColumnReader reader(
                Map<Path, Header> headersByPath,
                IdType idType,
                Configuration csvConfig,
                Charset encoding,
                Collector collector,
                NodeIdRange nodeIdRange) {
            csvConfig = csvConfig.toBuilder().withBufferSize(chunkSize()).build();

            var fs = directory.getFileSystem();
            return CsvIdColumnReader.create(
                    fs, true, encoding, headersByPath, csvConfig, idType, collector, nodeIdRange.numNodesPerRange());
        }

        @Override
        protected void assertOnClosingQuote(AbstractThrowableAssert<?, ? extends Throwable> tAssert, int position) {
            tAssert.hasMessage("CSV ended without " + "closing an open quote.");
        }

        abstract int chunkSize();

        // The tests below are not in CsvIdColumnReaderTestBase: SWARCsvStream and BufferedCharSeeker disagree on how
        // they treat a quotation character in the middle of a value.

        // Each unmatched quote opens a quoted region that swallows the separators after it, so the line reads as
        // a single column and, its id column being absent, becomes an anonymous node. This test and
        // BufferedCharSeekerCsvIdColumnReaderTest#singleQuotesInTheMiddleOfManyStrings exist together to pin the
        // diverging behavior of the two readers on this input: CsvIdColumnReader (SWARCsvStream) reads one
        // anonymous column, while BufferCharSeekerCsvIdColumnReader (BufferedCharSeeker) reads the full row and
        // keeps the quote in the id.
        @Test
        void singleQuotesInTheMiddleOfManyStrings() throws IOException {
            var entries = new Entry[] {
                nonIdEntry("firstName"), nonIdEntry("lastName"), idEntry("superHeroName", IdType.STRING),
            };
            Path csvPath = writeCsv(entries, """
                Pet"er,Parker,Spid"erman
                Pe"ter,Pörker,Spoo"derman
                """);
            IdCollectingVisitor collectingVisitor = processIds(csvPath, entries, IdType.STRING);

            assertThat(collectingVisitor.ids).isEmpty();
            assertThat(collectingVisitor.anonymousNodeCount).isEqualTo(2);
        }

        @Test
        void doubleQuotesInTheMiddleOfManyStrings() throws IOException {
            var entries = new Entry[] {
                nonIdEntry("firstName"), nonIdEntry("lastName"), idEntry("superHeroName", IdType.STRING),
            };
            Path csvPath = writeCsv(entries, """
                Peter,Parker,Spid""erman
                Peter,Pörker,Spoo""derman
                """);
            IdCollectingVisitor collectingVisitor = processIds(csvPath, entries, IdType.STRING);

            assertThat(collectingVisitor.ids).isEmpty();
            assertThat(collectingVisitor.illegalQuotes)
                    .containsExactly(
                            new IdCollectingVisitor.IllegalQuote(2, "Spid\"\"erman"),
                            new IdCollectingVisitor.IllegalQuote(3, "Spoo\"\"derman"));
        }

        @Test
        void matchingQuotesInTheMiddleOfManyStrings() throws IOException {
            var entries = new Entry[] {
                nonIdEntry("firstName"), nonIdEntry("lastName"), idEntry("superHeroName", IdType.STRING),
            };
            Path csvPath = writeCsv(entries, """
                Peter,Parker,Spid"e"rman
                Peter,Pörker,Spoo"d"erman
                """);
            IdCollectingVisitor collectingVisitor = processIds(csvPath, entries, IdType.STRING);

            assertThat(collectingVisitor.ids).isEmpty();
            assertThat(collectingVisitor.illegalQuotes)
                    .containsExactly(
                            new IdCollectingVisitor.IllegalQuote(2, "Spid\"e\"rman"),
                            new IdCollectingVisitor.IllegalQuote(3, "Spoo\"d\"erman"));
        }

        @Test
        void shouldCollectIllegalQuoteIfQuotedStringWithLeadingWhitespaceFollowedByDataNotTrimmed() throws IOException {
            var entries = new Entry[] {
                nonIdEntry("firstName"), nonIdEntry("lastName"), idEntry("superHeroName", IdType.STRING),
            };
            Path csvPath = writeCsv(entries, """
                Peter,Parker,    "   "Spiderman
                Peter,Pörker,Spooderman
                """);
            IdCollectingVisitor collectingVisitor = processIds(csvPath, entries, IdType.STRING);

            assertThat(collectingVisitor.ids).containsExactly("Spooderman");
            assertThat(collectingVisitor.illegalQuotes)
                    .containsExactly(new IdCollectingVisitor.IllegalQuote(2, "    \"   \"Spiderman"));
        }

        @Test
        void matchingQuotesAfterData() throws IOException {
            var entries = new Entry[] {
                nonIdEntry("firstName"), nonIdEntry("lastName"), idEntry("superHeroName", IdType.STRING),
            };
            Path csvPath = writeCsv(entries, """
                Peter,Parker,Spiderman"      "
                Peter,Pörker,Spooderman
                """);
            IdCollectingVisitor collectingVisitor = processIds(csvPath, entries, IdType.STRING);

            assertThat(collectingVisitor.ids).containsExactly("Spooderman");
            assertThat(collectingVisitor.illegalQuotes)
                    .containsExactly(new IdCollectingVisitor.IllegalQuote(2, "Spiderman\"      \""));
        }

        @Test
        void badEscapedQuotesInQuotedStringFails() throws IOException {
            var entries = new Entry[] {
                nonIdEntry("firstName"), nonIdEntry("lastName"), idEntry("superHeroName", IdType.STRING),
            };
            Path csvPath = writeCsv(entries, """
                Peter,Parker,"Spi"dey"
                Peter,Pörker,Spooderman
                """);
            assertThatThrownBy(() -> processIds(csvPath, entries, IdType.STRING))
                    .satisfiesAnyOf(
                            e -> assertThat(e).hasMessageContaining("CSV ended without closing an open quote."),
                            e -> assertThat(e).isInstanceOf(BufferOverflowException.class));
        }

        @Test
        void shouldCollectDataAfterQuoteIfQuotedStringFollowedByData() throws IOException {
            var entries = new Entry[] {
                nonIdEntry("firstName"), nonIdEntry("lastName"), idEntry("superHeroName", IdType.STRING),
            };
            Path csvPath = writeCsv(entries, """
                Peter,Parker,"   "Spiderman
                Peter,Pörker,Spooderman
                """);
            IdCollectingVisitor collectingVisitor = processIds(csvPath, entries, IdType.STRING);

            assertThat(collectingVisitor.ids).containsExactly("Spooderman");
            assertThat(collectingVisitor.dataAfterQuotes)
                    .containsExactly(new IdCollectingVisitor.DataAfterQuote(2, "\"   \"Spiderman"));
        }

        @Test
        void shouldCollectDataAfterQuoteIfQuotedStringWithLeadingWhitespaceFollowedByDataTrimmed() throws IOException {
            var entries = new Entry[] {
                nonIdEntry("firstName"), nonIdEntry("lastName"), idEntry("superHeroName", IdType.STRING),
            };
            Path csvPath = writeCsv(entries, """
                Peter,Parker,    "   "Spiderman
                Peter,Pörker,Spooderman
                """);
            IdCollectingVisitor collectingVisitor = processIds(
                    csvPath,
                    entries,
                    IdType.STRING,
                    Configuration.newBuilder().withTrimStrings(true).build());

            assertThat(collectingVisitor.ids).containsExactly("Spooderman");
            assertThat(collectingVisitor.dataAfterQuotes)
                    .containsExactly(new IdCollectingVisitor.DataAfterQuote(2, "    \"   \"Spiderman"));
        }

        @ParameterizedTest
        @MethodSource("idColTypes")
        void shouldBadCollectFewerColumnsEvenMissingIdColumn(IdColType idColType) throws IOException {
            var entries = new Entry[] {
                nonIdEntry("firstName"), nonIdEntry("lastName"), idEntry("superHeroName", idColType.idType()),
            };
            Object[] expectedIds = idColType.ids().limit(2).toArray();
            Path csvPath = writeCsv(entries, """
                Peter,Parker
                Päter,Pörker,%s
                Pöter,Pzrker,%s
                Ppter,Pürker
                """.formatted(expectedIds[0], expectedIds[1]));
            try (var visitor = processIds(csvPath, entries, idColType.idType())) {
                idColType.assertIds(visitor.ids, 2);
            }
        }

        @Test
        void shouldSkipZeroLengthLinesButStillCountTheirLineNumbers() throws IOException {
            var entries = new Entry[] {nonIdEntry("firstName"), idEntry("superHeroName", IdType.STRING)};
            Path csvPath = writeCsv(entries, """
                Peter,Spiderman

                Pöter
                Ppter,Spooderman

                """);
            try (var visitor = processIds(csvPath, entries, IdType.STRING)) {
                assertThat(visitor.ids).containsExactly("Spiderman", "Spooderman");
                assertThat(visitor.anonymousNodeCount).isEqualTo(1);
            }
        }

        @Test
        void shouldKeepLineHoldingOnlyWhitespaceAsARow() throws IOException {
            var entries = new Entry[] {idEntry("superHeroName", IdType.STRING), nonIdEntry("firstName")};
            Path csvPath = writeCsv(entries, """
                Spiderman,Peter
                \s\s\s
                Spooderman,Ppter
                """);
            try (var visitor = processIds(csvPath, entries, IdType.STRING)) {
                assertThat(visitor.ids).containsExactly("Spiderman", "   ", "Spooderman");
            }
        }

        @Test
        void shouldSkipZeroLengthLinesWithWindowsLineEndingsButStillCountTheirLineNumbers() throws IOException {
            var entries = new Entry[] {nonIdEntry("firstName"), idEntry("superHeroName", IdType.STRING)};
            Path csvPath = writeCsv(entries, """
                Peter,Spiderman\r
                \r
                Pöter\r
                Ppter,Spooderman\r
                \r
                """);
            try (var visitor = processIds(csvPath, entries, IdType.STRING)) {
                assertThat(visitor.ids).containsExactly("Spiderman", "Spooderman");
                assertThat(visitor.anonymousNodeCount).isEqualTo(1);
            }
        }

        @Test
        void shouldKeepLineHoldingOnlyWhitespaceWithWindowsLineEndingsAsARow() throws IOException {
            var entries = new Entry[] {idEntry("superHeroName", IdType.STRING), nonIdEntry("firstName")};
            Path csvPath = writeCsv(entries, """
                Spiderman,Peter\r
                \s\s\s\r
                Spooderman,Ppter\r
                """);
            try (var visitor = processIds(csvPath, entries, IdType.STRING)) {
                assertThat(visitor.ids).containsExactly("Spiderman", "   ", "Spooderman");
            }
        }

        // The following tests are about the visitNodeRange method,
        // which is not called by BufferCharSeekerCsvIdColumnReader.

        @ParameterizedTest
        @MethodSource("idColTypes")
        void shouldEmitVisitNodeRangeOnceForFirstNodeOfFileWithSingleRange(IdColType idColType) throws IOException {
            var entries = new Entry[] {idEntry("id", idColType.idType()), nonIdEntry("name")};
            Object[] expectedIds = idColType.ids().limit(3).toArray();
            Path csvPath = writeCsv(entries, """
                    %s,Alice
                    %s,Bob
                    %s,Charlie
                    """.formatted(expectedIds[0], expectedIds[1], expectedIds[2]));

            NodeRange nr;
            try (var visitor = processIds(csvPath, entries, idColType.idType())) {

                assertThat(visitor.nodeRanges).hasSize(1);
                nr = visitor.nodeRanges.getFirst();
            }
            assertThat(nr.nodeRangeIndex()).isZero();
            assertThat(nr.fileId()).isZero(); // First file
            assertThat(nr.byteOffsetOfFileChunk()).isZero();
            // Two header separators (the comma and the newline) precede the first data row.
            assertThat(nr.separatorsToSkip()).isEqualTo(2);
            // Header is line 1; first data row is line 2.
            assertThat(nr.lineNumber()).isEqualTo(2);
        }

        @ParameterizedTest
        @MethodSource("idColTypes")
        void shouldEmitVisitNodeRangeAtEachRangeBoundary(IdColType idColType) throws IOException {
            var entries = new Entry[] {idEntry("id", idColType.idType()), nonIdEntry("name")};
            Object[] expectedIds = idColType.ids().limit(20).toArray();
            String content = IntStream.range(0, 20)
                            .mapToObj(i -> "%s,name%d".formatted(expectedIds[i], i))
                            .reduce((a, b) -> a + "\n" + b)
                            .orElseThrow()
                    + "\n";
            Path csvPath = writeCsv(entries, content);

            // 4 ranges of 5 nodes each: [0..5), [5..10), [10..15), [15..20).
            NodeIdRange ranges = NodeIdRange.fromNumRangesUnchecked(20, 4);
            try (var visitor =
                    processIds(csvPath, entries, idColType.idType(), COMMAS, Charset.defaultCharset(), ranges)) {

                assertThat(visitor.nodeRanges).hasSize(4);
                for (int i = 0; i < 4; i++) {
                    assertThat(visitor.nodeRanges.get(i).nodeRangeIndex()).isEqualTo(i);
                    assertThat(visitor.nodeRanges.get(i).fileId()).isZero(); // First file
                    // Header is line 1; data rows are lines 2..21. Range i starts at data row i*5+1.
                    assertThat(visitor.nodeRanges.get(i).lineNumber()).isEqualTo(2L + i * 5L);
                }
                // Round-trip every emission: read from byteOffset, skip the separators, parse the id.
                for (int i = 0; i < 4; i++) {
                    int expectedIdIndex = i * 5;
                    assertThat(parseIdAtNodeRange(
                                    visitor.nodeRanges.get(i).asNodeMarker(), 0, Charset.defaultCharset(), csvPath))
                            .isEqualTo(String.valueOf(expectedIds[expectedIdIndex]));
                }
            }
        }

        @ParameterizedTest
        @MethodSource("idColTypes")
        void shouldEmitOnlyOneVisitNodeRangeWhenSingleRangeMatchesFirstRow(IdColType idColType) throws IOException {
            var entries = new Entry[] {idEntry("id", idColType.idType()), nonIdEntry("name")};
            Object[] expectedIds = idColType.ids().limit(20).toArray();
            Path csvPath = writeCsv(entries, """
                    %s,a
                    %s,b
                    %s,c
                    """.formatted(expectedIds[0], expectedIds[1], expectedIds[2]));

            // Range 0 starts at node id 0, which coincides with the first-row-of-file emission.
            // Expect exactly one combined call, not two.
            try (var visitor = processIds(
                    csvPath,
                    entries,
                    idColType.idType(),
                    COMMAS,
                    Charset.defaultCharset(),
                    NodeIdRange.fromNumRangesUnchecked(3, 1))) {

                assertThat(visitor.nodeRanges).hasSize(1);
            }
        }

        @ParameterizedTest
        @MethodSource("idColTypes")
        void shouldRoundTripVisitNodeRangeWithIso88591Encoding(IdColType idColType) throws IOException {
            var entries = new Entry[] {idEntry("id", idColType.idType()), nonIdEntry("name")};
            Object[] expectedIds = idColType.ids().limit(20).toArray();
            // Non-ASCII char in non-id column — single byte in ISO-8859-1, two bytes in UTF-8.
            String content = IntStream.range(0, 20)
                            .mapToObj(i -> "%s,Pörker%d".formatted(expectedIds[i], i))
                            .reduce((a, b) -> a + "\n" + b)
                            .orElseThrow()
                    + "\n";
            Path csvPath = writeCsv(entries, content, StandardCharsets.ISO_8859_1);

            NodeIdRange ranges = NodeIdRange.fromNumRangesUnchecked(20, 4);
            try (var visitor =
                    processIds(csvPath, entries, idColType.idType(), COMMAS, StandardCharsets.ISO_8859_1, ranges)) {

                assertThat(visitor.nodeRanges).hasSize(4);
                for (int i = 0; i < 4; i++) {
                    int expectedIdIndex = i * 5;
                    assertThat(parseIdAtNodeRange(
                                    visitor.nodeRanges.get(i).asNodeMarker(), 0, StandardCharsets.ISO_8859_1, csvPath))
                            .isEqualTo(String.valueOf(expectedIds[expectedIdIndex]));
                }
            }
        }

        @ParameterizedTest
        @MethodSource("idColTypes")
        void shouldRoundTripVisitNodeRangeWithUtf16LeEncoding(IdColType idColType) throws IOException {
            var entries = new Entry[] {idEntry("id", idColType.idType()), nonIdEntry("name")};
            Object[] expectedIds = idColType.ids().limit(20).toArray();
            String content = IntStream.range(0, 20)
                            .mapToObj(i -> "%s,Pörker%d".formatted(expectedIds[i], i))
                            .reduce((a, b) -> a + "\n" + b)
                            .orElseThrow()
                    + "\n";
            Path csvPath = writeCsv(entries, content, StandardCharsets.UTF_16LE);

            NodeIdRange ranges = NodeIdRange.fromNumRangesUnchecked(20, 4);
            try (var visitor =
                    processIds(csvPath, entries, idColType.idType(), COMMAS, StandardCharsets.UTF_16LE, ranges)) {

                assertThat(visitor.nodeRanges).hasSize(4);
                for (int i = 0; i < 4; i++) {
                    int expectedIdIndex = i * 5;
                    assertThat(parseIdAtNodeRange(
                                    visitor.nodeRanges.get(i).asNodeMarker(), 0, StandardCharsets.UTF_16LE, csvPath))
                            .isEqualTo(String.valueOf(expectedIds[expectedIdIndex]));
                }
            }
        }

        @ParameterizedTest
        @MethodSource("idColTypes")
        void shouldEmitVisitNodeRangeForEachFileInFileGroup(IdColType idColType) throws IOException {
            var headerEntries = new Entry[] {idEntry("id", idColType.idType()), nonIdEntry("name")};
            Object[] expectedIds = idColType.ids().limit(4).toArray();
            // First file has the header (FileGroup convention); subsequent files do not.
            Path csvPath1 = writeCsv(headerEntries, """
                    %s,a
                    %s,b
                    """.formatted(expectedIds[0], expectedIds[1]));
            Path csvPath2 = writeCsvWithoutHeader("""
                    %s,c
                    %s,d
                    """.formatted(expectedIds[2], expectedIds[3]));

            try (var visitor =
                    processMultipleFilesInOneFileGroup(headerEntries, idColType.idType(), COMMAS, csvPath1, csvPath2)) {

                assertThat(visitor.nodeRanges).hasSize(2);
                assertThat(visitor.nodeRanges.get(0).nodeRangeIndex()).isZero();
                assertThat(visitor.nodeRanges.get(0).fileId()).isZero(); // First file
                assertThat(visitor.nodeRanges.get(0).byteOffsetOfFileChunk()).isZero();
                assertThat(visitor.nodeRanges.get(0).separatorsToSkip()).isEqualTo(2);
                // First file has a header on line 1; first data row is line 2.
                assertThat(visitor.nodeRanges.get(0).lineNumber()).isEqualTo(2);

                assertThat(visitor.nodeRanges.get(1).nodeRangeIndex()).isZero();
                assertThat(visitor.nodeRanges.get(1).fileId()).isOne(); // Second file
                assertThat(visitor.nodeRanges.get(1).byteOffsetOfFileChunk()).isZero();
                // No header in the second file -> the first row begins at the very start of the chunk.
                assertThat(visitor.nodeRanges.get(1).separatorsToSkip()).isZero();
                // No header in the second file -> the first data row is line 1.
                assertThat(visitor.nodeRanges.get(1).lineNumber()).isEqualTo(1);
            }
        }

        @ParameterizedTest
        @MethodSource("idColTypes")
        void shouldEmitOneVisitNodeRangeWhenRangeBoundaryAlignsWithFileBoundary(IdColType idColType)
                throws IOException {
            var headerEntries = new Entry[] {idEntry("id", idColType.idType()), nonIdEntry("name")};
            Object[] expectedIds = idColType.ids().limit(4).toArray();
            Path csvPath1 = writeCsv(headerEntries, """
                    %s,a
                    %s,b
                    """.formatted(expectedIds[0], expectedIds[1]));
            // File 2 begins at node id 2, which is also a range start with numNodesPerRange = 2.
            Path csvPath2 = writeCsvWithoutHeader("""
                    %s,c
                    %s,d
                    """.formatted(expectedIds[2], expectedIds[3]));

            try (var visitor = processMultipleFilesInOneFileGroup(
                    headerEntries,
                    idColType.idType(),
                    COMMAS,
                    NodeIdRange.fromNumRangesUnchecked(4, 2),
                    csvPath1,
                    csvPath2)) {

                // 2 ranges, 2 files. The range boundary at node 2 coincides with the start of file 2,
                // so we expect 2 emissions total (not 3): one for file1's first row (also range 0),
                // one for file2's first row (also range 1).
                assertThat(visitor.nodeRanges).hasSize(2);
                assertThat(visitor.nodeRanges.get(0).nodeRangeIndex()).isZero();
                assertThat(visitor.nodeRanges.get(0).fileId()).isZero(); // First file
                assertThat(visitor.nodeRanges.get(1).nodeRangeIndex()).isOne();
                assertThat(visitor.nodeRanges.get(1).fileId()).isOne(); // Second file
            }
        }

        @ParameterizedTest
        @MethodSource("idColTypes")
        void shouldEmitVisitNodeRangeForBoundaryInLaterFile(IdColType idColType) throws IOException {
            var headerEntries = new Entry[] {idEntry("id", idColType.idType()), nonIdEntry("name")};
            Object[] expectedIds = idColType.ids().limit(6).toArray();
            Path csvPath1 = writeCsv(headerEntries, """
                    %s,a
                    %s,b
                    %s,c
                    """.formatted(expectedIds[0], expectedIds[1], expectedIds[2]));
            Path csvPath2 = writeCsvWithoutHeader("""
                    %s,d
                    %s,e
                    %s,f
                    """.formatted(expectedIds[3], expectedIds[4], expectedIds[5]));

            // 3 ranges of 2 nodes each: range 0 starts at file1's row 1 (node 0), range 1 starts at
            // file1's row 3 (node 2), range 2 starts at file2's row 2 (node 4).
            try (var visitor = processMultipleFilesInOneFileGroup(
                    headerEntries,
                    idColType.idType(),
                    COMMAS,
                    NodeIdRange.fromNumRangesUnchecked(6, 3),
                    csvPath1,
                    csvPath2)) {

                // 3 range boundaries + 1 extra first-of-file emission for file2 (which doesn't coincide
                // with any range boundary, since node 3 starts file2 but ranges start at 0, 2, 4).
                assertThat(visitor.nodeRanges).hasSize(4);
                assertThat(visitor.nodeRanges.get(0).nodeRangeIndex()).isZero();
                assertThat(visitor.nodeRanges.get(0).fileId()).isZero(); // first-of-file1 + range 0
                assertThat(visitor.nodeRanges.get(1).nodeRangeIndex()).isOne();
                assertThat(visitor.nodeRanges.get(1).fileId()).isZero(); // range 1 (node 2)
                assertThat(visitor.nodeRanges.get(2).nodeRangeIndex()).isEqualTo(1);
                assertThat(visitor.nodeRanges.get(2).fileId()).isOne(); // first-of-file2
                assertThat(visitor.nodeRanges.get(3).nodeRangeIndex()).isEqualTo(2);
                assertThat(visitor.nodeRanges.get(3).fileId()).isOne(); // range 2 (node 4)

                // Round-trip the range-2 boundary specifically — it lies in file2.
                assertThat(parseIdAtNodeRange(
                                visitor.nodeRanges.get(3).asNodeMarker(),
                                0,
                                Charset.defaultCharset(),
                                csvPath1,
                                csvPath2))
                        .isEqualTo(String.valueOf(expectedIds[4]));
            }
        }

        @ParameterizedTest
        @MethodSource("idColTypes")
        void shouldEmitVisitNodeRangeForMultipleFileGroups(IdColType idColType) throws IOException {
            var headerEntries = new Entry[] {idEntry("id", idColType.idType()), nonIdEntry("name")};
            Object[] expectedIds = idColType.ids().limit(6).toArray();
            Path csvPath1 = writeCsv(headerEntries, """
                    %s,a
                    %s,b
                    %s,c
                    """.formatted(expectedIds[0], expectedIds[1], expectedIds[2]));
            Path csvPath2 = writeCsv(headerEntries, """
                    %s,d
                    %s,e
                    %s,f
                    """.formatted(expectedIds[3], expectedIds[4], expectedIds[5]));

            // 3 ranges of 2 nodes each: range 0 starts at file1's row 1 (node 0), range 1 starts at
            // file1's row 3 (node 2), range 2 starts at file2's row 2 (node 4).
            try (var visitor = processMultipleFileGroups(
                    headerEntries,
                    idColType.idType(),
                    COMMAS,
                    Charset.defaultCharset(),
                    NodeIdRange.fromNumRangesUnchecked(6, 3),
                    csvPath1,
                    csvPath2)) {

                // 3 range boundaries + 1 extra first-of-file emission for file2 (which doesn't coincide
                // with any range boundary, since node 3 starts file2 but ranges start at 0, 2, 4).
                assertThat(visitor.nodeRanges).hasSize(4);
                assertThat(visitor.nodeRanges.get(0).nodeRangeIndex()).isZero();
                assertThat(visitor.nodeRanges.get(0).fileId()).isZero(); // first-of-file1 + range 0
                assertThat(visitor.nodeRanges.get(1).nodeRangeIndex()).isOne();
                assertThat(visitor.nodeRanges.get(1).fileId()).isZero(); // range 1 (node 2)
                assertThat(visitor.nodeRanges.get(2).nodeRangeIndex()).isEqualTo(1);
                assertThat(visitor.nodeRanges.get(2).fileId()).isOne(); // first-of-file2
                assertThat(visitor.nodeRanges.get(3).nodeRangeIndex()).isEqualTo(2);
                assertThat(visitor.nodeRanges.get(3).fileId()).isOne(); // range 2 (node 4)

                // Round-trip the range-2 boundary specifically — it lies in file2.
                assertThat(parseIdAtNodeRange(
                                visitor.nodeRanges.get(3).asNodeMarker(),
                                0,
                                Charset.defaultCharset(),
                                csvPath1,
                                csvPath2))
                        .isEqualTo(String.valueOf(expectedIds[4]));
            }
        }

        @ParameterizedTest
        @MethodSource("idColTypes")
        void shouldReserveAnonymousNodeForEmptyId(IdColType idColType) throws IOException {
            var entries = new Entry[] {idEntry("id", idColType.idType()), nonIdEntry("name")};
            Object[] expectedIds = idColType.ids().limit(2).toArray();
            Path csvPath = writeCsv(entries, """
                    %s,Alice
                    ,Bob
                    %s,Carol
                    """.formatted(expectedIds[0], expectedIds[1]));

            try (IdCollectingVisitor visitor = processIds(csvPath, entries, idColType.idType())) {

                idColType.assertIds(visitor.ids, 2);
                assertThat(visitor.anonymousNodeCount).isEqualTo(1);
                assertThat(visitor.invalidIds).isEmpty();
            }
        }

        @Test
        void shouldReserveAnonymousNodeForQuotedEmptyIntegerId() throws IOException {
            var entries = new Entry[] {idEntry("id", IdType.INTEGER), nonIdEntry("name")};
            Path csvPath = writeCsv(entries, """
                    0,Alice
                    "",Bob
                    2,Carol
                    """);

            try (IdCollectingVisitor visitor = processIds(csvPath, entries, IdType.INTEGER)) {

                assertThat(visitor.ids).containsExactly(0L, 2L);
                assertThat(visitor.anonymousNodeCount).isEqualTo(1);
                assertThat(visitor.invalidIds).isEmpty();
            }
        }

        @Test
        void shouldNotReserveAnonymousNodeForWhitespaceOnlyIntegerId() throws IOException {
            var entries = new Entry[] {idEntry("id", IdType.INTEGER), nonIdEntry("name")};
            Path csvPath = writeCsv(entries, """
                    0,Alice
                    \s,Bob
                    2,Carol
                    """);

            try (IdCollectingVisitor visitor = processIds(csvPath, entries, IdType.INTEGER)) {

                assertThat(visitor.ids).containsExactly(0L, 2L);
                assertThat(visitor.anonymousNodeCount).isZero();
                assertThat(visitor.invalidIds)
                        .containsExactly(new IdCollectingVisitor.InvalidId(3, " ", EntityType.NODE));
            }
        }

        @Test
        void shouldReserveAnonymousNodeForWhitespaceOnlyIntegerIdWhenTrimmingStrings() throws IOException {
            var entries = new Entry[] {idEntry("id", IdType.INTEGER), nonIdEntry("name")};
            Path csvPath = writeCsv(entries, """
                    0,Alice
                    \s,Bob
                    2,Carol
                    """);

            try (IdCollectingVisitor visitor = processIds(
                    csvPath,
                    entries,
                    IdType.INTEGER,
                    Configuration.newBuilder().withTrimStrings(true).build())) {

                assertThat(visitor.ids).containsExactly(0L, 2L);
                assertThat(visitor.anonymousNodeCount).isEqualTo(1);
                assertThat(visitor.invalidIds).isEmpty();
            }
        }

        @Test
        void shouldBadCollectNonNumericIntegerNodeIdViaIdMappingReader() throws IOException {
            var entries = new Entry[] {idEntry("id", IdType.INTEGER), nonIdEntry("name")};
            Path csvPath = writeCsv(entries, """
                    1,Alice
                    notALong,Bob
                    2,Carol
                    """);

            try (IdCollectingVisitor visitor = processIds(csvPath, entries, IdType.INTEGER)) {

                // the two well-formed ids are read, the non-numeric one is bad-collected (reader does not throw)
                assertThat(visitor.ids).containsExactly(1L, 2L);
                assertThat(visitor.invalidIds)
                        .containsExactly(new IdCollectingVisitor.InvalidId(3, "notALong", EntityType.NODE));
            }
        }

        @ParameterizedTest
        @MethodSource("idColTypes")
        void shouldEmitVisitNodeRangeForAnonymousFirstNodeOfFile(IdColType idColType) throws IOException {
            var entries = new Entry[] {idEntry("id", idColType.idType()), nonIdEntry("name")};
            Object[] expectedIds = idColType.ids().limit(1).toArray();
            Path csvPath = writeCsv(entries, """
                    ,Alice
                    %s,Bob
                    """.formatted(expectedIds[0]));

            try (IdCollectingVisitor visitor = processIds(csvPath, entries, idColType.idType())) {

                assertThat(visitor.anonymousNodeCount).isEqualTo(1);
                idColType.assertIds(visitor.ids, 1);
                assertThat(visitor.nodeRanges).hasSize(1);
                assertThat(visitor.nodeRanges.getFirst().nodeRangeIndex()).isZero();
                // Header is line 1; the anonymous first data row is line 2.
                assertThat(visitor.nodeRanges.getFirst().lineNumber()).isEqualTo(2);
            }
        }

        @ParameterizedTest
        @MethodSource("idColTypes")
        void shouldReserveAnIdPerRowAndEmitNodeRangeForFileWithNoIdColumn(IdColType idColType) throws IOException {
            var entries = new Entry[] {nonIdEntry("firstName"), nonIdEntry("name")};
            Path csvPath = writeCsv(entries, """
                    Peter,Alice
                    Gwen,Bob
                    """);

            try (IdCollectingVisitor visitor = processIds(csvPath, entries, idColType.idType())) {

                assertThat(visitor.anonymousNodeCount).isEqualTo(2);
                assertThat(visitor.ids).isEmpty();
                assertThat(visitor.nodeRanges).hasSize(1);
                assertThat(visitor.nodeRanges.getFirst().nodeRangeIndex()).isZero();
                assertThat(visitor.nodeRanges.getFirst().fileId()).isZero();
                // Header is line 1; the first data row is line 2.
                assertThat(visitor.nodeRanges.getFirst().lineNumber()).isEqualTo(2);
            }
        }
    }

    // Make sure that this is bigger than the longest line in the test CSVs.
    @Nested
    class SmallChunkSize extends Base {

        public static final int CHUNK_SIZE = 80;

        @Override
        int chunkSize() {
            return CHUNK_SIZE;
        }

        @Test
        void shouldThrowCorrectlyIfFirstColumnAfterPerfectlyAlignedSplitIsTooBigIdColumn() throws IOException {
            var entries = new Header.Entry[] {
                // this is 80 chars (including newline):
                // ID:ID,NAME,X*68
                idEntry("ID", IdType.INTEGER), nonIdEntry("NAME"), nonIdEntry("X".repeat(68)),
            };

            // First line as also 80 chars, so the second line starts perfectly at the beginning of the buffer,
            // but then the id column is too big, and should throw with correct line number and file name.
            Path csvPath = writeCsv(entries, """
                    1,Peter,XXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXX
                                                                                                   %d ,Pörker,X
                    """.formatted(Long.MAX_VALUE));

            assertThatThrownBy(() -> processIds(csvPath, entries, IdType.STRING))
                    .isInstanceOf(BufferOverflowException.class)
                    .hasMessageContainingAll(
                            "Tried to read a field larger than buffer size",
                            "This field started at",
                            "%s:3".formatted(CSV_NAME));
        }

        @Test
        void shouldIndexAFinalChunkThatIsAllSeparators() throws IOException {
            var entries = new Entry[] {idEntry("a", IdType.STRING)};
            // A full chunk of separators without a trailing newline: the appended newline is one separator more
            // than the chunk has bytes.
            Path csvPath = Files.writeString(directory.file("separators.csv"), "\n" + ",".repeat(CHUNK_SIZE - 1));

            assertThatCode(() -> processIds(csvPath, entries, IdType.STRING)).doesNotThrowAnyException();
        }

        static Stream<Arguments> shouldProcessRowsOfAllLengthsUpToChunkSize() {
            return Stream.iterate(20, i -> i + 1)
                    .limit(CHUNK_SIZE - 20)
                    .flatMap(encoding -> Stream.of(idColTypes()).map(idColType -> Arguments.of(encoding, idColType)));
        }

        @ParameterizedTest
        @MethodSource
        void shouldProcessRowsOfAllLengthsUpToChunkSize(int rowLength, IdColType idColType) throws IOException {
            // Header does not match row length
            var entries = new Entry[] {idEntry("a", idColType.idType()), nonIdEntry("b")};

            int rows = 500;
            int idSize = 10;
            Object[] expectedIds = idColType.fixedSizeIds(idSize).limit(rows).toArray();

            String bigProp = "A".repeat(rowLength - idSize - 1);
            String csvContent = Stream.iterate(0, i -> i + 1)
                            .limit(rows)
                            .map(i -> "%s,%s".formatted(expectedIds[i], bigProp))
                            .reduce((a, b) -> a + "\n" + b)
                            .orElseThrow()
                    + "\n";

            Path csvPath = writeCsv(entries, csvContent);
            try (var visitor = processIds(csvPath, entries, idColType.idType())) {
                idColType.assertFixedSizeIds(visitor.ids, rows, idSize);
            }
        }

        @ParameterizedTest
        @MethodSource("shouldProcessRowsOfAllLengthsUpToChunkSize")
        void shouldProcessRowsOfAllLengthsUpToChunkSizeWithQuotes(int rowLength, IdColType idColType)
                throws IOException {
            // Header does not match row length
            var entries = new Entry[] {idEntry("a", idColType.idType()), nonIdEntry("b")};

            int rows = 500;
            int idSize = 10;
            Object[] expectedIds = idColType.fixedSizeIds(idSize).limit(rows).toArray();

            String bigProp = "\"" + "A".repeat(rowLength - idSize - 3) + "\"";
            String csvContent = Stream.iterate(0, i -> i + 1)
                            .limit(rows)
                            .map(i -> "%s,%s".formatted(expectedIds[i], bigProp))
                            .reduce((a, b) -> a + "\n" + b)
                            .orElseThrow()
                    + "\n";

            Path csvPath = writeCsv(entries, csvContent);
            try (var visitor = processIds(csvPath, entries, idColType.idType())) {
                idColType.assertFixedSizeIds(visitor.ids, rows, idSize);
            }
        }
    }

    @Nested
    class DefaultChunkSize extends Base {
        @Override
        int chunkSize() {
            return Configuration.Builder.DEFAULT_BUFFER_SIZE_IF_RESUMABLE;
        }

        // Too big for small chunk size.
        @ParameterizedTest
        @MethodSource("idColTypes")
        void shouldProduceIdsFromSingleColumnMassiveOtherData(IdColType idColType) throws IOException {
            var entries = new Entry[] {
                nonIdEntry("firstName"), nonIdEntry("lastName"), idEntry("superHeroName", idColType.idType()),
            };

            String bigProp = "A".repeat(1000);
            Object[] expectedIds = idColType.ids().limit(2).toArray();
            Path csvPath = writeCsv(entries, """
                Peter,%s,%s
                Peter,Pörker,%s
                """.formatted(bigProp, expectedIds[0], expectedIds[1]));
            try (var visitor = processIds(csvPath, entries, idColType.idType())) {
                idColType.assertIds(visitor.ids, 2);
            }
        }

        // The bad quoting leads to buffer overflows (because we interpret several rows as a single column)
        // in the small chunk size.
        @ParameterizedTest
        @MethodSource("idColTypes")
        void shouldBadCollectEverythingBetweenTwoRowsWithBadQuoting(IdColType idColType) throws IOException {
            var entries = new Entry[] {
                idEntry("id", idColType.idType()), nonIdEntry("col1"), nonIdEntry("col2"),
            };
            Object[] ids = idColType.ids().limit(7).toArray();
            Path csvPath = writeCsv(entries, """
                %s,val1,val2
                %s,ab"c,d"ef
                %s,val1,val"2
                %s,val1,val2
                %s,val1,val2
                %s,val"1,val2
                %s,val1,val2
                """.formatted(ids[0], ids[1], ids[2], ids[3], ids[4], ids[5], ids[6]));
            try (var visitor = processIds(csvPath, entries, idColType.idType())) {
                idColType.assertOnlyTheseIds(visitor.ids, 0, 1, 2, 6);
                // We only process the ID columns, so we don't detect the illegal quotes until later.
                // We detect "extra columns" caused by the wrong quoting though.
                assertThat(visitor.extraColumns).containsExactly(new IdCollectingVisitor.ExtraColumn(4, "val2"));
            }
        }
    }
}
