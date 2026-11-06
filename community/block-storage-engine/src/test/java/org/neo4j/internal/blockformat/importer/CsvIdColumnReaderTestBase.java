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
import static org.neo4j.csv.reader.Configuration.COMMAS;

import java.io.IOException;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import org.assertj.core.api.AbstractThrowableAssert;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.neo4j.batchimport.api.input.Collector;
import org.neo4j.batchimport.api.input.FileGroup;
import org.neo4j.batchimport.api.input.Group;
import org.neo4j.batchimport.api.input.IdType;
import org.neo4j.common.EntityType;
import org.neo4j.csv.reader.BufferOverflowException;
import org.neo4j.csv.reader.Configuration;
import org.neo4j.internal.batchimport.input.csv.Header;
import org.neo4j.internal.batchimport.input.csv.Header.Entry;
import org.neo4j.internal.blockformat.importer.CsvIdColumnReader.IdVisitor;

abstract class CsvIdColumnReaderTestBase extends AbstractCsvReaderTestBase {

    @ParameterizedTest
    @MethodSource("idColTypes")
    void shouldProduceIdsFromSingleColumnLast(IdColType idColType) throws IOException {
        var entries = new Entry[] {
            nonIdEntry("firstName"), nonIdEntry("lastName"), idEntry("superHeroName", idColType.idType()),
        };
        Object[] expectedIds = idColType.ids().limit(2).toArray();
        Path csvPath = writeCsv(entries, """
                Peter,Parker,%s
                Peter,Pörker,%s
                """.formatted(expectedIds[0], expectedIds[1]));
        var visitor = processIds(csvPath, entries, idColType.idType());
        idColType.assertIds(visitor.ids, 2);
    }

    @ParameterizedTest
    @MethodSource("idColTypes")
    void shouldProduceIdsFromSingleColumnFirst(IdColType idColType) throws IOException {
        var entries = new Entry[] {
            idEntry("heroNumber", idColType.idType()),
            nonIdEntry("firstName"),
            nonIdEntry("lastName"),
            nonIdEntry("superHeroName"),
        };
        Object[] expectedIds = idColType.ids().limit(2).toArray();
        Path csvPath = writeCsv(entries, """
                %s,Peter,Parker,Spiderman
                %s,Peter,Pörker,Spooderman
                """.formatted(expectedIds[0], expectedIds[1]));
        var visitor = processIds(csvPath, entries, idColType.idType());
        idColType.assertIds(visitor.ids, 2);
    }

    @ParameterizedTest
    @MethodSource("idColTypes")
    void shouldProduceIdsFromSingleColumnMiddle(IdColType idColType) throws IOException {
        var entries = new Entry[] {
            nonIdEntry("firstName"),
            idEntry("heroNumber", idColType.idType()),
            nonIdEntry("lastName"),
            nonIdEntry("superHeroName"),
        };
        Object[] expectedIds = idColType.ids().limit(2).toArray();
        Path csvPath = writeCsv(entries, """
                Peter,%s,Parker,Spiderman
                Peter,%s,Pörker,Spooderman
                """.formatted(expectedIds[0], expectedIds[1]));
        var visitor = processIds(csvPath, entries, idColType.idType());
        idColType.assertIds(visitor.ids, 2);
    }

    @Test
    void shouldFailIfSingleIdColumnTooLarge() throws IOException {
        var entries = new Entry[] {
            nonIdEntry("firstName"), nonIdEntry("lastName"), idEntry("superHeroName", IdType.STRING),
        };

        String bigId = "A".repeat(100_000);
        Path csvPath = writeCsv(entries, """
                Peter,Parker,Spiderman
                Peter,Pörker,%s
                """.formatted(bigId));
        assertThatThrownBy(() -> processIds(csvPath, entries, IdType.STRING))
                .isInstanceOf(BufferOverflowException.class)
                .hasMessageContainingAll(
                        "Tried to read a field larger than buffer size",
                        "This field started at",
                        "%s:3".formatted(CSV_NAME));
    }

    static Stream<Arguments> shouldSupportEncodingsWithLotsOfSpecialCharacters() {
        return Stream.concat(Stream.of(Charset.forName("Shift_JIS")), Stream.of(capableEncodings()))
                .flatMap(encoding -> Stream.of(idColTypes()).map(idColType -> Arguments.of(encoding, idColType)));
    }

    @ParameterizedTest
    @MethodSource
    void shouldSupportEncodingsWithLotsOfSpecialCharacters(Charset encoding, IdColType idColType) throws IOException {
        var entries = new Entry[] {
            nonIdEntry("firstName"), nonIdEntry("lastName"), idEntry("superHeroName", idColType.idType()),
        };

        // ｶ needs one byte in Shift_JIS but 3 bytes in UTF8. If we don't be careful when stitching
        // that we don't read too much into the encoded buffer, we will get overflows.
        Object[] expectedIds = idColType.ids().limit(7).toArray();
        Path csvPath = writeCsv(
                entries,
                """
                ｶｶｶｶｶｶｶｶｶｶ,ｶｶｶｶｶｶｶｶｶｶ,%s
                ｶｶｶｶｶｶｶｶｶｶ,ｶｶｶｶｶｶｶｶｶｶ,%s
                ｶｶｶｶｶｶｶｶｶｶ,ｶｶｶｶｶｶｶｶｶｶ,%s
                ｶｶｶｶｶｶｶｶｶｶ,ｶｶｶｶｶｶｶｶｶｶ,%s
                ｶｶｶｶｶｶｶｶｶｶ,ｶｶｶｶｶｶｶｶｶｶ,%s
                ｶｶｶｶｶｶｶｶｶｶ,ｶｶｶｶｶｶｶｶｶｶ,%s
                ｶｶｶｶｶｶｶｶｶｶ,ｶｶｶｶｶｶｶｶｶｶ,%s
                """.formatted(
                                expectedIds[0],
                                expectedIds[1],
                                expectedIds[2],
                                expectedIds[3],
                                expectedIds[4],
                                expectedIds[5],
                                expectedIds[6]),
                encoding);
        var visitor = processIds(csvPath, entries, idColType.idType(), encoding);
        idColType.assertIds(visitor.ids, 7);
    }

    @ParameterizedTest
    @MethodSource("capableEncodings")
    void shouldSupportAllStandardEncodingsWithSpecialCharacters(Charset encoding) throws IOException {
        var entries = new Entry[] {
            nonIdEntry("firstName"), nonIdEntry("lastName"), idEntry("superHeroName", IdType.STRING),
        };
        String[] expectedIds = {"Sp\uD83D\uDCA5der", "Sp\uD83C\uDF4Coder"};
        Path csvPath = writeCsv(entries, """
                Peter,P\uD83E\uDDB8rker,%s
                Peter,"P\uD83E\uDDB8rker",%s
                """.formatted(expectedIds[0], expectedIds[1]), encoding);
        var visitor = processIds(csvPath, entries, IdType.STRING, encoding);
        assertThat(visitor.ids).containsExactly(expectedIds);
    }

    @ParameterizedTest
    @MethodSource("allStandardEncodingsAndIdTypes")
    void shouldSupportAllStandardEncodings(Charset encoding, IdColType idColType) throws IOException {
        var entries = new Entry[] {
            nonIdEntry("firstName"), nonIdEntry("lastName"), idEntry("superHeroName", idColType.idType()),
        };
        Object[] expectedIds = idColType.ids().limit(2).toArray();
        Path csvPath = writeCsv(entries, """
                Pet,Par,%s
                Per,"ker",%s
                """.formatted(expectedIds[0], expectedIds[1]), encoding);
        var visitor = processIds(csvPath, entries, idColType.idType(), encoding);
        idColType.assertIds(visitor.ids, 2);
    }

    @Test
    void shouldProduceIdsFromStringsInMultiColumn() throws IOException {
        var entries = new Entry[] {
            nonIdEntry("firstName"),
            nonIdEntry("lastName"),
            idEntry("superHeroName", IdType.STRING),
            idEntry("superHeroNickName", IdType.STRING),
        };
        String[] expectedIds = {"Spiderman" + '\u0007' + "Spidey", "Spooderman" + '\u0007' + "Spidey"};
        Path csvPath = writeCsv(entries, """
                Peter,Parker,Spiderman,Spidey
                Peter,Pörker,Spooderman,Spidey
                """);
        var visitor = processIds(csvPath, entries, IdType.STRING);
        assertThat(visitor.ids).containsExactly(expectedIds);
    }

    @Test
    void shouldProduceIdsFromStringsInMultiColumn2() throws IOException {
        var entries = new Entry[] {
            idEntry("superHeroName", IdType.STRING),
            nonIdEntry("firstName"),
            nonIdEntry("lastName"),
            idEntry("superHeroNickName", IdType.STRING),
        };
        String[] expectedIds = {"Spiderman" + '\u0007' + "Spidey", "Spooderman" + '\u0007' + "Spidey"};
        Path csvPath = writeCsv(entries, """
                Spiderman,Peter,Parker,Spidey
                Spooderman,Peter,Pörker,Spidey
                """);
        var visitor = processIds(csvPath, entries, IdType.STRING);
        assertThat(visitor.ids).containsExactly(expectedIds);
    }

    @Test
    void shouldProduceIdsFromStringsTrimmed() throws IOException {
        var entries = new Entry[] {
            nonIdEntry("firstName"), nonIdEntry("lastName"), idEntry("superHeroName", IdType.STRING),
        };
        String[] expectedIds = {"   Spiderman ", "    Spooderman    "};
        Path csvPath = writeCsv(entries, """
                Peter,Parker,%s
                Peter,Pörker,%s
                """.formatted(expectedIds[0], expectedIds[1]));
        var visitor = processIds(
                csvPath,
                entries,
                IdType.STRING,
                Configuration.newBuilder().withTrimStrings(true).build());
        assertThat(visitor.ids)
                .containsExactly(Arrays.stream(expectedIds).map(String::trim).toArray(String[]::new));
    }

    @Test
    void shouldProduceIdsFromStringsEscapedQuotes() throws IOException {
        // """id""" -> "id"
        var entries = new Entry[] {
            nonIdEntry("firstName"), nonIdEntry("lastName"), idEntry("superHeroName", IdType.STRING),
        };
        Path csvPath = writeCsv(entries, """
                Peter,Parker,""\"Spiderman\"""
                Peter,Pörker,""\"Spooderman\"""
                """);
        var visitor = processIds(csvPath, entries, IdType.STRING);
        assertThat(visitor.ids).containsExactly("\"Spiderman\"", "\"Spooderman\"");
    }

    @Test
    void escapedQuotesInQuotedString() throws IOException {
        var entries = new Entry[] {
            nonIdEntry("firstName"), nonIdEntry("lastName"), idEntry("superHeroName", IdType.STRING),
        };
        Path csvPath = writeCsv(entries, """
                Peter,Parker,"Spi""dey"
                Peter,Pörker,Spooderman
                """);
        var visitor = processIds(csvPath, entries, IdType.STRING);
        assertThat(visitor.ids).containsExactly("Spi\"dey", "Spooderman");
    }

    @Test
    void legacyEscapedQuotesInQuotedString() throws IOException {
        var entries = new Entry[] {
            nonIdEntry("firstName"), nonIdEntry("lastName"), idEntry("superHeroName", IdType.STRING),
        };
        Path csvPath = writeCsv(entries, """
                Peter,Parker,"Spi\\"dey"
                Peter,Pörker,Spooderman
                """);
        var visitor = processIds(
                csvPath,
                entries,
                IdType.STRING,
                Configuration.newBuilder().withLegacyStyleQuoting(true).build());
        assertThat(visitor.ids).containsExactly("Spi\"dey", "Spooderman");
    }

    @Test
    void badLegacyEscapedQuotesInQuotedStringSurprisinglyWorks() throws IOException {
        var entries = new Entry[] {
            nonIdEntry("firstName"), nonIdEntry("lastName"), idEntry("superHeroName", IdType.STRING),
        };
        Path csvPath = writeCsv(entries, """
                Peter,Parker,"Spi\\dey"
                Peter,Pörker,Spooderman
                """);
        var visitor = processIds(
                csvPath,
                entries,
                IdType.STRING,
                Configuration.newBuilder().withLegacyStyleQuoting(true).build());
        assertThat(visitor.ids).containsExactly("Spi\\dey", "Spooderman");
    }

    @Test
    void badLegacyEscapedQuotesInQuotedStringSurprisinglyWorksV2() throws IOException {
        var entries = new Entry[] {
            nonIdEntry("firstName"), nonIdEntry("lastName"), idEntry("superHeroName", IdType.STRING),
        };
        Path csvPath = writeCsv(entries, """
                Peter,Parker,"Spi\\\\dey"
                Peter,Pörker,Spooderman
                """);
        var visitor = processIds(
                csvPath,
                entries,
                IdType.STRING,
                Configuration.newBuilder().withLegacyStyleQuoting(true).build());
        assertThat(visitor.ids).containsExactly("Spi\\dey", "Spooderman");
    }

    @Test
    void shouldProduceIdsWithLegacyEscaping() throws IOException {
        var entries = new Entry[] {
            nonIdEntry("firstName"), nonIdEntry("lastName"), idEntry("superHeroName", IdType.STRING),
        };
        Path csvPath = writeCsv(entries, """
                Peter,Parker,"\\"Spiderman\\""
                Peter,Pörker,"\\"Spooderman\\""
                """);
        var visitor = processIds(
                csvPath,
                entries,
                IdType.STRING,
                Configuration.newBuilder().withLegacyStyleQuoting(true).build());

        // assert that the last element of the ids is not '\r'
        assertThat(visitor.ids).containsExactly("\"Spiderman\"", "\"Spooderman\"");
    }

    @Test
    void shouldStillRemoveCarriageReturnWithoutTrimming() throws IOException {
        var entries = new Entry[] {
            nonIdEntry("firstName"), nonIdEntry("lastName"), idEntry("superHeroName", IdType.STRING),
        };
        Path csvPath = writeCsv(entries, """
                Peter,Parker,Spiderman\r
                Peter,Pörker,Spooderman\r
                """);
        var visitor = processIds(csvPath, entries, IdType.STRING);

        // assert that the last element of the ids is not '\r'
        assertThat(visitor.ids).allSatisfy(id -> assertThat((String) id).doesNotContain("\r"));
    }

    @Test
    void shouldProduceIdsFromIntegersInSingleColumnNegativeIds() throws IOException {
        var entries = new Entry[] {
            nonIdEntry("firstName"),
            nonIdEntry("lastName"),
            nonIdEntry("superHeroName"),
            idEntry("heroNumber", IdType.INTEGER),
        };
        Long[] expectedIds = {-1L, -2L};
        Path csvPath = writeCsv(entries, """
                Peter,Parker,Spiderman,%d
                Peter,Pörker,Spooderman,%d
                """.formatted(expectedIds[0], expectedIds[1]));
        var visitor = processIds(csvPath, entries, IdType.INTEGER);
        assertThat(visitor.ids).containsExactly(expectedIds);
    }

    @Test
    void shouldBadCollectInvalidIntIdColumnFirst() throws IOException {
        var entries = new Entry[] {
            idEntry("heroNumber", IdType.INTEGER), nonIdEntry("firstName"),
        };
        Long[] expectedIds = {1L, 3L};
        String[] badIds = {"ImANumberIPromise", "  -   "};
        Path csvPath = writeCsv(entries, """
                %d,Peter
                %s,Peter
                %s,Peter
                %d,Peter
                """.formatted(expectedIds[0], badIds[0], badIds[1], expectedIds[1]));

        IdCollectingVisitor collectingVisitor = processIds(csvPath, entries, IdType.INTEGER);
        assertThat(collectingVisitor.ids).containsExactly(expectedIds);
        assertThat(collectingVisitor.invalidIds)
                .containsExactly(
                        new IdCollectingVisitor.InvalidId(3, badIds[0], EntityType.NODE),
                        new IdCollectingVisitor.InvalidId(4, badIds[1], EntityType.NODE));
    }

    @Test
    void shouldBadCollectInvalidIntIdColumnLast() throws IOException {
        var entries = new Entry[] {
            nonIdEntry("firstName"), idEntry("heroNumber", IdType.INTEGER),
        };
        Long[] expectedIds = {1L, 3L};
        String[] badIds = {"ImANumberIPromise", "  -   "};
        Path csvPath = writeCsv(entries, """
                Peter,%d
                Peter,%s
                Peter,%s
                Peter,%d
                """.formatted(expectedIds[0], badIds[0], badIds[1], expectedIds[1]));

        IdCollectingVisitor collectingVisitor = processIds(csvPath, entries, IdType.INTEGER);
        assertThat(collectingVisitor.ids).containsExactly(expectedIds);
        assertThat(collectingVisitor.invalidIds)
                .containsExactly(
                        new IdCollectingVisitor.InvalidId(3, badIds[0], EntityType.NODE),
                        new IdCollectingVisitor.InvalidId(4, badIds[1], EntityType.NODE));
    }

    @Test
    void shouldProduceIdsFromIntegersInSingleColumnWithSpaces() throws IOException {
        var entries = new Entry[] {
            nonIdEntry("firstName"),
            nonIdEntry("lastName"),
            nonIdEntry("superHeroName"),
            idEntry("heroNumber", IdType.INTEGER),
        };
        Long[] expectedIds = {1L, 2L};
        Path csvPath = writeCsv(entries, """
                Peter,Parker,Spiderman,         %d\s
                Peter,Pörker,Spooderman,    %d  \s
               """.formatted(expectedIds[0], expectedIds[1]));
        var visitor = processIds(csvPath, entries, IdType.INTEGER);
        assertThat(visitor.ids).containsExactly(expectedIds);
    }

    @Test
    void shouldProduceIdsFromIntegersInSingleColumnWithSpacesInMiddle() throws IOException {
        var entries = new Entry[] {
            nonIdEntry("firstName"),
            idEntry("heroNumber", IdType.INTEGER),
            nonIdEntry("lastName"),
            nonIdEntry("superHeroName")
        };
        Long[] expectedIds = {1L, 2L};
        Path csvPath = writeCsv(entries, """
                Peter,       %d  ,Parker,Spiderman
                Peter,  %d    ,Pörker,Spooderman
                """.formatted(expectedIds[0], expectedIds[1]));
        var visitor = processIds(csvPath, entries, IdType.INTEGER);
        assertThat(visitor.ids).containsExactly(expectedIds);
    }

    @Test
    void shouldAllowNoIDColumn() throws IOException {
        var entries = new Entry[] {nonIdEntry("firstName"), nonIdEntry("lastName"), nonIdEntry("superHeroName")};
        Path csvPath = writeCsv(entries, """
                Peter,Parker,Spiderman
                Peter,Pörker,Spooderman
                """);
        var visitor = processIds(csvPath, entries, IdType.INTEGER);
        assertThat(visitor.ids).isEmpty();
    }

    @Test
    void shouldThrowOnMissingClosingQuoteAtTheEnd() throws IOException {
        var entries = new Entry[] {
            nonIdEntry("firstName"), nonIdEntry("lastName"), idEntry("superHeroName", IdType.STRING),
        };
        Path csvPath = writeCsv(entries, """
                    Peter,Parker,"Spiderman"
                    Peter,Pörker,"Spooderman
                    """);
        assertOnClosingQuote(assertThatThrownBy(() -> processIds(csvPath, entries, IdType.STRING)), 86);
    }

    @Test
    void shouldThrowOnMissingClosingQuote() throws IOException {
        var entries = new Entry[] {
            nonIdEntry("firstName"), nonIdEntry("lastName"), idEntry("superHeroName", IdType.STRING),
        };
        Path csvPath = writeCsv(entries, """
                    AAAAAA,BBBBBB,CCCCC
                    DDDDDD,EEEEEE,FFFFFF
                    GGGGGG,HHHHHH,IIIIII
                    JJJJJJ,KKKKKK,LLLLLL
                    MMMMMM,NNNNNN,OOOOOO
                    Peter,Parker,"S
                    P,P,"Sp"
                    """);
        assertOnClosingQuote(assertThatThrownBy(() -> processIds(csvPath, entries, IdType.STRING)), 156);
    }

    @Test
    void shouldThrowOnMissingClosingOnNonIdColumn() throws IOException {
        var entries = new Entry[] {
            nonIdEntry("firstName"), idEntry("lastName", IdType.STRING), nonIdEntry("superHeroName"),
        };
        Path csvPath = writeCsv(entries, """
                    Peter,Parker,"Spiderman
                    Peter,Pörker,"Spooderman"
                    """);
        assertOnClosingQuote(assertThatThrownBy(() -> processIds(csvPath, entries, IdType.STRING)), 60);
    }

    @Test
    void shouldWorkWithMultiLineIds() throws IOException {
        var entries = new Entry[] {
            nonIdEntry("firstName"), nonIdEntry("lastName"), idEntry("superHeroName", IdType.STRING),
        };
        String multiLineEntry = "Spi\nderman,row 2";
        String normalEntry = "Spooderman";
        Path csvPath = writeCsv(entries, """
                    Peter,Parker,"%s"
                    Peter,Pörker,%s
                    """.formatted(multiLineEntry, normalEntry));
        IdCollectingVisitor collectingVisitor = processIds(
                csvPath,
                entries,
                IdType.STRING,
                Configuration.newBuilder()
                        .withLegacyMultilineBehaviour(EntityType.NODE)
                        .build());
        assertThat(collectingVisitor.ids).containsExactly(multiLineEntry, normalEntry);
    }

    @Test
    void shouldWorkWithMultiLineEntriesInNonIdColumn() throws IOException {
        var entries = new Entry[] {
            nonIdEntry("firstName"), idEntry("lastName", IdType.STRING), nonIdEntry("superHeroName"),
        };
        String multiLineEntry = "Spiderman\nSpiderman on row 2";
        String normalEntry = "Spooderman";
        Path csvPath = writeCsv(entries, """
                    Peter,Parker,"%s"
                    Peter,Pörker,%s
                    """.formatted(multiLineEntry, normalEntry));
        IdCollectingVisitor collectingVisitor = processIds(
                csvPath,
                entries,
                IdType.STRING,
                Configuration.newBuilder()
                        .withLegacyMultilineBehaviour(EntityType.NODE)
                        .build());
        assertThat(collectingVisitor.ids).containsExactly("Parker", "Pörker");
    }

    @ParameterizedTest
    @MethodSource("allStandardEncodingsAndIdTypes")
    void shouldWorkWhenProcessingMoreThanOneFileWithStandardEncodings(Charset encoding, IdColType idColType)
            throws IOException {
        Entry[] headerEntries = new Entry[] {
            nonIdEntry("firstName"), nonIdEntry("lastName"), idEntry("superHeroName", idColType.idType()),
        };
        Object[] expectedIds = idColType.ids().limit(4).toArray();
        Path csvPath1 = writeCsv(headerEntries, """
                Pet,Par,%s
                Per,"ker",%s
                """.formatted(expectedIds[0], expectedIds[1]), encoding);
        Path csvPath2 = writeCsv(headerEntries, """
                Pet,Par,%s
                Per,"ker",%s
                """.formatted(expectedIds[2], expectedIds[3]), encoding);

        var visitor =
                processMultipleFileGroups(headerEntries, idColType.idType(), COMMAS, encoding, csvPath1, csvPath2);

        idColType.assertIds(visitor.ids, 4);
    }

    static Stream<Arguments> allStandardEncodingsAndIdTypes() {
        return Stream.of(allEncodings())
                .flatMap(encoding -> Stream.of(idColTypes()).map(idColType -> Arguments.of(encoding, idColType)));
    }

    @ParameterizedTest
    @MethodSource("idColTypes")
    void shouldWorkWhenProcessingMoreThanOneFileInAFileGroup(IdColType idColType) throws IOException {
        Entry[] headerEntries = new Entry[] {
            nonIdEntry("firstName"), nonIdEntry("lastName"), idEntry("superHeroName", idColType.idType()),
        };
        Object[] expectedIds = idColType.ids().limit(4).toArray();
        Path csvPath1 = writeCsv(headerEntries, """
                Pet,Par,%s
                Per,"ker",%s
                """.formatted(expectedIds[0], expectedIds[1]));
        Path csvPath2 = writeCsvWithoutHeader("""
                Pet,Par,%s
                Per,"ker",%s
                """.formatted(expectedIds[2], expectedIds[3]));

        var visitor = processMultipleFilesInOneFileGroup(headerEntries, idColType.idType(), COMMAS, csvPath1, csvPath2);

        idColType.assertIds(visitor.ids, 4);
    }

    @ParameterizedTest
    @MethodSource("idColTypes")
    void shouldWorkWithSeparateHeaderFile(IdColType idColType) throws IOException {
        Entry[] headerEntries = new Entry[] {
            nonIdEntry("firstName"), nonIdEntry("lastName"), idEntry("superHeroName", idColType.idType()),
        };
        Object[] expectedIds = idColType.ids().limit(4).toArray();
        Path csvPath1 = writeCsv(headerEntries, "");
        Path csvPath2 =
                writeCsvWithoutHeader("""
                Pet,Par,%s
                Per,"ker",%s
                Pet,Par,%s
                Per,"ker",%s
                """.formatted(expectedIds[0], expectedIds[1], expectedIds[2], expectedIds[3]));

        var visitor = processMultipleFilesInOneFileGroup(headerEntries, idColType.idType(), COMMAS, csvPath1, csvPath2);

        idColType.assertIds(visitor.ids, 4);
    }

    @ParameterizedTest
    @MethodSource("idColTypes")
    void shouldWorkWithSeparateHeaderFileAndGetRowNumberCorrectlyInErrors(IdColType idColType) throws IOException {
        Entry[] headerEntries = new Entry[] {
            nonIdEntry("firstName"), nonIdEntry("lastName"), idEntry("superHeroName", idColType.idType()),
        };
        Object[] expectedIds = idColType.ids().limit(5).toArray();
        Path csvPath1 = writeCsv(headerEntries, "");
        Path csvPath2 = writeCsvWithoutHeader("""
                Pet,Par,%s
                Per,"ker",%s
                """.formatted(expectedIds[0], expectedIds[1]));
        Path csvPath3 = writeCsvWithoutHeader(
                """
                Pet,Par,%s
                Per,"ker",%s
                Pet,Par,%s
                Per,"ker",%s
                """.formatted(expectedIds[2], expectedIds[3], "1".repeat(100_000), expectedIds[4]));

        assertThatThrownBy(() -> processMultipleFilesInOneFileGroup(
                        headerEntries, idColType.idType(), COMMAS, csvPath1, csvPath2, csvPath3))
                .isInstanceOf(BufferOverflowException.class)
                .hasMessageContainingAll(
                        "Tried to read a field larger than buffer size",
                        "This field started at",
                        "%s:3".formatted(CSV_NAME));
    }

    @ParameterizedTest
    @MethodSource("idColTypes")
    void shouldAllowExtraColumnsInARow(IdColType idColType) throws IOException {
        var entries = new Entry[] {
            nonIdEntry("firstName"), idEntry("lastName", idColType.idType()), nonIdEntry("superHeroName"),
        };
        Object[] expectedIds = idColType.ids().limit(3).toArray();
        Path csvPath = writeCsv(entries, """
                Peter,%s,Parker,this is rubbish,this too
                Peter,%s,Pörker
                Peter,%s,Pürker,last line
                """.formatted(expectedIds[0], expectedIds[1], expectedIds[2]));
        var visitor = processIds(csvPath, entries, idColType.idType());
        idColType.assertIds(visitor.ids, 3);
        assertThat(visitor.extraColumns)
                .containsExactly(
                        new IdCollectingVisitor.ExtraColumn(2, "this is rubbish"),
                        new IdCollectingVisitor.ExtraColumn(2, "this too"),
                        new IdCollectingVisitor.ExtraColumn(4, "last line"));
    }

    @ParameterizedTest
    @MethodSource("idColTypes")
    void shouldAllowExtraColumnsInARowLastColumnIsId(IdColType idColType) throws IOException {
        var entries = new Entry[] {
            nonIdEntry("firstName"), nonIdEntry("lastName"), idEntry("superHeroName", idColType.idType()),
        };
        Object[] expectedIds = idColType.ids().limit(3).toArray();
        Path csvPath = writeCsv(entries, """
                Peter,Parker,%s,this is rubbish,this too
                Peter,Pörker,%s
                Peter,Pürker,%s,last line
                """.formatted(expectedIds[0], expectedIds[1], expectedIds[2]));
        var visitor = processIds(csvPath, entries, idColType.idType());
        idColType.assertIds(visitor.ids, 3);
        assertThat(visitor.extraColumns)
                .containsExactly(
                        new IdCollectingVisitor.ExtraColumn(2, "this is rubbish"),
                        new IdCollectingVisitor.ExtraColumn(2, "this too"),
                        new IdCollectingVisitor.ExtraColumn(4, "last line"));
    }

    @ParameterizedTest
    @MethodSource("idColTypes")
    void shouldAllowFewerColumnsInARow(IdColType idColType) throws IOException {
        var entries = new Entry[] {
            nonIdEntry("firstName"), idEntry("lastName", idColType.idType()), nonIdEntry("superHeroName"),
        };
        Object[] expectedIds = idColType.ids().limit(3).toArray();
        Path csvPath = writeCsv(entries, """
                Peter,%s
                Päter,%s,Pörker
                Pöter,%s
                """.formatted(expectedIds[0], expectedIds[1], expectedIds[2]));
        var visitor = processIds(csvPath, entries, idColType.idType());
        idColType.assertIds(visitor.ids, 3);
    }

    @Test
    void shouldAllowFewerColumnsInARowMissingIdEntry() throws IOException {
        var entries = new Entry[] {
            nonIdEntry("firstName"), idEntry("lastName", IdType.STRING), idEntry("superHeroName", IdType.STRING),
        };
        String[] expectedIds = {"Spiderman" + '\u0007' + "Spidey", "Parker", "Spooderman" + '\u0007' + "Spidey"};
        Path csvPath = writeCsv(entries, """
                Peter
                Päter,Spiderman,Spidey
                Pöter,Parker
                Ppter,Spooderman,Spidey
                """);
        var visitor = processIds(csvPath, entries, IdType.STRING);
        // The row with no id columns at all is anonymous; the row that ends after the first id column keys on that
        // single part rather than on a composite with an empty tail.
        assertThat(visitor.ids).containsExactlyInAnyOrder(expectedIds);
    }

    @ParameterizedTest
    @MethodSource("idColTypes")
    void shouldAllowMissingIdColInSomeRows(IdColType idColType) throws IOException {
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
        var visitor = processIds(csvPath, entries, idColType.idType());
        idColType.assertIds(visitor.ids, 2);
    }

    @ParameterizedTest
    @MethodSource("idColTypes")
    void shouldVisitAnonymousNodeForMissingTrailingIdColumn(IdColType idColType) throws IOException {
        var entries = new Entry[] {
            nonIdEntry("firstName"), nonIdEntry("lastName"), idEntry("heroId", idColType.idType()),
        };
        Object[] expectedIds = idColType.ids().limit(1).toArray();
        Path csvPath = writeCsv(entries, """
                Peter,Parker,%s
                Gwen,Stacy
                Miles,Morales
                """.formatted(expectedIds[0]));
        var visitor = processIds(csvPath, entries, idColType.idType());
        idColType.assertIds(visitor.ids, 1);
        assertThat(visitor.anonymousNodeCount).isEqualTo(2);
    }

    @ParameterizedTest
    @MethodSource("idColTypes")
    void shouldTreatEmptyIdColumnAsNoIdRatherThanInvalidId(IdColType idColType) throws IOException {
        var entries = new Entry[] {idEntry("id", idColType.idType()), nonIdEntry("name")};
        Object[] expectedIds = idColType.ids().limit(2).toArray();
        Path csvPath = writeCsv(entries, """
                %s,Alice
                ,Bob
                %s,Carol
                """.formatted(expectedIds[0], expectedIds[1]));
        var visitor = processIds(csvPath, entries, idColType.idType());
        idColType.assertIds(visitor.ids, 2);
        assertThat(visitor.invalidIds).isEmpty();
    }

    @ParameterizedTest
    @MethodSource("idColTypes")
    void shouldTreatEmptyLastIdColumnWithWindowsLineEndingsAsNoId(IdColType idColType) throws IOException {
        var entries = new Entry[] {nonIdEntry("name"), idEntry("id", idColType.idType())};
        Object[] expectedIds = idColType.ids().limit(2).toArray();
        Path csvPath = writeCsv(entries, """
                Alice,%s\r
                Bob,\r
                Carol,%s\r
                """.formatted(expectedIds[0], expectedIds[1]));
        var visitor = processIds(csvPath, entries, idColType.idType());
        idColType.assertIds(visitor.ids, 2);
        assertThat(visitor.invalidIds).isEmpty();
    }

    @Test
    void shouldTreatQuotedEmptyIntegerIdAsNoId() throws IOException {
        var entries = new Entry[] {idEntry("id", IdType.INTEGER), nonIdEntry("name")};
        Path csvPath = writeCsv(entries, """
                1,Alice
                "",Bob
                2,Carol
                """);
        var visitor = processIds(csvPath, entries, IdType.INTEGER);
        assertThat(visitor.ids).containsExactly(1L, 2L);
        assertThat(visitor.invalidIds).isEmpty();
    }

    @ParameterizedTest(name = "trimStrings={0} id=<{1}> valid={2}")
    @MethodSource("quotedIntegerIdsWithSpaces")
    void shouldParseQuotedIntegerIdWithSpaces(boolean trimStrings, String id, boolean valid, long expectedId)
            throws IOException {
        var entries = new Entry[] {idEntry("id", IdType.INTEGER), nonIdEntry("name")};
        Path csvPath = writeCsv(entries, id + ",Bob");
        var visitor = processIds(
                csvPath,
                entries,
                IdType.INTEGER,
                Configuration.newBuilder().withTrimStrings(trimStrings).build());
        if (valid) {
            assertThat(visitor.ids).containsExactly(expectedId);
            assertThat(visitor.invalidIds).isEmpty();
        } else {
            assertThat(visitor.ids).isEmpty();
            assertThat(visitor.invalidIds).hasSize(1);
        }
    }

    /**
     * Mirrors {@code CsvInputTest.quotedIntegerIdsWithSpaces}; with trimming, whitespace around the value is dropped
     * before the quotes are recognised, and without trimming a quote must be the very first character with nothing
     * after the closing quote. Whitespace inside the quotes is always tolerated.
     */
    private static Stream<Arguments> quotedIntegerIdsWithSpaces() {
        return Stream.of(
                Arguments.of(true, "\"2\"", true, 2L),
                Arguments.of(true, " \"2\"", true, 2L),
                Arguments.of(true, "\"2\" ", true, 2L),
                Arguments.of(true, "\" 2 \"", true, 2L),
                Arguments.of(true, " \" 2 \" ", true, 2L),
                Arguments.of(true, " 2 ", true, 2L),
                Arguments.of(false, "\"2\"", true, 2L),
                Arguments.of(false, "\" 2 \"", true, 2L),
                Arguments.of(false, " 2 ", true, 2L),
                Arguments.of(false, " \"2\"", false, 0L),
                Arguments.of(false, " \" 2 \" ", false, 0L),
                Arguments.of(false, " \"2\" ", false, 0L));
    }

    @Test
    void shouldReportWhitespaceOnlyIntegerIdAsInvalid() throws IOException {
        var entries = new Entry[] {idEntry("id", IdType.INTEGER), nonIdEntry("name")};
        Path csvPath = writeCsv(entries, """
                1,Alice
                \s,Bob
                2,Carol
                """);
        var visitor = processIds(csvPath, entries, IdType.INTEGER);
        assertThat(visitor.ids).containsExactly(1L, 2L);
        assertThat(visitor.invalidIds).containsExactly(new IdCollectingVisitor.InvalidId(3, " ", EntityType.NODE));
    }

    @Test
    void shouldTreatWhitespaceOnlyIntegerIdAsNoIdWhenTrimmingStrings() throws IOException {
        var entries = new Entry[] {idEntry("id", IdType.INTEGER), nonIdEntry("name")};
        Path csvPath = writeCsv(entries, """
                1,Alice
                \s,Bob
                2,Carol
                """);
        var visitor = processIds(
                csvPath,
                entries,
                IdType.INTEGER,
                Configuration.newBuilder().withTrimStrings(true).build());
        assertThat(visitor.ids).containsExactly(1L, 2L);
        assertThat(visitor.invalidIds).isEmpty();
    }

    @ParameterizedTest
    @MethodSource("idColTypes")
    void shouldReportCorrectGroupWithSingleFileGroupSingleIdColumn(IdColType idColType) throws IOException {
        var entries = new Entry[] {
            nonIdEntry("firstName"), idEntry("lastName", idColType.idType(), 1), nonIdEntry("superHeroName"),
        };
        Object[] expectedIds = idColType.ids().limit(3).toArray();
        Path csvPath = writeCsv(entries, """
                Peter,%s,Pürker
                Päter,%s,Pörker
                Pöter,%s,Pärker
                """.formatted(expectedIds[0], expectedIds[1], expectedIds[2]));
        var visitor = processIds(csvPath, entries, idColType.idType());
        idColType.assertIds(visitor.ids, visitor.groups, 3, groupFromNumber(1));
    }

    @Test
    void shouldReportCorrectGroupWithSingleFileGroupMultiIdColumns() throws IOException {
        var entries = new Entry[] {
            idEntry("firstName", IdType.STRING, 2), idEntry("lastName", IdType.STRING, 2), nonIdEntry("superHeroName"),
        };
        Path csvPath = writeCsv(entries, """
                Peter,Parker
                Feter,Farker
                Deter,Darker
                """);
        var visitor = processIds(csvPath, entries, IdType.STRING);
        assertThat(visitor.ids)
                .containsExactly(
                        "Peter" + '\u0007' + "Parker", "Feter" + '\u0007' + "Farker", "Deter" + '\u0007' + "Darker");
        assertThat(visitor.groups).containsExactly(groupFromNumber(2), groupFromNumber(2), groupFromNumber(2));
    }

    @ParameterizedTest
    @MethodSource("idColTypes")
    void shouldReportCorrectGroupWithMultipleFileGroups(IdColType idColType) throws IOException {
        Entry[] headers1 = new Entry[] {
            nonIdEntry("firstName"), nonIdEntry("lastName"), idEntry("superHeroName", idColType.idType(), 1),
        };
        Entry[] headers2 = new Entry[] {
            nonIdEntry("firstName"), nonIdEntry("lastName"), idEntry("superHeroName", idColType.idType(), 2),
        };
        Object[] expectedIds = idColType.ids().limit(10).toArray();
        Path csvPath1 = writeCsv(headers1, """
                Pet,Par,%s
                Per,"ker",%s
                Peter,eter,%s
                """.formatted(expectedIds[0], expectedIds[1], expectedIds[2]));
        Path csvPath2 = writeCsv(headers2, """
                Abc,Def,%s
                Xyz,Def,%s
                BCc,Def,%s
                ZUX,Def,%s
                POL,GHZ,%s
                TUV,GHZ,%s
                OPJ,ZZZ,%s
                """.formatted(
                        expectedIds[3],
                        expectedIds[4],
                        expectedIds[5],
                        expectedIds[6],
                        expectedIds[7],
                        expectedIds[8],
                        expectedIds[9]));

        Map<Path, Header> headersByPath = new HashMap<>();
        headersByPath.put(csvPath1, new Header(headers1));
        headersByPath.put(csvPath2, new Header(headers2));

        IdCollectingVisitor visitor = new IdCollectingVisitor();
        CsvIdColumnReader reader = reader(
                headersByPath,
                idColType.idType(),
                COMMAS,
                Charset.defaultCharset(),
                visitor,
                NodeIdRange.fromNumRanges(Long.MAX_VALUE, 1));

        reader.processFileGroup(new FileGroup(new FileGroup.NumberedFile(0, csvPath1)), visitor);
        reader.processFileGroup(new FileGroup(new FileGroup.NumberedFile(1, csvPath2)), visitor);

        idColType.assertIds(visitor.ids, 10);
        assertThat(visitor.groups)
                .containsExactly(Stream.iterate(0, (i) -> i + 1)
                        .map(i -> groupFromNumber(i < 3 ? 1 : 2))
                        .limit(10)
                        .toArray(Group[]::new));
    }

    protected abstract CsvIdColumnReader reader(
            Map<Path, Header> headersByPath,
            IdType idType,
            Configuration csvConfig,
            Charset encoding,
            Collector collector,
            NodeIdRange nodeIdRange);

    protected abstract void assertOnClosingQuote(AbstractThrowableAssert<?, ? extends Throwable> tAssert, int position);

    protected Entry nonIdEntry(String name) {
        return new Entry(name, null, groupFromNumber(0), null);
    }

    protected IdCollectingVisitor processIds(
            Path csvPath, Entry[] entries, IdType idType, Configuration csvConfig, Charset encoding)
            throws IOException {
        return processIds(csvPath, entries, idType, csvConfig, encoding, NodeIdRange.fromNumRanges(Long.MAX_VALUE, 1));
    }

    protected IdCollectingVisitor processIds(
            Path csvPath,
            Entry[] entries,
            IdType idType,
            Configuration csvConfig,
            Charset encoding,
            NodeIdRange nodeIdRange)
            throws IOException {
        Header header = new Header(entries);
        HashMap<Path, Header> headersByPath = new HashMap<>();
        headersByPath.put(csvPath, header);
        IdCollectingVisitor visitor = new IdCollectingVisitor();
        CsvIdColumnReader reader = reader(headersByPath, idType, csvConfig, encoding, visitor, nodeIdRange);
        FileGroup fileGroup = new FileGroup(new FileGroup.NumberedFile(0, csvPath));
        reader.processFileGroup(fileGroup, visitor);
        return visitor;
    }

    protected IdCollectingVisitor processIds(Path csvPath, Entry[] entries, IdType idType) throws IOException {
        return processIds(csvPath, entries, idType, COMMAS);
    }

    protected IdCollectingVisitor processIds(Path csvPath, Entry[] entries, IdType idType, Configuration csvConfig)
            throws IOException {
        return processIds(csvPath, entries, idType, csvConfig, Charset.defaultCharset());
    }

    protected IdCollectingVisitor processIds(Path csvPath, Entry[] entries, IdType idType, Charset encoding)
            throws IOException {
        return processIds(csvPath, entries, idType, COMMAS, encoding);
    }

    protected IdCollectingVisitor processMultipleFileGroups(
            Entry[] headerEntries, IdType idType, Configuration csvConfig, Charset encoding, Path... nodePaths)
            throws IOException {
        return processMultipleFileGroups(
                headerEntries, idType, csvConfig, encoding, NodeIdRange.fromNumRanges(Long.MAX_VALUE, 1), nodePaths);
    }

    protected IdCollectingVisitor processMultipleFileGroups(
            Entry[] headerEntries,
            IdType idType,
            Configuration csvConfig,
            Charset encoding,
            NodeIdRange nodeIdRange,
            Path... nodePaths)
            throws IOException {
        Map<Path, Header> headersByPath = new HashMap<>();
        for (var nodeCsvPath : nodePaths) {
            headersByPath.put(nodeCsvPath, new Header(headerEntries));
        }

        IdCollectingVisitor visitor = new IdCollectingVisitor();
        CsvIdColumnReader reader = reader(headersByPath, idType, csvConfig, encoding, visitor, nodeIdRange);

        for (int i = 0; i < nodePaths.length; i++) {
            Path nodeCsvPath = nodePaths[i];
            reader.processFileGroup(new FileGroup(new FileGroup.NumberedFile(i, nodeCsvPath)), visitor);
        }
        return visitor;
    }

    protected IdCollectingVisitor processMultipleFilesInOneFileGroup(
            Entry[] headerEntries, IdType idType, Configuration csvConfig, Path... nodePaths) throws IOException {
        return processMultipleFilesInOneFileGroup(
                headerEntries, idType, csvConfig, NodeIdRange.fromNumRanges(Long.MAX_VALUE, 1), nodePaths);
    }

    protected IdCollectingVisitor processMultipleFilesInOneFileGroup(
            Entry[] headerEntries, IdType idType, Configuration csvConfig, NodeIdRange nodeIdRange, Path... nodePaths)
            throws IOException {
        Map<Path, Header> headersByPath = new HashMap<>();
        FileGroup.NumberedFile[] numberedFiles = new FileGroup.NumberedFile[nodePaths.length];
        for (int i = 0; i < nodePaths.length; i++) {
            Path nodeCsvPath = nodePaths[i];
            headersByPath.put(nodeCsvPath, new Header(headerEntries));
            numberedFiles[i] = new FileGroup.NumberedFile(i, nodeCsvPath);
        }

        IdCollectingVisitor visitor = new IdCollectingVisitor();
        CsvIdColumnReader reader =
                reader(headersByPath, idType, csvConfig, Charset.defaultCharset(), visitor, nodeIdRange);

        reader.processFileGroup(new FileGroup(numberedFiles), visitor);
        return visitor;
    }

    static Charset[] capableEncodings() {
        return new Charset[] {
            StandardCharsets.UTF_8, StandardCharsets.UTF_16BE, StandardCharsets.UTF_16LE, StandardCharsets.UTF_16
        };
    }

    static Charset[] allEncodings() {
        return new Charset[] {
            StandardCharsets.US_ASCII,
            StandardCharsets.ISO_8859_1,
            StandardCharsets.UTF_8,
            StandardCharsets.UTF_16BE,
            StandardCharsets.UTF_16LE,
            StandardCharsets.UTF_16
        };
    }

    protected static class IdCollectingVisitor extends CollectingBadCollector implements IdVisitor {
        record NodeRange(
                int nodeRangeIndex, int fileId, long byteOffsetOfFileChunk, int separatorsToSkip, long lineNumber) {
            RelationshipsToImportLater.NodeMarker asNodeMarker() {
                return new RelationshipsToImportLater.NodeMarker(
                        fileId, byteOffsetOfFileChunk, separatorsToSkip, lineNumber);
            }
        }

        final List<Object> ids = new ArrayList<>();
        final ArrayList<Group> groups = new ArrayList<>();
        final ArrayList<NodeRange> nodeRanges = new ArrayList<>();
        int anonymousNodeCount = 0;

        private long currentId = 0;

        @Override
        public long visit(String id, Group group, Path file, long lineNumber) {
            ids.add(id);
            groups.add(group);
            return currentId++;
        }

        @Override
        public long visit(long id, Group group, Path file, long lineNumber) {
            ids.add(id);
            groups.add(group);
            return currentId++;
        }

        @Override
        public long visitAnonymousNode() {
            anonymousNodeCount++;
            return currentId++;
        }

        @Override
        public void visitNodeRange(
                int nodeRangeIndex, int fileId, long byteOffsetOfFileChunk, int separatorsToSkip, long lineNumber) {
            nodeRanges.add(new NodeRange(nodeRangeIndex, fileId, byteOffsetOfFileChunk, separatorsToSkip, lineNumber));
        }
    }
}
