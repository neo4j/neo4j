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
import java.nio.charset.Charset;
import java.nio.file.Path;
import java.util.Map;
import org.assertj.core.api.AbstractThrowableAssert;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.neo4j.batchimport.api.input.Collector;
import org.neo4j.batchimport.api.input.IdType;
import org.neo4j.csv.reader.Configuration;
import org.neo4j.csv.reader.DataAfterQuoteException;
import org.neo4j.csv.reader.Extractors;
import org.neo4j.csv.reader.IllegalMultilineFieldException;
import org.neo4j.internal.batchimport.input.csv.Header;
import org.neo4j.internal.batchimport.input.csv.Header.Entry;

public class BufferedCharSeekerCsvIdColumnReaderTest extends CsvIdColumnReaderTestBase {

    @Override
    protected CsvIdColumnReader reader(
            Map<Path, Header> headersByPath,
            IdType idType,
            Configuration csvConfig,
            Charset encoding,
            Collector collector,
            NodeIdRange nodeIdRange) {
        // Override to use a smaller buffer size, needed for some tests.
        var newConf = csvConfig.toBuilder().withBufferSize(2000).build();
        return switch (idType) {
            case STRING, INTEGER ->
                new BufferCharSeekerCsvIdColumnReader(
                        true,
                        encoding,
                        headersByPath,
                        newConf,
                        collector,
                        new Extractors(
                                        newConf.arrayDelimiter(),
                                        newConf.vectorDelimiter(),
                                        newConf.emptyQuotedStringsAsNull(),
                                        newConf.trimStrings())
                                .string());
            case ACTUAL -> throw new UnsupportedOperationException("Not yet implemented");
            case null -> throw new IllegalStateException("IdType must not be null");
        };
    }

    @Override
    protected void assertOnClosingQuote(AbstractThrowableAssert<?, ? extends Throwable> tAssert, int position) {
        tAssert.isInstanceOf(IllegalMultilineFieldException.class)
                .hasMessageEndingWith("%s' at position %d.".formatted(CSV_NAME, position));
    }

    @Test
    void shouldThrowOnMissingClosingQuoteWithCSVThatWouldBeLegalIfMultilineWasEnabled() throws IOException {
        var entries = new Entry[] {
            nonIdEntry("firstName"), nonIdEntry("lastName"), idEntry("superHeroName", IdType.STRING),
        };
        Path csvPath = writeCsv(entries, """
                Peter,Parker,"Spiderman
                Spiderman on row 2"
                Peter,Pörker,Spooderman
                """);
        assertThatThrownBy(() -> processIds(csvPath, entries, IdType.STRING))
                .isInstanceOf(IllegalMultilineFieldException.class)
                .hasMessageEndingWith(CSV_NAME + "' at position 60.");
    }

    @Test
    void shouldThrowOnMissingClosingQuoteOnNonIdColumnWithCSVThatWouldBeLegalIfMultilineWasEnabled()
            throws IOException {
        var entries = new Entry[] {
            nonIdEntry("firstName"), idEntry("lastName", IdType.STRING), nonIdEntry("superHeroName"),
        };
        Path csvPath = writeCsv(entries, """
                Peter,Parker,"Spiderman
                Spiderman on row 2"
                Peter,Pörker,Spooderman
                """);
        assertThatThrownBy(() -> processIds(csvPath, entries, IdType.STRING))
                .isInstanceOf(IllegalMultilineFieldException.class)
                .hasMessageEndingWith(CSV_NAME + "' at position 60.");
    }

    @Test
    void shouldThrowDataAfterQuoteExceptionIfQuotedStringFollowedByData() throws IOException {
        var entries = new Entry[] {
            nonIdEntry("firstName"), nonIdEntry("lastName"), idEntry("superHeroName", IdType.STRING),
        };
        Path csvPath = writeCsv(entries, """
                Peter,Parker,"   "Spiderman
                Peter,Pörker,Spooderman
                """);
        assertThatThrownBy(() -> processIds(csvPath, entries, IdType.STRING))
                .isInstanceOf(DataAfterQuoteException.class)
                .hasMessageContainingAll(
                        "Characters after an ending quote in a CSV field are not supported. See '",
                        CSV_NAME,
                        "' at position 55",
                        "This is read as",
                        "\"S`.");
    }

    @Test
    void shouldThrowDataAfterQuoteExceptionIfQuotedStringWithLeadingWhitespaceFollowedByData() throws IOException {
        var entries = new Entry[] {
            nonIdEntry("firstName"), nonIdEntry("lastName"), idEntry("superHeroName", IdType.STRING),
        };
        Path csvPath = writeCsv(entries, """
                Peter,Parker,    "   "Spiderman
                Peter,Pörker,Spooderman
                """);
        assertThatThrownBy(() -> processIds(
                        csvPath,
                        entries,
                        IdType.STRING,
                        Configuration.newBuilder().withTrimStrings(true).build()))
                .isInstanceOf(DataAfterQuoteException.class)
                .hasMessageContainingAll(
                        "Characters after an ending quote in a CSV field are not supported. See '",
                        CSV_NAME,
                        "' at position 59.",
                        "This is read as",
                        "\"S`.");
    }

    @Test
    void shouldThrowDataAfterQuoteExceptionIfQuotedStringWithLeadingWhitespaceFollowedByDataTrimmed()
            throws IOException {
        var entries = new Entry[] {
            nonIdEntry("firstName"), nonIdEntry("lastName"), idEntry("superHeroName", IdType.STRING),
        };
        Path csvPath = writeCsv(entries, """
                Peter,Parker,    "   "Spiderman
                Peter,Pörker,Spooderman
                """);
        assertThatThrownBy(() -> processIds(
                        csvPath,
                        entries,
                        IdType.STRING,
                        Configuration.newBuilder().withTrimStrings(true).build()))
                .isInstanceOf(DataAfterQuoteException.class)
                .hasMessageContainingAll(
                        "Characters after an ending quote in a CSV field are not supported. See '",
                        CSV_NAME,
                        "' at position 59.",
                        "This is read as",
                        "\"S`.");
    }

    // BufferedCharSeeker enters quoted mode only when the quote is a value's first character, so a quote in the
    // middle of a value stays part of that value and the separators still split the row into columns: the id column
    // is present and keeps its quote. This test and CsvIdColumnReaderTest#singleQuotesInTheMiddleOfManyStrings exist
    // together to pin the diverging behavior of the two readers on this input: BufferCharSeekerCsvIdColumnReader
    // (BufferedCharSeeker) reads the full row and keeps the quote in the id, while CsvIdColumnReader (SWARCsvStream)
    // reads one anonymous column.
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

        assertThat(collectingVisitor.ids).containsExactly("Spid\"erman", "Spoo\"derman");
    }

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
        var visitor = processIds(csvPath, entries, idColType.idType());
        idColType.assertIds(visitor.ids, 2);
    }

    @Test
    void shouldAllowFewerColumnsMissingSomeIdColumns() throws IOException {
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
        assertThat(visitor.ids).containsExactlyInAnyOrder(expectedIds);
    }

    @ParameterizedTest
    @MethodSource("idColTypes")
    void shouldAllowFewerColumnsEvenMissingIdColumn(IdColType idColType) throws IOException {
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
}
