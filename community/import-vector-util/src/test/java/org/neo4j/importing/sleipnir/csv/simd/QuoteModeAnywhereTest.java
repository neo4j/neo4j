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
package org.neo4j.importing.sleipnir.csv.simd;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.SplittableRandom;
import java.util.function.Function;
import org.junit.jupiter.api.Test;
import org.neo4j.importing.sleipnir.csv.CsvStreamFactory;
import org.neo4j.importing.sleipnir.csv.Dialect;
import org.neo4j.importing.sleipnir.csv.LineEnding;
import org.neo4j.importing.sleipnir.csv.OffsetCsvStream;
import org.neo4j.importing.sleipnir.csv.QuoteMode;
import org.neo4j.importing.sleipnir.csv.SWARCsvStream;
import org.neo4j.importing.sleipnir.csv.testing.CsvTestData;
import org.neo4j.importing.sleipnir.csv.testing.CsvTestData.Reference;

class QuoteModeAnywhereTest {
    private static final List<String> CORPUS = List.of(
            "2000,Person,\"   \"Spiderman\n",
            "1,\"a\"b,c\n2,d\n",
            "1,ab\"cd,ef\n2,\"x\"\n",
            "1,ab\"cd\"ef,g\n",
            "1,\"a\"\"b,c\",d\n",
            "1,\"\"\"lead\",\"trail\"\"\"\n",
            "1,\"\",\n",
            "1,\"a\nb\nc\",d\n2,e\n",
            "1,\"x,y\"\r\n2,\"z\"\r\n",
            "1,a\r\"b\",c\r\n",
            "1,\"a\r\nb\",c\r\n",
            "1,\"\\\"a,b\",c\n",
            "1,\"a,b\\\\\",c\n",
            "1,a\\,b,c\n",
            "1,a\\\nb\n",
            "1,\\\"a,b\n",
            "1,\"a\\\"\"b\",c\n",
            "\"open,never,closed\n1,2\n",
            "1,trailing\\",
            "\"",
            "\"\"",
            ",,,\n\n,");

    private static final Dialect ANYWHERE = Dialect.defaults().withQuoteMode(QuoteMode.ANYWHERE);
    private static final Dialect ANYWHERE_LEGACY_ESCAPE = new Dialect(',', '"', true).withQuoteMode(QuoteMode.ANYWHERE);

    @Test
    void dataAfterAClosingQuoteEndsTheQuotedField() {
        String row = "2000,Person,\"   \"Spiderman\n";
        for (var factory : streams()) {
            assertThat(fields(row, factory.apply(ANYWHERE))).containsExactly("2000", "Person", "\"   \"Spiderman", "");
        }
        assertThat(fields(row, new SWARCsvStream(Dialect.defaults())))
                .as("strict quoting closes it too")
                .containsExactly("2000", "Person", "\"   \"Spiderman", "");
    }

    @Test
    void aQuoteInsideUnquotedTextOpensAQuotedField() {
        String row = "1,ab\"cd,ef\n2,x\"y\n";
        for (var factory : streams()) {
            assertThat(fields(row, factory.apply(ANYWHERE))).containsExactly("1", "ab\"cd,ef\n2,x\"y", "");
        }
        assertThat(fields(row, new SWARCsvStream(Dialect.defaults())))
                .containsExactly("1", "ab\"cd", "ef", "2", "x\"y", "");
    }

    @Test
    void aCarriageReturnIsDataAsItWasBefore() {
        for (var factory : streams()) {
            assertThat(fields("1,\"x\"\r\n2,a\rb\n", factory.apply(ANYWHERE)))
                    .containsExactly("1", "\"x\"\r", "2", "a\rb", "");
        }
    }

    @Test
    void matchesTheReferenceOnTheCorpusAtEveryAlignment() {
        for (String text : CORPUS) {
            for (int pad = 0; pad < 2 * Long.SIZE + 2; pad++) {
                String input = "p".repeat(pad) + "," + text;
                assertMatchesReference(input, ANYWHERE);
                assertMatchesReference(input, ANYWHERE_LEGACY_ESCAPE);
            }
        }
    }

    @Test
    void matchesTheReferenceWithOtherSeparatorsAndQuotes() {
        SplittableRandom random = new SplittableRandom(4180);
        byte[] alphabet = {'a', 'b', ' ', ',', ',', '"', '"', '"', '\n', '\r', '\\', '|', '\''};
        for (int trial = 0; trial < 20_000; trial++) {
            byte[] bytes = new byte[random.nextInt(400)];
            for (int i = 0; i < bytes.length; i++) {
                bytes[i] = alphabet[random.nextInt(alphabet.length)];
            }
            String input = new String(bytes, StandardCharsets.ISO_8859_1);
            boolean legacyEscape = random.nextBoolean();
            char separator = random.nextInt(4) == 0 ? '|' : ',';
            char quote = random.nextInt(4) == 0 ? '\'' : '"';
            assertMatchesReference(
                    input, new Dialect(separator, quote, legacyEscape).withQuoteMode(QuoteMode.ANYWHERE));
        }
    }

    @Test
    void matchesTheReferenceOnTheLegacyCsvFile() {
        assertMatchesReference(
                new String(CsvTestData.legacyCsv(), StandardCharsets.ISO_8859_1), ANYWHERE_LEGACY_ESCAPE);
    }

    @Test
    void aBlockEndingInAQuoteHandsOnACountedQuote() {
        byte[] block = ("a".repeat(Long.SIZE - 1) + "\"").getBytes(StandardCharsets.ISO_8859_1);
        for (var factory : streams()) {
            OffsetCsvStream stream = factory.apply(ANYWHERE);
            // A scalar tail ending in data leaves the state the block loop has to overwrite.
            stream.indexSeparators(buffer(new byte[] {'a'}), 0, new int[stream.destinationCapacityFor(1)]);
            stream.indexSeparators(buffer(block), 1, new int[stream.destinationCapacityFor(block.length)]);
            assertThat(stream.endState().lastByteCountedQuote())
                    .as(stream.getClass().getSimpleName())
                    .isTrue();
        }
    }

    @Test
    void strictIsTheDefault() {
        assertThat(Dialect.defaults().quoteMode()).isEqualTo(QuoteMode.STRICT);
        assertThat(new Dialect('|', '"', true).quoteMode()).isEqualTo(QuoteMode.STRICT);
        assertThat(new Dialect(',', '"', false, LineEnding.CRLF).quoteMode()).isEqualTo(QuoteMode.STRICT);
        assertThat(ANYWHERE.withLineEnding(LineEnding.CRLF).quoteMode()).isEqualTo(QuoteMode.ANYWHERE);
    }

    @Test
    void theFactoryHandsOutNoDualBitmaskStreamForIt() {
        assertThatThrownBy(() -> CsvStreamFactory.createDualBitmask(ANYWHERE))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static List<Function<Dialect, OffsetCsvStream>> streams() {
        return List.of(SWARCsvStream::new, SIMD256CsvStream::new, SIMD512CsvStream::new, CsvStreamFactory::create);
    }

    private static void assertMatchesReference(String input, Dialect dialect) {
        byte[] bytes = input.getBytes(StandardCharsets.ISO_8859_1);
        Reference reference = CsvTestData.reference(bytes, dialect);
        String expectedEnd = reference.endsInEscape()
                ? "CSV ended with an escape character."
                : reference.endsInsideQuote() ? "CSV ended without closing an open quote." : null;

        for (var factory : streams()) {
            OffsetCsvStream stream = factory.apply(dialect);
            int[] actual = new int[stream.destinationCapacityFor(bytes.length)];
            int actualCount = stream.indexSeparators(buffer(bytes), 0, actual);
            String description = "%s, %s, on %s".formatted(stream.getClass().getSimpleName(), dialect, escape(input));
            assertThat(CsvTestData.widen(actual, actualCount)).as(description).isEqualTo(reference.offsets());
            assertThat(stream.endState().insideQuotedField()).as(description).isEqualTo(reference.endsInsideQuote());
            assertThat(endState(stream::validateEnd)).as(description).isEqualTo(expectedEnd);
        }
    }

    private static List<String> fields(String s, OffsetCsvStream stream) {
        int[] offsets = new int[stream.destinationCapacityFor(s.length())];
        int count = stream.indexSeparators(buffer(s.getBytes(StandardCharsets.ISO_8859_1)), 0, offsets);
        if (endState(stream::validateEnd) != null) {
            return null;
        }
        List<String> fields = new ArrayList<>();
        int from = 0;
        for (int i = 0; i < count; i++) {
            fields.add(s.substring(from, (int) offsets[i]));
            from = (int) offsets[i] + 1;
        }
        fields.add(s.substring(from));
        return fields;
    }

    private static String endState(Runnable validateEnd) {
        try {
            validateEnd.run();
            return null;
        } catch (IllegalStateException e) {
            return e.getMessage();
        }
    }

    private static ByteBuffer buffer(byte[] bytes) {
        return ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN);
    }

    private static String escape(String s) {
        return s.replace("\\", "\\\\").replace("\r", "\\r").replace("\n", "\\n");
    }
}
