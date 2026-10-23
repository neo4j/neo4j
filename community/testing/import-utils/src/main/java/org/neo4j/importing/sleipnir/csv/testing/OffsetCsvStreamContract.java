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
package org.neo4j.importing.sleipnir.csv.testing;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.neo4j.importing.sleipnir.csv.testing.CsvTestData.buffer;
import static org.neo4j.importing.sleipnir.csv.testing.CsvTestData.describe;
import static org.neo4j.importing.sleipnir.csv.testing.CsvTestData.dialects;
import static org.neo4j.importing.sleipnir.csv.testing.CsvTestData.fields;
import static org.neo4j.importing.sleipnir.csv.testing.CsvTestData.index;
import static org.neo4j.importing.sleipnir.csv.testing.CsvTestData.indexChunked;
import static org.neo4j.importing.sleipnir.csv.testing.CsvTestData.legacyCsv;
import static org.neo4j.importing.sleipnir.csv.testing.CsvTestData.legacyCsvOffsets;
import static org.neo4j.importing.sleipnir.csv.testing.CsvTestData.randomChunkSizes;
import static org.neo4j.importing.sleipnir.csv.testing.CsvTestData.randomCsv;
import static org.neo4j.importing.sleipnir.csv.testing.CsvTestData.reference;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.SplittableRandom;
import java.util.stream.LongStream;
import java.util.stream.Stream;
import org.junit.jupiter.api.Named;
import org.junit.jupiter.api.TestInstance;
import org.neo4j.importing.sleipnir.csv.Dialect;
import org.neo4j.importing.sleipnir.csv.LineEnding;
import org.neo4j.importing.sleipnir.csv.OffsetCsvStream;
import org.neo4j.importing.sleipnir.csv.QuoteMode;

@TestInstance(TestInstance.Lifecycle.PER_CLASS)
public abstract class OffsetCsvStreamContract {
    private static final Dialect LF = Dialect.defaults();
    private static final Dialect LEGACY_ESCAPE = new Dialect(',', '"', true);
    private static final Dialect CRLF = Dialect.defaults().withLineEnding(LineEnding.CRLF);

    protected abstract Stream<Named<StreamConstructor<OffsetCsvStream>>> streams();

    @TestEveryStream
    void ignoresSeparatorsAndLineEndingsInsideQuotes(StreamConstructor<OffsetCsvStream> streams) {
        for (int i = 1; i < Long.SIZE; i++) {
            String first = "1".repeat(i);
            for (int j = 0; j < Long.SIZE; j++) {
                String last = "c".repeat(j);
                assertThat(fields(streams.apply(LF), first + ",\"a,b\"," + last))
                        .containsExactly(first, "\"a,b\"", last);
                assertThat(fields(streams.apply(LF), first + ",\"a\nb\"," + last))
                        .containsExactly(first, "\"a\nb\"", last);
                assertThat(fields(streams.apply(LF), first + ",\"a\"\"\nb\"," + last))
                        .containsExactly(first, "\"a\"\"\nb\"", last);
            }
        }
    }

    @TestEveryStream
    void aBackslashIsDataWithoutLegacyEscapes(StreamConstructor<OffsetCsvStream> streams) {
        for (int i = 1; i < Long.SIZE; i++) {
            String first = "1".repeat(i);
            for (int j = 1; j < Long.SIZE; j++) {
                String last = "c".repeat(j);
                assertThat(fields(streams.apply(LF), first + ",\"a,b\\\"," + last))
                        .containsExactly(first, "\"a,b\\\"", last);
            }
        }
    }

    @TestEveryStream
    void aLegacyEscapeTakesAwayAQuotesMeaning(StreamConstructor<OffsetCsvStream> streams) {
        for (int i = 1; i < Long.SIZE; i++) {
            String first = "1".repeat(i);
            for (int j = 1; j < Long.SIZE; j++) {
                String last = "c".repeat(j);
                assertThat(fields(streams.apply(LEGACY_ESCAPE), first + ",\"\\\"a,b\"," + last))
                        .containsExactly(first, "\"\\\"a,b\"", last);
                assertThat(fields(streams.apply(LEGACY_ESCAPE), first + ",\"a,b\\\\\"," + last))
                        .containsExactly(first, "\"a,b\\\\\"", last);
            }
        }
    }

    @TestEveryStream
    void escapedSeparatorsStillSeparateAtEveryAlignment(StreamConstructor<OffsetCsvStream> streams) {
        for (int i = 1; i < Long.SIZE * 2; i++) {
            String first = "1".repeat(i);
            assertThat(fields(streams.apply(LEGACY_ESCAPE), first + ",a\\,b")).containsExactly(first, "a\\", "b");
            assertThat(fields(streams.apply(LEGACY_ESCAPE), first + ",a\\\nb")).containsExactly(first, "a\\", "b");
        }
    }

    @TestEveryStream
    void aQuoteInTheMiddleOfAFieldIsData(StreamConstructor<OffsetCsvStream> streams) {
        for (int i = 1; i < Long.SIZE * 2; i++) {
            String pad = "1".repeat(i);
            assertThat(fields(streams.apply(LF), pad + ",ab\"cd,ef")).containsExactly(pad, "ab\"cd", "ef");
            assertThat(fields(streams.apply(LF), pad + ",ab\"cd\nef")).containsExactly(pad, "ab\"cd", "ef");
        }
    }

    @TestEveryStream
    void aQuoteAtTheEdgeOfAFieldQuotesIt(StreamConstructor<OffsetCsvStream> streams) {
        for (int i = 1; i < Long.SIZE * 2; i++) {
            String pad = "1".repeat(i);
            assertThat(fields(streams.apply(LF), pad + ",\"a,b\",c"))
                    .as("a separator inside a quoted field is not a separator")
                    .containsExactly(pad, "\"a,b\"", "c");
            assertThat(fields(streams.apply(LF), pad + ",\"a\nb\",c"))
                    .as("nor is a line ending")
                    .containsExactly(pad, "\"a\nb\"", "c");
            assertThat(fields(streams.apply(LF), pad + ",\"a\"\"b,c\",d"))
                    .as("a doubled quote is a literal quote, and does not end the field")
                    .containsExactly(pad, "\"a\"\"b,c\"", "d");
            assertThat(fields(streams.apply(LF), "\"a,b\"," + pad))
                    .as("a quote at the very start of the input opens a field")
                    .containsExactly("\"a,b\"", pad);
        }
    }

    @TestEveryStream
    void aQuoteFollowedByDataStillClosesTheQuotedField(StreamConstructor<OffsetCsvStream> streams) {
        for (int i = 1; i < Long.SIZE * 2; i++) {
            String pad = "1".repeat(i);
            assertThat(fields(streams.apply(LF), pad + ",\"b\"c,d\n2,x"))
                    .as("pad %d", i)
                    .containsExactly(pad, "\"b\"c", "d", "2", "x");
        }
    }

    @TestEveryStream
    void anEscapedQuoteDoesNotMakeTheQuoteAfterItSignificant(StreamConstructor<OffsetCsvStream> streams) {
        for (int i = 1; i < Long.SIZE * 2; i++) {
            String pad = "1".repeat(i);
            assertThat(fields(streams.apply(LEGACY_ESCAPE), pad + ",b\\\"\"c\n2,x"))
                    .as("pad %d", i)
                    .containsExactly(pad, "b\\\"\"c", "2", "x");
        }
    }

    @TestEveryStream
    void closesAQuotedFieldBeforeACarriageReturn(StreamConstructor<OffsetCsvStream> streams) {
        // Under CRLF the byte after a closing quote is the carriage return, not the line ending.
        for (int i = 1; i < Long.SIZE * 2; i++) {
            String pad = "1".repeat(i);
            assertThat(fields(streams.apply(CRLF), pad + ",\"a,b\"\r\n" + pad)).containsExactly(pad, "\"a,b\"\r", pad);
        }
    }

    @TestEveryStream
    void readsTheSameBytesTheSameWayWhereverAScanStarts(StreamConstructor<OffsetCsvStream> streams) {
        byte[] data = "x\r\"a,b\"\n".getBytes(StandardCharsets.UTF_8);
        long[] inOneCall = index(streams.apply(LF), data);

        OffsetCsvStream before = streams.apply(LF);
        index(before, data, 0, 2);
        OffsetCsvStream resumed = streams.apply(LF);
        resumed.resetAt(before.endState());

        assertThat(index(resumed, data, 2, data.length - 2)).isEqualTo(inOneCall);
    }

    @TestEveryStream
    void aQuoteInABuffersLastByteReadsAsInOneBuffer(StreamConstructor<OffsetCsvStream> streams) {
        for (int i = 1; i < Long.SIZE * 2; i++) {
            byte[] data = ("1".repeat(i) + ",ab\"cd,ef\nx").getBytes(StandardCharsets.UTF_8);
            int split = i + 4; // just past the quote

            OffsetCsvStream chunked = streams.apply(LF);
            assertThat(indexChunked(chunked, data, new int[] {split, data.length - split}))
                    .as("pad %d, split after the quote at %d", i, split - 1)
                    .isEqualTo(index(streams.apply(LF), data));
            assertThat(chunked.endState().insideQuotedField()).isFalse();
        }
    }

    @TestEveryStream
    void resumesAfterAnEscapeCharacterWithTheFirstByteEscaped(StreamConstructor<OffsetCsvStream> streams) {
        byte[] data = "a,\\\",b\n".getBytes(StandardCharsets.UTF_8); // a,\",b\n
        int split = 3; // the escaped quote

        OffsetCsvStream before = streams.apply(LEGACY_ESCAPE);
        index(before, data, 0, split);
        assertThat(before.endState().nextByteEscaped()).isTrue();
        OffsetCsvStream resumed = streams.apply(LEGACY_ESCAPE);
        resumed.resetAt(before.endState());

        assertThat(index(resumed, data, split, data.length - split)).containsExactly(4L, 6L);
        assertThat(resumed.endState().insideQuotedField()).isFalse();
    }

    @TestEveryStream
    void resumesFromTheEndStateAtEverySplit(StreamConstructor<OffsetCsvStream> streams) {
        SplittableRandom rng = new SplittableRandom(5);
        for (Dialect dialect : dialects(QuoteMode.values())) {
            for (int trial = 0; trial < 100; trial++) {
                byte[] data = randomCsv(rng, 1 + rng.nextInt(200));
                long[] expected = reference(data, dialect).offsets();
                for (int split = 0; split <= data.length; split++) {
                    OffsetCsvStream before = streams.apply(dialect);
                    long[] head = index(before, data, 0, split);
                    OffsetCsvStream resumed = streams.apply(dialect);
                    resumed.resetAt(before.endState());
                    long[] tail = index(resumed, data, split, data.length - split);

                    assertThat(LongStream.concat(LongStream.of(head), LongStream.of(tail))
                                    .toArray())
                            .as("split at %d, %s", split, describe(dialect, trial, data))
                            .isEqualTo(expected);
                }
            }
        }
    }

    @TestEveryStream
    void findsTheNextRowStartFromAnyEndState(StreamConstructor<OffsetCsvStream> streams) {
        SplittableRandom rng = new SplittableRandom(6);
        for (Dialect dialect : dialects(QuoteMode.values())) {
            for (int trial = 0; trial < 100; trial++) {
                byte[] data = randomCsv(rng, 1 + rng.nextInt(200));
                List<Long> lineEndings = reference(data, dialect).lineEndings();
                for (int from = 0; from <= data.length; from++) {
                    OffsetCsvStream before = streams.apply(dialect);
                    index(before, data, 0, from);
                    OffsetCsvStream stream = streams.apply(dialect);
                    stream.resetAt(before.endState());
                    int at = from;
                    int expected = lineEndings.stream()
                            .filter(lineEnding -> lineEnding >= at)
                            .mapToInt(lineEnding -> (int) (lineEnding + 1))
                            .findFirst()
                            .orElse(-1);

                    assertThat(stream.nextRowStart(buffer(data), from))
                            .as("from %d, %s", from, describe(dialect, trial, data))
                            .isEqualTo(expected);
                }
            }
        }
    }

    @TestEveryStream
    void findsEveryRowStartInTurn(StreamConstructor<OffsetCsvStream> streams) {
        SplittableRandom rng = new SplittableRandom(8);
        for (Dialect dialect : dialects(QuoteMode.values())) {
            for (int trial = 0; trial < 1_000; trial++) {
                byte[] data = randomCsv(rng, 1 + rng.nextInt(320));
                OffsetCsvStream stream = streams.apply(dialect);
                List<Long> rowStarts = new ArrayList<>();
                for (int at = stream.nextRowStart(buffer(data), 0);
                        at != -1;
                        at = stream.nextRowStart(buffer(data), at)) {
                    rowStarts.add((long) at);
                }

                assertThat(rowStarts)
                        .as(describe(dialect, trial, data))
                        .isEqualTo(reference(data, dialect).lineEndings().stream()
                                .map(lineEnding -> lineEnding + 1)
                                .toList());
            }
        }
    }

    @TestEveryStream
    void carriesAnOpenQuoteOutOfTheScalarTailIntoTheNextChunk(StreamConstructor<OffsetCsvStream> streams) {
        byte[] data = new byte[134];
        Arrays.fill(data, (byte) 'a');
        data[63] = ','; // ends a field, so the quote after it opens one
        data[64] = '"'; // opens a quote inside the first chunk's 6-byte scalar tail
        data[75] = ','; // inside that still-open quote, so must not be reported

        assertThat(index(streams.apply(LF), data)).containsExactly(63);
        assertThat(indexChunked(streams.apply(LF), data, new int[] {70, 64}))
                .as("separator inside a quote left open by the previous chunk's tail")
                .containsExactly(63);
    }

    @TestEveryStream
    void settlesAStrayQuoteBeforeABlockWithNoQuotes(StreamConstructor<OffsetCsvStream> streams) {
        byte[] data = new byte[128];
        Arrays.fill(data, (byte) 'a');
        data[63] = '"'; // between two letters, so stray
        data[66] = ',';
        data[70] = '\n';

        assertThat(index(streams.apply(LF), data)).containsExactly(66, 70);
    }

    @TestEveryStream
    void reportsAnUnclosedQuote(StreamConstructor<OffsetCsvStream> streams) {
        for (int i = 1; i < Long.SIZE; i++) {
            String first = "1".repeat(i);
            assertThatThrownBy(() -> fields(streams.apply(LF), first + ",\"not closed"))
                    .hasMessageContaining("ended without closing an open quote");
        }
    }

    @TestEveryStream
    void reportsADanglingEscape(StreamConstructor<OffsetCsvStream> streams) {
        for (int i = 1; i < Long.SIZE; i++) {
            String first = "1".repeat(i);
            assertThatThrownBy(() -> fields(streams.apply(LEGACY_ESCAPE), first + ",a\\"))
                    .hasMessageContaining("ended with an escape character");
        }
    }

    @TestEveryStream
    void rejectsASeparatorOrQuoteWiderThanAByte(StreamConstructor<OffsetCsvStream> streams) {
        assertThatThrownBy(() -> streams.apply(new Dialect('ሴ', '"', false)))
                .hasMessageContaining("'ሴ' is not supported as separator");
        assertThatThrownBy(() -> streams.apply(new Dialect(',', '⍅', false)))
                .hasMessageContaining("'⍅' is not supported as quote");
    }

    @TestEveryStream
    void readsTheLegacyCsvFile(StreamConstructor<OffsetCsvStream> streams) {
        assertThat(index(streams.apply(LEGACY_ESCAPE), legacyCsv())).isEqualTo(legacyCsvOffsets());
    }

    @TestEveryStream
    void matchesTheReferenceInEveryDialect(StreamConstructor<OffsetCsvStream> streams) {
        SplittableRandom rng = new SplittableRandom(4180);
        for (Dialect dialect : dialects(QuoteMode.values())) {
            for (int trial = 0; trial < 1_000; trial++) {
                byte[] data = randomCsv(rng, 1 + rng.nextInt(320));
                long[] expected = reference(data, dialect).offsets();
                String description = describe(dialect, trial, data);

                assertThat(index(streams.apply(dialect), data)).as(description).isEqualTo(expected);
                assertThat(indexChunked(streams.apply(dialect), data, randomChunkSizes(rng, data.length, 1)))
                        .as("chunked, " + description)
                        .isEqualTo(expected);
            }
        }
    }

    @TestEveryStream
    void scansFromIndexZeroWhateverThePosition(StreamConstructor<OffsetCsvStream> streams) {
        SplittableRandom rng = new SplittableRandom(4);
        for (int trial = 0; trial < 1_000; trial++) {
            byte[] data = randomCsv(rng, 1 + rng.nextInt(320));
            ByteBuffer buffer = buffer(data).position(rng.nextInt(data.length + 1));
            OffsetCsvStream stream = streams.apply(LF);
            int[] destination = new int[stream.destinationCapacityFor(data.length)];

            int count = stream.indexSeparators(buffer, 0, destination);

            assertThat(CsvTestData.widen(destination, count))
                    .isEqualTo(reference(data, LF).offsets());
            assertThat(buffer.position()).isEqualTo(data.length);
        }
    }
}
