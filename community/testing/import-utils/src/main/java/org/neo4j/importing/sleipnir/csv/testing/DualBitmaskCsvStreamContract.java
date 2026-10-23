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
import static org.neo4j.importing.sleipnir.csv.testing.CsvTestData.index;
import static org.neo4j.importing.sleipnir.csv.testing.CsvTestData.lineEndingsOf;
import static org.neo4j.importing.sleipnir.csv.testing.CsvTestData.randomChunkSizes;
import static org.neo4j.importing.sleipnir.csv.testing.CsvTestData.randomCsv;
import static org.neo4j.importing.sleipnir.csv.testing.CsvTestData.reference;
import static org.neo4j.importing.sleipnir.csv.testing.CsvTestData.separatorsOf;
import static org.neo4j.importing.sleipnir.csv.testing.CsvTestData.slice;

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
import org.neo4j.importing.sleipnir.csv.DualBitmaskCsvStream;
import org.neo4j.importing.sleipnir.csv.QuoteMode;
import org.neo4j.importing.sleipnir.csv.testing.CsvTestData.Reference;

@TestInstance(TestInstance.Lifecycle.PER_CLASS)
public abstract class DualBitmaskCsvStreamContract {
    private static final Dialect LF = Dialect.defaults();
    private static final Dialect LEGACY_ESCAPE = new Dialect(',', '"', true);

    protected abstract Stream<Named<StreamConstructor<DualBitmaskCsvStream>>> streams();

    @TestEveryStream
    void matchesTheReferenceInEveryDialect(StreamConstructor<DualBitmaskCsvStream> streams) {
        SplittableRandom rng = new SplittableRandom(7);
        for (Dialect dialect : dialects(QuoteMode.STRICT)) {
            for (int trial = 0; trial < 1_000; trial++) {
                byte[] data = randomCsv(rng, 1 + rng.nextInt(640));
                Reference expected = reference(data, dialect);
                String description = describe(dialect, trial, data);

                DualBitmaskCsvStream whole = streams.apply(dialect);
                assertMatches(index(whole, data), whole.rowCount(), expected, description);

                DualBitmaskCsvStream chunked = streams.apply(dialect);
                long[] destination = new long[chunked.destinationCapacityFor(data.length)];
                LongStream.Builder masks = LongStream.builder();
                long rows = 0;
                int position = 0;
                for (int chunkSize : randomChunkSizes(rng, data.length, 64)) {
                    int count = chunked.indexBitmasks(slice(data, position, chunkSize), destination);
                    for (int i = 0; i < count; i++) {
                        masks.add(destination[i]);
                    }
                    rows += chunked.rowCount();
                    position += chunkSize;
                }
                assertMatches(masks.build().toArray(), rows, expected, "chunked, " + description);
            }
        }
    }

    @TestEveryStream
    void separatesFieldsFromLineEndings(StreamConstructor<DualBitmaskCsvStream> streams) {
        byte[] data = new byte[64];
        Arrays.fill(data, (byte) 'x');
        byte[] row = "a,b\nc,\"d\ne\",f\n".getBytes(StandardCharsets.UTF_8);
        System.arraycopy(row, 0, data, 0, row.length);
        DualBitmaskCsvStream stream = streams.apply(LF);

        long[] masks = index(stream, data);

        // a,b\nc,"d\ne",f\n - separators at 1, 5, 11 and line endings at 3, 13. The newline inside the
        // quoted field at offset 8 belongs to neither mask, and must not be counted as a row.
        assertThat(separatorsOf(masks)).containsExactly(1L, 5L, 11L);
        assertThat(lineEndingsOf(masks)).containsExactly(3L, 13L);
        assertThat(stream.rowCount()).isEqualTo(2);
    }

    @TestEveryStream
    void aQuoteFollowedByDataStillClosesTheQuotedField(StreamConstructor<DualBitmaskCsvStream> streams) {
        for (int i = 1; i < Long.SIZE * 2; i++) {
            byte[] data = ("1".repeat(i) + ",\"b\"c,d\n2,x\n").getBytes(StandardCharsets.UTF_8);
            DualBitmaskCsvStream stream = streams.apply(LF);

            long[] masks = index(stream, data);

            assertThat(separatorsOf(masks)).as("pad %d", i).containsExactly((long) i, i + 5L, i + 9L);
            assertThat(lineEndingsOf(masks)).as("pad %d", i).containsExactly(i + 7L, i + 11L);
            assertThat(stream.rowCount()).as("pad %d", i).isEqualTo(2);
        }
    }

    @TestEveryStream
    void anEscapedQuoteDoesNotMakeTheQuoteAfterItSignificant(StreamConstructor<DualBitmaskCsvStream> streams) {
        for (int i = 1; i < Long.SIZE * 2; i++) {
            byte[] data = ("1".repeat(i) + ",b\\\"\"c\n2,x\n").getBytes(StandardCharsets.UTF_8);
            DualBitmaskCsvStream stream = streams.apply(LEGACY_ESCAPE);

            long[] masks = index(stream, data);

            assertThat(separatorsOf(masks)).as("pad %d", i).containsExactly((long) i, i + 8L);
            assertThat(lineEndingsOf(masks)).as("pad %d", i).containsExactly(i + 6L, i + 10L);
            assertThat(stream.rowCount()).as("pad %d", i).isEqualTo(2);
        }
    }

    @TestEveryStream
    void doesNotCountAFinalRowWithoutALineEnding(StreamConstructor<DualBitmaskCsvStream> streams) {
        DualBitmaskCsvStream stream = streams.apply(LF);
        index(stream, "a,b\nc,d".getBytes(StandardCharsets.UTF_8));

        assertThat(stream.rowCount()).isEqualTo(1);
    }

    @TestEveryStream
    void handlesTrailingPartialBlocks(StreamConstructor<DualBitmaskCsvStream> streams) {
        // Partial final block is scanned by a different code path
        for (int length = 1; length <= 200; length++) {
            byte[] data = new byte[length];
            Arrays.fill(data, (byte) 'a');
            data[length - 1] = length % 2 == 0 ? (byte) ',' : (byte) '\n';
            DualBitmaskCsvStream stream = streams.apply(LF);

            assertMatches(index(stream, data), stream.rowCount(), reference(data, LF), "length " + length);
        }
    }

    @TestEveryStream
    void leavesBitsBeyondTheInputClear(StreamConstructor<DualBitmaskCsvStream> streams) {
        long[] masks = index(streams.apply(LF), "a,b\n".getBytes(StandardCharsets.UTF_8));

        assertThat(masks).containsExactly(1L << 1, 1L << 3);
    }

    @TestEveryStream
    void reportsAnUnclosedQuoteAtTheEndOfTheInput(StreamConstructor<DualBitmaskCsvStream> streams) {
        DualBitmaskCsvStream stream = streams.apply(LF);
        index(stream, "a,\"b\n".getBytes(StandardCharsets.UTF_8));

        assertThat(stream.rowCount()).isZero();
        assertThatThrownBy(stream::validateEnd).isInstanceOf(IllegalStateException.class);
    }

    @TestEveryStream
    void scansFromIndexZeroWhateverThePosition(StreamConstructor<DualBitmaskCsvStream> streams) {
        SplittableRandom rng = new SplittableRandom(4);
        for (int trial = 0; trial < 1_000; trial++) {
            byte[] data = randomCsv(rng, 1 + rng.nextInt(320));
            ByteBuffer buffer = buffer(data).position(rng.nextInt(data.length + 1));
            DualBitmaskCsvStream stream = streams.apply(LF);
            long[] destination = new long[stream.destinationCapacityFor(data.length)];

            int count = stream.indexBitmasks(buffer, destination);

            assertMatches(
                    Arrays.copyOf(destination, count),
                    stream.rowCount(),
                    reference(data, LF),
                    describe(LF, trial, data));
            assertThat(buffer.position()).isEqualTo(data.length);
        }
    }

    @TestEveryStream
    void resumesFromTheEndStateAtEveryBlock(StreamConstructor<DualBitmaskCsvStream> streams) {
        SplittableRandom rng = new SplittableRandom(5);
        for (Dialect dialect : dialects(QuoteMode.STRICT)) {
            for (int trial = 0; trial < 200; trial++) {
                byte[] data = randomCsv(rng, 1 + rng.nextInt(640));
                Reference expected = reference(data, dialect);
                for (int split = 0; split <= data.length; split += 64) {
                    DualBitmaskCsvStream before = streams.apply(dialect);
                    long[] head = index(before, data, 0, split);
                    DualBitmaskCsvStream resumed = streams.apply(dialect);
                    resumed.resetAt(before.endState());
                    long[] tail = index(resumed, data, split, data.length - split);

                    assertMatches(
                            LongStream.concat(LongStream.of(head), LongStream.of(tail))
                                    .toArray(),
                            before.rowCount() + resumed.rowCount(),
                            expected,
                            "split at %d, %s".formatted(split, describe(dialect, trial, data)));
                }
            }
        }
    }

    @TestEveryStream
    void findsTheNextRowStartFromAnyEndState(StreamConstructor<DualBitmaskCsvStream> streams) {
        SplittableRandom rng = new SplittableRandom(6);
        for (Dialect dialect : dialects(QuoteMode.STRICT)) {
            for (int trial = 0; trial < 100; trial++) {
                byte[] data = randomCsv(rng, 1 + rng.nextInt(200));
                List<Long> lineEndings = reference(data, dialect).lineEndings();
                for (int from = 0; from <= data.length; from++) {
                    DualBitmaskCsvStream before = streams.apply(dialect);
                    index(before, data, 0, from);
                    DualBitmaskCsvStream stream = streams.apply(dialect);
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
    void findsEveryRowStartInTurn(StreamConstructor<DualBitmaskCsvStream> streams) {
        SplittableRandom rng = new SplittableRandom(8);
        for (Dialect dialect : dialects(QuoteMode.STRICT)) {
            for (int trial = 0; trial < 1_000; trial++) {
                byte[] data = randomCsv(rng, 1 + rng.nextInt(320));
                DualBitmaskCsvStream stream = streams.apply(dialect);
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
    void acceptsOnlyStrictQuoting(StreamConstructor<DualBitmaskCsvStream> streams) {
        assertThatThrownBy(() -> streams.apply(LF.withQuoteMode(QuoteMode.ANYWHERE)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static void assertMatches(long[] masks, long rows, Reference expected, String description) {
        assertThat(separatorsOf(masks)).as("separators, " + description).isEqualTo(expected.separators());
        assertThat(lineEndingsOf(masks)).as("line endings, " + description).isEqualTo(expected.lineEndings());
        assertThat(rows)
                .as("rows, " + description)
                .isEqualTo(expected.lineEndings().size());
    }
}
