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

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.SplittableRandom;
import java.util.stream.LongStream;
import java.util.stream.Stream;
import org.neo4j.importing.sleipnir.csv.Dialect;
import org.neo4j.importing.sleipnir.csv.DualBitmaskCsvStream;
import org.neo4j.importing.sleipnir.csv.LineEnding;
import org.neo4j.importing.sleipnir.csv.OffsetCsvStream;
import org.neo4j.importing.sleipnir.csv.QuoteMode;

public final class CsvTestData {
    // Over-represents the bytes the rules care about, so random input reaches the interesting states.
    private static final byte[] ALPHABET = ",,,\"\"\\\n\n\r\rabc1".getBytes(StandardCharsets.UTF_8);

    private CsvTestData() {}

    public static List<Dialect> dialects(QuoteMode... quoteModes) {
        List<Dialect> dialects = new ArrayList<>();
        for (QuoteMode quoteMode : quoteModes) {
            for (LineEnding lineEnding : LineEnding.values()) {
                for (boolean legacyEscape : new boolean[] {false, true}) {
                    dialects.add(new Dialect(',', '"', legacyEscape, lineEnding).withQuoteMode(quoteMode));
                }
            }
        }
        return dialects;
    }

    public static byte[] randomCsv(SplittableRandom rng, int length) {
        byte[] data = new byte[length];
        for (int i = 0; i < length; i++) {
            data[i] = ALPHABET[rng.nextInt(ALPHABET.length)];
        }
        return data;
    }

    public static int[] randomChunkSizes(SplittableRandom rng, int total, int granularity) {
        // Mask-emitting streams address bits within a 64-byte block, so their chunks must stay on blocks.
        List<Integer> sizes = new ArrayList<>();
        int remaining = total;
        while (remaining >= granularity) {
            int units = Math.min(remaining / granularity, 1 + rng.nextInt(Math.max(1, 80 / granularity)));
            sizes.add(units * granularity);
            remaining -= units * granularity;
        }
        if (remaining > 0) {
            sizes.add(remaining);
        }
        return sizes.stream().mapToInt(Integer::intValue).toArray();
    }

    public static ByteBuffer buffer(byte[] data) {
        return ByteBuffer.wrap(data).order(ByteOrder.LITTLE_ENDIAN);
    }

    public static ByteBuffer slice(byte[] data, int from, int length) {
        return ByteBuffer.wrap(data, from, length).slice().order(ByteOrder.LITTLE_ENDIAN);
    }

    /** @return the offsets, widened to compare with {@link Reference#offsets()}. */
    public static long[] index(OffsetCsvStream stream, byte[] data) {
        return index(stream, data, 0, data.length);
    }

    public static long[] index(OffsetCsvStream stream, byte[] data, int from, int length) {
        int[] destination = new int[stream.destinationCapacityFor(length)];
        return widen(destination, stream.indexSeparators(slice(data, from, length), from, destination));
    }

    public static long[] index(DualBitmaskCsvStream stream, byte[] data) {
        return index(stream, data, 0, data.length);
    }

    public static long[] index(DualBitmaskCsvStream stream, byte[] data, int from, int length) {
        long[] destination = new long[stream.destinationCapacityFor(length)];
        return Arrays.copyOf(destination, stream.indexBitmasks(slice(data, from, length), destination));
    }

    public static long[] widen(int[] offsets, int count) {
        long[] widened = new long[count];
        for (int i = 0; i < count; i++) {
            widened[i] = offsets[i];
        }
        return widened;
    }

    public static long[] indexChunked(OffsetCsvStream stream, byte[] data, int[] chunkSizes) {
        int[] destination = new int[stream.destinationCapacityFor(data.length)];
        LongStream.Builder all = LongStream.builder();
        int position = 0;
        for (int chunkSize : chunkSizes) {
            int count = stream.indexSeparators(slice(data, position, chunkSize), position, destination);
            for (int i = 0; i < count; i++) {
                all.add(destination[i]);
            }
            position += chunkSize;
        }
        return all.build().toArray();
    }

    public static List<String> fields(OffsetCsvStream stream, String text) {
        long[] offsets = index(stream, text.getBytes(StandardCharsets.UTF_8));
        stream.validateEnd();
        List<String> fields = new ArrayList<>();
        int from = 0;
        for (long offset : offsets) {
            fields.add(text.substring(from, (int) offset));
            from = (int) offset + 1;
        }
        fields.add(text.substring(from));
        return fields;
    }

    public static List<Long> separatorsOf(long[] masks) {
        return bitsOf(masks, 0);
    }

    public static List<Long> lineEndingsOf(long[] masks) {
        return bitsOf(masks, 1);
    }

    private static List<Long> bitsOf(long[] masks, int which) {
        List<Long> offsets = new ArrayList<>();
        for (int pair = 0; pair < masks.length / 2; pair++) {
            long mask = masks[2 * pair + which];
            while (mask != 0) {
                offsets.add(pair * 64L + Long.numberOfTrailingZeros(mask));
                mask &= mask - 1;
            }
        }
        return offsets;
    }

    public static String describe(Dialect dialect, int trial, byte[] data) {
        String text = new String(data, StandardCharsets.UTF_8)
                .replace("\\", "\\\\")
                .replace("\r", "\\r")
                .replace("\n", "\\n");
        return "%s, trial %d, data=%s".formatted(dialect, trial, text);
    }

    public static byte[] legacyCsv() {
        return resource("legacy.csv");
    }

    public static long[] legacyCsvOffsets() {
        String text = new String(resource("legacyOffsets.txt"), StandardCharsets.UTF_8);
        return Stream.of(text.split(","))
                .mapToLong(s -> Long.parseLong(s.trim()))
                .toArray();
    }

    private static byte[] resource(String name) {
        try (InputStream in = CsvTestData.class.getResourceAsStream(name)) {
            return in.readAllBytes();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    public static Reference reference(byte[] data, Dialect dialect) {
        int separator = dialect.separator();
        int quote = dialect.quote();
        boolean strict = dialect.quoteMode() == QuoteMode.STRICT;

        List<Long> separators = new ArrayList<>();
        List<Long> lineEndings = new ArrayList<>();
        boolean pendingEscape = false;
        boolean insideQuote = false;
        boolean previousCountedQuote = false;
        int previous = -1;
        for (int i = 0; i < data.length; i++) {
            int b = data[i] & 0xff;
            boolean escaped = pendingEscape;
            pendingEscape = false;
            boolean countedQuote = false;
            if (dialect.legacyStyleEscape() && !escaped && b == '\\') {
                pendingEscape = true;
            } else if (b == quote && !escaped) {
                boolean startsField = previous == -1 || previous == separator || previous == '\n';
                countedQuote = !strict || insideQuote || startsField || previousCountedQuote;
                if (countedQuote) {
                    insideQuote = !insideQuote;
                }
            } else if (!insideQuote && b == separator) {
                separators.add((long) i);
            } else if (!insideQuote && b == '\n') {
                lineEndings.add((long) i);
            }
            previous = b;
            previousCountedQuote = countedQuote;
        }
        return new Reference(separators, lineEndings, insideQuote, pendingEscape);
    }

    public record Reference(
            List<Long> separators, List<Long> lineEndings, boolean endsInsideQuote, boolean endsInEscape) {
        public long[] offsets() {
            return Stream.concat(separators.stream(), lineEndings.stream())
                    .mapToLong(Long::longValue)
                    .sorted()
                    .toArray();
        }
    }
}
