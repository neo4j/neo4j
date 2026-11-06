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

import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.neo4j.test.RandomSupport;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.RandomSupportExtension;

@RandomSupportExtension
class EncodingConverterTest {

    @Inject
    private RandomSupport random;

    @MethodSource("argsAllCharsets")
    @ParameterizedTest
    void testConversionWithAsciiStrings(Charset sourceEncoding, Charset targetEncoding, int chunkSize)
            throws CharacterCodingException {
        EncodingConverter converter = EncodingConverter.create(sourceEncoding, targetEncoding, chunkSize);

        // Convert 100 random strings
        for (int i = 0; i < 100; i++) {
            String testString = random.nextAsciiString();
            assertEncodesCorrectly(converter, testString, sourceEncoding, targetEncoding, chunkSize);
        }
    }

    @MethodSource("argsCapableCharsets")
    @ParameterizedTest
    void testConversionWithAnyChars(Charset sourceEncoding, Charset targetEncoding, int chunkSize)
            throws CharacterCodingException {
        EncodingConverter converter = EncodingConverter.create(sourceEncoding, targetEncoding, chunkSize);

        // Convert 100 random strings
        for (int i = 0; i < 100; i++) {
            String testString = random.nextString();
            assertEncodesCorrectly(converter, testString, sourceEncoding, targetEncoding, chunkSize);
        }
    }

    @Test
    void convertGrowsTargetBufferForExpandingContent() throws CharacterCodingException {
        int chunkSize = 64;
        EncodingConverter converter =
                EncodingConverter.create(StandardCharsets.UTF_16LE, StandardCharsets.UTF_8, chunkSize);
        // CJK chars encode to 3 UTF-8 bytes from 2 UTF-16 bytes — well above the average-case pre-sizing.
        String testString = "漢字仮名交じり文".repeat(10);
        byte[] sourceBytes = testString.getBytes(StandardCharsets.UTF_16LE);

        ByteBuffer input = ByteBuffer.allocate(chunkSize);
        input.put(sourceBytes, 0, chunkSize);
        input.flip();
        ByteBuffer output = converter.allocateTargetBuffer(input);
        int initialCapacity = output.capacity();

        output = converter.convert(input, output, false);

        assertThat(output.capacity()).isGreaterThan(initialCapacity);
        byte[] actual = new byte[output.remaining()];
        output.get(actual);
        String chunk = new String(sourceBytes, 0, chunkSize, StandardCharsets.UTF_16LE);
        assertThat(actual).isEqualTo(chunk.getBytes(StandardCharsets.UTF_8));
    }

    @MethodSource("argsAllCharsets")
    @ParameterizedTest
    void sourceBytesForReturnsZeroForEmptyRange(Charset sourceEncoding, Charset targetEncoding, int chunkSize)
            throws CharacterCodingException {
        EncodingConverter converter = EncodingConverter.create(sourceEncoding, targetEncoding, chunkSize);
        ByteBuffer buf = ByteBuffer.allocate(chunkSize);

        assertThat(converter.sourceBytesFor(buf, 0, 0)).isZero();
        // Empty range at a non-zero offset must also report zero source bytes.
        int midpoint = chunkSize / 2;
        assertThat(converter.sourceBytesFor(buf, midpoint, midpoint)).isZero();
    }

    @ParameterizedTest
    @MethodSource("allCharSets")
    void sourceBytesForIdentityReturnsRangeLength(Charset encoding) throws CharacterCodingException {
        EncodingConverter converter = EncodingConverter.create(encoding, encoding, 64);
        ByteBuffer buf = ByteBuffer.allocate(64);
        for (int i = 0; i < 64; i++) {
            buf.put((byte) i);
        }

        assertThat(converter.sourceBytesFor(buf, 0, 0)).isZero();
        assertThat(converter.sourceBytesFor(buf, 0, 10)).isEqualTo(10);
        assertThat(converter.sourceBytesFor(buf, 5, 20)).isEqualTo(15);
        assertThat(converter.sourceBytesFor(buf, 0, 64)).isEqualTo(64);
    }

    @MethodSource("argsAllCharsets")
    @ParameterizedTest
    void sourceBytesForOverFullTargetMatchesSourceLengthAscii(
            Charset sourceEncoding, Charset targetEncoding, int chunkSize) throws CharacterCodingException {
        EncodingConverter converter = EncodingConverter.create(sourceEncoding, targetEncoding, chunkSize);

        for (int i = 0; i < 50; i++) {
            String testString = random.nextAsciiString();
            assertSourceBytesForChunkByChunkMatches(converter, testString, sourceEncoding, chunkSize);
        }
    }

    @MethodSource("argsCapableCharsets")
    @ParameterizedTest
    void sourceBytesForOverFullTargetMatchesSourceLengthAnyChars(
            Charset sourceEncoding, Charset targetEncoding, int chunkSize) throws CharacterCodingException {
        EncodingConverter converter = EncodingConverter.create(sourceEncoding, targetEncoding, chunkSize);

        for (int i = 0; i < 50; i++) {
            String testString = random.nextString();
            assertSourceBytesForChunkByChunkMatches(converter, testString, sourceEncoding, chunkSize);
        }
    }

    @MethodSource("argsAllCharsets")
    @ParameterizedTest
    void sourceBytesForResetsCleanlyBetweenConversions(Charset sourceEncoding, Charset targetEncoding, int chunkSize)
            throws CharacterCodingException {
        // Run two independent conversions on the same converter, with reset() between. Each conversion
        // must be self-contained: the sum of its per-chunk sourceBytesFor reports must equal that
        // conversion's full source-byte count, regardless of what happened in the previous run.
        EncodingConverter converter = EncodingConverter.create(sourceEncoding, targetEncoding, chunkSize);

        String first = random.nextAsciiString();
        String second = random.nextAsciiString();

        assertSourceBytesForChunkByChunkMatches(converter, first, sourceEncoding, chunkSize);
        // No explicit reset() here — assertSourceBytesForChunkByChunkMatches calls reset() at the start.
        assertSourceBytesForChunkByChunkMatches(converter, second, sourceEncoding, chunkSize);
    }

    private void assertEncodesCorrectly(
            EncodingConverter converter,
            String testString,
            Charset sourceEncoding,
            Charset targetEncoding,
            int chunkSize)
            throws CharacterCodingException {
        converter.reset();

        byte[] sourceBytes = testString.getBytes(sourceEncoding);
        byte[] expectedBytes = testString.getBytes(targetEncoding);
        byte[] targetBytes = new byte[expectedBytes.length];
        int targetWritePosition = 0;
        ByteBuffer input = ByteBuffer.allocate(chunkSize);
        ByteBuffer output = converter.allocateTargetBuffer(input);

        for (int offset = 0; offset < sourceBytes.length; ) {
            int thisChunkSize = Math.min(input.remaining(), sourceBytes.length - offset);
            input.put(sourceBytes, offset, thisChunkSize);
            input.flip();
            offset += thisChunkSize;

            boolean endOfInput = offset >= sourceBytes.length;
            output = converter.convert(input, output, endOfInput);

            int remaining = output.remaining();
            output.get(targetBytes, targetWritePosition, remaining);
            output.clear();
            targetWritePosition += remaining;
        }

        assertThat(targetWritePosition).isEqualTo(expectedBytes.length);
        assertThat(targetBytes).containsExactly(expectedBytes);
    }

    private static Stream<Charset> allCharSets() {
        return Stream.of(
                StandardCharsets.UTF_8,
                StandardCharsets.UTF_16,
                StandardCharsets.UTF_16BE,
                StandardCharsets.UTF_16LE,
                StandardCharsets.ISO_8859_1,
                StandardCharsets.US_ASCII);
    }

    private static Stream<Charset> capableCharsets() {
        return Stream.of(
                StandardCharsets.UTF_8, StandardCharsets.UTF_16, StandardCharsets.UTF_16BE, StandardCharsets.UTF_16LE);
    }

    private static IntStream chunkSizeStream() {
        return IntStream.of(4, 5, 6, 7, 1024 * 64);
    }

    public static Stream<Arguments> argsAllCharsets() {
        return allCharSets()
                .flatMap(source -> allCharSets()
                        .flatMap(target ->
                                chunkSizeStream().mapToObj(chunkSize -> Arguments.of(source, target, chunkSize))));
    }

    public static Stream<Arguments> argsCapableCharsets() {
        return capableCharsets()
                .flatMap(source -> capableCharsets()
                        .flatMap(target ->
                                chunkSizeStream().mapToObj(chunkSize -> Arguments.of(source, target, chunkSize))));
    }

    /**
     * Mimics the production call pattern: run {@code testString} through the converter chunk by chunk,
     * and after each {@code convert} ask {@code sourceBytesFor} for the source-byte count of this
     * chunk's target output. The sum must equal the input's total source-encoded length.
     */
    private void assertSourceBytesForChunkByChunkMatches(
            EncodingConverter converter, String testString, Charset sourceEncoding, int chunkSize)
            throws CharacterCodingException {
        converter.reset();

        byte[] sourceBytes = testString.getBytes(sourceEncoding);
        ByteBuffer input = ByteBuffer.allocate(chunkSize);
        ByteBuffer output = converter.allocateTargetBuffer(input);

        int totalSourceReported = 0;

        int srcOffset = 0;
        while (srcOffset < sourceBytes.length) {
            int thisChunkSize = Math.min(input.remaining(), sourceBytes.length - srcOffset);
            input.put(sourceBytes, srcOffset, thisChunkSize);
            input.flip();
            srcOffset += thisChunkSize;

            boolean endOfInput = srcOffset >= sourceBytes.length;
            output = converter.convert(input, output, endOfInput);

            totalSourceReported += converter.sourceBytesFor(output, 0, output.limit());

            output.clear();
        }

        // Once the loop has fed the entire source through the converter (including endOfInput=true on the
        // final chunk), the sum of per-chunk sourceBytesFor reports must equal the source's byte length.
        assertThat(totalSourceReported)
                .as("Sum of per-chunk sourceBytesFor must equal source length for %s", sourceEncoding)
                .isEqualTo(sourceBytes.length);
    }
}
