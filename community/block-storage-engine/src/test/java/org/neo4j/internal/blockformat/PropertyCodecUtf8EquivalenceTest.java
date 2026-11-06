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
package org.neo4j.internal.blockformat;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.SplittableRandom;
import org.junit.jupiter.api.Test;

/**
 * The byte path and the String path have to write the same bytes, for every input.
 */
class PropertyCodecUtf8EquivalenceTest {
    private static final byte TYPE_BITS = 0;

    @Test
    void shouldWriteWhatTheStringPathWrites() {
        List<String> corpus = corpus();
        // A count would drift; these are the boundaries the byte path actually decides on, so this asserts
        // that the corpus reaches each of them rather than that it is merely large.
        assertThat(corpus).hasSizeGreaterThan(200);
        assertThat(corpus).as("the empty value").contains("");
        for (int length : new int[] {62, 63, 64, 65}) {
            assertThat(corpus)
                    .as("an ASCII value of exactly %d characters, either side of the codec limit", length)
                    .anyMatch(value -> value.length() == length && value.chars().allMatch(c -> c < 0x80));
        }
        assertThat(corpus)
                .as("values whose only non-ASCII character is last, which a broken ASCII scan would miss")
                .anyMatch(value -> !value.isEmpty()
                        && value.charAt(value.length() - 1) > 0x7f
                        && value.substring(0, value.length() - 1).chars().allMatch(c -> c < 0x80));
        assertThat(corpus)
                .as("a value that is short-string encodable only as Latin-1")
                .anyMatch(value -> !value.isEmpty()
                        && value.length() <= 63
                        && value.chars().allMatch(c -> c < 0x100)
                        && value.chars().anyMatch(c -> c > 0x7f));
        assertThat(corpus)
                .as("a value whose bytes do not round-trip, so that the derivation above is exercised")
                .anyMatch(value -> !new String(value.getBytes(UTF_8), UTF_8).equals(value));

        for (String candidate : corpus) {
            // The comparison has to start from the bytes, and the String has to be derived from them - that
            // is what the old code did, and it is the only way both paths are given the same input. Starting
            // from a String instead lets the two disagree for a reason that has nothing to do with either:
            // an unpaired surrogate is not encodable, so getBytes replaces it with '?', and then the String
            // path is asked about a surrogate while the byte path is asked about a question mark. Both answer
            // correctly and differently, and the test learns nothing.
            byte[] utf8 = candidate.getBytes(UTF_8);
            String value = new String(utf8, UTF_8);

            var viaString = BlockByteBuffer.allocate(8192);
            PropertyCodec.writeString(TYPE_BITS, value, freshScratch(), viaString);

            var viaBytes = BlockByteBuffer.allocate(8192);
            PropertyCodec.writeString(TYPE_BITS, utf8, 0, utf8.length, freshScratch(), viaBytes);

            assertThat(bytesOf(viaBytes))
                    .as("value %s (%d chars, %d bytes)", describe(value), value.length(), utf8.length)
                    .isEqualTo(bytesOf(viaString));
        }
    }

    /**
     * Malformed and out-of-range byte sequences, which no String can produce and a CSV file certainly can.
     * <p>
     * The corpus above is built from Strings and encoded, so every value in it is well-formed UTF-8 made of
     * whole characters, which makes it blind to exactly the inputs the byte path has to survive.
     * <p>
     * The String path cannot be the oracle for bytes that are not well-formed. Decoding them replaces the bad
     * sequence with U+FFFD and re-encoding writes {@code EF BF BD}, so the String path would be asked about a
     * replacement character while the byte path is asked about the original bytes - both answer correctly and
     * differently. So the two contracts are asserted separately, chosen by whether the bytes survive a
     * round-trip: well-formed bytes must match the String path, and malformed bytes must be stored verbatim,
     * which is what {@code prepareEncodeUtf8} refusing them means.
     */
    @Test
    void shouldWriteMalformedBytesVerbatimAndWellFormedOnesAsTheStringPathDoes() {
        List<byte[]> corpus = malformedCorpus();
        assertThat(corpus)
                .as("bytes that do not survive a round-trip, so that the verbatim contract is exercised")
                .anyMatch(utf8 -> !Arrays.equals(new String(utf8, UTF_8).getBytes(UTF_8), utf8));
        assertThat(corpus)
                .as("bytes that do, so that the String path is still cross-checked")
                .anyMatch(utf8 -> Arrays.equals(new String(utf8, UTF_8).getBytes(UTF_8), utf8));

        for (byte[] utf8 : corpus) {
            String value = new String(utf8, UTF_8);
            boolean wellFormed = Arrays.equals(value.getBytes(UTF_8), utf8);

            var expected = BlockByteBuffer.allocate(8192);
            if (wellFormed) {
                PropertyCodec.writeString(TYPE_BITS, value, freshScratch(), expected);
            } else {
                PropertyCodec.writeUtf8String(TYPE_BITS, utf8, 0, utf8.length, expected);
            }

            var viaBytes = BlockByteBuffer.allocate(8192);
            PropertyCodec.writeString(TYPE_BITS, utf8, 0, utf8.length, freshScratch(), viaBytes);

            assertThat(bytesOf(viaBytes))
                    .as(
                            "bytes %s decoding to %s, %s",
                            hex(utf8), describe(value), wellFormed ? "well-formed" : "malformed")
                    .isEqualTo(bytesOf(expected));
        }
    }

    /** The same value written at an offset inside a larger array must encode identically. */
    @Test
    void shouldBeIndifferentToWhereInTheArrayTheValueSits() {
        for (String value : corpus()) {
            byte[] utf8 = value.getBytes(UTF_8);
            byte[] padded = new byte[utf8.length + 7];
            System.arraycopy(utf8, 0, padded, 3, utf8.length);

            var atZero = BlockByteBuffer.allocate(8192);
            PropertyCodec.writeString(TYPE_BITS, utf8, 0, utf8.length, freshScratch(), atZero);

            var atOffset = BlockByteBuffer.allocate(8192);
            PropertyCodec.writeString(TYPE_BITS, padded, 3, utf8.length, freshScratch(), atOffset);

            assertThat(bytesOf(atOffset))
                    .as("value %s at offset 3", describe(value))
                    .isEqualTo(bytesOf(atZero));
        }
    }

    /** A reused scratch array must not let one value leak into the next, on either path. */
    @Test
    void shouldNotCarryOneValueIntoTheNextThroughAReusedScratch() {
        byte[] byteScratch = freshScratch();
        byte[] stringScratch = freshScratch();
        for (String value : corpus()) {
            byte[] utf8 = value.getBytes(UTF_8);

            var fresh = BlockByteBuffer.allocate(8192);
            PropertyCodec.writeString(TYPE_BITS, utf8, 0, utf8.length, freshScratch(), fresh);

            var reused = BlockByteBuffer.allocate(8192);
            PropertyCodec.writeString(TYPE_BITS, utf8, 0, utf8.length, byteScratch, reused);

            assertThat(bytesOf(reused))
                    .as("value %s through a scratch the previous values dirtied", describe(value))
                    .isEqualTo(bytesOf(fresh));

            var freshFromString = BlockByteBuffer.allocate(8192);
            PropertyCodec.writeString(TYPE_BITS, value, freshScratch(), freshFromString);

            var reusedFromString = BlockByteBuffer.allocate(8192);
            PropertyCodec.writeString(TYPE_BITS, value, stringScratch, reusedFromString);

            assertThat(bytesOf(reusedFromString))
                    .as("value %s from a String through a dirtied scratch", describe(value))
                    .isEqualTo(bytesOf(freshFromString));
        }
    }

    /**
     * Byte sequences a String mostly cannot round-trip to. The malformed ones must be stored verbatim and the
     * well-formed ones must match the String path; none of them may throw.
     */
    private static List<byte[]> malformedCorpus() {
        List<byte[]> values = new ArrayList<>();
        byte[] ascii = "abcdefgh".getBytes(UTF_8);

        // Every byte on its own, so nothing is left to chance about which are legal.
        for (int b = 0; b < 256; b++) {
            values.add(new byte[] {(byte) b});
            values.add(new byte[] {(byte) 'a', (byte) b});
            values.add(new byte[] {(byte) b, (byte) 'a'});
        }

        // A two-byte lead as the very last byte: the truncation case.
        for (byte lead : new byte[] {(byte) 0xC2, (byte) 0xC3, (byte) 0xC4, (byte) 0xDF, (byte) 0xE0, (byte) 0xF0}) {
            values.add(new byte[] {lead});
            values.add(concat(ascii, new byte[] {lead}));
            // And followed by something that is not a continuation.
            values.add(new byte[] {lead, 'a'});
            values.add(new byte[] {lead, (byte) 0xC3});
            values.add(concat(ascii, new byte[] {lead, 'z'}));
        }

        // Overlong encodings of ASCII, which are malformed however harmless they look.
        values.add(new byte[] {(byte) 0xC0, (byte) 0xAF});
        values.add(new byte[] {(byte) 0xC1, (byte) 0xBF});
        values.add(concat(ascii, new byte[] {(byte) 0xC0, (byte) 0x80}));

        // Continuations with no lead, alone and buried.
        for (byte continuation : new byte[] {(byte) 0x80, (byte) 0xA5, (byte) 0xBF}) {
            values.add(new byte[] {continuation});
            values.add(concat(ascii, new byte[] {continuation}));
            values.add(concat(new byte[] {continuation}, ascii));
        }

        // A well-formed Latin-1 value with one byte corrupted, at each position, for lengths either side of
        // the codec's character limit.
        for (int chars : new int[] {1, 2, 31, 32, 62, 63, 64}) {
            byte[] latin1 = new byte[chars * 2];
            for (int i = 0; i < chars; i++) {
                latin1[2 * i] = (byte) 0xC3;
                latin1[2 * i + 1] = (byte) (0xA0 + (i % 0x20));
            }
            values.add(latin1.clone());
            for (int at : new int[] {0, 1, latin1.length - 2, latin1.length - 1}) {
                byte[] broken = latin1.clone();
                broken[at] = (byte) 0xFF;
                values.add(broken);
                byte[] widened = latin1.clone();
                widened[at] = (byte) 0xC4; // a lead outside Latin-1, so the character is 256 or above
                values.add(widened);
            }
        }
        return values;
    }

    private static byte[] concat(byte[] first, byte[] second) {
        byte[] out = new byte[first.length + second.length];
        System.arraycopy(first, 0, out, 0, first.length);
        System.arraycopy(second, 0, out, first.length, second.length);
        return out;
    }

    private static String hex(byte[] bytes) {
        StringBuilder out = new StringBuilder("[");
        for (int i = 0; i < Math.min(bytes.length, 12); i++) {
            out.append(i > 0 ? " " : "").append("%02x".formatted(bytes[i]));
        }
        return out.append(bytes.length > 12 ? " ...]" : "]").toString();
    }

    private static byte[] freshScratch() {
        return new byte[PropertyCodec.MAX_SHORTSTRING_LENGTH];
    }

    private static byte[] bytesOf(BlockByteBuffer buffer) {
        int length = buffer.position();
        buffer.flip();
        byte[] bytes = new byte[length];
        for (int i = 0; i < length; i++) {
            bytes[i] = buffer.get();
        }
        return bytes;
    }

    private static String describe(String value) {
        StringBuilder out = new StringBuilder("\"");
        for (int i = 0; i < Math.min(value.length(), 20); i++) {
            char c = value.charAt(i);
            out.append(c < 0x20 || c > 0x7e ? "\\u%04x".formatted((int) c) : c);
        }
        return out.append(value.length() > 20 ? "...\"" : "\"").toString();
    }

    /**
     * Values that land on both sides of every boundary the byte path decides on.
     * <p>
     * The lengths bracket 63 characters exactly, because that is where short-string encoding stops being
     * attempted and where the byte path stops being able to read a length off the byte count. The alphabets
     * are the codecs' own: digits, upper, lower, hex, punctuation and email-shaped, so that each codec is
     * actually selected by something. Latin-1 and wider characters are in because they are the case the byte
     * path must refuse to handle itself.
     */
    private static List<String> corpus() {
        List<String> values = new ArrayList<>();
        SplittableRandom rng = new SplittableRandom(11);

        String[] alphabets = {
            "0123456789",
            "0123456789 .-+,'",
            "ABCDEFGHIJKLMNOPQRSTUVWXYZ",
            "abcdefghijklmnopqrstuvwxyz",
            "abcdef0123456789",
            "ABCDEF0123456789",
            "abcdefghijklmnopqrstuvwxyz0123456789",
            "abcABC123_.-:/@",
            "user.name@example.com",
            "https://example.com/a/b?c=d&e=f",
            "àáâãäåæçèéêëìíîïñòóôõö",
            "aàbácçd",
            // Latin Extended-A: U+0100 upwards, whose lead byte is 0xC4 or 0xC5. Every accented character
            // above is in U+00E0-U+00F6 and leads with 0xC3, so without these the corpus never contains a
            // two-byte lead outside the Latin-1 pair and cannot tell a correct lead test from a sloppy one.
            "ĀāĂăĄąĆćĈĉĊċČčĎď",
            "aĀbāc",
            "àĀáā",
            "日本語のテキスト",
            "emoji 😀 here",
        };

        // Empty and one character, then every length either side of the codec limit, then well past it.
        // 63 is where short-string encoding stops being attempted, and 189 is 3 x 63 - the byte count above
        // which a value cannot decode to 63 or fewer chars, and so the point where the encoder stops needing
        // to decode at all. Both are bracketed, because both are branches.
        int[] lengths = {0, 1, 2, 3, 31, 32, 61, 62, 63, 64, 65, 66, 127, 128, 188, 189, 190, 191, 255, 300};
        for (String alphabet : alphabets) {
            for (int length : lengths) {
                values.add(build(alphabet, length, rng));
            }
        }

        // Values that are ASCII but for one character, at the start, middle and end - the byte path's ASCII
        // test has to fail for all three, and a test that only puts it first would pass with a broken scan.
        String ascii = "abcdefghij";
        for (int length : new int[] {1, 2, 32, 63, 64, 65}) {
            String base = build(ascii, Math.max(length, 1), rng);
            values.add("é" + base.substring(Math.min(1, base.length())));
            values.add(
                    base.isEmpty()
                            ? "é"
                            : base.substring(0, base.length() / 2) + "é" + base.substring(base.length() / 2));
            values.add(base + "é");
        }
        // Long values with exactly one non-ASCII character, placed at each offset around a word boundary and
        // near the end. The ASCII test reads eight bytes at a time with a scalar tail, so a wrong bound in
        // either half shows up only here: a value that is ASCII for hundreds of bytes and then is not.
        for (int length : new int[] {64, 71, 72, 73, 128, 255, 256, 300}) {
            for (int at : new int[] {0, 7, 8, 9, length / 2, length - 2, length - 1}) {
                if (at >= 0 && at < length) {
                    StringBuilder value = new StringBuilder(build(ascii, length, rng));
                    value.setCharAt(at, 'é');
                    values.add(value.toString());
                }
            }
        }
        // Exactly 63 characters - the most a codec holds - in more than 63 bytes, by mixing in Latin-1
        // characters one at a time. These are the values the byte-count prechecks must not turn away, and the
        // tightest of them is the one that pins the bound: 62 ASCII plus one Latin-1 is 63 characters in 64
        // bytes. Placed at the front, the middle and the end, since a precheck that counted only a prefix
        // would otherwise pass.
        for (int latin1Chars = 1; latin1Chars <= 5; latin1Chars++) {
            String accented = "é".repeat(latin1Chars);
            String plain = build(ascii, PropertyCodec.MAX_SHORTSTRING_LENGTH - latin1Chars, rng);
            values.add(accented + plain);
            values.add(plain + accented);
            values.add(plain.substring(0, plain.length() / 2) + accented + plain.substring(plain.length() / 2));
        }
        return values;
    }

    private static String build(String alphabet, int length, SplittableRandom rng) {
        StringBuilder out = new StringBuilder(length);
        for (int i = 0; i < length; i++) {
            out.append(alphabet.charAt(rng.nextInt(alphabet.length())));
        }
        return out.toString();
    }
}
