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
package org.neo4j.wal.enveloped;

import static java.nio.ByteOrder.LITTLE_ENDIAN;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.neo4j.io.fs.ReadableChannel.BASE_TERM;
import static org.neo4j.storageengine.api.TransactionIdStore.BASE_CHECKSUM;
import static org.neo4j.storageengine.api.TransactionIdStore.UNKNOWN_TX_ID;
import static org.neo4j.wal.enveloped.LogEnvelopeHeaderSerializerV10.OFFSET_APPEND_INDEX;
import static org.neo4j.wal.enveloped.LogEnvelopeHeaderSerializerV10.OFFSET_CHECKSUM;
import static org.neo4j.wal.enveloped.LogEnvelopeHeaderSerializerV10.OFFSET_ENVELOPE_TYPE;
import static org.neo4j.wal.enveloped.LogEnvelopeHeaderSerializerV10.OFFSET_TERM;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Map;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.neo4j.io.fs.ChecksumMismatchException;
import org.neo4j.test.extension.testdirectory.TestDirectoryExtension;
import org.neo4j.wal.enveloped.LogEnvelopeHeader.EnvelopeType;

@TestDirectoryExtension
class EnvelopeWriteChannelRawRangeTest extends EnvelopeWriteChannelTestSupport {
    private static final int FILLER_SIZE = 50;

    // a cut at every byte, segment-aligned cuts, and one call crossing several boundaries and a buffer-window wrap
    static IntStream chunkSizes() {
        return IntStream.of(1, SEGMENT_SIZE, 3 * SEGMENT_SIZE + 7);
    }

    @ParameterizedTest
    @MethodSource("chunkSizes")
    void replayInArbitraryChunksReproducesTheSourceFileAndState(int chunkSize) throws IOException {
        var envelopes = writeSource();
        assertThat(envelopes.values())
                .as("the source must hold padding runs wider than a header for in-stream padding to be exercised")
                .anyMatch(env -> env.endPosition() - env.unpaddedEndPosition() > HEADER_SIZE);
        var last = envelopes.get((long) envelopes.size() - 1);
        byte[] src = fileBytes(srcLogPath());

        try (var dest = destStoreChannel()) {
            dest.write(ByteBuffer.wrap(src, 0, SEGMENT_SIZE));
            try (var writer = createWriter(dest, SEGMENT_SIZE, -1L)) {
                for (int from = SEGMENT_SIZE; from < src.length; from += chunkSize) {
                    writer.appendRawRange(ByteBuffer.wrap(src, from, Math.min(chunkSize, src.length - from)));
                }
                writer.verifyAtEntryBoundary();

                assertThat(writer.currentIndex()).isEqualTo(last.appendIndex());
                assertThat(writer.currentChecksum()).isEqualTo(last.checksum());
                assertThat(writer.currentTerm()).isEqualTo(last.term());
                writer.prepareForFlush().flush();
            }
        }
        assertThat(fileBytes(destLogPath())).isEqualTo(src);
    }

    @Test
    void corruptEnvelopeIsRejectedBeforeAnyOfItsBytesAreDurable() throws IOException {
        var envelopes = writeSource();
        var corrupted = envelopes.get((long) envelopes.size() / 2);
        byte[] src = fileBytes(srcLogPath());
        src[(int) corrupted.beginPosition() + HEADER_SIZE] ^= 1;

        try (var dest = destStoreChannel()) {
            dest.write(ByteBuffer.wrap(src, 0, SEGMENT_SIZE));
            try (var writer = createWriter(dest, SEGMENT_SIZE, -1L)) {
                assertThatThrownBy(() -> {
                            for (int from = SEGMENT_SIZE; from < src.length; from += SEGMENT_SIZE) {
                                writer.appendRawRange(
                                        ByteBuffer.wrap(src, from, Math.min(SEGMENT_SIZE, src.length - from)));
                            }
                        })
                        .isInstanceOf(ChecksumMismatchException.class);
                writer.prepareForFlush().flush();
            }
        }
        byte[] durable = fileBytes(destLogPath());
        assertThat((long) durable.length).isLessThanOrEqualTo(corrupted.beginPosition());
        assertThat(durable).isEqualTo(Arrays.copyOf(src, durable.length));
    }

    @Test
    void entriesThatDoNotContinueTheChannelsIndexAreRejected() throws IOException {
        writeSource();
        byte[] src = fileBytes(srcLogPath());

        try (var dest = destStoreChannel()) {
            dest.write(ByteBuffer.wrap(src, 0, SEGMENT_SIZE));
            // same checksum chain seed, so only the index can tell the entries do not follow on
            try (var writer = createWriter(dest, SEGMENT_SIZE, 5L)) {
                assertThatThrownBy(() -> writer.appendRawRange(ByteBuffer.wrap(src, SEGMENT_SIZE, SEGMENT_SIZE)))
                        .isInstanceOf(IllegalStateException.class)
                        .hasMessageContaining("does not continue the entries");
            }
        }
    }

    @Test
    void validEnvelopesThatDoNotContinueTheChecksumChainAreRejected() throws IOException {
        writeSource();
        byte[] src = fileBytes(srcLogPath());

        try (var dest = destStoreChannel()) {
            dest.write(ByteBuffer.wrap(src, 0, SEGMENT_SIZE));
            // every envelope's own checksum holds; only the seed the chain must continue from differs
            try (var writer = createWriter(dest, SEGMENT_SIZE, -1L, BASE_CHECKSUM + 1, BASE_TERM, UNKNOWN_TX_ID)) {
                assertThatThrownBy(() -> writer.appendRawRange(ByteBuffer.wrap(src, SEGMENT_SIZE, SEGMENT_SIZE)))
                        .isInstanceOf(ChecksumMismatchException.class)
                        .hasMessageContaining("chain is broken");
            }
        }
    }

    @Test
    void entryWithALowerTermThanTheChannelsIsRejected() throws IOException {
        var envelopes = writeSource();
        byte[] src = fileBytes(srcLogPath());

        try (var dest = destStoreChannel()) {
            dest.write(ByteBuffer.wrap(src, 0, SEGMENT_SIZE));
            // chain and index continue, so only the term going backwards can reject
            long laterTerm = envelopes.get(0L).term() + 1;
            try (var writer = createWriter(dest, SEGMENT_SIZE, -1L, BASE_CHECKSUM, laterTerm, UNKNOWN_TX_ID)) {
                assertThatThrownBy(() -> writer.appendRawRange(ByteBuffer.wrap(src, SEGMENT_SIZE, SEGMENT_SIZE)))
                        .isInstanceOf(IllegalStateException.class)
                        .hasMessageContaining("does not continue the entries");
            }
        }
    }

    @Test
    void continuationEnvelopeWithNoOpenEntryIsRejected() throws IOException {
        var envelopes = writeSource();
        long continuation = firstContinuation(envelopes);
        var opening = envelopes.get(continuation - 1);
        var orphan = envelopes.get(continuation);
        byte[] src = fileBytes(srcLogPath());

        try (var dest = destStoreChannel()) {
            dest.write(ByteBuffer.wrap(src, 0, SEGMENT_SIZE));
            // chain, index and term all continue from the opening envelope, but the fresh channel has no entry open
            try (var writer = createWriter(
                    dest, SEGMENT_SIZE, opening.appendIndex(), opening.checksum(), opening.term(), UNKNOWN_TX_ID)) {
                int from = (int) orphan.beginPosition();
                assertThatThrownBy(() -> writer.appendRawRange(
                                ByteBuffer.wrap(src, from, (int) orphan.unpaddedEndPosition() - from)))
                        .isInstanceOf(IllegalStateException.class)
                        .hasMessageContaining("does not continue the entries");
            }
        }
    }

    @Test
    void entryStartEnvelopeWhileAnEntryIsOpenIsRejected() throws IOException {
        var envelopes = writeSource();
        long continuation = firstContinuation(envelopes);
        var opening = envelopes.get(continuation - 1);
        var next = envelopes.get(continuation);
        byte[] src = fileBytes(srcLogPath());
        // chained, next index, same term: only the entry the opening envelope left open can reject it
        var entryStart =
                rewrittenEnvelope(src, next, EnvelopeType.FULL.typeValue, opening.appendIndex() + 1, next.term());

        try (var dest = destStoreChannel()) {
            dest.write(ByteBuffer.wrap(src, 0, SEGMENT_SIZE));
            try (var writer = createWriter(dest, SEGMENT_SIZE, -1L)) {
                writer.appendRawRange(ByteBuffer.wrap(src, SEGMENT_SIZE, (int) opening.endPosition() - SEGMENT_SIZE));
                assertThatThrownBy(() -> writer.appendRawRange(entryStart))
                        .isInstanceOf(IllegalStateException.class)
                        .hasMessageContaining("does not continue the entries");
            }
        }
    }

    @Test
    void continuationEnvelopeWithAHigherTermIsRejected() throws IOException {
        var envelopes = writeSource();
        long continuation = firstContinuation(envelopes);
        var opening = envelopes.get(continuation - 1);
        var next = envelopes.get(continuation);
        byte[] src = fileBytes(srcLogPath());
        // chained, same index and type: only the term, which an entry start may raise but a continuation may not
        var higherTerm = rewrittenEnvelope(
                src, next, src[(int) next.beginPosition() + OFFSET_ENVELOPE_TYPE], next.appendIndex(), next.term() + 1);

        try (var dest = destStoreChannel()) {
            dest.write(ByteBuffer.wrap(src, 0, SEGMENT_SIZE));
            try (var writer = createWriter(dest, SEGMENT_SIZE, -1L)) {
                writer.appendRawRange(ByteBuffer.wrap(src, SEGMENT_SIZE, (int) opening.endPosition() - SEGMENT_SIZE));
                assertThatThrownBy(() -> writer.appendRawRange(higherTerm))
                        .isInstanceOf(IllegalStateException.class)
                        .hasMessageContaining("does not continue the entries");
            }
        }
    }

    @Test
    void corruptFileStartFillerIsRejectedBeforeItBecomesDurable() throws IOException {
        writeFillerSource();
        byte[] src = fileBytes(srcLogPath());
        src[SEGMENT_SIZE + HEADER_SIZE] ^= 1;

        try (var dest = destStoreChannel()) {
            dest.write(ByteBuffer.wrap(src, 0, SEGMENT_SIZE));
            try (var writer = createWriter(dest, SEGMENT_SIZE, -1L)) {
                assertThatThrownBy(() ->
                                writer.appendRawRange(ByteBuffer.wrap(src, SEGMENT_SIZE, src.length - SEGMENT_SIZE)))
                        .isInstanceOf(ChecksumMismatchException.class);
                writer.prepareForFlush().flush();
            }
        }
        assertThat(fileBytes(destLogPath())).hasSize(SEGMENT_SIZE);
    }

    @Test
    void rangeEndingMidEnvelopeIsNotAtAnEntryBoundary() throws IOException {
        writeSource();
        byte[] src = fileBytes(srcLogPath());

        try (var dest = destStoreChannel()) {
            dest.write(ByteBuffer.wrap(src, 0, SEGMENT_SIZE));
            try (var writer = createWriter(dest, SEGMENT_SIZE, -1L)) {
                writer.appendRawRange(ByteBuffer.wrap(src, SEGMENT_SIZE, src.length - SEGMENT_SIZE - 3));
                assertThatThrownBy(writer::verifyAtEntryBoundary)
                        .isInstanceOf(IllegalStateException.class)
                        .hasMessageContaining("bytes pending");
            }
        }
    }

    @Test
    void rangeEndingAfterABeginEnvelopeIsNotAtAnEntryBoundary() throws IOException {
        var envelopes = writeSource();
        var opening = envelopes.get(firstContinuation(envelopes) - 1);
        byte[] src = fileBytes(srcLogPath());

        try (var dest = destStoreChannel()) {
            dest.write(ByteBuffer.wrap(src, 0, SEGMENT_SIZE));
            try (var writer = createWriter(dest, SEGMENT_SIZE, -1L)) {
                // ends on a whole envelope, so only the entry it leaves open can reject
                writer.appendRawRange(ByteBuffer.wrap(src, SEGMENT_SIZE, (int) opening.endPosition() - SEGMENT_SIZE));
                assertThatThrownBy(writer::verifyAtEntryBoundary)
                        .isInstanceOf(IllegalStateException.class)
                        .hasMessageContaining("is still open");
            }
        }
    }

    @Test
    void fileStartFillerIsCopiedButNotAcceptedMidFile() throws IOException {
        writeFillerSource();
        byte[] src = fileBytes(srcLogPath());

        try (var dest = destStoreChannel()) {
            dest.write(ByteBuffer.wrap(src, 0, SEGMENT_SIZE));
            try (var writer = createWriter(dest, SEGMENT_SIZE, -1L)) {
                writer.appendRawRange(ByteBuffer.wrap(src, SEGMENT_SIZE, src.length - SEGMENT_SIZE));
                writer.verifyAtEntryBoundary();
                assertThat(writer.currentIndex()).isEqualTo(0);

                assertThatThrownBy(() -> writer.appendRawRange(ByteBuffer.wrap(src, SEGMENT_SIZE, FILLER_SIZE)))
                        .isInstanceOf(IllegalStateException.class)
                        .hasMessageContaining("only FULL, BEGIN, MIDDLE and END");
                writer.prepareForFlush().flush();
            }
        }
        assertThat(fileBytes(destLogPath())).isEqualTo(src);
    }

    /** A copy of {@code envelope} with a new type, index and term, re-sealed so its own checksum still holds. */
    private ByteBuffer rewrittenEnvelope(byte[] src, EnvelopeInfo envelope, byte type, long index, long term) {
        var copy = ByteBuffer.wrap(
                        Arrays.copyOfRange(src, (int) envelope.beginPosition(), (int) envelope.unpaddedEndPosition()))
                .order(LITTLE_ENDIAN);
        copy.put(OFFSET_ENVELOPE_TYPE, type);
        copy.putLong(OFFSET_APPEND_INDEX, index);
        copy.putLong(OFFSET_TERM, term);
        copy.putInt(OFFSET_CHECKSUM, envelopeCrc(copy));
        return copy;
    }

    private void writeFillerSource() throws IOException {
        try (var srcChannel = srcStoreChannel()) {
            writeLogHeader(srcChannel, SEGMENT_SIZE, -1L, BASE_TERM, BASE_CHECKSUM);
            try (var writer = createWriter(srcChannel, SEGMENT_SIZE, -1L)) {
                writer.insertStartOffset(FILLER_SIZE);
                writeEntry(writer, SMALL_BYTES, TERM);
                writer.prepareForFlush().flush();
            }
        }
    }

    /** The key of the first envelope that continues an entry opened by the envelope before it. */
    private static long firstContinuation(Map<Long, EnvelopeInfo> envelopes) {
        long continuation = 1;
        while (envelopes.get(continuation).appendIndex()
                != envelopes.get(continuation - 1).appendIndex()) {
            continuation++;
        }
        return continuation;
    }

    private Map<Long, EnvelopeInfo> writeSource() throws IOException {
        try (var srcChannel = srcStoreChannel()) {
            writeEnvelopeData(srcChannel, SEGMENT_SIZE, PayloadShape.LONG_RUN);
        }
        try (var srcChannel = srcStoreChannel()) {
            return readEnvelopeData(srcChannel, SEGMENT_SIZE);
        }
    }
}
