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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.neo4j.io.fs.ReadableChannel.BASE_TERM;
import static org.neo4j.memory.EmptyMemoryTracker.INSTANCE;
import static org.neo4j.storageengine.api.TransactionIdStore.BASE_CHECKSUM;
import static org.neo4j.storageengine.api.TransactionIdStore.UNKNOWN_TX_ID;
import static org.neo4j.wal.rotation.LogRotation.NO_ROTATION;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.neo4j.test.extension.testdirectory.TestDirectoryExtension;
import org.neo4j.wal.LogTracers;
import org.neo4j.wal.LogVersionBridge;
import org.neo4j.wal.entry.LogFormat;
import org.neo4j.wal.enveloped.LogEnvelopeHeader.EnvelopeHeader;
import org.neo4j.wal.enveloped.LogEnvelopeHeader.EnvelopeType;

/**
 * Runs the {@link EnvelopeWriteChannelTest} suite against the V11 envelope layout, which adds the max transaction id
 * to every envelope header, and covers the transaction id tracking that only V11 does.
 */
@TestDirectoryExtension
class EnvelopeWriteChannelV11Test extends EnvelopeWriteChannelTest {
    private static final String READS_HEADERLESS_FILES =
            "Reads back files without a log header, which EnvelopeReadChannel can only interpret as V10";
    private static final String V10_LAYOUT = "Payload sizes and offsets are tuned to the V10 envelope header size";

    @Override
    LogFormat logFormat() {
        return LogFormat.V11;
    }

    @Test
    void txIdIsWrittenIntoEveryEnvelopeOfAnEntry() throws IOException {
        int segmentSize = 128;
        var fileChannel = storeChannel();
        try (var channel = writeChannel(fileChannel, segmentSize, buffer(segmentSize * 4))) {
            writeTxEntry(channel, INITIAL_TX_ID, bytes(random, segmentSize * 2));
            channel.prepareForFlush();
        }

        var headers = envelopeHeaders(fileData(segmentSize), segmentSize);
        assertThat(headers)
                .extracting(EnvelopeHeader::type)
                .containsExactly(EnvelopeType.BEGIN, EnvelopeType.MIDDLE, EnvelopeType.END);
        assertThat(headers).extracting(EnvelopeHeader::txId).containsOnly(INITIAL_TX_ID);
    }

    @Test
    void maxTxIdOnlyMovesForward() throws IOException {
        int segmentSize = 256;
        var fileChannel = storeChannel();
        try (var channel = writeChannel(fileChannel, segmentSize, buffer(segmentSize * 4))) {
            writeTxEntry(channel, INITIAL_TX_ID, SMALL_BYTES);
            writeTxEntry(channel, INITIAL_TX_ID + 1, SMALL_BYTES);
            // an MVCC continuation refers back to an earlier transaction
            writeTxEntry(channel, INITIAL_TX_ID - 5, SMALL_BYTES);
            // as does an entry with no transaction of its own
            writeTxEntry(channel, UNKNOWN_TX_ID, SMALL_BYTES);
            assertThat(channel.currentMaxTxId()).isEqualTo(INITIAL_TX_ID + 1);
            channel.prepareForFlush();
        }

        assertThat(envelopeHeaders(fileData(segmentSize), segmentSize))
                .extracting(EnvelopeHeader::txId)
                .containsExactly(INITIAL_TX_ID, INITIAL_TX_ID + 1, INITIAL_TX_ID + 1, INITIAL_TX_ID + 1);
    }

    @Test
    void txIdLatchesAtTheStartOfTheNextEntry() throws IOException {
        int segmentSize = 256;
        var fileChannel = storeChannel();
        try (var channel = writeChannel(fileChannel, segmentSize, buffer(segmentSize * 4))) {
            writeTxEntry(channel, INITIAL_TX_ID, SMALL_BYTES);

            channel.putTxId(INITIAL_TX_ID + 1);
            assertThat(channel.currentMaxTxId())
                    .as("not part of the log until its entry is")
                    .isEqualTo(INITIAL_TX_ID);
            writeTxEntry(channel, UNKNOWN_TX_ID, SMALL_BYTES);
            assertThat(channel.currentMaxTxId()).isEqualTo(INITIAL_TX_ID + 1);
        }
    }

    @Test
    void firstTxIdMayBeAnything() throws IOException {
        try (var channel = writeChannel(storeChannel(), SEGMENT_SIZE, buffer(SEGMENT_SIZE * 4))) {
            assertThat(channel.currentMaxTxId()).isEqualTo(UNKNOWN_TX_ID);
            writeTxEntry(channel, 1000, SMALL_BYTES);
            assertThat(channel.currentMaxTxId()).isEqualTo(1000);
        }
    }

    @Test
    void txIdGapIsRejected() throws IOException {
        try (var channel = writeChannel(storeChannel(), SEGMENT_SIZE, buffer(SEGMENT_SIZE * 4))) {
            writeTxEntry(channel, INITIAL_TX_ID, SMALL_BYTES);

            assertThatThrownBy(() -> channel.putTxId(INITIAL_TX_ID + 2))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("leaves a gap");
            assertThat(channel.currentMaxTxId()).isEqualTo(INITIAL_TX_ID);
        }
    }

    @Test
    void rebaseMayMoveTheMaxTxIdBackwards() throws IOException {
        int segmentSize = 256;
        var fileChannel = storeChannel();
        try (var channel = writeChannel(fileChannel, segmentSize, buffer(segmentSize * 4))) {
            writeTxEntry(channel, INITIAL_TX_ID, SMALL_BYTES);

            channel.rebaseTxId(10);
            writeTxEntry(channel, UNKNOWN_TX_ID, SMALL_BYTES);
            writeTxEntry(channel, 11, SMALL_BYTES);
            assertThat(channel.currentMaxTxId()).isEqualTo(11);
            channel.prepareForFlush();
        }

        assertThat(envelopeHeaders(fileData(segmentSize), segmentSize))
                .extracting(EnvelopeHeader::txId)
                .containsExactly(INITIAL_TX_ID, 10L, 11L);
    }

    @Test
    void rebaseIsRejectedPartWayThroughAnEntry() throws IOException {
        int segmentSize = 128;
        try (var channel = writeChannel(storeChannel(), segmentSize, buffer(segmentSize * 4))) {
            channel.beginChecksumForWriting();
            channel.putVersion(KERNEL_VERSION);
            channel.putTerm(TERM);
            channel.putTxId(INITIAL_TX_ID);
            channel.putContentType(CONTENT_TYPE);
            // spill into the next segment so the entry's first envelope is written
            byte[] data = bytes(random, segmentSize);
            channel.put(data, data.length);

            assertThatThrownBy(() -> channel.rebaseTxId(10))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("part way through");
        }
    }

    @Test
    void rotationCarriesMaxTxIdIntoTheNextFileHeader() throws IOException {
        int segmentSize = 128;
        var fileChannel = storeChannel();
        try (var channel = writeChannel(
                fileChannel,
                segmentSize,
                buffer(segmentSize * 4),
                logRotation(fileChannel, header(segmentSize), segmentSize * 2L),
                LogTracers.NULL)) {
            writeTxEntry(channel, INITIAL_TX_ID, SMALL_BYTES);
            // spans into a second data segment, which rotates the file part way through this entry
            writeTxEntry(channel, INITIAL_TX_ID + 1, bytes(random, segmentSize));

            assertThat(lastRotatedAppendIndex).isEqualTo(FIRST_INDEX + 1);
            assertThat(lastRotatedMaxTxId)
                    .as("the entry's first envelope, in the old file, already carries its id")
                    .isEqualTo(INITIAL_TX_ID + 1);
        }
    }

    @Test
    void truncationResetsMaxTxIdAndDropsAPendingOne() throws IOException {
        int segmentSize = 256;
        var fileChannel = storeChannel();
        try (var channel = writeChannel(
                fileChannel,
                segmentSize,
                buffer(segmentSize * 4),
                logRotation(fileChannel, header(segmentSize), segmentSize * 100L),
                LogTracers.NULL)) {
            writeTxEntry(channel, INITIAL_TX_ID, SMALL_BYTES);
            int firstChecksum = channel.currentChecksum();
            channel.prepareForFlush();
            long truncatePosition = channel.position();
            writeTxEntry(channel, INITIAL_TX_ID + 1, SMALL_BYTES);
            channel.putTxId(INITIAL_TX_ID + 2);
            channel.prepareForFlush();

            channel.truncateToPosition(truncatePosition, firstChecksum, FIRST_INDEX, TERM, INITIAL_TX_ID);

            assertThat(channel.currentMaxTxId()).isEqualTo(INITIAL_TX_ID);
            writeTxEntry(channel, UNKNOWN_TX_ID, SMALL_BYTES);
            assertThat(channel.currentMaxTxId()).isEqualTo(INITIAL_TX_ID);
        }
    }

    @Test
    void readChannelReportsMaxTxIdOfEachEntry() throws IOException {
        int segmentSize = 128;
        long[] txIds = {INITIAL_TX_ID, INITIAL_TX_ID + 1, INITIAL_TX_ID - 3, INITIAL_TX_ID + 2};
        long[] expectedMax = {INITIAL_TX_ID, INITIAL_TX_ID + 1, INITIAL_TX_ID + 1, INITIAL_TX_ID + 2};
        var storeChannel = storeChannel();
        writeLogHeader(storeChannel, segmentSize, FIRST_INDEX - 1, BASE_TERM, BASE_CHECKSUM);
        try (var writer = createWriter(storeChannel, segmentSize, FIRST_INDEX - 1)) {
            for (long txId : txIds) {
                // a multi-segment entry among them, so the id is read off continuation envelopes too
                writeTxEntry(writer, txId, bytes(random, txId == INITIAL_TX_ID + 1 ? segmentSize * 2 : 20));
            }
            writer.prepareForFlush().flush();
        }

        try (var reader = new EnvelopeReadChannel(
                storeChannel(), segmentSize, LogVersionBridge.NO_MORE_CHANNELS, INSTANCE, false)) {
            assertThat(reader.getLogFormatVersion()).isEqualTo(LogFormat.V11);
            reader.alignWithStartEntry();
            for (int i = 0; i < txIds.length; i++) {
                if (i > 0) {
                    reader.goToNextEntry();
                }
                assertThat(reader.getAppendIndex()).isEqualTo(FIRST_INDEX + i);
                assertThat(reader.getMaxTxId()).as("entry %d", i).isEqualTo(expectedMax[i]);
            }
        }
    }

    @Test
    void writerSeededWithMaxTxIdContinuesFromIt() throws IOException {
        int segmentSize = 256;
        var fileChannel = storeChannel();
        try (var channel = writeChannel(
                fileChannel,
                segmentSize,
                BASE_CHECKSUM,
                buffer(segmentSize * 4),
                NO_ROTATION,
                LogTracers.NULL,
                segmentSize,
                FIRST_INDEX - 1,
                BASE_TERM,
                INITIAL_TX_ID)) {
            writeTxEntry(channel, UNKNOWN_TX_ID, SMALL_BYTES);
            assertThatThrownBy(() -> channel.putTxId(INITIAL_TX_ID + 2)).isInstanceOf(IllegalStateException.class);
            writeTxEntry(channel, INITIAL_TX_ID + 1, SMALL_BYTES);
            channel.prepareForFlush();
        }

        assertThat(envelopeHeaders(fileData(segmentSize), segmentSize))
                .extracting(EnvelopeHeader::txId)
                .containsExactly(INITIAL_TX_ID, INITIAL_TX_ID + 1);
    }

    @Override
    @Test
    @Disabled(V10_LAYOUT)
    void writeDataThatHasZeroChecksums() {}

    @Override
    @Test
    @Disabled(V10_LAYOUT)
    void directPutAllOffsetIntoSegment() {}

    @Override
    @Test
    @Disabled(V10_LAYOUT)
    void directPutAllOverBufferSize() {}

    @Override
    @Test
    @Disabled(V10_LAYOUT)
    void directPutAllDoesNotRotateIfEndsAtFileMax() {}

    @Override
    @Test
    @Disabled(V10_LAYOUT)
    void directPutAllDoesNotRotateInMiddle() {}

    @Override
    @Test
    @Disabled(V10_LAYOUT)
    void directPutAllThrowsIfOffsetAlignedWhenCurrentOffsetBeforePadZone() {}

    @Override
    @Test
    @Disabled(READS_HEADERLESS_FILES)
    void directPutAllCanAppendAfterEntryLatePadded(int segmentSize, int dataSize, int entryCount, int splitIndex) {}

    @Override
    @Test
    @Disabled(READS_HEADERLESS_FILES)
    void directPutAllWithStartOffsetChecksumMatches(
            int segmentSize, int dataSize, int entryCount, int startIndex, int midIndex) {}

    @Override
    @Test
    @Disabled(READS_HEADERLESS_FILES)
    void directPutAllDoesntThrowOnAlignedOffset() {}

    @Override
    @Test
    @Disabled(READS_HEADERLESS_FILES)
    void directPutAllDoesntThrowOnPadSituation() {}

    private static void writeTxEntry(EnvelopeWriteChannel channel, long txId, byte[] data) throws IOException {
        channel.beginChecksumForWriting();
        channel.putVersion(KERNEL_VERSION);
        channel.putTerm(TERM);
        if (txId != UNKNOWN_TX_ID) {
            channel.putTxId(txId);
        }
        channel.putContentType(CONTENT_TYPE);
        channel.put(data, data.length);
        channel.endCurrentEntry();
    }

    /**
     * The data segments of the log file, read after the writer has closed it.
     */
    private ByteBuffer fileData(int segmentSize) throws IOException {
        try (var channel = storeChannel()) {
            return channelData(channel, (int) channel.size(), segmentSize);
        }
    }

    /**
     * Headers of the envelopes in {@code data}, which starts on a segment boundary, skipping segment tail padding.
     */
    private List<EnvelopeHeader> envelopeHeaders(ByteBuffer data, int segmentSize)
            throws InvalidLogEnvelopeReadException {
        var headers = new ArrayList<EnvelopeHeader>();
        int position = data.position();
        while (position < data.limit()) {
            int segmentEnd = (position / segmentSize + 1) * segmentSize;
            if (segmentEnd - position < HEADER_SIZE
                    || data.limit() - position < HEADER_SIZE
                    || ENVELOPE_SERIALIZER.peekEnvelopeType(data, position) == EnvelopeType.ZERO.typeValue) {
                position = segmentEnd;
                continue;
            }
            var header = ENVELOPE_SERIALIZER.deserializeEnvelopeHeader(data, position);
            headers.add(header);
            position += HEADER_SIZE + header.payloadLength();
        }
        return headers;
    }
}
