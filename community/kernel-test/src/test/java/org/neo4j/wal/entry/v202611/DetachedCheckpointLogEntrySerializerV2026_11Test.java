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
package org.neo4j.wal.entry.v202611;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.neo4j.memory.EmptyMemoryTracker.INSTANCE;
import static org.neo4j.storageengine.api.StoreIdSerialization.MAX_STORE_ID_LENGTH;
import static org.neo4j.wal.entry.LogEntryTypeCodes.DETACHED_CHECK_POINT_V5_0;
import static org.neo4j.wal.entry.v202611.DetachedCheckpointLogEntrySerializerV2026_11.ENVELOPED_RECORD_LENGTH_BYTES;
import static org.neo4j.wal.entry.v202611.DetachedCheckpointLogEntrySerializerV2026_11.MAX_DESCRIPTION_LENGTH;
import static org.neo4j.wal.entry.v202611.DetachedCheckpointLogEntrySerializerV2026_11.RECORD_LENGTH_BYTES;
import static org.neo4j.wal.entry.v202611.DetachedCheckpointLogEntrySerializerV2026_11.checkPointRecordSizeDependingOnVersion;
import static org.neo4j.wal.entry.v202611.DetachedCheckpointLogEntrySerializerV2026_11.descriptionLength;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.neo4j.kernel.KernelVersion;
import org.neo4j.storageengine.api.StoreId;
import org.neo4j.storageengine.api.TransactionId;
import org.neo4j.wal.AppendBatchInfo;
import org.neo4j.wal.InMemoryClosableChannel;
import org.neo4j.wal.LogPosition;
import org.neo4j.wal.LogPositionMarker;
import org.neo4j.wal.entry.BadLogEntryException;
import org.neo4j.wal.entry.LogFormat;
import org.neo4j.wal.enveloped.LogEnvelopeHeader;

class DetachedCheckpointLogEntrySerializerV2026_11Test {
    private static final KernelVersion VERSION = KernelVersion.V2026_11;
    private static final int DESCRIPTION_LENGTH_OFFSET = Byte.BYTES // kernel version
            + Byte.BYTES // entry type
            + 5 * Long.BYTES // checkpointed and oldest not completed positions, checkpoint time
            + MAX_STORE_ID_LENGTH
            + 3 * Long.BYTES // transaction id
            + 2 * Long.BYTES // last batch append and consensus index
            + Integer.BYTES // last batch checksum
            + Byte.BYTES; // last batch kernel version
    private static final int REASON_LENGTH_OFFSET = DESCRIPTION_LENGTH_OFFSET + Short.BYTES;

    private final DetachedCheckpointLogEntrySerializerV2026_11 serializer =
            new DetachedCheckpointLogEntrySerializerV2026_11();
    private final byte[] bytes = new byte[1024];
    private final InMemoryClosableChannel channel =
            new InMemoryClosableChannel(bytes, false, true, ByteOrder.LITTLE_ENDIAN);

    @ParameterizedTest
    @EnumSource(
            value = LogFormat.class,
            names = {"V9", "V10", "V11"})
    void recordSizeIsFixedPerFormatAndEnvelopedRecordsTileSegments(LogFormat logFormat) {
        int recordSize = checkPointRecordSizeDependingOnVersion(logFormat);
        if (logFormat.usesSegments()) {
            // The envelope header replaces the in-entry kernel version and checksum
            int envelopedSize =
                    LogEnvelopeHeader.envelopeHeaderSerializer(logFormat).envelopeHeaderSize()
                            + RECORD_LENGTH_BYTES
                            - Byte.BYTES
                            - Integer.BYTES
                            - (MAX_DESCRIPTION_LENGTH - descriptionLength(logFormat));
            assertThat(envelopedSize).isEqualTo(ENVELOPED_RECORD_LENGTH_BYTES);
            assertThat(recordSize).isEqualTo(ENVELOPED_RECORD_LENGTH_BYTES);
            assertThat(Integer.bitCount(recordSize)).isOne();
        } else {
            assertThat(recordSize).isEqualTo(RECORD_LENGTH_BYTES);
            assertThat(descriptionLength(logFormat)).isEqualTo(MAX_DESCRIPTION_LENGTH);
        }
    }

    @ParameterizedTest
    @EnumSource(
            value = LogFormat.class,
            names = {"V9", "V10", "V11"})
    void longReasonIsTrimmedToDescriptionLength(LogFormat logFormat) throws IOException {
        int descriptionLength = descriptionLength(logFormat);
        String reason = "x".repeat(1024);

        serializer.write(channel, checkpoint(reason, descriptionLength));

        assertThat(channel.writerPosition())
                .isEqualTo(RECORD_LENGTH_BYTES - (MAX_DESCRIPTION_LENGTH - descriptionLength));
        assertThat(buffer().getShort(DESCRIPTION_LENGTH_OFFSET)).isEqualTo((short) descriptionLength);

        var parsed = parse();
        assertThat(parsed).isEqualTo(checkpoint(reason.substring(0, descriptionLength), descriptionLength));
        assertThat(channel.readerPosition()).isEqualTo(channel.writerPosition());
    }

    @ParameterizedTest
    @EnumSource(
            value = LogFormat.class,
            names = {"V9", "V10", "V11"})
    void shortReasonRoundTrips(LogFormat logFormat) throws IOException {
        var checkpoint = checkpoint("short reason ✓", descriptionLength(logFormat));
        serializer.write(channel, checkpoint);

        assertThat(parse()).isEqualTo(checkpoint);
    }

    @ParameterizedTest
    @ValueSource(ints = {-1, MAX_DESCRIPTION_LENGTH + 1})
    void invalidDescriptionLengthIsNotWritten(int descriptionLength) {
        assertThatThrownBy(() -> serializer.write(channel, checkpoint("reason", descriptionLength)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(channel.writerPosition()).isZero();
    }

    @ParameterizedTest
    @ValueSource(shorts = {-1, Short.MIN_VALUE, MAX_DESCRIPTION_LENGTH + 1, Short.MAX_VALUE})
    void corruptedDescriptionLengthFailsToParse(short corruptedLength) throws IOException {
        serializer.write(channel, checkpoint("reason", MAX_DESCRIPTION_LENGTH));
        buffer().putShort(DESCRIPTION_LENGTH_OFFSET, corruptedLength);

        assertThatThrownBy(this::parse)
                .isInstanceOf(BadLogEntryException.class)
                .hasMessageContaining(String.valueOf(corruptedLength));
    }

    @ParameterizedTest
    @ValueSource(shorts = {-1, Short.MIN_VALUE, MAX_DESCRIPTION_LENGTH, Short.MAX_VALUE})
    void corruptedReasonLengthFailsToParse(short corruptedLength) throws IOException {
        // On V11 the description is shorter than the maximum, so MAX_DESCRIPTION_LENGTH overruns it
        serializer.write(channel, checkpoint("reason", descriptionLength(LogFormat.V11)));
        buffer().putShort(REASON_LENGTH_OFFSET, corruptedLength);

        assertThatThrownBy(this::parse)
                .isInstanceOf(BadLogEntryException.class)
                .hasMessageContaining(String.valueOf(corruptedLength));
    }

    private LogEntryDetachedCheckpointV2026_11 parse() throws IOException {
        channel.beginChecksum();
        assertThat(channel.get()).isEqualTo(VERSION.version());
        assertThat(channel.get()).isEqualTo(DETACHED_CHECK_POINT_V5_0);
        return serializer.parse(VERSION, channel, new LogPositionMarker(), null, INSTANCE);
    }

    private ByteBuffer buffer() {
        return ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN);
    }

    private static LogEntryDetachedCheckpointV2026_11 checkpoint(String reason, int descriptionLength) {
        return new LogEntryDetachedCheckpointV2026_11(
                VERSION,
                new TransactionId(10, 11, 12),
                new AppendBatchInfo(13, new LogPosition(1, 2), 14, 15, VERSION),
                new LogPosition(3, 4),
                5,
                new StoreId(1, 2, "engine-1", "format-1", 3, 4),
                reason,
                descriptionLength);
    }
}
