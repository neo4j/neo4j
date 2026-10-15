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

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.neo4j.storageengine.api.TransactionIdStore;
import org.neo4j.wal.entry.LogFormat;
import org.neo4j.wal.enveloped.LogEnvelopeHeader.EnvelopeType;

class LogEnvelopeHeaderSerializerTest {
    private static final int PAYLOAD_LENGTH = 16;
    private static final int OFFSET = 13;

    @ParameterizedTest
    @EnumSource(
            value = LogFormat.class,
            names = {"V10", "V11"})
    void absoluteDeserializeShouldNotMovePosition(LogFormat logFormat) throws Exception {
        var serializer = LogEnvelopeHeader.envelopeHeaderSerializer(logFormat);
        var buffer = bufferWithEnvelopeAt(serializer, OFFSET);
        buffer.position(3);

        var header = serializer.deserializeEnvelopeHeader(buffer, OFFSET);

        assertThat(buffer.position()).isEqualTo(3);
        assertThat(header).isEqualTo(expectedHeader(serializer, header.checksum()));
    }

    @ParameterizedTest
    @EnumSource(
            value = LogFormat.class,
            names = {"V10", "V11"})
    void relativeDeserializeShouldAdvancePastHeader(LogFormat logFormat) throws Exception {
        var serializer = LogEnvelopeHeader.envelopeHeaderSerializer(logFormat);
        var buffer = bufferWithEnvelopeAt(serializer, OFFSET);
        buffer.position(OFFSET);

        var header = serializer.deserializeEnvelopeHeader(buffer);

        assertThat(buffer.position()).isEqualTo(OFFSET + serializer.envelopeHeaderSize());
        assertThat(header).isEqualTo(serializer.deserializeEnvelopeHeader(buffer, OFFSET));
    }

    @ParameterizedTest
    @EnumSource(
            value = LogFormat.class,
            names = {"V10", "V11"})
    void checksumShouldNotDependOnPreviouslyChecksummedBuffers(LogFormat logFormat) {
        var serializer = LogEnvelopeHeader.envelopeHeaderSerializer(logFormat);
        int envelopeEnd = OFFSET + serializer.envelopeHeaderSize() + PAYLOAD_LENGTH;
        var first = bufferWithEnvelopeAt(serializer, OFFSET);
        var second = bufferWithEnvelopeAt(serializer, OFFSET);
        second.put(envelopeEnd - 1, (byte) 0x7F);
        first.position(5).limit(OFFSET + 1);

        int firstChecksum = serializer.calculateChecksum(first, OFFSET, envelopeEnd);
        int secondChecksum = serializer.calculateChecksum(second, OFFSET, envelopeEnd);

        var fresh = LogEnvelopeHeader.envelopeHeaderSerializer(logFormat);
        assertThat(firstChecksum).isEqualTo(fresh.calculateChecksum(first, OFFSET, envelopeEnd));
        assertThat(secondChecksum).isEqualTo(fresh.calculateChecksum(second, OFFSET, envelopeEnd));
        assertThat(firstChecksum).isNotEqualTo(secondChecksum);
        assertThat(serializer.calculateChecksum(first, OFFSET, envelopeEnd)).isEqualTo(firstChecksum);
        assertThat(first.position()).isEqualTo(5);
        assertThat(first.limit()).isEqualTo(OFFSET + 1);
    }

    @Test
    void v10HeaderBytesShouldBeUnchanged() {
        var serializer = LogEnvelopeHeader.envelopeHeaderSerializer(LogFormat.V10);
        var buffer = ByteBuffer.allocate(serializer.envelopeHeaderSize()).order(ByteOrder.LITTLE_ENDIAN);
        serializer.serializeEnvelopeHeader(buffer, expectedHeader(serializer, 0x01020304), false);

        var expected = ByteBuffer.allocate(31)
                .order(ByteOrder.LITTLE_ENDIAN)
                .putInt(0x01020304)
                .put(EnvelopeType.FULL.typeValue)
                .putInt(PAYLOAD_LENGTH)
                .putLong(42)
                .put((byte) 7)
                .putInt(0x0A0B0C0D)
                .putLong(5)
                .put(LogEnvelopeHeader.KERNEL_CONTENT_TYPE);
        assertThat(buffer.array()).isEqualTo(expected.array());
    }

    private static ByteBuffer bufferWithEnvelopeAt(LogEnvelopeHeaderSerializer serializer, int offset) {
        int envelopeSize = serializer.envelopeHeaderSize() + PAYLOAD_LENGTH;
        var buffer = ByteBuffer.allocate(offset + envelopeSize + 7).order(ByteOrder.LITTLE_ENDIAN);
        for (int i = 0; i < PAYLOAD_LENGTH; i++) {
            buffer.put(offset + serializer.envelopeHeaderSize() + i, (byte) i);
        }
        buffer.position(offset).limit(offset + envelopeSize);
        serializer.serializeEnvelopeHeader(buffer, expectedHeader(serializer, 0), true);
        return buffer.clear();
    }

    private static LogEnvelopeHeader.EnvelopeHeader expectedHeader(
            LogEnvelopeHeaderSerializer serializer, int checksum) {
        long txId = serializer.logFormat() == LogFormat.V10 ? TransactionIdStore.UNKNOWN_TX_ID : 99;
        return serializer.newEnvelopeHeader(
                checksum,
                EnvelopeType.FULL,
                PAYLOAD_LENGTH,
                42,
                (byte) 7,
                0x0A0B0C0D,
                5,
                LogEnvelopeHeader.KERNEL_CONTENT_TYPE,
                txId);
    }
}
