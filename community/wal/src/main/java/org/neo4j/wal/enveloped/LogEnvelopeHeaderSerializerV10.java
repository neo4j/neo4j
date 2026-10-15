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

import static org.neo4j.io.fs.ReadableChannel.UNSPECIFIED_CONTENT_TYPE;
import static org.neo4j.storageengine.api.TransactionIdStore.UNKNOWN_TX_ID;
import static org.neo4j.wal.enveloped.LogEnvelopeHeader.IGNORE_CONTENT_VERSION;
import static org.neo4j.wal.enveloped.LogEnvelopeHeader.UNSPECIFIED_TERM;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.zip.Checksum;
import org.neo4j.io.fs.ChecksumWriter;
import org.neo4j.wal.entry.LogFormat;

public class LogEnvelopeHeaderSerializerV10 implements LogEnvelopeHeaderSerializer {
    public static final int CHECKSUM_SIZE = Integer.BYTES;

    public static final int OFFSET_CHECKSUM = 0;
    public static final int OFFSET_ENVELOPE_TYPE = OFFSET_CHECKSUM + CHECKSUM_SIZE;
    public static final int OFFSET_PAYLOAD_LENGTH = OFFSET_ENVELOPE_TYPE + Byte.BYTES;
    public static final int OFFSET_APPEND_INDEX = OFFSET_PAYLOAD_LENGTH + Integer.BYTES;
    public static final int OFFSET_KERNEL_VERSION = OFFSET_APPEND_INDEX + Long.BYTES;
    public static final int OFFSET_PREVIOUS_CHECKSUM = OFFSET_KERNEL_VERSION + Byte.BYTES;
    public static final int OFFSET_TERM = OFFSET_PREVIOUS_CHECKSUM + CHECKSUM_SIZE;
    public static final int OFFSET_CONTENT_TYPE = OFFSET_TERM + Long.BYTES;

    public static final int HEADER_SIZE_V10 = OFFSET_CONTENT_TYPE + Byte.BYTES;

    private final Checksum checksum = ChecksumWriter.CHECKSUM_FACTORY.get();
    private ByteBuffer checksumSource;
    private ByteBuffer checksumView;

    @Override
    public LogFormat logFormat() {
        return LogFormat.V10;
    }

    @Override
    public int envelopeHeaderSize() {
        return HEADER_SIZE_V10;
    }

    @Override
    public int maxEnvelopePaddingSize() {
        return Long.BYTES + envelopeHeaderSize();
    }

    @Override
    public LogEnvelopeHeader.EnvelopeHeader newEnvelopeHeader(
            int checksum,
            LogEnvelopeHeader.EnvelopeType type,
            int payloadLength,
            long appendIndex,
            byte kernelVersion,
            int previousChecksum,
            long term,
            byte contentType,
            long txId) {
        return new LogEnvelopeHeader.EnvelopeHeader(
                logFormat(),
                checksum,
                type,
                payloadLength,
                appendIndex,
                kernelVersion,
                previousChecksum,
                term,
                contentType,
                headerTxId(txId));
    }

    @Override
    public LogEnvelopeHeader.EnvelopeHeader deserializeEnvelopeHeader(ByteBuffer buffer)
            throws InvalidLogEnvelopeReadException {
        LogEnvelopeHeader.EnvelopeHeader header = deserializeEnvelopeHeader(buffer, buffer.position());
        buffer.position(buffer.position() + envelopeHeaderSize());
        return header;
    }

    @Override
    public LogEnvelopeHeader.EnvelopeHeader deserializeEnvelopeHeader(ByteBuffer buffer, int envelopeStartOffset)
            throws InvalidLogEnvelopeReadException {
        assert buffer.order() == ByteOrder.LITTLE_ENDIAN : "Buffer must be in LITTLE_ENDIAN order";
        if (envelopeStartOffset < 0 || buffer.limit() - envelopeStartOffset < envelopeHeaderSize()) {
            throw new IllegalArgumentException("Require a full (format dependent) header sized buffer");
        }
        return new LogEnvelopeHeader.EnvelopeHeader(
                logFormat(),
                buffer.getInt(envelopeStartOffset + OFFSET_CHECKSUM),
                LogEnvelopeHeader.EnvelopeType.of(buffer.get(envelopeStartOffset + OFFSET_ENVELOPE_TYPE)),
                buffer.getInt(envelopeStartOffset + OFFSET_PAYLOAD_LENGTH),
                buffer.getLong(envelopeStartOffset + OFFSET_APPEND_INDEX),
                buffer.get(envelopeStartOffset + OFFSET_KERNEL_VERSION),
                buffer.getInt(envelopeStartOffset + OFFSET_PREVIOUS_CHECKSUM),
                buffer.getLong(envelopeStartOffset + OFFSET_TERM),
                buffer.get(envelopeStartOffset + OFFSET_CONTENT_TYPE),
                deserializeTxId(buffer, envelopeStartOffset));
    }

    @Override
    public byte peekEnvelopeType(ByteBuffer buffer, int envelopeStartOffset) {
        return buffer.get(envelopeStartOffset + OFFSET_ENVELOPE_TYPE);
    }

    @Override
    public int peekPayloadLength(ByteBuffer buffer, int envelopeStartOffset) {
        return buffer.getInt(envelopeStartOffset + OFFSET_PAYLOAD_LENGTH);
    }

    @Override
    public long peekAppendIndex(ByteBuffer buffer, int envelopeStartOffset) {
        return buffer.getLong(envelopeStartOffset + OFFSET_APPEND_INDEX);
    }

    @Override
    public int calculateChecksum(ByteBuffer buffer, int envelopeStart, int envelopeEnd) {
        checksum.reset();
        // Bounded by envelopeEnd rather than the buffer's limit: a torn tail envelope must yield a checksum
        // mismatch (treated as an incomplete entry) instead of an out-of-bounds failure.
        checksum.update(checksumView(buffer).clear().limit(envelopeEnd).position(envelopeStart + OFFSET_ENVELOPE_TYPE));
        return (int) checksum.getValue();
    }

    /**
     * A channel checksums every envelope in the same buffer, so the view is kept rather than duplicated per call.
     */
    private ByteBuffer checksumView(ByteBuffer buffer) {
        if (checksumSource != buffer) {
            checksumSource = buffer;
            checksumView = buffer.duplicate();
        }
        return checksumView;
    }

    @Override
    public int serializeEnvelopeHeader(
            ByteBuffer buffer, LogEnvelopeHeader.EnvelopeHeader envelopeHeader, boolean recalculateCRC) {
        assert buffer.order() == ByteOrder.LITTLE_ENDIAN : "Buffer must be in LITTLE_ENDIAN order";
        final int envelopeHeaderStartPosition = buffer.position();
        if (!recalculateCRC) {
            // write a precalculated checksum i.e. for tests
            buffer.putInt(envelopeHeader.checksum());
        } else {
            if (buffer.limit() - envelopeHeaderStartPosition - envelopeHeaderSize() < envelopeHeader.payloadLength()) {
                throw new IllegalArgumentException("Insufficient bytes present for checksum calculation");
            }
            // skip over checksum for now
            buffer.position(envelopeHeaderStartPosition + CHECKSUM_SIZE);
        }
        if (envelopeHeader.type() == LogEnvelopeHeader.EnvelopeType.START_OFFSET) {
            buffer.put(envelopeHeader.type().typeValue)
                    .putInt(envelopeHeader.payloadLength())
                    // START_OFFSET envelopes do not have an index, as they are skipped automatically when reading
                    .putLong(0)
                    .put(IGNORE_CONTENT_VERSION)
                    // START_OFFSET do not participate in checksum chain.
                    .putInt(0)
                    .putLong(UNSPECIFIED_TERM)
                    .put(UNSPECIFIED_CONTENT_TYPE);
        } else {
            assert envelopeHeader.kernelVersion() != IGNORE_CONTENT_VERSION;
            assert envelopeHeader.contentType() != UNSPECIFIED_CONTENT_TYPE;
            buffer.put(envelopeHeader.type().typeValue)
                    .putInt(envelopeHeader.payloadLength())
                    .putLong(envelopeHeader.appendIndex())
                    .put(envelopeHeader.kernelVersion())
                    .putInt(envelopeHeader.previousChecksum())
                    .putLong(envelopeHeader.term())
                    .put(envelopeHeader.contentType());
        }
        serializeTxId(buffer, envelopeHeader);
        if (recalculateCRC) {
            int checksumValue = calculateChecksum(
                    buffer,
                    envelopeHeaderStartPosition,
                    envelopeHeaderStartPosition + envelopeHeaderSize() + envelopeHeader.payloadLength());
            buffer.putInt(envelopeHeaderStartPosition, checksumValue);
            return checksumValue;
        } else {
            return envelopeHeader.checksum();
        }
    }

    protected long headerTxId(long txId) {
        return UNKNOWN_TX_ID;
    }

    protected long deserializeTxId(ByteBuffer buffer, int envelopeStartOffset) {
        return UNKNOWN_TX_ID;
    }

    protected void serializeTxId(ByteBuffer buffer, LogEnvelopeHeader.EnvelopeHeader envelopeHeader) {}

    @Override
    public ByteBuffer modifyEnvelopeType(ByteBuffer buffer, byte newType) {
        buffer.put(OFFSET_ENVELOPE_TYPE, newType);
        return buffer;
    }

    @Override
    public ByteBuffer modifyEnvelopePayloadLength(ByteBuffer buffer, int newLength) {
        buffer.putInt(OFFSET_PAYLOAD_LENGTH, newLength);
        return buffer;
    }
}
