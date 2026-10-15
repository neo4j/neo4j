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

import java.nio.ByteBuffer;
import org.neo4j.util.VisibleForTesting;
import org.neo4j.wal.entry.LogFormat;

public interface LogEnvelopeHeaderSerializer {
    LogFormat logFormat();

    /**
     * The buffer size for a fully serialized envelope header on the respective format
     * @return the header size in bytes
     */
    int envelopeHeaderSize();

    /**
     * The segment is always zero padded if there is insufficient space for a following envelope header,
     * but it may also be padded earlier if it may break integer writes across envelopes.
     * This value represents the worse case size (i.e. a long) where padding may be needed and is used
     * in some binary protocols that need to snoop the data.
     * @return the maximum padding size in bytes
     */
    int maxEnvelopePaddingSize();

    LogEnvelopeHeader.EnvelopeHeader newEnvelopeHeader(
            int checksum,
            LogEnvelopeHeader.EnvelopeType type,
            int payloadLength,
            long appendIndex,
            byte kernelVersion,
            int previousChecksum,
            long term,
            byte contentType,
            long txId);

    /**
     * Reads the header at the buffer's position and advances the position past it.
     */
    LogEnvelopeHeader.EnvelopeHeader deserializeEnvelopeHeader(ByteBuffer buffer)
            throws InvalidLogEnvelopeReadException;

    /**
     * Reads the header starting at {@code envelopeStartOffset} without moving the buffer's position.
     */
    LogEnvelopeHeader.EnvelopeHeader deserializeEnvelopeHeader(ByteBuffer buffer, int envelopeStartOffset)
            throws InvalidLogEnvelopeReadException;

    byte peekEnvelopeType(ByteBuffer buffer, int envelopeStartOffset);

    int peekPayloadLength(ByteBuffer buffer, int envelopeStartOffset);

    long peekAppendIndex(ByteBuffer buffer, int envelopeStartOffset);

    int calculateChecksum(ByteBuffer buffer, int envelopeStart, int envelopeEnd);

    /**
     * Writes the format dependent serialized form of the envelope header into the buffer at the current position
     * @param buffer - A little endian buffer positioned at the point for appending
     * @param envelopeHeader - The format independent representation of the header fields.
     *                       Fields not supported by the format will be ignored during writing.
     * @param recalculateCRC - If true the CRC is calculated over the written header/payload bytes,
     *                       else the supplied value is written into the buffer
     * @return The checksum written to the buffer either calculated, or supplied
     */
    int serializeEnvelopeHeader(
            ByteBuffer buffer, LogEnvelopeHeader.EnvelopeHeader envelopeHeader, boolean recalculateCRC);

    @VisibleForTesting
    ByteBuffer modifyEnvelopeType(ByteBuffer buffer, byte newType);

    @VisibleForTesting
    ByteBuffer modifyEnvelopePayloadLength(ByteBuffer buffer, int newLength);
}
