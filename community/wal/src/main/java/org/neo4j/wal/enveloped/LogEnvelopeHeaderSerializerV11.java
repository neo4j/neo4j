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

import static org.neo4j.storageengine.api.TransactionIdStore.UNKNOWN_TX_ID;

import java.nio.ByteBuffer;
import org.neo4j.wal.entry.LogFormat;

public class LogEnvelopeHeaderSerializerV11 extends LogEnvelopeHeaderSerializerV10 {
    public static final int OFFSET_TX_ID = OFFSET_CONTENT_TYPE + Byte.BYTES;

    public static final int HEADER_SIZE_V11 = OFFSET_TX_ID + Long.BYTES;

    @Override
    public LogFormat logFormat() {
        return LogFormat.V11;
    }

    @Override
    public int envelopeHeaderSize() {
        return HEADER_SIZE_V11;
    }

    @Override
    protected long headerTxId(long txId) {
        return txId;
    }

    @Override
    protected long deserializeTxId(ByteBuffer buffer, int envelopeStartOffset) {
        return buffer.getLong(envelopeStartOffset + OFFSET_TX_ID);
    }

    @Override
    protected void serializeTxId(ByteBuffer buffer, LogEnvelopeHeader.EnvelopeHeader envelopeHeader) {
        buffer.putLong(
                envelopeHeader.type() == LogEnvelopeHeader.EnvelopeType.START_OFFSET
                        ? UNKNOWN_TX_ID
                        : envelopeHeader.txId());
    }
}
