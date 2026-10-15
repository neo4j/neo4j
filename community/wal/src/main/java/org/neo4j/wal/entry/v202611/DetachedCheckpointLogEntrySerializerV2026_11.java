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

import static java.lang.Math.min;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.neo4j.internal.helpers.Numbers.safeCastIntToShort;
import static org.neo4j.storageengine.api.StoreIdSerialization.MAX_STORE_ID_LENGTH;
import static org.neo4j.util.Preconditions.checkArgument;
import static org.neo4j.wal.entry.LogEntryTypeCodes.DETACHED_CHECK_POINT_V5_0;

import java.io.IOException;
import java.nio.ByteBuffer;
import org.neo4j.io.fs.ReadableChannel;
import org.neo4j.io.fs.WritableChannel;
import org.neo4j.kernel.KernelVersion;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.storageengine.api.CommandReaderFactory;
import org.neo4j.storageengine.api.StoreId;
import org.neo4j.storageengine.api.StoreIdSerialization;
import org.neo4j.storageengine.api.TransactionId;
import org.neo4j.wal.AppendBatchInfo;
import org.neo4j.wal.LogPosition;
import org.neo4j.wal.LogPositionMarker;
import org.neo4j.wal.entry.BadLogEntryException;
import org.neo4j.wal.entry.LogEntrySerializer;
import org.neo4j.wal.entry.LogFormat;
import org.neo4j.wal.enveloped.LogEnvelopeHeader;

public class DetachedCheckpointLogEntrySerializerV2026_11
        extends LogEntrySerializer<LogEntryDetachedCheckpointV2026_11> {
    // Same record length as the previous checkpoint version, the checksum and consensus index of the transaction are
    // gone and the checksum of the last batch has been added, which leaves room for a longer description.
    public static final int RECORD_LENGTH_BYTES = 486;
    // Enveloped records always fill a power of two, so they tile segments without padding whatever the envelope
    // header size. The description area absorbs the difference and is self-describing on disk.
    public static final int ENVELOPED_RECORD_LENGTH_BYTES = 512;
    public static final int MAX_DESCRIPTION_LENGTH = 327;
    private static final int NON_DESCRIPTION_BYTES = RECORD_LENGTH_BYTES - MAX_DESCRIPTION_LENGTH;

    // N.B. if we add a new LogEntryDetachedCheckpoint version this method needs to be maintained/migrated!
    // EnvelopedCheckpointLogFileTest.envelopedCheckpointsShouldNotCrossFileBoundariesWithDefaultSegmentSize
    // in particular is ensuring that we don't create checkpoints of a size that can be split across checkpoint files
    // when enveloped which could potentially cause issues with recovery under corruption.
    public static int checkPointRecordSizeDependingOnVersion(LogFormat logFormat) {
        return logFormat.usesSegments() ? ENVELOPED_RECORD_LENGTH_BYTES : RECORD_LENGTH_BYTES;
    }

    /**
     * @return bytes to reserve for the reason so that checkpoints written to a file of {@code logFormat} have a fixed
     * size, which for enveloped formats is {@link #ENVELOPED_RECORD_LENGTH_BYTES}.
     */
    public static int descriptionLength(LogFormat logFormat) {
        if (!logFormat.usesSegments()) {
            return MAX_DESCRIPTION_LENGTH;
        }
        int envelopeHeaderSize =
                LogEnvelopeHeader.envelopeHeaderSerializer(logFormat).envelopeHeaderSize();
        // The checksum and kernel version are only in the envelope header
        int nonDescriptionBytes = NON_DESCRIPTION_BYTES - Integer.BYTES - Byte.BYTES + envelopeHeaderSize;
        int descriptionLength = ENVELOPED_RECORD_LENGTH_BYTES - nonDescriptionBytes;
        checkArgument(
                isValidDescriptionLength(descriptionLength),
                "%s envelope header size %d leaves no valid description length in a %d byte checkpoint",
                logFormat,
                envelopeHeaderSize,
                ENVELOPED_RECORD_LENGTH_BYTES);
        return descriptionLength;
    }

    private static boolean isValidDescriptionLength(int descriptionLength) {
        return descriptionLength >= 0 && descriptionLength <= MAX_DESCRIPTION_LENGTH;
    }

    public DetachedCheckpointLogEntrySerializerV2026_11() {
        super(DETACHED_CHECK_POINT_V5_0);
    }

    @Override
    public LogEntryDetachedCheckpointV2026_11 parse(
            KernelVersion version,
            ReadableChannel channel,
            LogPositionMarker marker,
            CommandReaderFactory commandReaderFactory,
            MemoryTracker memoryTracker)
            throws IOException {
        LogPosition checkpointedLogPosition = new LogPosition(channel.getLong(), channel.getLong());
        LogPosition oldestNotCompletedPosition = new LogPosition(channel.getLong(), channel.getLong());
        long checkpointTimeMillis = channel.getLong();
        byte[] storeIdBuffer = new byte[MAX_STORE_ID_LENGTH];
        channel.get(storeIdBuffer, storeIdBuffer.length);
        StoreId storeId = StoreIdSerialization.deserializeWithFixedSize(ByteBuffer.wrap(storeIdBuffer));
        var transactionId = new TransactionId(channel.getLong(), channel.getLong(), channel.getLong());
        var lastBatch = new AppendBatchInfo(
                channel.getLong(),
                checkpointedLogPosition,
                channel.getLong(),
                channel.getInt(),
                KernelVersion.getForVersion(channel.get()));
        short descriptionLength = channel.getShort();
        short reasonBytesLength = channel.getShort();
        if (!isValidDescriptionLength(descriptionLength)
                || reasonBytesLength < 0
                || reasonBytesLength > descriptionLength) {
            throw new BadLogEntryException("Invalid checkpoint description, length " + descriptionLength + " (max "
                    + MAX_DESCRIPTION_LENGTH + ") with reason length " + reasonBytesLength);
        }
        byte[] bytes = new byte[descriptionLength];
        channel.get(bytes, descriptionLength);
        String reason = new String(bytes, 0, reasonBytesLength, UTF_8);
        channel.endChecksumAndValidate();
        return new LogEntryDetachedCheckpointV2026_11(
                version,
                transactionId,
                lastBatch,
                oldestNotCompletedPosition,
                checkpointTimeMillis,
                storeId,
                reason,
                descriptionLength);
    }

    @Override
    public int write(WritableChannel channel, LogEntryDetachedCheckpointV2026_11 logEntry) throws IOException {
        checkArgument(
                isValidDescriptionLength(logEntry.getDescriptionLength()),
                "Invalid checkpoint description length %d",
                logEntry.getDescriptionLength());

        // Header
        channel.beginChecksumForWriting();
        writeLogEntryHeader(logEntry.kernelVersion(), DETACHED_CHECK_POINT_V5_0, channel);

        // Store id
        byte[] storeIdBuffer = new byte[MAX_STORE_ID_LENGTH];
        StoreIdSerialization.serializeWithFixedSize(logEntry.getStoreId(), ByteBuffer.wrap(storeIdBuffer));

        // Reason
        byte[] reasonBytes = logEntry.getReason().getBytes(UTF_8);
        byte[] descriptionBytes = new byte[logEntry.getDescriptionLength()];
        short length = safeCastIntToShort(min(reasonBytes.length, descriptionBytes.length));
        System.arraycopy(reasonBytes, 0, descriptionBytes, 0, length);

        LogPosition checkpointedLogPosition = logEntry.getCheckpointedLogPosition();
        LogPosition oldestNotCompletedPosition = logEntry.getOldestNotCompletedPosition();
        TransactionId transactionId = logEntry.getTransactionId();
        AppendBatchInfo lastBatch = logEntry.getLastBatch();
        channel.putLong(checkpointedLogPosition.getLogVersion())
                .putLong(checkpointedLogPosition.getByteOffset())
                .putLong(oldestNotCompletedPosition.getLogVersion())
                .putLong(oldestNotCompletedPosition.getByteOffset())
                .putLong(logEntry.getCheckpointTime())
                .put(storeIdBuffer, storeIdBuffer.length)
                .putLong(transactionId.id())
                .putLong(transactionId.appendIndex())
                .putLong(transactionId.commitTimestamp())
                .putLong(lastBatch.appendIndex())
                .putLong(lastBatch.consensusIndex())
                .putInt(lastBatch.checksum())
                .put(lastBatch.kernelVersion().version())
                .putShort(safeCastIntToShort(descriptionBytes.length))
                .putShort(length)
                .put(descriptionBytes, descriptionBytes.length);
        return channel.putChecksum();
    }
}
