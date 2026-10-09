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
package org.neo4j.wal.files.checkpoint;

import static org.neo4j.configuration.GraphDatabaseInternalSettings.fail_on_corrupted_log_files;
import static org.neo4j.storageengine.api.TransactionIdStore.UNKNOWN_CHECKSUM;
import static org.neo4j.storageengine.api.TransactionIdStore.UNKNOWN_CONSENSUS_INDEX;
import static org.neo4j.storageengine.api.TransactionIdStore.UNKNOWN_TRANSACTION_ID;
import static org.neo4j.wal.entry.LogEntryTypeCodes.TX_COMMIT;

import java.util.Optional;
import org.neo4j.internal.helpers.Exceptions;
import org.neo4j.kernel.KernelVersion;
import org.neo4j.storageengine.api.LegacyTransactionId;
import org.neo4j.wal.CheckpointInfo;
import org.neo4j.wal.LogEntryCursor;
import org.neo4j.wal.LogFile;
import org.neo4j.wal.LogPosition;
import org.neo4j.wal.PhysicalLogVersionedStoreChannel;
import org.neo4j.wal.ReadAheadLogChannel;
import org.neo4j.wal.UnclosableChannel;
import org.neo4j.wal.entry.LogEntry;
import org.neo4j.wal.entry.LogEntryCommit;
import org.neo4j.wal.entry.LogEntryStart;
import org.neo4j.wal.entry.VersionAwareLogEntryReader;
import org.neo4j.wal.entry.v202608.LogEntryDetachedCheckpointV2026_08;
import org.neo4j.wal.entry.v202610.LogEntryDetachedCheckpointV2026_10;
import org.neo4j.wal.entry.v202611.LogEntryDetachedCheckpointV2026_11;
import org.neo4j.wal.entry.v42.LogEntryDetachedCheckpointV4_2;
import org.neo4j.wal.entry.v50.LogEntryDetachedCheckpointV5_0;
import org.neo4j.wal.entry.v520.LogEntryDetachedCheckpointV5_20;
import org.neo4j.wal.entry.v522.LogEntryDetachedCheckpointV5_22;
import org.neo4j.wal.files.TransactionLogFilesContext;

public final class CheckpointInfoFactory {
    // transaction id - long
    // time written - long
    // checksum - int
    // 2 bytes for version code and entry code
    private static final long COMMIT_ENTRY_OFFSET = 2 * Long.BYTES + Integer.BYTES + 2 * Byte.BYTES;
    // older version of commit entry that do not have checksum as part of entry
    private static final long LEGACY_COMMIT_ENTRY_OFFSET = 2 * Long.BYTES + 2 * Byte.BYTES;

    private CheckpointInfoFactory() {}

    public static CheckpointInfo ofLogEntry(
            LogEntry entry,
            LogPosition checkpointEntryPosition,
            LogPosition channelPositionAfterCheckpoint,
            LogPosition checkpointFilePostReadPosition,
            TransactionLogFilesContext context,
            LogFile logFile) {
        switch (entry) {
            case LogEntryDetachedCheckpointV2026_11 checkpoint -> {
                var lastBatch = checkpoint.getLastBatch();
                return new CheckpointInfo(
                        checkpoint.getOldestNotCompletedPosition(),
                        checkpoint.getCheckpointedLogPosition(),
                        checkpoint.getStoreId(),
                        checkpointEntryPosition,
                        channelPositionAfterCheckpoint,
                        checkpointFilePostReadPosition,
                        checkpoint.kernelVersion(),
                        checkpoint.kernelVersion().version(),
                        checkpoint.getTransactionId(),
                        lastBatch.appendIndex(),
                        lastBatch.consensusIndex(),
                        lastBatch.checksum(),
                        lastBatch.kernelVersion(),
                        checkpoint.getReason(),
                        true);
            }
            case LogEntryDetachedCheckpointV2026_10 checkpointV202610 -> {
                var transactionId = checkpointV202610.getTransactionId();
                return new CheckpointInfo(
                        checkpointV202610.getOldestNotCompletedPosition(),
                        checkpointV202610.getCheckpointedLogPosition(),
                        checkpointV202610.getStoreId(),
                        checkpointEntryPosition,
                        channelPositionAfterCheckpoint,
                        checkpointFilePostReadPosition,
                        checkpointV202610.kernelVersion(),
                        checkpointV202610.kernelVersion().version(),
                        transactionId.toTransactionId(),
                        checkpointV202610.getLastAppendIndex(),
                        checkpointV202610.getConsensusIndex(),
                        transactionId.checksum(),
                        transactionId.kernelVersion(),
                        checkpointV202610.getReason(),
                        true);
            }
            case LogEntryDetachedCheckpointV2026_08 checkpointV202608 -> {
                var transactionId = checkpointV202608.getTransactionId();
                return new CheckpointInfo(
                        checkpointV202608.getOldestNotCompletedPosition(),
                        checkpointV202608.getCheckpointedLogPosition(),
                        checkpointV202608.getStoreId(),
                        checkpointEntryPosition,
                        channelPositionAfterCheckpoint,
                        checkpointFilePostReadPosition,
                        checkpointV202608.kernelVersion(),
                        checkpointV202608.kernelVersion().version(),
                        transactionId.toTransactionId(),
                        checkpointV202608.getLastAppendIndex(),
                        transactionId.consensusIndex(),
                        transactionId.checksum(),
                        transactionId.kernelVersion(),
                        checkpointV202608.getReason(),
                        checkpointV202608.consensusIndexInCheckpoint());
            }
            case LogEntryDetachedCheckpointV5_22 checkpoint522 -> {
                var transactionId = checkpoint522.getTransactionId();
                return new CheckpointInfo(
                        checkpoint522.getOldestNotCompletedPosition(),
                        checkpoint522.getCheckpointedLogPosition(),
                        checkpoint522.getStoreId(),
                        checkpointEntryPosition,
                        channelPositionAfterCheckpoint,
                        checkpointFilePostReadPosition,
                        checkpoint522.kernelVersion(),
                        checkpoint522.kernelVersion().version(),
                        transactionId.toTransactionId(),
                        checkpoint522.getLastAppendIndex(),
                        transactionId.consensusIndex(),
                        transactionId.checksum(),
                        transactionId.kernelVersion(),
                        checkpoint522.getReason(),
                        checkpoint522.consensusIndexInCheckpoint());
            }
            case LogEntryDetachedCheckpointV5_20 checkpoint520 -> {
                var transactionId = checkpoint520.getTransactionId();
                return new CheckpointInfo(
                        checkpoint520.getCheckpointedLogPosition(),
                        checkpoint520.getCheckpointedLogPosition(),
                        checkpoint520.getStoreId(),
                        checkpointEntryPosition,
                        channelPositionAfterCheckpoint,
                        checkpointFilePostReadPosition,
                        checkpoint520.kernelVersion(),
                        checkpoint520.kernelVersion().version(),
                        transactionId.toTransactionId(),
                        checkpoint520.getLastAppendIndex(),
                        transactionId.consensusIndex(),
                        transactionId.checksum(),
                        transactionId.kernelVersion(),
                        checkpoint520.getReason(),
                        checkpoint520.consensusIndexInCheckpoint());
            }
            case LogEntryDetachedCheckpointV5_0 checkpoint50 -> {
                var transactionId = checkpoint50.getTransactionId();
                return new CheckpointInfo(
                        checkpoint50.getCheckpointedLogPosition(),
                        checkpoint50.getCheckpointedLogPosition(),
                        checkpoint50.getStoreId(),
                        checkpointEntryPosition,
                        channelPositionAfterCheckpoint,
                        checkpointFilePostReadPosition,
                        checkpoint50.kernelVersion(),
                        checkpoint50.kernelVersion().version(),
                        transactionId.toTransactionId(),
                        transactionId.id(),
                        transactionId.consensusIndex(),
                        transactionId.checksum(),
                        transactionId.kernelVersion(),
                        checkpoint50.getReason(),
                        checkpoint50.consensusIndexInCheckpoint());
            }
            case LogEntryDetachedCheckpointV4_2 checkpoint42 -> {
                var transactionId =
                        readTransactionInfoFor4_2(context, logFile, checkpoint42.getCheckpointedLogPosition());
                return new CheckpointInfo(
                        checkpoint42.getCheckpointedLogPosition(),
                        checkpoint42.getCheckpointedLogPosition(),
                        checkpoint42.getStoreId(),
                        checkpointEntryPosition,
                        channelPositionAfterCheckpoint,
                        // we need to use kernel version from transaction command since checkpoints were broken in old
                        // version and used incorrect kernel version
                        checkpointFilePostReadPosition,
                        transactionId.kernelVersion(),
                        transactionId.kernelVersion().version(),
                        transactionId.toTransactionId(),
                        transactionId.id(),
                        transactionId.consensusIndex(),
                        transactionId.checksum(),
                        transactionId.kernelVersion(),
                        checkpoint42.getReason());
            }
            case null, default ->
                throw new UnsupportedOperationException(
                        "Expected to observe only checkpoint entries, but: `" + entry + "` was found.");
        }
    }

    private static LegacyTransactionId readTransactionInfoFor4_2(
            TransactionLogFilesContext context, LogFile logFile, LogPosition transactionPosition) {
        try (var channel = logFile.openForVersion(transactionPosition.getLogVersion());
                var reader = new ReadAheadLogChannel(new UnclosableChannel(channel), context.memoryTracker());
                var logEntryCursor = new LogEntryCursor(
                        new VersionAwareLogEntryReader(
                                context.commandReaderFactory(),
                                context.binarySupportedKernelVersions(),
                                context.memoryTracker()),
                        reader)) {
            LogPosition checkedPosition = null;
            LogEntryStart logEntryStart = null;
            while (logEntryCursor.next()) {
                LogEntry logEntry = logEntryCursor.get();
                if (logEntry instanceof LogEntryStart) {
                    logEntryStart = (LogEntryStart) logEntry;
                }
                checkedPosition = reader.getCurrentLogPosition();
                if (logEntry instanceof LogEntryCommit commit && checkedPosition.equals(transactionPosition)) {
                    if (logEntryStart == null) {
                        throw new IllegalStateException("Transaction commit entry for tx id: " + commit.getTxId()
                                + " was found but transaction start was missing.");
                    }
                    return new LegacyTransactionId(
                            commit.getTxId(),
                            commit.getTxId(),
                            logEntryStart.kernelVersion(),
                            commit.getChecksum(),
                            commit.getTimeWritten(),
                            UNKNOWN_CONSENSUS_INDEX);
                }
            }

            // We have a checkpoint on this point but there is no transaction found that match it and log files are
            // corrupted. Database should be restored from the last valid backup or dump in normal circumstances.
            if (!context.config().get(fail_on_corrupted_log_files)) {
                return new LegacyTransactionId(
                        UNKNOWN_TRANSACTION_ID.id(),
                        UNKNOWN_TRANSACTION_ID.appendIndex(),
                        KernelVersion.V4_4,
                        UNKNOWN_CHECKSUM,
                        UNKNOWN_TRANSACTION_ID.commitTimestamp(),
                        UNKNOWN_CONSENSUS_INDEX);
            }
            throw new IllegalStateException("Checkpoint record pointed to " + transactionPosition
                    + ", but log commit entry not found at that position. Last checked position: " + checkedPosition);
        } catch (IllegalStateException e) {
            Throwable cause = e;
            // We were not able to read last transaction log file one of the reason can be inability to read full logs
            // because of transactions in legacy formats that are present. Here we try to read pre-checkpoint last
            // commit entry and extract our tx info
            try (var fallbackChannel = logFile.openForVersion(transactionPosition.getLogVersion())) {
                fallbackChannel.position(transactionPosition.getByteOffset() - COMMIT_ENTRY_OFFSET);
                // try to read 44 transaction info
                Optional<LegacyTransactionId> transactionInfo44 =
                        tryReadTransactionInfo(fallbackChannel, context, false);
                if (transactionInfo44.isPresent()) {
                    return transactionInfo44.get();
                }
                // try to read earlier 4.x transaction info
                fallbackChannel.position(transactionPosition.getByteOffset() - LEGACY_COMMIT_ENTRY_OFFSET);
                Optional<LegacyTransactionId> transactionInfo42 =
                        tryReadTransactionInfo(fallbackChannel, context, true);
                if (transactionInfo42.isPresent()) {
                    return transactionInfo42.get();
                }
            } catch (Exception fe) {
                // fallback was not able to get last tx record
                cause = Exceptions.chain(cause, fe);
            }

            throw new RuntimeException(
                    "Unable to find last transaction in log files. Position: " + transactionPosition, cause);
        } catch (Throwable t) {
            throw new RuntimeException(
                    "Unable to find last transaction in log files. Position: " + transactionPosition, t);
        }
    }

    private static Optional<LegacyTransactionId> tryReadTransactionInfo(
            PhysicalLogVersionedStoreChannel fallbackChannel,
            TransactionLogFilesContext context,
            boolean skipChecksum) {
        if (fallbackChannel.getLogFormatVersion().usesSegments()) {
            // This should never be an envelope channel as this is for 4.2-4.4 logs.
            // Returning empty here will make the original exception bubble up.
            return Optional.empty();
        }

        try (var fallbackReader =
                new ReadAheadLogChannel(new UnclosableChannel(fallbackChannel), context.memoryTracker())) {
            byte versionCode = fallbackReader.get();
            if (context.binarySupportedKernelVersions().latestSupportedIsLessThan(versionCode)) {
                return Optional.empty();
            }
            var kernelVersion = KernelVersion.EARLIEST.isGreaterThan(versionCode)
                    ? KernelVersion.EARLIEST
                    : KernelVersion.getForVersion(versionCode);
            var reverseBytes = kernelVersion.isLessThan(KernelVersion.VERSION_LITTLE_ENDIAN_TX_LOG_INTRODUCED);
            byte entryCode = fallbackReader.get();
            if (entryCode != TX_COMMIT) {
                return Optional.empty();
            }
            long transactionId = maybeReverse(fallbackReader.getLong(), reverseBytes);
            long timeWritten = maybeReverse(fallbackReader.getLong(), reverseBytes);
            int checksum = skipChecksum ? 0 : maybeReverse(fallbackReader.getInt(), reverseBytes);
            return Optional.of(new LegacyTransactionId(
                    transactionId, transactionId, kernelVersion, checksum, timeWritten, UNKNOWN_CONSENSUS_INDEX));
        } catch (Exception e) {
            context.logProvider()
                    .getLog(CheckpointInfoFactory.class)
                    .debug("Fail to extract legacy transaction info.", e);
            return Optional.empty();
        }
    }

    private static int maybeReverse(int value, boolean reverseBytes) {
        return reverseBytes ? Integer.reverseBytes(value) : value;
    }

    private static long maybeReverse(long value, boolean reverseBytes) {
        return reverseBytes ? Long.reverseBytes(value) : value;
    }
}
