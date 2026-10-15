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
package org.neo4j.wal.checkpoint;

import static java.util.Objects.requireNonNull;
import static org.neo4j.kernel.KernelVersion.VERSION_APPEND_INDEX_INTRODUCED;
import static org.neo4j.kernel.KernelVersion.VERSION_CHECKPOINT_BATCH_CHECKSUM_INTRODUCED;
import static org.neo4j.kernel.KernelVersion.VERSION_CHECKPOINT_CONSENSUS_INDEX_INTRODUCED;
import static org.neo4j.kernel.KernelVersion.VERSION_CHECKPOINT_NOT_COMPLETED_POSITION_INTRODUCED;
import static org.neo4j.kernel.KernelVersion.VERSION_CHECKPOINT_POWER_OF_2_IN_ENVELOPES;
import static org.neo4j.storageengine.api.TransactionIdStore.BASE_CHECKSUM;
import static org.neo4j.storageengine.api.TransactionIdStore.UNKNOWN_TX_ID;
import static org.neo4j.wal.LogTermProvider.UNKNOWN_TERM_PROVIDER;
import static org.neo4j.wal.entry.LogEntrySerializationSets.serializationSet;

import java.io.IOException;
import java.nio.ByteOrder;
import java.time.Instant;
import org.neo4j.io.IOUtils;
import org.neo4j.io.memory.NativeScopedBuffer;
import org.neo4j.kernel.BinarySupportedKernelVersions;
import org.neo4j.kernel.KernelVersion;
import org.neo4j.kernel.KernelVersionProvider;
import org.neo4j.kernel.lifecycle.LifecycleAdapter;
import org.neo4j.logging.InternalLog;
import org.neo4j.monitoring.Panic;
import org.neo4j.storageengine.AppendIndexProvider;
import org.neo4j.storageengine.api.LegacyTransactionId;
import org.neo4j.storageengine.api.LogVersionRepository;
import org.neo4j.storageengine.api.StoreId;
import org.neo4j.storageengine.api.TransactionId;
import org.neo4j.wal.AppendBatchInfo;
import org.neo4j.wal.LogForceEvent;
import org.neo4j.wal.LogFormatVersionProvider;
import org.neo4j.wal.LogPosition;
import org.neo4j.wal.LogTailMetadata;
import org.neo4j.wal.PhysicalFlushableLogPositionAwareChannel;
import org.neo4j.wal.PhysicalLogVersionedStoreChannel;
import org.neo4j.wal.RotatableFile;
import org.neo4j.wal.WALService;
import org.neo4j.wal.entry.AbstractVersionAwareLogEntry;
import org.neo4j.wal.entry.LogEntryTypeCodes;
import org.neo4j.wal.entry.LogFormat;
import org.neo4j.wal.entry.LogHeader;
import org.neo4j.wal.entry.v202608.LogEntryDetachedCheckpointV2026_08;
import org.neo4j.wal.entry.v202610.LogEntryDetachedCheckpointV2026_10;
import org.neo4j.wal.entry.v202611.DetachedCheckpointLogEntrySerializerV2026_11;
import org.neo4j.wal.entry.v202611.LogEntryDetachedCheckpointV2026_11;
import org.neo4j.wal.entry.v50.LogEntryDetachedCheckpointV5_0;
import org.neo4j.wal.entry.v520.LogEntryDetachedCheckpointV5_20;
import org.neo4j.wal.entry.v522.LogEntryDetachedCheckpointV5_22;
import org.neo4j.wal.files.TransactionLogChannelAllocator;
import org.neo4j.wal.files.TransactionLogFilesContext;
import org.neo4j.wal.files.TransactionLogFilesProviders;
import org.neo4j.wal.files.checkpoint.DetachedLogTailScanner;
import org.neo4j.wal.rotation.LogRotation;
import org.neo4j.wal.rotation.NextLogHeader;
import org.neo4j.wal.rotation.monitor.LogRotationMonitor;

public class DetachedCheckpointAppender extends LifecycleAdapter implements CheckpointAppender {
    private final WALService walService;
    private final CheckpointFile checkpointFile;
    private final TransactionLogChannelAllocator channelAllocator;
    private final TransactionLogFilesContext context;
    private final Panic databasePanic;
    private final LogRotation logRotation;
    private final BinarySupportedKernelVersions binarySupportedKernelVersions;
    private final InternalLog log;
    private final DetachedLogTailScanner logTailScanner;
    private StoreId storeId;
    private PhysicalFlushableLogPositionAwareChannel writer;
    private NativeScopedBuffer buffer;
    private PhysicalLogVersionedStoreChannel channel;
    private final LogVersionRepository logVersionRepository;
    private final LogFormatVersionProvider logFormatVersionProvider;
    private final KernelVersionProvider kernelVersionProvider;
    private KernelVersion previousKernelVersion;

    public DetachedCheckpointAppender(
            WALService walService,
            TransactionLogChannelAllocator channelAllocator,
            TransactionLogFilesContext context,
            CheckpointFile checkpointFile,
            LogRotation checkpointRotation,
            DetachedLogTailScanner logTailScanner,
            BinarySupportedKernelVersions binarySupportedKernelVersions,
            TransactionLogFilesProviders transactionLogFilesProviders) {
        this.walService = walService;
        this.checkpointFile = requireNonNull(checkpointFile);
        this.context = requireNonNull(context);
        this.channelAllocator = requireNonNull(channelAllocator);
        this.databasePanic = requireNonNull(context.databaseHealth());
        this.logRotation = requireNonNull(checkpointRotation);
        this.log = context.logProvider().getLog(DetachedCheckpointAppender.class);
        this.logTailScanner = logTailScanner;
        this.binarySupportedKernelVersions = binarySupportedKernelVersions;
        this.logVersionRepository = transactionLogFilesProviders.getLogVersionRepository();
        this.logFormatVersionProvider = transactionLogFilesProviders.getLogFormatVersionProvider();
        this.kernelVersionProvider = transactionLogFilesProviders.getKernelVersionProvider();
    }

    @Override
    public void start() throws IOException {
        this.storeId = context.storeId().get();
        long currentLogVersion = logVersionRepository.getCheckpointLogVersion();
        channel = channelAllocator.createLogChannel(
                currentLogVersion,
                AppendIndexProvider.UNKNOWN_APPEND_INDEX,
                BASE_CHECKSUM,
                kernelVersionProvider,
                logFormatVersionProvider,
                UNKNOWN_TERM_PROVIDER,
                UNKNOWN_TX_ID);

        LogHeader logHeader = logHeader(currentLogVersion);
        context.monitors()
                .newMonitor(LogRotationMonitor.class)
                .started(channel.getPath(), LogRotationMonitor.LogType.CHECKPOINT, currentLogVersion, logHeader);
        seekCheckpointChannel(currentLogVersion);

        buffer = new NativeScopedBuffer(context.bufferSizeBytes(), ByteOrder.LITTLE_ENDIAN, context.memoryTracker());
        final var checksumChannelProvider =
                new PhysicalFlushableLogPositionAwareChannel.VersionedPhysicalFlushableLogChannelProvider(
                        logRotation, context.databaseTracers().getDatabaseTracer(), buffer);
        writer = new PhysicalFlushableLogPositionAwareChannel(channel, logHeader, checksumChannelProvider);

        // A corner case where if we start up with an empty checkpoint file and the header already exist
        // but is of an old version. Our version providers will have been updated to latest version at recovery
        // already at this point and previousKernelVersion is set to the recovered version.
        // That means it will match the next checkpoint version and no rotation will happen then.
        // Let's just rotate here if the log format should change.
        // This is just a problem in log formats before V10, otherwise the correct previous kernel version
        // can be found in the header.
        if (channel.getLogFormatVersion() != logFormatVersionProvider.getCurrentLogFormat()) {
            if (logHeader.getLogFormatVersion().getVersionByte()
                    > channel.getLogFormatVersion().getVersionByte()) {
                throw new IllegalStateException(
                        "The current log format provider on checkpoint log start up would downgrade the format. The log format config is incorrectly configured. Current %s, last file %s"
                                .formatted(channel.getLogFormatVersion(), logHeader.getLogFormatVersion()));
            }
            rotate();
        }
    }

    private LogHeader logHeader(long logVersion) throws IOException {
        return channelAllocator.readLogHeaderForVersion(logVersion);
    }

    private void seekCheckpointChannel(long expectedVersion) throws IOException {
        LogTailMetadata tailMetadata = logTailScanner.getTailMetadata();
        if (tailMetadata.hasUnreadableBytesInCheckpointLogs()) {
            // we had unreadable bytes in the tail before recovery, those should have been truncated away by now
        }
        var lastCheckPoint = tailMetadata.getLastCheckPoint();
        if (lastCheckPoint.isEmpty()) {
            LogHeader logHeader = logHeader(channel.getLogVersion());
            channel.position(logHeader.getStartPosition().getByteOffset());
            KernelVersion logHeaderKernelVersion = logHeader.getKernelVersion();
            previousKernelVersion =
                    logHeaderKernelVersion != null ? logHeaderKernelVersion : kernelVersionProvider.kernelVersion();

            return;
        }
        LogPosition channelPosition = lastCheckPoint.get().channelPositionAfterCheckpoint();
        if (channelPosition.getLogVersion() != expectedVersion) {
            throw new IllegalStateException("Expected version of checkpoint log " + expectedVersion
                    + ", does not match to found tail version " + channelPosition.getLogVersion());
        }
        channel.position(channelPosition.getByteOffset());
        previousKernelVersion = lastCheckPoint.get().kernelVersion();
    }

    @Override
    public void shutdown() throws Exception {
        IOUtils.closeAll(writer, buffer, channel);
        writer = null;
        buffer = null;
        channel = null;
    }

    @Override
    public void checkPoint(
            LogCheckPointEvent logCheckPointEvent,
            TransactionId transactionId,
            AppendBatchInfo lastBatch,
            KernelVersion kernelVersion,
            LogPosition oldestNotCompletedPosition,
            Instant checkpointTime,
            String reason)
            throws IOException {
        if (writer == null) {
            // we were not started but on a failure path someone tried to shutdown everything with checkpoint.
            log.warn("Checkpoint was attempted while appender is not started. No checkpoint record will be appended.");
            return;
        }
        synchronized (checkpointFile) {
            try {
                databasePanic.assertNoPanic(IOException.class);
                rotateIfNeeded(logCheckPointEvent, kernelVersion);
                writer.resetAppendedBytesCounter();
                serializationSet(kernelVersion, binarySupportedKernelVersions)
                        .select(LogEntryTypeCodes.DETACHED_CHECK_POINT_V5_0)
                        .write(
                                writer,
                                createCheckpointEntry(
                                        transactionId,
                                        lastBatch,
                                        kernelVersion,
                                        oldestNotCompletedPosition,
                                        checkpointTime,
                                        reason,
                                        storeId,
                                        channel.getLogFormatVersion()));

                logCheckPointEvent.appendedBytes(writer.getAppendedBytes());
                forceAfterAppend(logCheckPointEvent);
            } catch (Throwable cause) {
                databasePanic.panic(cause);
                throw cause;
            }
        }
    }

    private void rotateIfNeeded(LogCheckPointEvent logCheckPointEvent, KernelVersion kernelVersion) throws IOException {
        boolean newKernelVersion = kernelVersion != previousKernelVersion;
        if (newKernelVersion) {
            if (kernelVersion.isLessThan(previousKernelVersion)) {
                // There is one case where it is allowed to see a lower kernel version than the previous one.
                // In RawTxLog catchup with an older protocol version (other member on pre v5.12 binaries)
                // the log files initialization will be done with v5.12 but the first checkpoint written
                // will have the version the older member was actually on.
                // Let this through and don't force a rotation
                if (kernelVersion.isAtLeast(KernelVersion.CLUSTER_FALLBACK_IN_RAW)) {
                    throw new IllegalStateException(
                            "Can not rotate checkpoint log - supplied kernel version (%s) is lower than previously seen (%s)"
                                    .formatted(kernelVersion.name(), previousKernelVersion.name()));
                }
                newKernelVersion = false;
            }
            previousKernelVersion = kernelVersion;
        }
        NextLogHeader.Builder headerBuilder = NextLogHeader.builder().withKernelVersion(kernelVersion);
        if (newKernelVersion) {
            logRotation.locklessRotateLogFile(logCheckPointEvent, headerBuilder);
        } else {
            logRotation.locklessRotateLogIfNeeded(logCheckPointEvent, headerBuilder);
        }
    }

    public long getCurrentPosition() {
        return channel.position();
    }

    public long activeFileVersion() {
        return channel.getLogVersion();
    }

    private void forceAfterAppend(LogCheckPointEvent logCheckPointEvent) throws IOException {
        try (LogForceEvent ignored = logCheckPointEvent.beginLogForce()) {
            writer.prepareForFlush().flush();
        }
    }

    public RotatableFile.RotationInfo rotate() throws IOException {
        return rotate(NextLogHeader.builder());
    }

    public RotatableFile.RotationInfo rotate(NextLogHeader.Builder headerBuilder) throws IOException {
        long newLogVersion = logVersionRepository.incrementAndGetCheckpointLogVersion();
        writer.prepareForFlush().flush();

        long endSize = channel.position();
        channel.truncate(endSize);

        // Checkpoint headers always carry an unknown append index and term, so those parts of a tail supplied by
        // the envelope channel's mid-entry rotation are ignored; only its checksum is used.
        NextLogHeader nextHeader = headerBuilder.build(liveNextHeader());
        var newChannel = channelAllocator.createLogChannel(
                newLogVersion,
                AppendIndexProvider.UNKNOWN_APPEND_INDEX,
                nextHeader.previousChecksum(),
                nextHeader::kernelVersion,
                nextHeader::logFormat,
                UNKNOWN_TERM_PROVIDER,
                UNKNOWN_TX_ID);
        channel.close();
        channel = newChannel;

        LogHeader logHeader = logHeader(channel.getLogVersion());
        writer.setChannel(channel, logHeader);
        return new RotatableFile.RotationInfo(channel.getPath(), logHeader, nextHeader);
    }

    private NextLogHeader liveNextHeader() {
        return new NextLogHeader(
                kernelVersionProvider.kernelVersion(),
                logFormatVersionProvider.getCurrentLogFormat(),
                AppendIndexProvider.UNKNOWN_APPEND_INDEX,
                writer.currentChecksum().orElse(BASE_CHECKSUM),
                UNKNOWN_TERM_PROVIDER.getCurrentTerm(),
                UNKNOWN_TX_ID);
    }

    private static AbstractVersionAwareLogEntry createCheckpointEntry(
            TransactionId transactionId,
            AppendBatchInfo lastBatch,
            KernelVersion kernelVersion,
            LogPosition oldestNotCompletedPosition,
            Instant checkpointTime,
            String reason,
            StoreId storeId,
            LogFormat logFormat) {
        if (kernelVersion.isAtLeast(VERSION_CHECKPOINT_BATCH_CHECKSUM_INTRODUCED)) {
            return new LogEntryDetachedCheckpointV2026_11(
                    kernelVersion,
                    transactionId,
                    lastBatch,
                    oldestNotCompletedPosition,
                    checkpointTime.toEpochMilli(),
                    storeId,
                    reason,
                    DetachedCheckpointLogEntrySerializerV2026_11.descriptionLength(logFormat));
        }
        // Older checkpoint versions have the checksum and consensus index in the transaction id, where they were the
        // ones of the last batch when the checkpoint was written
        var legacyTransactionId = new LegacyTransactionId(transactionId, lastBatch);
        long appendIndex = lastBatch.appendIndex();
        long consensusIndex = lastBatch.consensusIndex();
        LogPosition checkpoinedLogPosition = lastBatch.logPositionAfter();
        if (kernelVersion.isAtLeast(VERSION_CHECKPOINT_CONSENSUS_INDEX_INTRODUCED)) {
            return new LogEntryDetachedCheckpointV2026_10(
                    kernelVersion,
                    legacyTransactionId,
                    appendIndex,
                    consensusIndex,
                    oldestNotCompletedPosition,
                    checkpoinedLogPosition,
                    checkpointTime.toEpochMilli(),
                    storeId,
                    reason);
        } else if (kernelVersion.isAtLeast(VERSION_CHECKPOINT_POWER_OF_2_IN_ENVELOPES)) {
            return new LogEntryDetachedCheckpointV2026_08(
                    kernelVersion,
                    legacyTransactionId,
                    appendIndex,
                    oldestNotCompletedPosition,
                    checkpoinedLogPosition,
                    checkpointTime.toEpochMilli(),
                    storeId,
                    reason);
        } else if (kernelVersion.isAtLeast(VERSION_CHECKPOINT_NOT_COMPLETED_POSITION_INTRODUCED)) {
            return new LogEntryDetachedCheckpointV5_22(
                    kernelVersion,
                    legacyTransactionId,
                    appendIndex,
                    oldestNotCompletedPosition,
                    checkpoinedLogPosition,
                    checkpointTime.toEpochMilli(),
                    storeId,
                    reason);
        } else if (kernelVersion.isAtLeast(VERSION_APPEND_INDEX_INTRODUCED)) {
            return new LogEntryDetachedCheckpointV5_20(
                    kernelVersion,
                    legacyTransactionId,
                    appendIndex,
                    checkpoinedLogPosition,
                    checkpointTime.toEpochMilli(),
                    storeId,
                    reason);
        }
        return new LogEntryDetachedCheckpointV5_0(
                kernelVersion,
                legacyTransactionId,
                checkpoinedLogPosition,
                checkpointTime.toEpochMilli(),
                storeId,
                reason);
    }
}
