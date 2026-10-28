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
package org.neo4j.wal;

import static org.neo4j.storageengine.api.TransactionIdStore.UNKNOWN_TX_ID;
import static org.neo4j.storageengine.api.TransactionIdStore.UNKNOWN_TX_SEQUENCE_NUMBER;
import static org.neo4j.wal.enveloped.LogEnvelopeHeader.UNSPECIFIED_TERM;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Optional;
import java.util.OptionalLong;
import org.neo4j.kernel.BinarySupportedKernelVersions;
import org.neo4j.kernel.KernelVersion;
import org.neo4j.kernel.KernelVersionProvider;
import org.neo4j.kernel.impl.transaction.CommittedCommandBatchRepresentation;
import org.neo4j.storageengine.api.CommandBatch;
import org.neo4j.util.VisibleForTesting;
import org.neo4j.wal.entry.LogEntryWriter;
import org.neo4j.wal.entry.LogFormat;
import org.neo4j.wal.rotation.LogRotation;
import org.neo4j.wal.rotation.NextLogHeader;

public class TransactionLogWriter implements LogWriter {
    private final FlushableLogPositionAwareChannel channel;
    private final LogEntryWriter<FlushableLogPositionAwareChannel> writer;
    private final KernelVersionProvider versionProvider;
    private final LogTermProvider logTermProvider;

    private KernelVersion previousKernelVersion;
    private long currentTerm = UNSPECIFIED_TERM;

    private final LogRotation logRotation;
    private final LogPositionMarker logPositionMarker = new LogPositionMarker();

    public TransactionLogWriter(
            FlushableLogPositionAwareChannel channel,
            KernelVersionProvider versionProvider,
            LogTermProvider logTermProvider,
            BinarySupportedKernelVersions binarySupportedKernelVersions,
            LogRotation logRotation) {
        this(
                channel,
                new LogEntryWriter<>(channel, binarySupportedKernelVersions),
                versionProvider,
                logTermProvider,
                logRotation);
    }

    @VisibleForTesting
    public TransactionLogWriter(
            FlushableLogPositionAwareChannel channel,
            LogEntryWriter<FlushableLogPositionAwareChannel> writer,
            KernelVersionProvider versionProvider,
            LogTermProvider logTermProvider,
            LogRotation logRotation) {
        this.channel = channel;
        this.writer = writer;
        this.versionProvider = versionProvider;
        this.logTermProvider = logTermProvider;
        this.previousKernelVersion = versionProvider.kernelVersion();
        this.logRotation = logRotation;
    }

    @Override
    public LogPosition beforeAppendPosition() {
        return logPositionMarker.newPosition();
    }

    /*
    * It's possible to append two types of transactions: complete or chunked.
    * Complete transactions are transactions that come with all desired changes in one command batch.
    * This kind of transaction is stored in logs as a sequence of commands like:
    *   start entry -> transactional content -> commit entry
    * Chunked transactions are stored in logs in different chunks where each chunk contains only part of the transaction.
    * This kind of transaction is stored in logs as a sequence of commands like:
        start entry -> chunk start > chunk content -> chunk end -> chunk start > chunk content -> chunk end -> commit entry
    * </p>
    * An important difference is chunk start/chunk end command pairs. They present only in chunked transactions.
    * The first chunk of chunked transactions comes also with a start entry.
    * The last chunk in the chunked transaction comes with a commit entry at the end.
    */
    @Override
    public int append(
            CommandBatch batch,
            long transactionId,
            long chunkId,
            long appendIndex,
            int previousChecksum,
            long previousBatchAppendIndex,
            LogAppendEvent logAppendEvent)
            throws IOException {
        KernelVersion kernelVersion = batch.kernelVersion();
        if (kernelVersion == null) {
            kernelVersion = versionProvider.kernelVersion();
        }

        if (kernelVersion != previousKernelVersion) {
            assert kernelVersion.isGreaterThan(previousKernelVersion);
            // The transaction appenders handle locking of the logFile to guarantee only one thread is appending at a
            // time.
            // That means we know we are the only ones using the logfile here, and don't need to lock
            logRotation.locklessRotateLogFile(
                    logAppendEvent,
                    NextLogHeader.builder()
                            .withKernelVersion(kernelVersion)
                            .withTail(appendIndex - 1, previousChecksum));
            previousKernelVersion = kernelVersion;
            channel.resetAppendedBytesCounter();
        }
        long newTerm = logTermProvider.getCurrentTerm();
        if (newTerm > currentTerm) {
            currentTerm = newTerm;
            channel.putTerm(currentTerm);
        }
        channel.putTxId(transactionId);
        channel.prepareWrite();
        channel.getCurrentLogPosition(logPositionMarker);

        if (batch.isRollback()) {
            return writer.writeRollbackEntry(
                    kernelVersion,
                    transactionId,
                    appendIndex,
                    chunkId,
                    batch.getTimeCommitted(),
                    UNKNOWN_TX_SEQUENCE_NUMBER,
                    previousBatchAppendIndex,
                    batch.consensusIndex());
        }

        writer.writeBatchStart(
                kernelVersion,
                batch,
                chunkId,
                appendIndex,
                previousChecksum,
                previousBatchAppendIndex,
                UNKNOWN_TX_SEQUENCE_NUMBER);

        // Write all the commands to the log channel
        writer.serialize(batch, kernelVersion);

        return writer.writeBatchEnd(kernelVersion, batch, transactionId, chunkId);
    }

    public int append(CommittedCommandBatchRepresentation commandBatch) throws IOException {
        long newTerm = logTermProvider.getCurrentTerm();
        if (newTerm > currentTerm) {
            currentTerm = newTerm;
            channel.putTerm(currentTerm);
        }
        return commandBatch.serialize(writer);
    }

    @Override
    public LogPosition getCurrentPosition() throws IOException {
        return channel.getCurrentLogPosition();
    }

    @Override
    public void resetAppendedBytesCounter() {
        channel.resetAppendedBytesCounter();
    }

    @Override
    public long getAppendedBytes() {
        return channel.getAppendedBytes();
    }

    @Override
    public LogPositionMarker getCurrentPosition(LogPositionMarker logPositionMarker) throws IOException {
        return channel.getCurrentLogPosition(logPositionMarker);
    }

    @VisibleForTesting
    public FlushableLogPositionAwareChannel getChannel() {
        return channel;
    }

    @Override
    public int append(
            ByteBuffer byteBuffer,
            LogAppendEvent logAppendEvent,
            OptionalLong appendIndex,
            Optional<Byte> kernelVersionByte,
            int checksum,
            long offset,
            Optional<Byte> logFormatVersion)
            throws IOException {
        if (appendIndex.isPresent()) { // append index must be present on a kernel version change.
            KernelVersion kernelVersion = kernelVersionByte
                    .map(KernelVersion::getForVersion /* This one throws if non-recognized kernel version */)
                    .orElse(previousKernelVersion);
            LogFormat logFormat = logFormatVersion
                    .map(LogFormat::fromByteVersion) // This one throws if non-recognized version
                    .orElse(LogFormat.fromKernelVersion(kernelVersion));
            long term = logTermProvider.getCurrentTerm();
            // This path is only used on LogFormat.V10/raw tx pulling, so safe to use UNKNOWN_TX_ID
            NextLogHeader.Builder headerBuilder = NextLogHeader.builder()
                    .withKernelVersion(kernelVersion)
                    .withLogFormat(logFormat)
                    .withTail(appendIndex.getAsLong() - 1, checksum, term, UNKNOWN_TX_ID);
            // In append we know we are the only ones using the logfile, don't need to lock on rotation here
            if (kernelVersion != previousKernelVersion) {
                logRotation.locklessRotateLogFile(logAppendEvent, headerBuilder);
                previousKernelVersion = kernelVersion;
            } else if (logFormat.usesSegments()
                    && logFormat.getDefaultDataStartByteOffset() == offset
                    && channel.getCurrentLogPosition().getByteOffset() != offset) {
                // This rotation is to handle the case where the sender has rotated to a new file in the middle
                // of a segment, and we must do the same to keep txs aligned on segment boundaries.
                logRotation.locklessRotateLogFile(logAppendEvent, headerBuilder);
            } else {
                logRotation.locklessBatchedRotateLogIfNeeded(logAppendEvent, headerBuilder);
            }
        }

        channel.getCurrentLogPosition(logPositionMarker);
        return channel.write(byteBuffer, offset);
    }

    @VisibleForTesting
    public LogEntryWriter<FlushableLogPositionAwareChannel> getWriter() {
        return writer;
    }

    @Override
    public boolean handlesRotationInternally() {
        return channel.handlesRotationInternally();
    }
}
