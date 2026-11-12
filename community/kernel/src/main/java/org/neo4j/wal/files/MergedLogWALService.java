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
package org.neo4j.wal.files;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.function.LongSupplier;
import org.eclipse.collections.api.map.primitive.LongObjectMap;
import org.neo4j.internal.helpers.ArrayUtil;
import org.neo4j.io.fs.StoreChannel;
import org.neo4j.io.memory.NativeScopedBuffer;
import org.neo4j.kernel.KernelVersion;
import org.neo4j.kernel.KernelVersionProvider;
import org.neo4j.kernel.lifecycle.LifeSupport;
import org.neo4j.kernel.lifecycle.LifecycleAdapter;
import org.neo4j.storageengine.api.LogMetadataProvider;
import org.neo4j.storageengine.api.LogMetadataProviderImpl;
import org.neo4j.storageengine.api.StoreIdentifier;
import org.neo4j.wal.LogFile;
import org.neo4j.wal.LogForceEvents;
import org.neo4j.wal.LogFormatVersionProvider;
import org.neo4j.wal.LogHeaderVisitor;
import org.neo4j.wal.LogPosition;
import org.neo4j.wal.LogTailMetadata;
import org.neo4j.wal.LogTermProvider;
import org.neo4j.wal.LogVersionBridge;
import org.neo4j.wal.LogWriter;
import org.neo4j.wal.PhysicalLogVersionedStoreChannel;
import org.neo4j.wal.ReadableLogChannel;
import org.neo4j.wal.WALService;
import org.neo4j.wal.checkpoint.CheckpointFile;
import org.neo4j.wal.entry.IncompleteLogHeaderException;
import org.neo4j.wal.entry.LogHeader;
import org.neo4j.wal.enveloped.EnvelopeReadChannel;
import org.neo4j.wal.enveloped.EnvelopeWriteChannel;
import org.neo4j.wal.enveloped.EnvelopedWALService;
import org.neo4j.wal.enveloped.LogFilesMetadata;
import org.neo4j.wal.enveloped.LogHeaderFactory;
import org.neo4j.wal.files.checkpoint.CheckpointLogFile;
import org.neo4j.wal.pruning.LogPruneThreshold;
import org.neo4j.wal.rotation.LogRotation;
import org.neo4j.wal.rotation.NextLogHeader;

/**
 * The kernel's view of a merged log, whose transaction log files are owned by the raft layer through an
 * {@link EnvelopedWALService}. The raft layer appends to, rotates, truncates and prunes them, whereas the kernel layer
 * only reads them, manages the checkpoint files, and the metadata from scanning the tail of the logs.
 * The raft log is neither written to nor life-cycled from here.
 */
public class MergedLogWALService extends LifecycleAdapter implements WALService {
    private final EnvelopedWALService raftLog;
    private final Path logsDirectory;
    private final TransactionLogFilesOverrides overrides;
    private final MergedLogFile logFile;
    private final CheckpointLogFile checkpointLogFile;
    private volatile LogMetadataProviderImpl logMetadataProvider;
    private volatile TransactionLogFilesProviders transactionLogFilesProviders;
    private LifeSupport life;

    MergedLogWALService(
            EnvelopedWALService raftLog,
            Path logsDirectory,
            TransactionLogFilesContext context,
            TransactionLogFilesOverrides overrides) {
        this.raftLog = raftLog;
        this.logsDirectory = logsDirectory;
        this.overrides = overrides;
        this.logFile = new MergedLogFile(raftLog.getLogFile(), () -> transactionLogFilesProviders.appendIndex());
        this.checkpointLogFile =
                new CheckpointLogFile(this, context, overrides.externalLogTail(), overrides.tailReadingMaxPosition());
        if (!overrides.noInit()) {
            logMetadataProvider =
                    new LogMetadataProviderImpl(checkpointLogFile.getTailMetadata(), context.recoveryOutcome());
            transactionLogFilesProviders = new TransactionLogFilesProviders(logMetadataProvider, overrides);
            checkpointLogFile.initialize(transactionLogFilesProviders);
        }
    }

    @Override
    public void init() {
        if (overrides.noInit() || overrides.notStartable()) {
            throw new IllegalStateException("Current version of log files can't be started. Please "
                    + "build full version of log files to be able to start them.");
        }
        // life support is not restartable so we need to create a new one each time
        life = new LifeSupport();
        life.add(checkpointLogFile);
        life.init();
    }

    @Override
    public void start() {
        life.start();
    }

    @Override
    public void stop() {
        life.stop();
    }

    @Override
    public void shutdown() {
        life.shutdown();
    }

    @Override
    public CheckpointFile getCheckpointFile() {
        return checkpointLogFile;
    }

    @Override
    public LogFile getLogFile() {
        return logFile;
    }

    @Override
    public Path logFilesDirectory() {
        return logsDirectory;
    }

    @Override
    public LogMetadataProvider logMetadataProvider() {
        if (logMetadataProvider == null) {
            throw new IllegalStateException("Current version of log files can't perform any "
                    + "operation that require availability of LogMetadataProvider. Please "
                    + "build full version of log files to be able to use them.");
        }
        return logMetadataProvider;
    }

    @Override
    public Path[] logFiles() throws IOException {
        return ArrayUtil.concat(logFile.getMatchedFiles(), checkpointLogFile.getMatchedFiles());
    }

    @Override
    public boolean isLogFile(Path path) {
        try {
            return TransactionLogFiles.DEFAULT_FILENAME_FILTER.accept(path);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    public LogTailMetadata getTailMetadata() {
        return checkpointLogFile.getTailMetadata();
    }

    @Override
    public LogFilesMetadata logFilesMetadata() throws IOException {
        return raftLog.logFilesMetadata();
    }

    @Override
    public LogFilesMetadata logFilesMetadata(boolean reversed) throws IOException {
        return raftLog.logFilesMetadata(reversed);
    }

    @Override
    public EnvelopeReadChannel openReadChannel() throws IOException {
        return raftLog.openReadChannel();
    }

    @Override
    public EnvelopeReadChannel openReadChannel(long fileWithIndex) throws IOException {
        return raftLog.openReadChannel(fileWithIndex);
    }

    @Override
    public LogHeaderFactory headerFactory() {
        return raftLog.headerFactory();
    }

    @Override
    public EnvelopeWriteChannel truncate(long fromIndex) {
        throw raftOwned();
    }

    @Override
    public long prune(long safeIndex) {
        throw raftOwned();
    }

    @Override
    public void clearCache() {
        throw raftOwned();
    }

    @Override
    public void populateCache() {
        throw raftOwned();
    }

    @Override
    public void remove() {
        throw raftOwned();
    }

    @Override
    public void setPruneThreshold(LogPruneThreshold logPruneThreshold) {
        throw raftOwned();
    }

    @Override
    public long recoverLogTail() throws IOException {
        throw raftOwned();
    }

    private static IllegalStateException raftOwned() {
        return new IllegalStateException("The merged log is appended to and maintained by the raft layer");
    }

    /**
     * Reads and the write position come from the raft log, the
     * last append index from the kernel's own metadata, and anything that would modify the files throws.
     */
    private record MergedLogFile(LogFile raftLogFile, LongSupplier lastAppendIndex) implements LogFile {
        @Override
        public ReadableLogChannel getReader(LogPosition position) throws IOException {
            return raftLogFile.getReader(position);
        }

        @Override
        public ReadableLogChannel getRawReader(LogPosition position) throws IOException {
            return raftLogFile.getRawReader(position);
        }

        @Override
        public ReadableLogChannel getReader(LogPosition position, LogVersionBridge logVersionBridge)
                throws IOException {
            return raftLogFile.getReader(position, logVersionBridge);
        }

        @Override
        public void accept(LogFileVisitor visitor, LogPosition startingFromPosition) throws IOException {
            raftLogFile.accept(visitor, startingFromPosition);
        }

        @Override
        public void accept(LogVersionVisitor visitor) {
            raftLogFile.accept(visitor);
        }

        @Override
        public void accept(LogHeaderVisitor visitor) throws IOException {
            // Start from where we're currently at and go backwards through the versions
            long highAppendIndex = lastAppendIndex.getAsLong();
            for (long logVersion = getLogRangeInfo().highestVersion(); versionExists(logVersion); logVersion--) {
                LogHeader logHeader;
                try {
                    logHeader = extractHeader(logVersion);
                } catch (IncompleteLogHeaderException e) {
                    // A file the raft layer is still creating
                    continue;
                }
                long lowAppendIndex = logHeader.getLastAppendIndex() + 1;
                LogPosition position = logHeader.getStartPosition();
                if (!visitor.visit(logHeader, position, lowAppendIndex, highAppendIndex)) {
                    break;
                }
                highAppendIndex = logHeader.getLastAppendIndex();
            }
        }

        @Override
        public NativeScopedBuffer createScopedBuffer() {
            throw raftOwned();
        }

        @Override
        public PhysicalLogVersionedStoreChannel openForVersion(long version) throws IOException {
            return raftLogFile.openForVersion(version);
        }

        @Override
        public PhysicalLogVersionedStoreChannel openForVersion(long version, boolean raw) throws IOException {
            return raftLogFile.openForVersion(version, raw);
        }

        @Override
        public boolean versionExists(long version) {
            return raftLogFile.versionExists(version);
        }

        @Override
        public boolean hasAnyEntries(long version) {
            return raftLogFile.hasAnyEntries(version);
        }

        @Override
        public LogHeader extractHeader(long version) throws IOException {
            return raftLogFile.extractHeader(version);
        }

        @Override
        public LogRangeInfo getLogRangeInfo() {
            return raftLogFile.getLogRangeInfo();
        }

        @Override
        public Path[] getMatchedFiles() throws IOException {
            return raftLogFile.getMatchedFiles();
        }

        @Override
        public long getLogVersion(Path file) {
            return raftLogFile.getLogVersion(file);
        }

        @Override
        public Path getLogFileForVersion(long version) {
            return raftLogFile.getLogFileForVersion(version);
        }

        @Override
        public long getLastEntryAppendIndexInLogFiles() {
            return lastAppendIndex.getAsLong();
        }

        @Override
        public long rotationSize() {
            return raftLogFile.rotationSize();
        }

        @Override
        public void registerExternalReaders(LongObjectMap<StoreChannel> internalChannels) {
            raftLogFile.registerExternalReaders(internalChannels);
        }

        @Override
        public void unregisterExternalReader(long version, StoreChannel channel) {
            raftLogFile.unregisterExternalReader(version, channel);
        }

        @Override
        public void terminateExternalReaders(long maxDeletedVersion) {
            raftLogFile.terminateExternalReaders(maxDeletedVersion);
        }

        @Override
        public long getCurrentLogVersion() {
            return raftLogFile.getCurrentLogVersion();
        }

        @Override
        public long activeFileVersion() {
            return raftLogFile.getCurrentLogVersion();
        }

        @Override
        public EnvelopeWriteChannel currentWriteChannel() {
            return raftLogFile.currentWriteChannel();
        }

        @Override
        public LogPosition currentWriteLogPosition() throws IOException {
            return raftLogFile.currentWriteLogPosition();
        }

        @Override
        public long getMaxFileSize() {
            return raftLogFile.getMaxFileSize();
        }

        @Override
        public LogWriter getTransactionLogWriter() {
            throw raftOwned();
        }

        @Override
        public LogRotation getLogRotation() {
            throw raftOwned();
        }

        @Override
        public boolean rotationNeeded() {
            throw raftOwned();
        }

        @Override
        public RotationInfo rotate(NextLogHeader.Builder headerBuilder) {
            throw raftOwned();
        }

        @Override
        public PhysicalLogVersionedStoreChannel createLogChannelForVersion(
                long version,
                LongSupplier lastAppendIndexSupplier,
                KernelVersionProvider kernelVersionProvider,
                int previousLogFileChecksum,
                LogFormatVersionProvider logFormatVersionProvider,
                LogTermProvider logTermProvider,
                long previousFileMaxTxId) {
            throw raftOwned();
        }

        @Override
        public PhysicalLogVersionedStoreChannel createLogChannelForExistingVersion(long version) {
            throw raftOwned();
        }

        @Override
        public void combine(Path additionalSource, long overLappingAppendIndex) {
            throw raftOwned();
        }

        @Override
        public boolean forceAfterAppend(LogForceEvents logForceEvents) {
            throw raftOwned();
        }

        @Override
        public void locklessForce(LogForceEvents logAppendEvents) {
            throw raftOwned();
        }

        @Override
        public void flush() {
            throw raftOwned();
        }

        @Override
        public void initializeMissingLogFile() {
            throw raftOwned();
        }

        @Override
        public void truncate() {
            throw raftOwned();
        }

        @Override
        public void truncate(LogPosition position) {
            throw raftOwned();
        }

        @Override
        public LogPosition append(
                ByteBuffer byteBuffer,
                OptionalLong appendIndex,
                Optional<Byte> kernelVersionByte,
                int checksum,
                long offset,
                Optional<Byte> logFormatVersion) {
            throw raftOwned();
        }

        @Override
        public void delete(Long version) {
            throw raftOwned();
        }

        @Override
        public PositionWithPrevAppendIndex findSafeTruncationPointInPreviousFile(
                PositionWithPrevAppendIndex basePosition) {
            throw raftOwned();
        }

        @Override
        public void forceRotate() {
            throw raftOwned();
        }

        @Override
        public void skip(
                long index,
                int checksum,
                int offset,
                long term,
                long maxTxId,
                KernelVersion kernelVersion,
                StoreIdentifier storeIdentifier) {
            throw raftOwned();
        }

        @Override
        public void updateWriteChannel(long index, int checksum, long index1, long term) {
            throw raftOwned();
        }

        @Override
        public void truncateToLastSafeEntry(long knownSafeIndex) {
            throw raftOwned();
        }

        @Override
        public long resetWriteChannelToLatestIndex() {
            throw raftOwned();
        }

        @Override
        public void verifyWriteChannelCalibration() {
            throw raftOwned();
        }
    }
}
