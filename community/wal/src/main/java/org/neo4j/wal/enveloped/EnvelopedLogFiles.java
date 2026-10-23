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
import static org.neo4j.util.Preconditions.checkArgument;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.function.LongSupplier;
import org.eclipse.collections.api.map.primitive.LongObjectMap;
import org.neo4j.internal.helpers.collection.LongRange;
import org.neo4j.io.IOUtils;
import org.neo4j.io.fs.ChannelNativeAccessor;
import org.neo4j.io.fs.ReadPastEndException;
import org.neo4j.io.fs.StoreChannel;
import org.neo4j.io.fs.filename.SequentialFileNameHelper;
import org.neo4j.io.memory.HeapScopedBuffer;
import org.neo4j.io.memory.NativeScopedBuffer;
import org.neo4j.kernel.KernelVersionProvider;
import org.neo4j.logging.InternalLog;
import org.neo4j.logging.InternalLogProvider;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.util.VisibleForTesting;
import org.neo4j.wal.LogFile;
import org.neo4j.wal.LogForceEvents;
import org.neo4j.wal.LogFormatVersionProvider;
import org.neo4j.wal.LogHeaderVisitor;
import org.neo4j.wal.LogPosition;
import org.neo4j.wal.LogTermProvider;
import org.neo4j.wal.LogTracers;
import org.neo4j.wal.LogVersionBridge;
import org.neo4j.wal.LogVersionedStoreChannel;
import org.neo4j.wal.LogWriter;
import org.neo4j.wal.PhysicalLogVersionedStoreChannel;
import org.neo4j.wal.ReadableLogChannel;
import org.neo4j.wal.WALService;
import org.neo4j.wal.entry.IncompleteLogHeaderException;
import org.neo4j.wal.entry.LogFormat;
import org.neo4j.wal.entry.LogHeader;
import org.neo4j.wal.entry.LogHeaderReader;
import org.neo4j.wal.enveloped.LogEnvelopeHeader.EnvelopeType;
import org.neo4j.wal.files.LogRangeInfo;
import org.neo4j.wal.files.LogVersionVisitor;
import org.neo4j.wal.pruning.LogPruneThreshold;
import org.neo4j.wal.rotation.LogRotateEvents;
import org.neo4j.wal.rotation.LogRotation;
import org.neo4j.wal.rotation.NextLogHeader;

class EnvelopedLogFiles implements EnvelopeReadChannelProvider, AutoCloseable {
    private final int segmentBlockSize;
    private final int writerBufferedBlocks;
    private final MemoryTracker memoryTracker;
    private final LogRotation logRotation;
    private final LogTracers logTracers;
    private final LogsRepository logsRepository;
    private final EnvelopedLogHeaderCache logHeaderCache;
    private final long maxFileSize;
    private final LogHeaderFactory logHeaderFactory;
    private final LogFilesPruner logFilesPruner;
    private final ChannelNativeAccessor channelNativeAccessor;
    private final InternalLog log;
    private final InternalLogProvider logProvider;
    private final EnvelopeLogFile logFile = new EnvelopeLogFile();
    private LogChannelContext<StoreChannel> currentWriteChannel;
    private EnvelopeWriteChannel appendingChannel;

    EnvelopedLogFiles(
            LogsRepository logsRepository,
            LogHeaderFactory logHeaderFactory,
            int segmentBlockSize,
            int writerBufferedBlocks,
            int totalSegments,
            MemoryTracker memoryTracker,
            LogPruneThreshold pruneThreshold,
            ChannelNativeAccessor channelNativeAccessor,
            InternalLogProvider logProvider,
            LogTracers logTracers) {
        this(
                logsRepository,
                logHeaderFactory,
                segmentBlockSize,
                writerBufferedBlocks,
                totalSegments,
                memoryTracker,
                pruneThreshold,
                channelNativeAccessor,
                logProvider,
                logTracers,
                new EnvelopedLogHeaderCacheImpl());
    }

    EnvelopedLogFiles(
            LogsRepository logsRepository,
            LogHeaderFactory logHeaderFactory,
            int segmentBlockSize,
            int writerBufferedBlocks,
            int totalSegments,
            MemoryTracker memoryTracker,
            LogPruneThreshold pruneThreshold,
            ChannelNativeAccessor channelNativeAccessor,
            InternalLogProvider logProvider,
            LogTracers logTracers,
            EnvelopedLogHeaderCache logHeaderCache) {
        if (totalSegments < WALService.MINIMUM_SEGMENTS) {
            throw new IllegalArgumentException(String.format(
                    "Must have at least %d segments. Got %d", WALService.MINIMUM_SEGMENTS, totalSegments));
        }
        this.channelNativeAccessor = channelNativeAccessor;
        this.logHeaderFactory = logHeaderFactory;
        this.logsRepository = logsRepository;
        this.logHeaderCache = logHeaderCache;
        this.segmentBlockSize = segmentBlockSize;
        this.writerBufferedBlocks = writerBufferedBlocks;
        this.memoryTracker = memoryTracker;
        this.maxFileSize = totalSegments * (long) segmentBlockSize;
        this.logRotation = new EnvelopedLogRotation(this, maxFileSize);
        this.logFilesPruner = new LogFilesPruner(logsRepository, pruneThreshold);
        this.logProvider = logProvider;
        this.log = logProvider.getLog(EnvelopedLogFiles.class);
        this.logTracers = logTracers;
    }

    public void setPruneThreshold(LogPruneThreshold threshold) {
        logFilesPruner.setThreshold(threshold);
    }

    @Override
    public EnvelopeReadChannel openReadChannel() throws IOException {
        var longRange = logsRepository.logVersionsRange();
        if (longRange.isEmpty()) {
            throw new IllegalStateException("No log files found " + logsRepository);
        }
        return envelopedReadChannel(logsRepository.openReadChannel(longRange.from()));
    }

    @Override
    public EnvelopeReadChannel openReadChannel(long entryIndex) throws IOException {
        long fileVersion = getFileVersion(entryIndex);
        if (fileVersion != -1) {
            return envelopedReadChannel(logsRepository.openReadChannel(fileVersion));
        }
        return null;
    }

    private long getFileVersion(long entryIndex) throws IOException {
        if (logHeaderCache.isEmpty()) {
            var longRange = logsRepository.logVersionsRange();
            if (longRange.isEmpty()) {
                return -1;
            }
            var logFileBinarySearch = new LogFileBinarySearch(
                    logsRepository, longRange.from(), longRange.to() - longRange.from() + 1, memoryTracker);
            return LogBinarySearch.binarySearch(logFileBinarySearch, entryIndex);
        }
        return LogBinarySearch.binarySearch(logHeaderCache.binarySearchReader(), entryIndex);
    }

    public long initialise() throws IOException {
        clearCache();
        logsRepository.initialise();
        logsRepository.deleteTempFileIfPresent();
        return recoverLogTail(0, true);
    }

    public void populateCache() throws IOException {
        try (var metadata = new LogFilesMetadata(logsRepository)) {
            while (metadata.next()) {
                var logHeader = metadata.get().logHeader();
                logHeaderCache.cache(logHeader);
            }
        }
    }

    public void clearCache() {
        logHeaderCache.clear();
        log.info("Log header cache cleared");
    }

    private long recoverLogTail(long fromVersion, boolean populateCache) throws IOException {
        var tailChecker = new EnvelopedLogTailChecker(
                logsRepository,
                logFileVersion -> envelopedReadChannel(logsRepository.openReadChannel(logFileVersion)),
                memoryTracker,
                logProvider);
        var tailInfo = tailChecker.checkEnvelopedLogTail(fromVersion);
        if (tailInfo.kernelVersion() != null) {
            logHeaderFactory.setVersion(tailInfo.kernelVersion());
        }
        if (tailInfo.createInitial()) {
            log.info("No previous enveloped raft log files found. Creating new log file. " + tailInfo);
            long startVersion = tailInfo.lastValidatedPosition().getLogVersion();
            deleteLogFilesFrom(startVersion);
            if (populateCache) {
                populateCache();
            }
            var logHeader = logHeaderFactory.createLogHeader(
                    startVersion,
                    tailInfo.lastValidAppendIndex(),
                    tailInfo.lastValidChecksum(),
                    segmentBlockSize,
                    tailInfo.lastValidTerm(),
                    tailInfo.lastValidMaxTxId());
            var logChannelCtx = createNewStoreChannel(startVersion, logHeader);
            updateState(
                    logChannelCtx,
                    logHeader.getLogFormatVersion(),
                    tailInfo.lastValidChecksum(),
                    tailInfo.lastValidAppendIndex(),
                    tailInfo.lastValidTerm(),
                    tailInfo.lastValidMaxTxId());
        } else if (tailInfo.brokenLastEntry()) {
            log.warn("Last raft log entry incomplete. Truncating log file to end of last complete entry. " + tailInfo);

            logHeaderFactory.setStoreIdentifier(tailInfo.storeIdentifier());

            long lastValidVersion = tailInfo.lastValidatedPosition().getLogVersion();
            var logChannelCtx = openWriteChannel(
                    lastValidVersion, tailInfo.lastValidatedPosition().getByteOffset());
            updateState(
                    logChannelCtx,
                    tailInfo.logFormat(),
                    tailInfo.lastValidChecksum(),
                    tailInfo.lastValidAppendIndex(),
                    tailInfo.lastValidTerm(),
                    tailInfo.lastValidMaxTxId());
            deleteLogFilesFrom(lastValidVersion + 1L);
            // truncateToPosition may create a new file, so populate the cache first
            if (populateCache) {
                populateCache();
            }
            appendingChannel.truncateToPosition(
                    tailInfo.lastValidatedPosition().getByteOffset(),
                    tailInfo.lastValidChecksum(),
                    tailInfo.lastValidAppendIndex(),
                    tailInfo.lastValidTerm(),
                    tailInfo.lastValidMaxTxId());
            if (tailInfo.segmentOffset() > 0) {
                appendingChannel.insertStartOffset(tailInfo.segmentOffset());
            }
            appendingChannel.prepareForFlush().flush();
        } else {
            log.info("Reopen previous enveloped raft log file. " + tailInfo);
            logHeaderFactory.setStoreIdentifier(tailInfo.storeIdentifier());

            // stop updateState throwing if for some reason we call initialise twice
            if (appendingChannel != null) {
                appendingChannel.close();
                appendingChannel = null;
            }
            long lastValidVersion = tailInfo.lastValidatedPosition().getLogVersion();
            // later files hold no entries, but appending to an earlier file would break the chain into their headers
            deleteLogFilesFrom(lastValidVersion + 1L);
            if (populateCache) {
                populateCache();
            }
            var logChannelCtx = openWriteChannel(
                    lastValidVersion, tailInfo.lastValidatedPosition().getByteOffset());
            updateState(
                    logChannelCtx,
                    tailInfo.logFormat(),
                    tailInfo.lastValidChecksum(),
                    tailInfo.lastValidAppendIndex(),
                    tailInfo.lastValidTerm(),
                    tailInfo.lastValidMaxTxId());
        }
        return tailInfo.lastValidAppendIndex();
    }

    private void closeCurrentWriteChannel() throws IOException {
        if (appendingChannel != null) {
            appendingChannel.close();
            appendingChannel = null;
        }
        if (currentWriteChannel != null) {
            currentWriteChannel.channel().close();
            currentWriteChannel = null;
        }
    }

    public LogFile getLogFile() {
        return logFile;
    }

    public Path logFilesDirectory() {
        return logsRepository.directory();
    }

    public Path[] logFiles() throws IOException {
        return logsRepository.logFiles();
    }

    public boolean isLogFile(Path path) {
        return logsRepository.isLogFile(path);
    }

    /**
     * Truncates the envelope log files.
     *
     * @param fromIndex the index to truncate from (inclusive)
     * @return the current write channel after the truncate.
     * @throws IllegalArgumentException if fromIndex is negative, higher than current index or if it has been pruned
     */
    public EnvelopeWriteChannel truncate(long fromIndex) throws IOException {
        if (fromIndex < 0) {
            throw new IllegalArgumentException("Negative values is not allowed " + fromIndex);
        }
        long lastAppendedIndex = appendingChannel == null ? -1 : appendingChannel.currentIndex();
        if (appendingChannel != null && fromIndex > lastAppendedIndex) {
            throw new IllegalArgumentException(
                    "Cannot truncate at index " + fromIndex + " when last appended index is " + lastAppendedIndex);
        }

        long position;
        long version;
        int prevChecksum;
        long prevTerm;
        long prevMaxTxId;
        LogFormat logFormat;
        int offset;
        try (var readChannel = openReadChannel(fromIndex)) {
            if (readChannel == null) {
                throw new IllegalArgumentException(fromIndex + " has been pruned");
            }
            version = readChannel.getLogVersion();
            logFormat = readChannel.logHeader().getLogFormatVersion();
            prevTerm = readChannel.logHeader().getLastTerm();
            prevMaxTxId = readChannel.logHeader().getPreviousFileMaxTxId();
            position = readChannel.position();
            prevChecksum = readChannel.logHeader().getPreviousLogFileChecksum();
            boolean envelopesRead = true;
            logHeaderFactory.setVersion(readChannel.logHeader().getKernelVersion());
            while (readChannel.entryIndex() < fromIndex) {
                // don't read values from the channel until it has definitely read an envelope header
                if (!envelopesRead) {
                    prevChecksum = readChannel.getChecksum();
                    prevTerm = readChannel.getTerm();
                    prevMaxTxId = readChannel.getMaxTxId();
                    version = readChannel.getLogVersion();
                    logFormat = readChannel.logHeader().getLogFormatVersion();
                }
                position = readChannel.goToNextEnvelope();
                envelopesRead = false;
            }
            offset = readChannel.getSegmentOffset(position);
        }
        if (currentWriteChannel.version() != version) {
            closeCurrentWriteChannel();
            deleteLogFilesFrom(version + 1);
            currentWriteChannel = openWriteChannel(version, position);
            appendingChannel =
                    envelopedWriteChannel(currentWriteChannel, logFormat, -1, Integer.MAX_VALUE, prevTerm, prevMaxTxId);
        } else {
            // delete any (empty) trailing files before trimming
            // so that we don't create a broken checksum chain due to the stale headers
            deleteLogFilesFrom(version + 1);
        }
        appendingChannel.truncateToPosition(position, prevChecksum, fromIndex - 1, prevTerm, prevMaxTxId);
        if (offset > 0) {
            appendingChannel.insertStartOffset(offset);
        }
        appendingChannel.prepareForFlush().flush();
        return appendingChannel;
    }

    /**
     * Prunes the envelope files. Only entire files can be removed by prune.
     *
     * @param index the desired index to prune up to (exclusive)
     * @return the highest index that was removed after the prune event, or -1 if there is nothing to prune
     */
    public long prune(long index) throws IOException {
        long fileVersion = getFileVersion(index);
        if (fileVersion == -1) {
            return -1; // index already pruned
        }
        long versionToPrune = fileVersion - 1;
        if (!logsRepository.logVersionsRange().isWithinRange(versionToPrune)) {
            return -1;
        }
        var envelopeWriteChannel = logFile.currentWriteChannel();
        var prunedVersion = logFilesPruner.pruneUpTo(versionToPrune, envelopeWriteChannel.currentIndex());
        if (prunedVersion == -1) {
            return -1;
        }
        logHeaderCache.deleteTo(prunedVersion);
        assert !logsRepository.isEmpty();
        var logFilesMetadata = logFilesMetadata();
        logFilesMetadata.next();
        return logFilesMetadata.get().logHeader().getLastAppendIndex();
    }

    private void rotateCurrentFile(NextLogHeader.Builder headerBuilder) throws IOException {
        if (appendingChannel == null) {
            throw new IllegalStateException("Cannot rotate if not initialised");
        } else {
            var nextVersion = currentWriteChannel.version() + 1;
            appendingChannel.prepareForFlush().flush();
            currentWriteChannel.channel().truncate(currentWriteChannel.channel().position());
            // Kernel version and log format are left null: the LogHeaderFactory decides both for merged log files
            NextLogHeader nextHeader = headerBuilder.build(new NextLogHeader(
                    null,
                    null,
                    appendingChannel.currentIndex(),
                    appendingChannel.currentChecksum(),
                    appendingChannel.currentTerm(),
                    appendingChannel.currentMaxTxId()));
            checkArgument(
                    nextHeader.kernelVersion() == null && nextHeader.logFormat() == null,
                    "Kernel version and log format of merged log files are decided by the LogHeaderFactory, but got: %s",
                    nextHeader);
            long lastAppendIndex = nextHeader.lastAppendIndex();
            int checksum = nextHeader.previousChecksum();
            long lastTerm = nextHeader.lastTerm();
            long lastMaxTxId = nextHeader.previousMaxTxId();
            // create new channel after truncate, because when rotate is called within
            // EnvelopedWriteChannel.truncateToPosition
            // it may be that the envelopes being trimmed contradict the checksum put into the new header
            // leading to false checksum chain violations if the process dies here
            var logHeader = logHeaderFactory.createLogHeader(
                    nextVersion, lastAppendIndex, checksum, segmentBlockSize, lastTerm, lastMaxTxId);
            var newStoreChannel = createNewStoreChannel(nextVersion, logHeader);
            updateState(
                    newStoreChannel, logHeader.getLogFormatVersion(), checksum, lastAppendIndex, lastTerm, lastMaxTxId);
        }
    }

    @Override
    public void close() throws IOException {
        closeCurrentWriteChannel();
    }

    @VisibleForTesting
    void deleteLogFilesFrom(long version) throws IOException {
        logHeaderCache.deleteFrom(version);
        logsRepository.deleteLogFilesFrom(version);
    }

    @VisibleForTesting
    void deleteLogFilesTo(long version) throws IOException {
        logHeaderCache.deleteTo(version);
        logsRepository.deleteLogFilesTo(version);
    }

    /**
     * Recalibrates the write channel state after directPutAll operations have detached it from its state.
     * This method reads through the entries from the last segment boundary to validate the checksum chain.
     * If the last entry is incomplete, this method will fail.
     *
     * @throws InvalidLogEnvelopeReadException if incomplete entries are found at the end of the log
     * @throws IOException if an I/O error occurs during recovery
     */
    public void recalibrateWriteChannel() throws IOException {
        var tail = readFlushedTailState();
        if (tail == null) {
            return;
        }
        log.info(
                "Recalibrating write-channel checksum-chain mirrors from on-disk tail: %s (fileVersion=%d, position=%d)",
                tail, currentWriteChannel.version(), appendingChannel.position());
        appendingChannel.recoverState(tail.checksum(), tail.index(), tail.term(), tail.maxTxId());
    }

    private record TailState(long index, int checksum, long term, long maxTxId) {}

    /**
     * Reads the last complete entry's state from the flushed on-disk tail, scanning from the last segment
     * boundary, or {@code null} when the file holds no entry to compare against: nothing beyond the header
     * segment, or only the START_OFFSET filler a truncation leaves behind.
     *
     * @throws InvalidLogEnvelopeReadException if incomplete entries are found at the end of the log
     */
    private TailState readFlushedTailState() throws IOException {
        if (appendingChannel == null) {
            throw new IllegalStateException("Writer channel has not been initialised");
        }

        long currentPosition = appendingChannel.position();
        if (currentPosition <= segmentBlockSize) {
            return null;
        }

        // Start reading from the last segment boundary; when precisely aligned on one, go back a whole segment
        // to ensure there are entries to read.
        long segmentBoundary = (currentPosition / segmentBlockSize) * segmentBlockSize;
        if (segmentBoundary == currentPosition) {
            segmentBoundary -= segmentBlockSize;
        }

        long currentVersion = currentWriteChannel.version();
        try (var readChannel = envelopedReadChannel(logsRepository.openReadChannel(currentVersion))) {
            readChannel.position(segmentBoundary);

            // Read through all entries to validate the checksum chain
            while (true) {
                try {
                    readChannel.goToNextEntry();
                } catch (ReadPastEndException ignored) {
                    break;
                }
            }
            long lastValidPosition = readChannel.position();
            if (lastValidPosition < currentPosition) {
                throw new InvalidLogEnvelopeReadException(
                        "Incomplete entry found at the end of the log (fileVersion=" + currentVersion
                                + "). Last valid position: " + lastValidPosition
                                + ", current write position: " + currentPosition);
            }
            long tailIndex = readChannel.entryIndex();
            if (tailIndex == LogEnvelopeHeader.UNSPECIFIED_INDEX) {
                // A truncation opens its file with only the START_OFFSET filler, and the leader-transition hook can
                // run before any append refills it. The filler carries neither index nor term, so comparing against
                // its sentinels would fail a channel that legitimately tracks (fromIndex - 1, prevTerm).
                return null;
            }
            return new TailState(tailIndex, readChannel.getChecksum(), readChannel.getTerm(), readChannel.getMaxTxId());
        }
    }

    @VisibleForTesting
    public LogPosition currentWriteLogPosition() throws IOException {
        return new LogPosition(currentWriteChannel.version(), appendingChannel.position());
    }

    private void updateState(
            LogChannelContext<StoreChannel> logChannelCtx,
            LogFormat logFormat,
            int checksumAtPosition,
            long prevIndex,
            long prevTerm,
            long prevMaxTxId)
            throws IOException {
        if (appendingChannel == null) {
            appendingChannel = envelopedWriteChannel(
                    logChannelCtx, logFormat, checksumAtPosition, prevIndex, prevTerm, prevMaxTxId);
        } else {
            appendingChannel.prepareForFlush().flush();
            currentWriteChannel.channel().flush();
            if (prevIndex != appendingChannel.currentIndex()) {
                var replaced = appendingChannel;
                appendingChannel = envelopedWriteChannel(
                        logChannelCtx, logFormat, checksumAtPosition, prevIndex, prevTerm, prevMaxTxId);
                replaced.close();
            } else {
                appendingChannel.setChannel(logChannelCtx.channel(), logFormat);
            }
            currentWriteChannel.channel().close();
        }
        currentWriteChannel = logChannelCtx;
    }

    private LogChannelContext<StoreChannel> createNewStoreChannel(long version, LogHeader logHeader)
            throws IOException {
        logsRepository.deleteTempFileIfPresent(); // discard a temp file left over from a crash
        var tempPath = logsRepository.tempPath();
        var logChannelCtx = logsRepository.createWriteChannelAt(tempPath, version);
        channelNativeAccessor.preallocateSpace(logChannelCtx.channel(), maxFileSize, tempPath);
        logChannelCtx.channel().position(0);
        LogFormat.writeLogHeader(logChannelCtx.channel(), logHeader, memoryTracker);
        logChannelCtx.channel().force(true); // persist header and file size before the file becomes visible
        logsRepository.publishTempFile(version); // atomic rename so a reader never sees a header-less file
        logChannelCtx.channel().position(segmentBlockSize);
        logHeaderCache.cache(logHeader);
        return logChannelCtx;
    }

    private LogChannelContext<StoreChannel> openWriteChannel(long version, long position) throws IOException {
        var logChannelCtx = logsRepository.openWriteChannel(version);
        position = position == 0 ? segmentBlockSize : position;
        logChannelCtx.channel().position(position);
        return logChannelCtx;
    }

    private EnvelopeWriteChannel envelopedWriteChannel(
            LogChannelContext<StoreChannel> logChannelCtx,
            LogFormat logFormat,
            int checksumAtPosition,
            long prevIndex,
            long prevTerm,
            long prevMaxTxId)
            throws IOException {
        return new EnvelopeWriteChannel(
                logChannelCtx.channel(),
                scoopedBuffer(),
                logFormat,
                segmentBlockSize,
                checksumAtPosition,
                prevIndex,
                prevTerm,
                prevMaxTxId,
                logTracers,
                logRotation);
    }

    private HeapScopedBuffer scoopedBuffer() {
        return new HeapScopedBuffer(writerBufferedBlocks * segmentBlockSize, ByteOrder.LITTLE_ENDIAN, memoryTracker);
    }

    public EnvelopeReadChannel envelopedReadChannel(LogChannelContext<StoreChannel> logChannelCtx) throws IOException {
        LogHeader logHeader = readLogHeader(logChannelCtx);
        LogVersionedStoreChannel logVersionedChannel = logVersionedChannel(logChannelCtx, logHeader, true);
        return new EnvelopeReadChannel(
                logVersionedChannel,
                logHeader.getSegmentBlockSize(),
                new EnvelopedLogVersionBridge(this),
                memoryTracker,
                true);
    }

    private LogHeader readLogHeader(LogChannelContext<StoreChannel> logChannelCtx) throws IOException {
        LogHeader header =
                LogHeaderReader.readLogHeader(logChannelCtx.channel(), true, logChannelCtx.path(), memoryTracker);
        if (header == null) {
            long position = logChannelCtx.channel().position();
            logChannelCtx.close();
            // Either there was nothing at all, or we read one byte and saw that it was a preallocated file.
            throw new IncompleteLogHeaderException(logChannelCtx.path(), (int) position, -1);
        }
        return header;
    }

    private PhysicalLogVersionedStoreChannel logVersionedChannel(
            LogChannelContext<StoreChannel> logChannelCtx, LogHeader header, boolean skipCacheAdvice)
            throws IOException {
        return new PhysicalLogVersionedStoreChannel(
                logChannelCtx.channel(),
                header.getLogVersion(),
                header.getLogFormatVersion(),
                logChannelCtx.path(),
                channelNativeAccessor,
                logTracers,
                skipCacheAdvice);
    }

    /**
     * Opens a channel for the specified log file version, if that log file version exists. If the file does not
     * exist, the behaviour depends on whether the requested version is too new, so has not been created yet, or
     * too old, so existed once but has been pruned.
     * @param version Log version to attempt to open.
     * @param skipCacheAdvice Set to {@code true} to allow the file to be cached by the OS file system cache.
     * @return The newly opened channel, or {@code null} if the specified version does not yet exist.
     * @throws NoSuchFileException if the requested version is older than what's available, i.e. has been pruned.
     */
    private LogVersionedStoreChannel safeOpenChannel(long version, boolean skipCacheAdvice) throws IOException {
        var longRange = logsRepository.logVersionsRange();
        if (longRange.isWithinRange(version)) {
            var logChannelCtx = logsRepository.openReadChannel(version);
            var logHeader = readLogHeader(logChannelCtx);
            return logVersionedChannel(logChannelCtx, logHeader, skipCacheAdvice);
        }
        if (!longRange.isEmpty() && version < longRange.from()) {
            throw new NoSuchFileException(logsRepository.pathFor(version).toString());
        }
        return null;
    }

    public LogFilesMetadata logFilesMetadata() throws IOException {
        return logFilesMetadata(false);
    }

    public LogFilesMetadata logFilesMetadata(boolean reversed) throws IOException {
        return new LogFilesMetadata(logsRepository, logHeaderCache, reversed);
    }

    public void remove() throws IOException {
        close();
        clearCache();
        logsRepository.deleteLogFilesFrom(0);
    }

    /** Channels over the pure entry stream, per the {@link EnvelopeLogRangeReader#entryStreamChannels} contract. */
    public StoreChannelsForTransfer entryStreamChannels(long fromIndex, long toIndex) throws IOException {
        return entryStreamChannels(fromIndex, toIndex, null, null);
    }

    /**
     * @param previousEnd where the entry before {@code fromIndex} ends, from an earlier range; ignored unless it is
     *                    that entry's. Must not outlive a rewrite of that entry. {@code null} when not known.
     * @param knownEnd    where {@code toIndex} ends, if known without searching; ignored unless it is that entry's.
     */
    StoreChannelsForTransfer entryStreamChannels(long fromIndex, long toIndex, EntryEnd previousEnd, EntryEnd knownEnd)
            throws IOException {
        if (toIndex < fromIndex) {
            throw new IllegalArgumentException(
                    String.format("From index %d is higher than to index %d", fromIndex, toIndex));
        }
        var end = knownEnd != null && knownEnd.index == toIndex ? knownEnd : seekEndOfEntry(toIndex);

        LogPosition start = null;
        if (previousEnd != null && previousEnd.index == fromIndex - 1) {
            start = startOfEntryAfter(previousEnd);
        }
        if (start == null) {
            start = seekStartOfEntry(fromIndex);
        }
        return channelsBetween(start, end.position, fromIndex, toIndex, end);
    }

    private EntryEnd seekEndOfEntry(long index) throws IOException {
        long version = getFileVersion(index);
        if (version == -1) {
            throw new NoSuchFileException(
                    "No log files containing toIndex " + index + " found because they have been pruned.");
        }
        try (var channel = envelopedReadChannel(logsRepository.openReadChannel(version))) {
            channel.goToEntry(index);
            return new EntryEnd(index, channel.goToEndOfEntry(), channel.getLogFormatVersion());
        }
    }

    private LogPosition seekStartOfEntry(long index) throws IOException {
        long version = getFileVersion(index);
        if (version == -1) {
            throw new NoSuchFileException("No log file found for from index " + index);
        }
        try (var channel = envelopedReadChannel(logsRepository.openReadChannel(version))) {
            long offset = channel.goToEntry(index);
            return new LogPosition(channel.getLogVersion(), offset);
        }
    }

    /**
     * Where the entry after {@code previousEnd} starts, read off the bytes after it: past segment-tail padding, past
     * the end of the file and past a truncated file's START_OFFSET filler. Unlike seeking with a read channel this
     * reads envelope headers, not segments.
     *
     * @return {@code null} when that entry is not in the files yet, or the header found is not its start.
     */
    @VisibleForTesting
    LogPosition startOfEntryAfter(EntryEnd previousEnd) throws IOException {
        long version = previousEnd.position.getLogVersion();
        long offset = previousEnd.position.getByteOffset();
        LogFormat logFormat = previousEnd.logFormat;
        var logVersions = cachedLogVersionsRange();
        while (logVersions.isWithinRange(version)) {
            try (var context = logsRepository.openReadChannel(version)) {
                var channel = context.channel();
                if (version != previousEnd.position.getLogVersion()) {
                    // A rotation may have changed the format, and with it the envelope header size
                    LogHeader logHeader = LogHeaderReader.readLogHeader(channel, false, context.path(), memoryTracker);
                    if (logHeader == null) {
                        return null;
                    }
                    logFormat = logHeader.getLogFormatVersion();
                }
                LogEnvelopeHeaderSerializer logEnvelopeHeaderSerializer =
                        LogEnvelopeHeader.envelopeHeaderSerializer(logFormat);
                int headerSize = logEnvelopeHeaderSerializer.envelopeHeaderSize();
                var header = ByteBuffer.allocate(headerSize).order(ByteOrder.LITTLE_ENDIAN);
                long size = channel.size();
                while (offset < size) {
                    int segmentTail = segmentBlockSize - (int) (offset % segmentBlockSize);
                    if (segmentTail <= headerSize) {
                        // The writer pads a tail that cannot hold a header
                        offset += segmentTail;
                        continue;
                    }
                    header.clear();
                    while (header.hasRemaining() && channel.read(header, offset + header.position()) >= 0) {
                        // keep reading until the header is complete or the file ends
                    }
                    if (header.hasRemaining()) {
                        return null;
                    }
                    byte type = logEnvelopeHeaderSerializer.peekEnvelopeType(header, 0);
                    if (type == EnvelopeType.ZERO.typeValue) {
                        if (segmentTail == segmentBlockSize) {
                            // Padding only ever ends a segment; zeros at its start are bytes not written yet
                            return null;
                        }
                        offset += segmentTail;
                    } else if (type == EnvelopeType.START_OFFSET.typeValue) {
                        offset += headerSize + logEnvelopeHeaderSerializer.peekPayloadLength(header, 0);
                    } else {
                        boolean startsNextEntry = (type == EnvelopeType.FULL.typeValue
                                        || type == EnvelopeType.BEGIN.typeValue)
                                && logEnvelopeHeaderSerializer.peekAppendIndex(header, 0) == previousEnd.index + 1;
                        return startsNextEntry ? new LogPosition(version, offset) : null;
                    }
                }
            }
            version++;
            offset = segmentBlockSize;
        }
        return null;
    }

    private LongRange cachedLogVersionsRange() throws IOException {
        return logHeaderCache.isEmpty() ? logsRepository.logVersionsRange() : logHeaderCache.logVersionsRange();
    }

    private StoreChannelsForTransfer channelsBetween(
            LogPosition start, LogPosition end, long fromIndex, long toIndex, EntryEnd entryEnd) throws IOException {
        checkArgument(
                start.isBefore(end),
                "Entry %d starts at %s, after entry %d ends at %s",
                fromIndex,
                start,
                toIndex,
                end);
        var storeChannels = new ArrayList<StoreChannel>();
        var logFormats = new ArrayList<LogFormat>();
        try {
            var firstChannelContext = logsRepository.openReadChannel(start.getLogVersion());
            var firstChannel = firstChannelContext.channel();
            storeChannels.add(firstChannel);
            var logHeader = readLogHeader(firstChannelContext);
            var logFormat = logHeader.getLogFormatVersion();
            firstChannel.position(start.getByteOffset());
            logFormats.add(logFormat);

            for (var v = start.getLogVersion() + 1; v <= end.getLogVersion(); v++) {
                var followOnChannelContext = logsRepository.openReadChannel(v);
                var followOnChannel = followOnChannelContext.channel();
                storeChannels.add(followOnChannel);
                if (followOnChannel.size() <= segmentBlockSize) {
                    // less than should not be possible. In any case. Files may be empty due to truncation events.
                    // There is no reason to include these for transfer.
                    storeChannels.removeLast().close();
                    continue;
                }
                logHeader = readLogHeader(followOnChannelContext);
                logFormat = logHeader.getLogFormatVersion();
                logFormats.add(logFormat);
                followOnChannel.position(segmentBlockSize);
                skipLeadingStartOffset(followOnChannel, logFormat);
            }

            return new StoreChannelsForTransfer(
                    storeChannels, logFormats, end.getByteOffset(), fromIndex, toIndex, segmentBlockSize, entryEnd);
        } catch (Exception e) {
            IOUtils.closeAllSilently(storeChannels);
            throw e;
        }
    }

    /**
     * A file created by truncation opens its first data segment with a START_OFFSET filler standing in for the
     * bytes that remained in the predecessor's last segment. It is local layout, not entry data, so the entry
     * stream must start past it; its size then reappears as the channel's intra-segment offset (the filler is
     * always smaller than a segment, so the skip never crosses a segment boundary).
     */
    private static void skipLeadingStartOffset(StoreChannel channel, LogFormat logFormat) throws IOException {
        long position = channel.position();
        LogEnvelopeHeaderSerializer logEnvelopeHeaderSerializer = LogEnvelopeHeader.envelopeHeaderSerializer(logFormat);
        int headerSize = logEnvelopeHeaderSerializer.envelopeHeaderSize();
        var header = ByteBuffer.allocate(headerSize).order(ByteOrder.LITTLE_ENDIAN);
        while (header.hasRemaining() && channel.read(header) >= 0) {
            // EOF before a full header just means no filler — a file this short cannot start with one
        }
        if (header.hasRemaining()
                || logEnvelopeHeaderSerializer.peekEnvelopeType(header, 0) != EnvelopeType.START_OFFSET.typeValue) {
            channel.position(position);
            return;
        }
        channel.position(position + headerSize + logEnvelopeHeaderSerializer.peekPayloadLength(header, 0));
    }

    public LogHeaderFactory headerFactory() {
        return this.logHeaderFactory;
    }

    private class EnvelopeLogFile implements LogFile {

        @Override
        public long getMaxFileSize() {
            return maxFileSize;
        }

        @Override
        public EnvelopeWriteChannel currentWriteChannel() {
            if (appendingChannel == null) {
                throw new IllegalStateException("Writer channel has not been initialised");
            }
            return appendingChannel;
        }

        @Override
        public void recalibrateWriteChannel() throws IOException {
            if (appendingChannel == null) {
                throw new IllegalStateException("Writer channel has not been initialised");
            }

            long currentPosition = appendingChannel.position();

            // If we're at the start (just the header), no recovery needed
            if (currentPosition <= segmentBlockSize) {
                return;
            }

            // Calculate the segment boundary to start reading from
            // If we're precisely aligned with a segment boundary, we need to start from the previous segment
            // to ensure we have entries to read for state recovery
            long segmentBoundary = (currentPosition / segmentBlockSize) * segmentBlockSize;
            if (segmentBoundary == currentPosition) {
                // We're aligned with a segment boundary, go back one segment
                segmentBoundary -= segmentBlockSize;
            }

            // Open a read channel on the current log file version directly
            long currentVersion = currentWriteChannel.version();
            log.info(
                    "Recalibrating write-channel checksum-chain mirrors from on-disk tail (fileVersion=%d, segmentBoundary=%d, currentPosition=%d).",
                    currentVersion, segmentBoundary, currentPosition);
            try (var readChannel = envelopedReadChannel(logsRepository.openReadChannel(currentVersion))) {
                // Position the read channel at the segment boundary
                readChannel.position(segmentBoundary);

                // Read through all entries to validate the checksum chain and recover state
                while (true) {
                    // Try to read the next entry (complete entry, not just envelope)
                    try {
                        readChannel.goToNextEntry();
                    } catch (ReadPastEndException ignored) {
                        break;
                    }
                }
                long lastValidPosition = readChannel.position();
                long recoveredIndex = readChannel.entryIndex();
                int recoveredChecksum = readChannel.getChecksum();
                long recoveredTerm = readChannel.getTerm();
                long recoveredMaxTxId = readChannel.getMaxTxId();

                // Check if there's incomplete data after the last valid position
                if (lastValidPosition < currentPosition) {
                    // We have data written beyond the last valid entry - this is incomplete
                    throw new InvalidLogEnvelopeReadException(
                            "Incomplete entry found at the end of the log. Last valid position: " + lastValidPosition
                                    + ", current write position: " + currentPosition);
                }
                // Update the write channel's state with the recovered values
                appendingChannel.recoverState(recoveredChecksum, recoveredIndex, recoveredTerm, recoveredMaxTxId);
            }
        }

        @Override
        public void forceRotate() throws IOException {
            appendingChannel.prepareForFlush().flush();
            appendingChannel.truncateToPosition(
                    appendingChannel.position(),
                    appendingChannel.currentChecksum(),
                    appendingChannel.currentIndex(),
                    appendingChannel.currentTerm(),
                    appendingChannel.currentMaxTxId());
        }

        @Override
        public void skip(long index, int checksum, int offset, long term) throws IOException {
            if (index > appendingChannel.currentIndex()) {
                var prunedVersion = logsRepository.logVersionsRange().to();
                deleteLogFilesTo(prunedVersion);
                long nextVersion = prunedVersion + 1;
                var logHeader = logHeaderFactory.createLogHeader(
                        nextVersion, index, checksum, segmentBlockSize, term, UNKNOWN_TX_ID);
                var newStoreChannel = createNewStoreChannel(nextVersion, logHeader);
                updateState(newStoreChannel, logHeader.getLogFormatVersion(), checksum, index, term, UNKNOWN_TX_ID);
                if (offset > 0) {
                    logFile.currentWriteChannel().insertStartOffset(offset);
                    logFile.currentWriteChannel().prepareForFlush().flush();
                }
            }
        }

        @Override
        public void updateWriteChannel(long index, int checksum, long prevIndex, long prevTerm) throws IOException {
            LogPosition position;
            LogFormat logFormat;
            long maxTxId;
            try (var reader = openReadChannel(index)) {
                while (reader.entryIndex() != index) {
                    reader.goToNextEntry();
                }

                position = reader.goToEndOfEntry();
                logFormat = reader.logHeader().getLogFormatVersion();
                maxTxId = reader.getMaxTxId();
            }

            closeCurrentWriteChannel();
            currentWriteChannel = openWriteChannel(position.getLogVersion(), position.getByteOffset());
            appendingChannel =
                    envelopedWriteChannel(currentWriteChannel, logFormat, checksum, prevIndex, prevTerm, maxTxId);
        }

        @Override
        public void truncateToLastSafeEntry(long knownSafeIndex) throws IOException {
            closeCurrentWriteChannel();
            recoverLogTail(getFileVersion(knownSafeIndex), false);
        }

        /**
         * Can be used to reset the write channel to the end of the log, for example, after all the
         * log files have been replaced by a store copy. This method should not be used if there's a
         * chance that the log is corrupt.
         */
        public long resetWriteChannelToLatestIndex(boolean allowStoreIdentifierChange) throws IOException {
            if (allowStoreIdentifierChange) {
                // TODO MERGELOG: It would be nicer if we didn't have to make the header factory mutable. The
                // alternative
                //                is to create a completely different EnvelopedLogFiles object when there's a need to
                //                replace the store with a different one. However, this requires replacing references to
                //                EnvelopedLogFiles with some sort of holder/manager in many places, so is left to a
                //                followup.
                logHeaderFactory.allowStoreIdentifierChange();
            }
            long latestVersion = logsRepository.latestVersion();
            return latestVersion >= 0 ? recoverLogTail(latestVersion, false) : -1;
        }

        @Override
        public LogPosition currentWriteLogPosition() throws IOException {
            return new LogPosition(currentWriteChannel.version(), appendingChannel.position());
        }

        @Override
        public void verifyWriteChannelCalibration() throws IOException {
            var tail = readFlushedTailState();
            if (tail == null) {
                return;
            }
            if (tail.checksum() != appendingChannel.currentChecksum()
                    || tail.index() != appendingChannel.currentIndex()
                    || tail.term() != appendingChannel.currentTerm()
                    || tail.maxTxId() != appendingChannel.currentMaxTxId()) {
                var tracked = new TailState(
                        appendingChannel.currentIndex(),
                        appendingChannel.currentChecksum(),
                        appendingChannel.currentTerm(),
                        appendingChannel.currentMaxTxId());
                throw new IllegalStateException(
                        ("The write channel's tracked state has diverged from the on-disk tail (fileVersion=%d, "
                                        + "position=%d): %s vs tracked %s")
                                .formatted(currentWriteChannel.version(), appendingChannel.position(), tail, tracked));
            }
        }

        @Override
        public LogWriter getTransactionLogWriter() {
            throw new UnsupportedOperationException("Not for enveloped log files");
        }

        @Override
        public LogRotation getLogRotation() {
            throw new UnsupportedOperationException("Not for enveloped log files");
        }

        @Override
        public ReadableLogChannel getReader(LogPosition position) throws IOException {
            throw new UnsupportedOperationException("Not for enveloped log files");
        }

        @Override
        public ReadableLogChannel getRawReader(LogPosition position) throws IOException {
            throw new UnsupportedOperationException("Not for enveloped log files");
        }

        @Override
        public void accept(LogFileVisitor visitor, LogPosition startingFromPosition) throws IOException {
            throw new UnsupportedOperationException("Not for enveloped log files");
        }

        @Override
        public NativeScopedBuffer createScopedBuffer() {
            throw new UnsupportedOperationException("Not for enveloped log files");
        }

        @Override
        public PhysicalLogVersionedStoreChannel openForVersion(long version, boolean raw) throws IOException {
            throw new UnsupportedOperationException("Not for enveloped log files");
        }

        @Override
        public PhysicalLogVersionedStoreChannel createLogChannelForVersion(
                long version,
                LongSupplier lastAppendIndexSupplier,
                KernelVersionProvider kernelVersionProvider,
                int previousLogFileChecksum,
                LogFormatVersionProvider logFormatVersionProvider,
                LogTermProvider logTermProvider,
                long previousFileMaxTxId)
                throws IOException {
            throw new UnsupportedOperationException("Not for enveloped log files");
        }

        @Override
        public PhysicalLogVersionedStoreChannel createLogChannelForExistingVersion(long version) throws IOException {
            throw new UnsupportedOperationException("Not for enveloped log files");
        }

        @Override
        public boolean versionExists(long version) {
            return logsRepository.versionExists(version);
        }

        @Override
        public boolean hasAnyEntries(long version) {
            throw new UnsupportedOperationException("Not for enveloped log files");
        }

        @Override
        public void accept(LogVersionVisitor visitor) {
            throw new UnsupportedOperationException("Not for enveloped log files");
        }

        @Override
        public void accept(LogHeaderVisitor visitor) throws IOException {
            throw new UnsupportedOperationException("Not for enveloped log files");
        }

        @Override
        public void combine(Path additionalSource, long overLappingAppendIndex) throws IOException {
            throw new UnsupportedOperationException("Not for enveloped log files");
        }

        @Override
        public boolean forceAfterAppend(LogForceEvents logForceEvents) throws IOException {
            throw new UnsupportedOperationException("Not for enveloped log files");
        }

        @Override
        public void locklessForce(LogForceEvents logAppendEvents) throws IOException {
            throw new UnsupportedOperationException("Not for enveloped log files");
        }

        @Override
        public void flush() throws IOException {
            throw new UnsupportedOperationException("Not for enveloped log files");
        }

        @Override
        public void initializeMissingLogFile() throws IOException {
            throw new UnsupportedOperationException("Not for enveloped log files");
        }

        @Override
        public void truncate() throws IOException {
            throw new UnsupportedOperationException("Not for enveloped log files");
        }

        @Override
        public void truncate(LogPosition position) throws IOException {
            throw new UnsupportedOperationException("Not for enveloped log files");
        }

        @Override
        public LogPosition append(
                ByteBuffer byteBuffer,
                OptionalLong appendIndex,
                Optional<Byte> kernelVersionByte,
                int checksum,
                long offset,
                Optional<Byte> logFormatVersion)
                throws IOException {
            throw new UnsupportedOperationException("Not for enveloped log files");
        }

        @Override
        public void registerExternalReaders(LongObjectMap<StoreChannel> internalChannels) {
            throw new UnsupportedOperationException("Not for enveloped log files");
        }

        @Override
        public void unregisterExternalReader(long version, StoreChannel channel) {
            throw new UnsupportedOperationException("Not for enveloped log files");
        }

        @Override
        public void terminateExternalReaders(long maxDeletedVersion) {
            throw new UnsupportedOperationException("Not for enveloped log files");
        }

        @Override
        public void delete(Long version) throws IOException {
            throw new UnsupportedOperationException("Not for enveloped log files");
        }

        @Override
        public PositionWithPrevAppendIndex findSafeTruncationPointInPreviousFile(
                PositionWithPrevAppendIndex basePosition) {
            throw new UnsupportedOperationException("Not for enveloped log files");
        }

        @Override
        public long getLastEntryAppendIndexInLogFiles() {
            return currentWriteChannel().currentIndex();
        }

        @Override
        public boolean rotationNeeded() throws IOException {
            throw new UnsupportedOperationException("Not for enveloped log files");
        }

        @Override
        public RotationInfo rotate(NextLogHeader.Builder headerBuilder) throws IOException {
            throw new UnsupportedOperationException("Not for enveloped log files");
        }

        @Override
        public long activeFileVersion() {
            throw new UnsupportedOperationException("Not for enveloped log files");
        }

        @Override
        public long rotationSize() {
            throw new UnsupportedOperationException("Not for enveloped log files");
        }

        @Override
        public PhysicalLogVersionedStoreChannel openForVersion(long version) throws IOException {
            throw new UnsupportedOperationException("Not for enveloped log files");
        }

        @Override
        public Path[] getMatchedFiles() throws IOException {
            return logsRepository.logFiles();
        }

        @Override
        public long getLogVersion(Path file) {
            return SequentialFileNameHelper.getVersion(file);
        }

        @Override
        public Path getLogFileForVersion(long version) {
            return logsRepository.pathFor(version);
        }

        @Override
        public long getCurrentLogVersion() {
            if (currentWriteChannel == null) {
                throw new IllegalStateException("Writer channel has not been initialised");
            }
            return currentWriteChannel.version();
        }

        @Override
        public LogRangeInfo getLogRangeInfo() {
            throw new UnsupportedOperationException("Not for enveloped log files");
        }

        @Override
        public LogHeader extractHeader(long version) throws IOException {
            throw new UnsupportedOperationException("Not for enveloped log files");
        }

        @Override
        public ReadableLogChannel getReader(LogPosition position, LogVersionBridge logVersionBridge)
                throws IOException {
            throw new UnsupportedOperationException("Not for enveloped log files");
        }
    }

    private static class EnvelopedLogRotation implements LogRotation {
        private final EnvelopedLogFiles envelopedLogFiles;
        private final long maxFileSize;

        EnvelopedLogRotation(EnvelopedLogFiles envelopedLogFiles, long maxFileSize) {
            this.envelopedLogFiles = envelopedLogFiles;
            this.maxFileSize = maxFileSize;
        }

        @Override
        public boolean rotateLogIfNeeded(LogRotateEvents logRotateEvents) {
            throw new UnsupportedOperationException("envelope channel rotation checks are done internally");
        }

        @Override
        public boolean locklessRotateLogIfNeeded(LogRotateEvents logRotateEvents, NextLogHeader.Builder headerBuilder) {
            throw new UnsupportedOperationException("envelope channel rotation checks are done internally");
        }

        @Override
        public boolean locklessBatchedRotateLogIfNeeded(
                LogRotateEvents logRotateEvents, NextLogHeader.Builder headerBuilder) {
            throw new UnsupportedOperationException("envelope channel rotation checks are done internally");
        }

        @Override
        public void rotateLogFile(LogRotateEvents logRotateEvents) {
            throw new UnsupportedOperationException("envelope channel rotation checks are done internally");
        }

        @Override
        public void locklessRotateLogFile(LogRotateEvents logRotateEvents, NextLogHeader.Builder headerBuilder)
                throws IOException {
            try (var event = logRotateEvents.beginLogRotate()) {
                envelopedLogFiles.rotateCurrentFile(headerBuilder);
                event.rotationCompleted(0); // TODO add clock
            }
        }

        @Override
        public long rotationSize() {
            return maxFileSize;
        }
    }

    private static class EnvelopedLogVersionBridge implements LogVersionBridge {
        private final EnvelopedLogFiles envelopedLogFiles;

        public EnvelopedLogVersionBridge(EnvelopedLogFiles envelopedLogFiles) {
            this.envelopedLogFiles = envelopedLogFiles;
        }

        @Override
        public LogVersionedStoreChannel next(LogVersionedStoreChannel channel, boolean raw) throws IOException {
            var nextChannel = envelopedLogFiles.safeOpenChannel(channel.getLogVersion() + 1, raw);
            if (nextChannel != null) {
                channel.close();
                return nextChannel;
            }
            return channel;
        }
    }
}
